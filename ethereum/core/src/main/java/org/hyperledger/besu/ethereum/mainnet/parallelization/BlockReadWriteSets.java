/*
 * Copyright contributors to Besu.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.PathBasedWorldStateUpdateAccumulator;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReferenceArray;

import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;

/**
 * The read/write sets of one block's speculative runs, by transaction index: the storage slots each
 * run read and wrote, indexed by slot. A run that read a slot at a value other than the one the
 * transactions before it now leave there has its read/write set invalidated, and can be refreshed:
 * run again on those values. Block processing reports the transactions it takes or executes itself,
 * and their writes take the place of what was indexed for them.
 *
 * <p>Workers store read/write sets and a refresh worker indexes reports under a lock. Block
 * processing only reads the latest read/write set of a position and queues reports, so it never
 * waits for the lock.
 */
final class BlockReadWriteSets {

  /**
   * Writers or readers indexed for one slot. A slot with more writers is no longer tracked. Its
   * readers past this many are not indexed, so later writes don't invalidate them, but they still
   * get seeds.
   */
  static final int MAX_INDEXED_PER_SLOT = 64;

  /** Refreshes one block may start. */
  static final int MAX_REFRESHES_PER_BLOCK = 128;

  /** A storage slot of an account. The slot key compares by its hash. */
  record Cell(Address address, StorageSlotKey slot) {}

  /** A slot a run read: the value it started from, and the parent state's value. */
  record Read(Cell cell, UInt256 value, UInt256 parent) {}

  /**
   * A slot a run left at a value other than the one it started from, or a slot block processing
   * wrote, possibly with the value it already held.
   */
  record Write(Cell cell, UInt256 value) {}

  /** What a speculative run read and wrote. */
  static final class ReadWriteSet {
    final ParallelizedTransactionContext context;
    final Read[] reads;
    final Write[] writes;
    final Set<Address> cleared;
    final boolean refreshed;
    // a cleared storage is not visible slot by slot
    final boolean refreshable;

    @VisibleForTesting
    ReadWriteSet(
        final ParallelizedTransactionContext context,
        final Read[] reads,
        final Write[] writes,
        final Set<Address> cleared,
        final boolean refreshed) {
      this.context = context;
      this.reads = reads;
      this.writes = writes;
      this.cleared = cleared;
      this.refreshed = refreshed;
      this.refreshable = cleared.isEmpty();
    }

    /**
     * The read/write set of a finished run. Every slot of the run's state was loaded, so each
     * counts as read; it started from its seed, its chain predecessor's value or the parent's, in
     * that order.
     *
     * @param context the finished run
     * @param seeds the values a refresh started from, or null for a run that is no refresh
     * @return the read/write set
     */
    static ReadWriteSet of(
        final ParallelizedTransactionContext context,
        final @Nullable Map<Address, Map<StorageSlotKey, UInt256>> seeds) {
      final PathBasedWorldStateUpdateAccumulator<?> accumulator = context.transactionAccumulator();
      final PathBasedWorldStateUpdateAccumulator<?> predecessor =
          context.chainPredecessorAccumulator();
      final List<Read> reads = new ArrayList<>();
      final List<Write> writes = new ArrayList<>();

      for (final var account : accumulator.getStorageToUpdate().entrySet()) {
        final Address address = account.getKey();
        final Map<StorageSlotKey, UInt256> seeded = seeds == null ? null : seeds.get(address);
        final Map<StorageSlotKey, ? extends BonsaiValue<UInt256>> before =
            predecessor == null ? null : predecessor.getStorageToUpdate().get(address);

        for (final var slot : account.getValue().entrySet()) {
          final BonsaiValue<UInt256> value = slot.getValue();
          final UInt256 parent = zeroIfNull(value.getPrior());
          final UInt256 start;
          if (seeded != null && seeded.containsKey(slot.getKey())) {
            start = zeroIfNull(seeded.get(slot.getKey()));
          } else if (before != null && before.containsKey(slot.getKey())) {
            start = zeroIfNull(before.get(slot.getKey()).getUpdated());
          } else {
            start = parent;
          }

          final Cell cell = new Cell(address, slot.getKey());
          reads.add(new Read(cell, start, parent));

          final UInt256 end = zeroIfNull(value.getUpdated());
          if (!end.equals(start)) {
            writes.add(new Write(cell, end));
          }
        }
      }

      return new ReadWriteSet(
          context,
          reads.toArray(Read[]::new),
          writes.toArray(Write[]::new),
          clearedStorage(accumulator, predecessor),
          seeds != null);
    }

    // Creating a contract clears its storage as well, which removes nothing where the account had
    // no storage when the run started. A chained run holds its predecessor's clears too, which the
    // predecessor's read/write set reports where they matter.
    private static Set<Address> clearedStorage(
        final PathBasedWorldStateUpdateAccumulator<?> accumulator,
        final @Nullable PathBasedWorldStateUpdateAccumulator<?> predecessor) {
      final Set<Address> cleared = new HashSet<>();

      for (final Address address : accumulator.getStorageToClear()) {
        if (predecessor != null && predecessor.getStorageToClear().contains(address)) {
          continue;
        }

        final BonsaiValue<? extends BonsaiAccount> account =
            accumulator.getAccountsToUpdate().get(address);
        final boolean inParent = account == null || hasStorage(account.getPrior());
        final boolean inPredecessor =
            predecessor != null && predecessor.getStorageToUpdate().containsKey(address);
        if (inParent || inPredecessor) {
          cleared.add(address);
        }
      }

      return Set.copyOf(cleared);
    }

    private static boolean hasStorage(final @Nullable BonsaiAccount account) {
      return account != null && !Hash.EMPTY_TRIE_HASH.equals(account.getStorageRoot());
    }
  }

  /** What block processing reported for a transaction. */
  private sealed interface Report permits Taken, Executed {
    int position();
  }

  /** Block processing took the result of the read/write set's run. */
  private record Taken(int position, ReadWriteSet readWriteSet) implements Report {}

  /** Block processing executed the transaction itself. */
  private record Executed(int position, List<RawWrite> writes, Set<Address> cleared)
      implements Report {}

  /** A slot write of a transaction block processing executed, by the slot's key. */
  record RawWrite(Address address, UInt256 key, UInt256 value) {}

  /** The writers and readers of one slot, by position. */
  private static final class SlotHistory {
    final TreeMap<Integer, UInt256> writers = new TreeMap<>();
    final TreeMap<Integer, Read> readers = new TreeMap<>();
    boolean untracked;
  }

  private final int size;
  private final Object lock = new Object();
  private final AtomicReferenceArray<ReadWriteSet> latest;
  // the chain member before and after each position, or -1
  private final AtomicIntegerArray chainPredecessors;
  private final AtomicIntegerArray chainSuccessors;
  // What block processing took of a chain member's predecessor, which the member's refresh runs on.
  // Kept until block processing's report of the member is applied.
  private final AtomicReferenceArray<ReadWriteSet> taken;
  // guarded by lock
  // the read/write set whose reads are indexed, until block processing takes or executes the
  // transaction
  private final ReadWriteSet[] indexedReads;
  // the writes indexed: the latest read/write set's, or the ones block processing took or executed
  private final Write[][] indexedWrites;
  // taken or executed by block processing
  private final boolean[] executed;
  private final Map<Cell, SlotHistory> slots = new HashMap<>();
  private final Set<Address> untrackedAccounts = new HashSet<>();
  private final BitSet invalidated;
  private int refreshesStarted;

  private final ConcurrentLinkedQueue<Report> reported = new ConcurrentLinkedQueue<>();
  private final Semaphore changed = new Semaphore(0);
  private volatile boolean finished;
  private volatile int blockProcessingAt = -1;

  BlockReadWriteSets(final int size) {
    this.size = size;
    this.latest = new AtomicReferenceArray<>(size);
    this.chainPredecessors = new AtomicIntegerArray(size);
    this.chainSuccessors = new AtomicIntegerArray(size);
    for (int position = 0; position < size; position++) {
      chainPredecessors.set(position, -1);
      chainSuccessors.set(position, -1);
    }
    this.taken = new AtomicReferenceArray<>(size);
    this.indexedReads = new ReadWriteSet[size];
    this.indexedWrites = new Write[size][];
    this.executed = new boolean[size];
    this.invalidated = new BitSet(size);
  }

  int size() {
    return size;
  }

  /**
   * The read/write set stored last for the position, refreshed or not, until block processing's
   * report of the transaction is applied.
   */
  @Nullable ReadWriteSet latest(final int position) {
    return latest.get(position);
  }

  /**
   * The read/write set stored last for the position or, once block processing's report of taking it
   * is applied, the one block processing took if a chain member follows the position, until block
   * processing's report of that member is applied.
   */
  @Nullable ReadWriteSet latestOrTaken(final int position) {
    final ReadWriteSet stored = latest.get(position);
    return stored != null ? stored : taken.get(position);
  }

  /** Records that the member's runs follow the predecessor's in a chain. */
  void chained(final int predecessor, final int member) {
    // set first, as applying the member's report reads it to release the predecessor's taken set
    chainPredecessors.set(member, predecessor);
    chainSuccessors.set(predecessor, member);
  }

  /** The chain member before the position, or -1 if it has none. */
  int chainPredecessor(final int position) {
    return chainPredecessors.get(position);
  }

  /** The position block processing has reached, or -1 before it reached the first. */
  int blockProcessingAt() {
    return blockProcessingAt;
  }

  /** Records that block processing reached the position. */
  void blockProcessingReached(final int position) {
    blockProcessingAt = position;
  }

  boolean isFinished() {
    return finished;
  }

  /** Ends the block: the refresh worker stops at its next check. */
  void finish() {
    finished = true;
    changed.release();
  }

  /**
   * Stores the read/write set of a run, unless block processing already took or executed the
   * transaction, or with {@code onlyIfEmpty} another read/write set is stored for it.
   *
   * @return whether it was stored
   */
  boolean store(final int position, final ReadWriteSet readWriteSet, final boolean onlyIfEmpty) {
    synchronized (lock) {
      if (executed[position] || (onlyIfEmpty && latest.get(position) != null)) {
        return false;
      }

      latest.set(position, readWriteSet);
      index(position, readWriteSet);
      return true;
    }
  }

  /** Queues that block processing took the result of the read/write set's run. */
  void reportTaken(final int position, final ReadWriteSet readWriteSet) {
    reported.add(new Taken(position, readWriteSet));
  }

  /** Queues the writes of a transaction block processing executed itself. */
  void reportExecuted(
      final int position, final List<RawWrite> writes, final Set<Address> clearedAccounts) {
    reported.add(new Executed(position, writes, clearedAccounts));
    changed.release();
  }

  /**
   * Waits for an invalidation, a report of an executed transaction or the end of the block, or for
   * 2 ms. Block processing does not wake the worker when it takes a result, so the timeout bounds
   * how long such a report waits.
   */
  void waitForWork() throws InterruptedException {
    if (changed.tryAcquire(2, TimeUnit.MILLISECONDS)) {
      changed.drainPermits();
    }
  }

  /** Indexes what block processing reported, in the order it processed the transactions. */
  void applyReported() {
    Report report;
    while ((report = reported.poll()) != null) {
      switch (report) {
        case Taken taken -> applyTaken(taken);
        case Executed executedReport -> applyExecuted(executedReport);
      }

      // block processing passed the member, the only one whose refresh runs on the taken set
      final int predecessor = chainPredecessors.get(report.position());
      if (predecessor >= 0) {
        taken.set(predecessor, null);
      }
    }
  }

  private void applyTaken(final Taken taken) {
    final ReadWriteSet readWriteSet = taken.readWriteSet();
    // Kept only for the chain member after it, and set before settling clears the latest, so that
    // the member's refresh always finds one of them.
    if (chainSuccessors.get(taken.position()) >= 0) {
      this.taken.set(taken.position(), readWriteSet);
    }

    synchronized (lock) {
      settle(taken.position(), readWriteSet.writes, readWriteSet.cleared);
    }
  }

  private void applyExecuted(final Executed report) {
    // the slot keys are hashed outside the lock, which the workers storing read/write sets wait for
    final Write[] writes = new Write[report.writes().size()];
    for (int i = 0; i < writes.length; i++) {
      final RawWrite raw = report.writes().get(i);
      writes[i] = new Write(new Cell(raw.address(), new StorageSlotKey(raw.key())), raw.value());
    }

    synchronized (lock) {
      settle(report.position(), writes, report.cleared());
    }
  }

  /**
   * Takes the first invalidated position after {@code after}, dropping the ones up to it, while the
   * block has refreshes left.
   *
   * @return the position, or -1 if none
   */
  int takeInvalidated(final int after) {
    synchronized (lock) {
      if (refreshesStarted >= MAX_REFRESHES_PER_BLOCK) {
        return -1;
      }

      if (after >= 0) {
        invalidated.clear(0, Math.min(size, after + 1));
      }

      final int position = invalidated.nextSetBit(after + 1);
      if (position < 0) {
        return -1;
      }

      invalidated.clear(position);
      return position;
    }
  }

  /** Counts a refresh against the block's refreshes, once it starts running. */
  void refreshStarts() {
    synchronized (lock) {
      refreshesStarted++;
    }
  }

  /**
   * The seeds of a refresh of the read/write set stored for the position: for each slot it read,
   * the value the read/write sets and writes before it now leave there.
   *
   * @return the seeds by account, or null if no slot it read moved or one of them is not tracked
   */
  @Nullable Map<Address, Map<StorageSlotKey, UInt256>> seedsFor(
      final int position, final ReadWriteSet readWriteSet) {
    synchronized (lock) {
      final Map<Address, Map<StorageSlotKey, UInt256>> seeds = new HashMap<>();
      boolean moved = false;

      for (final Read read : readWriteSet.reads) {
        final SlotHistory slot = trackedSlot(read.cell());
        if (slot == null) {
          return null;
        }

        final UInt256 before = valueBefore(slot, position);
        if (before != null) {
          seeds
              .computeIfAbsent(read.cell().address(), a -> new HashMap<>())
              .put(read.cell().slot(), before);
          moved |= !before.equals(read.value());
        } else {
          moved |= !read.parent().equals(read.value());
        }
      }

      return moved ? seeds : null;
    }
  }

  // Called under the lock. Indexes the read/write set in place of the one indexed for the
  // position, and marks it invalidated if one of its reads no longer holds.
  private void index(final int position, final ReadWriteSet readWriteSet) {
    for (final Address address : readWriteSet.cleared) {
      untrackedAccounts.add(address);
    }

    unindexReads(position);
    indexedReads[position] = readWriteSet;
    replaceWrites(position, readWriteSet.writes);
    boolean outdated = false;

    for (final Read read : readWriteSet.reads) {
      final SlotHistory slot = trackedSlot(read.cell());
      if (slot == null) {
        continue;
      }

      outdated |= !expected(slot, position, read).equals(read.value());
      if (slot.readers.size() < MAX_INDEXED_PER_SLOT) {
        slot.readers.put(position, read);
      }
    }

    if (outdated) {
      invalidate(position);
    }
  }

  // Called under the lock. Block processing took or executed the transaction: its reads no longer
  // matter, and the writes it made take the place of the ones indexed for it. Those differ when a
  // refresh was stored after block processing took the run.
  private void settle(final int position, final Write[] writes, final Set<Address> cleared) {
    executed[position] = true;
    invalidated.clear(position);
    latest.set(position, null);
    unindexReads(position);
    indexedReads[position] = null;

    for (final Address address : cleared) {
      untrackedAccounts.add(address);
    }

    if (indexedWrites[position] != writes) {
      replaceWrites(position, writes);
    }
  }

  // Called under the lock. Indexes the writes in place of the ones indexed for the position, and
  // marks the later readers of the slots either of them write.
  private void replaceWrites(final int position, final Write[] writes) {
    final Write[] previous = indexedWrites[position];
    if (previous != null) {
      for (final Write write : previous) {
        final SlotHistory slot = slots.get(write.cell());
        if (slot != null) {
          slot.writers.remove(position);
        }
      }
    }

    indexedWrites[position] = writes;

    for (final Write write : writes) {
      final SlotHistory slot = trackedSlot(write.cell());
      if (slot == null) {
        continue;
      }

      slot.writers.put(position, write.value());
      if (slot.writers.size() > MAX_INDEXED_PER_SLOT) {
        slot.untracked = true;
        slot.writers.clear();
        slot.readers.clear();
      }
    }

    final Set<Cell> visited = new HashSet<>();
    for (final Write write : writes) {
      if (visited.add(write.cell())) {
        invalidateReaders(write.cell(), position);
      }
    }

    if (previous != null) {
      for (final Write write : previous) {
        if (visited.add(write.cell())) {
          invalidateReaders(write.cell(), position);
        }
      }
    }
  }

  private void unindexReads(final int position) {
    final ReadWriteSet readWriteSet = indexedReads[position];
    if (readWriteSet == null) {
      return;
    }

    for (final Read read : readWriteSet.reads) {
      final SlotHistory slot = slots.get(read.cell());
      if (slot != null) {
        slot.readers.remove(position);
      }
    }
  }

  // The slot's history, created for a slot seen first, or null if the slot or its account is no
  // longer tracked.
  private @Nullable SlotHistory trackedSlot(final Cell cell) {
    if (untrackedAccounts.contains(cell.address())) {
      return null;
    }

    final SlotHistory slot = slots.computeIfAbsent(cell, c -> new SlotHistory());
    return slot.untracked ? null : slot;
  }

  // Marks the later read/write sets whose runs read the slot at a value other than the one the
  // block now leaves before them.
  private void invalidateReaders(final Cell cell, final int position) {
    final SlotHistory slot = trackedSlot(cell);
    if (slot == null) {
      return;
    }

    for (final var reader : slot.readers.tailMap(position, false).entrySet()) {
      final Read read = reader.getValue();
      if (!expected(slot, reader.getKey(), read).equals(read.value())) {
        invalidate(reader.getKey());
      }
    }
  }

  private void invalidate(final int position) {
    if (executed[position] || invalidated.get(position)) {
      return;
    }

    invalidated.set(position);
    changed.release();
  }

  // the value the writes before the position leave, or the parent's if none writes the slot
  private static UInt256 expected(final SlotHistory slot, final int position, final Read read) {
    final UInt256 before = valueBefore(slot, position);
    return before != null ? before : read.parent();
  }

  private static @Nullable UInt256 valueBefore(final SlotHistory slot, final int position) {
    final Map.Entry<Integer, UInt256> writer = slot.writers.lowerEntry(position);
    return writer == null ? null : writer.getValue();
  }

  private static UInt256 zeroIfNull(final @Nullable UInt256 value) {
    return value == null ? UInt256.ZERO : value;
  }
}
