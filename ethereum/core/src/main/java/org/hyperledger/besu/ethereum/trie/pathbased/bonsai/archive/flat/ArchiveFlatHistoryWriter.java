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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent.TrieLogObserver;
import org.hyperledger.besu.util.log.LogUtil;

import java.time.Duration;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the archive's value history when a block's trie log is first saved, which is when the
 * block is executed. A roll of the head state saves a trie log only when it ends on a block that
 * has none, such as genesis or a snap pivot, and that block's rows then hold the rolled changes. A
 * row holds the value a key had before the block, under a key from {@link ArchiveFlatHistoryKeys}.
 * A read skips rows whose block is not canonical, so forks and reorgs leave only garbage.
 *
 * <p>Writes run on a pool the caller provides, and the importer writes itself when the pool rejects
 * one, so history keeps up with the import. Coverage is kept beside the history, and {@link
 * #hasStateAt} reports whether it covers every block after a given one on the chain as it is now.
 */
public class ArchiveFlatHistoryWriter implements TrieLogObserver, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveFlatHistoryWriter.class);

  private static final int LOG_INTERVAL_SECONDS = 60;

  // Short keys never match a history row, whose keys are a 32 byte hash and a 12 byte suffix.
  private static final byte[] COVERAGE_LOW = "archive-coverage-low".getBytes(UTF_8);
  private static final byte[] COVERAGE_HIGH = "archive-coverage-high".getBytes(UTF_8);

  private final SegmentedKeyValueStorage db;
  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();
  private final ExecutorService writers;
  // blocks whose history is queued or being written, with a count for forks at the same height
  private final TreeMap<Long, Integer> inFlight = new TreeMap<>();
  private final LongAdder blocksWritten = new LongAdder();
  private final AtomicBoolean shouldLogProgress = new AtomicBoolean(true);

  // Guarded by inFlight. The state can be rebuilt from floor - 1 up. Every block from floor to high
  // executed on the chain as it is now has its history written.
  private long floor;
  private long high;
  private long highestFinished;
  private boolean closed;
  // a trie log came without a block number, so the next block's number is the first one known
  private boolean unnumbered;

  /**
   * Creates the writer and checks its coverage against the chain, so a gap left by a crash or by
   * running without history is found before any read.
   *
   * <p>Subscribe it before any block after {@code chainHead} is imported: a block saved in between
   * is missed without the coverage knowing.
   *
   * @param db the storage to write to
   * @param chainHead the number of the chain head the world state is at
   * @param writers the pool that writes history, which this writer shuts down on close
   */
  public ArchiveFlatHistoryWriter(
      final SegmentedKeyValueStorage db, final long chainHead, final ExecutorService writers) {
    this.db = db;
    this.writers = writers;
    loadCoverage(chainHead);
  }

  @Override
  public void onTrieLogAdded(final TrieLogEvent event) {
    final TrieLog trieLog = event.layer();
    final Optional<Long> number = trieLog.getBlockNumber();
    if (number.isEmpty()) {
      markUnnumbered(trieLog);
    } else if (queueHistoryWrite(number.get(), isRawSave(trieLog))) {
      startHistoryWrite(number.get(), trieLog);
    }
  }

  /**
   * Whether the world state at {@code block} can be rebuilt from history, which needs the history
   * of every block after it.
   *
   * @param block the block number
   * @return true if history covers every block after {@code block}
   */
  public boolean hasStateAt(final long block) {
    synchronized (inFlight) {
      // until a numbered block shows where the skipped one was, no past state can be rebuilt
      return !unnumbered && block >= floor - 1;
    }
  }

  /**
   * A snapshot that holds the history of every block after {@code block} up to {@code head}. Waits
   * for those blocks' history to be written, so a read at {@code block} doesn't miss a row and
   * answer with a newer value. A block is queued before the head moves to it, so later blocks never
   * hold this up; only a block at or below {@code head} saved later does, such as a fork block
   * being validated or a block run again after a reorg.
   *
   * @param snappable the storage to snapshot, which this writer writes to
   * @param block the block to read at
   * @param head the head block
   * @param timeout how long to wait for history still being written
   * @return the snapshot, or empty if the wait timed out or was interrupted
   */
  public Optional<SnappedKeyValueStorage> awaitSnapshot(
      final SnappableKeyValueStorage snappable,
      final long block,
      final long head,
      final Duration timeout) {
    synchronized (inFlight) {
      final long deadline = System.nanoTime() + timeout.toNanos();
      try {
        while (block < head && !inFlight.subMap(block, false, head, true).isEmpty()) {
          final long remaining = deadline - System.nanoTime();
          if (remaining <= 0) {
            return Optional.empty();
          }
          TimeUnit.NANOSECONDS.timedWait(inFlight, remaining);
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return Optional.empty();
      }
      // no block in (block, head] is being written, so none can land in the snapshot halfway
      return Optional.of(snappable.takeSnapshot());
    }
  }

  @Override
  public void close() {
    synchronized (inFlight) {
      closed = true;
    }
    drain();
    writers.shutdown();
  }

  /** Waits for queued writes, before the storage they write to closes. */
  void drain() {
    synchronized (inFlight) {
      try {
        while (!inFlight.isEmpty()) {
          inFlight.wait();
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void markUnnumbered(final TrieLog trieLog) {
    LOG.error(
        "Archive flat history skipped the trie log of block {}, which has no block number",
        trieLog.getBlockHash());
    synchronized (inFlight) {
      unnumbered = true;
    }
  }

  // a raw trie log save reports an empty, unfrozen layer, so the block's history is missing
  private boolean isRawSave(final TrieLog trieLog) {
    return trieLog instanceof TrieLogLayer layer && !layer.isFrozen();
  }

  // Records the block in the coverage, and true if its history is to be written.
  private boolean queueHistoryWrite(final long number, final boolean raw) {
    synchronized (inFlight) {
      if (unnumbered) {
        // the skipped block is at or below this one, so reads below this one can't be answered
        unnumbered = false;
        raiseFloor(number + 1);
      }
      // also once closed, so the next start finds a block run again below high missing
      lowerHighBelow(number);
      if (closed) {
        LOG.debug("Archive flat history is closed, block {} is not written", number);
        return false;
      }
      if (raw) {
        updateCoverageAfterWrite(number, true);
        return false;
      }
      inFlight.merge(number, 1, Integer::sum);
      return true;
    }
  }

  // on the pool, or on the importer when the pool is full, so history keeps up
  private void startHistoryWrite(final long number, final TrieLog trieLog) {
    final Runnable write = () -> writeBlock(number, trieLog);
    try {
      writers.execute(write);
    } catch (final RejectedExecutionException e) {
      write.run();
    }
  }

  private void writeBlock(final long number, final TrieLog trieLog) {
    boolean written = false;
    try {
      writeHistory(number, trieLog);
      written = true;
    } catch (final RuntimeException e) {
      LOG.error("Archive flat history write failed for block {}", number, e);
    } finally {
      // also on an Error, which then carries on up
      synchronized (inFlight) {
        inFlight.computeIfPresent(number, (k, c) -> c == 1 ? null : c - 1);
        updateCoverageAfterWrite(number, !written);
        inFlight.notifyAll();
      }
    }
  }

  // A gap since the last covered block means no read below the chain head can be answered.
  private void loadCoverage(final long chainHead) {
    final Optional<Long> storedFloor = readCoverage(COVERAGE_LOW);
    final long storedHigh = readCoverage(COVERAGE_HIGH).orElse(-1L);
    floor = storedFloor.orElse(chainHead + 1);
    if (storedFloor.isEmpty()) {
      LOG.info("Archive flat history coverage starts after block {}", chainHead);
    } else if (storedHigh < chainHead) {
      floor = Math.max(floor, chainHead + 1);
      LOG.warn(
          "Archive flat history has no blocks {} to {}, past reads below block {} now fail",
          storedHigh + 1,
          chainHead,
          chainHead);
    }
    high = Math.max(storedHigh, chainHead);
    highestFinished = high;
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_LOW, Bytes.ofUnsignedLong(floor).toArrayUnsafe());
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_HIGH, Bytes.ofUnsignedLong(high).toArrayUnsafe());
    tx.commit();
  }

  // A block at or below the covered high is executed again after a reorg. It must read as a gap
  // if the node stops before its history is written, so high drops first. Guarded by inFlight.
  private void lowerHighBelow(final long number) {
    if (number <= high) {
      high = number - 1;
      storeCoverage(COVERAGE_HIGH, high);
    }
  }

  // After a block's history is written or has failed. Guarded by inFlight.
  private void updateCoverageAfterWrite(final long number, final boolean failed) {
    if (failed) {
      // reads at the failed block or above don't need its history
      raiseFloor(number + 1);
      LOG.error(
          "Archive flat history for block {} is missing, past reads below it now fail", number);
    }
    highestFinished = Math.max(highestFinished, number);
    final long covered =
        inFlight.isEmpty() ? highestFinished : Math.min(highestFinished, inFlight.firstKey() - 1);
    if (covered > high) {
      high = covered;
      storeCoverage(COVERAGE_HIGH, high);
    }
  }

  // The floor only rises. Guarded by inFlight.
  private void raiseFloor(final long value) {
    if (value > floor) {
      floor = value;
      storeCoverage(COVERAGE_LOW, floor);
    }
  }

  // Coverage is also kept in memory, so a failed write is logged and never reaches the importer.
  private void storeCoverage(final byte[] key, final long value) {
    try {
      final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
      tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key, Bytes.ofUnsignedLong(value).toArrayUnsafe());
      tx.commit();
    } catch (final RuntimeException e) {
      LOG.error("Archive flat history could not store its coverage", e);
    }
  }

  private Optional<Long> readCoverage(final byte[] key) {
    return db.get(ACCOUNT_INFO_STATE_ARCHIVE, key).map(v -> Bytes.wrap(v).toLong());
  }

  private void writeHistory(final long number, final TrieLog trieLog) {
    // each history key is written once, by one writer, so conflict checks would be wasted work
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    processAccountChanges(tx, trieLog, number);
    processStorageChanges(tx, trieLog, number);
    tx.commit();
    blocksWritten.increment();
    LogUtil.throttledLog(
        () ->
            LOG.info("Archive flat history block={} blocksWritten={}", number, blocksWritten.sum()),
        shouldLogProgress,
        LOG_INTERVAL_SECONDS);
  }

  private void processAccountChanges(
      final SegmentedKeyValueStorageTransaction tx, final TrieLog trieLog, final long number) {
    final Hash blockHash = trieLog.getBlockHash();
    trieLog
        .getAccountChanges()
        .forEach(
            (address, value) -> {
              if (!value.isUnchanged()) {
                tx.put(
                    ACCOUNT_INFO_STATE_ARCHIVE,
                    keys.accountKey(address.addressHash(), number, blockHash).toArrayUnsafe(),
                    encodeAccount(value.getPrior()).toArrayUnsafe());
              }
            });
  }

  private void processStorageChanges(
      final SegmentedKeyValueStorageTransaction tx, final TrieLog trieLog, final long number) {
    final Hash blockHash = trieLog.getBlockHash();
    trieLog
        .getStorageChanges()
        .forEach(
            (address, slots) -> {
              final Hash accountHash = address.addressHash();
              slots.forEach(
                  (slot, value) -> {
                    if (!value.isUnchanged()) {
                      tx.put(
                          ACCOUNT_STORAGE_ARCHIVE,
                          keys.storageKey(accountHash, slot.getSlotHash(), number, blockHash)
                              .toArrayUnsafe(),
                          encodeSlot(value.getPrior()).toArrayUnsafe());
                    }
                  });
            });
  }

  // empty for a zero or unset slot, as the flat DB stores none
  private Bytes encodeSlot(final UInt256 value) {
    return value == null || value.isZero() ? Bytes.EMPTY : value.toMinimalBytes();
  }

  // the flat DB's account encoding; empty for an account that does not exist
  private Bytes encodeAccount(final AccountValue account) {
    return account == null ? Bytes.EMPTY : RLP.encode(account::writeTo);
  }
}
