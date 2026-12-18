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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.history;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogHistoryListener;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the archive's value history once per executed block, when its trie log is first saved, so
 * rolling the head state never writes any. A row holds the value a key had before the block, keyed
 * {@code key ‖ block ‖ blockHash[0..4)}. A read skips rows whose block is not canonical, so forks
 * and reorgs leave only garbage.
 *
 * <p>Writes run on a small pool and the importer writes itself when the queue is full, so history
 * keeps up with the import. Coverage is kept beside the history: from the lowest readable block up,
 * every executed block's history is written.
 */
public class ArchiveHistoryWriter implements TrieLogHistoryListener, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveHistoryWriter.class);

  public static final int TAG_BYTES = 4;
  public static final int SUFFIX_BYTES = 8 + TAG_BYTES;
  public static final int WRITER_THREADS = 4;
  // 0x10 is never a nibble, so one node's versions sort together, apart from its children's
  public static final Bytes NODE_SEPARATOR = Bytes.of(0x10);
  public static final byte NODE_FULL = 0x00;
  public static final byte NODE_DIFF = 0x01;
  public static final byte NODE_ABSENT = 0x02;
  private static final int FULL_INTERVAL = 16;
  private static final int QUEUE_CAPACITY = 64;
  private static final long LOG_INTERVAL_BLOCKS = 1000;

  // Short keys never match a history row, whose keys are a 32 byte hash and a 12 byte suffix.
  private static final byte[] COVERAGE_LOW = "archive-coverage-low".getBytes(UTF_8);
  private static final byte[] COVERAGE_HIGH = "archive-coverage-high".getBytes(UTF_8);

  private final SegmentedKeyValueStorage db;
  private final boolean nodeHistory;
  private final ExecutorService writers;
  // blocks whose history is queued or being written, with a count for forks at the same height
  private final TreeMap<Long, Integer> queued = new TreeMap<>();
  private final LongAdder blocksWritten = new LongAdder();
  private final LongAdder rowsWritten = new LongAdder();
  private final LongAdder fullNodes = new LongAdder();
  private final LongAdder diffNodes = new LongAdder();
  private final LongAdder absentNodes = new LongAdder();
  private final LongAdder droppedNodes = new LongAdder();
  private final LongAdder staleNodes = new LongAdder();

  // guarded by queued
  private boolean coverageChecked;
  private long highestWritten = -1;
  private long persistedHigh = -1;

  public ArchiveHistoryWriter(final SegmentedKeyValueStorage db) {
    this(db, false);
  }

  /**
   * Creates a writer.
   *
   * @param db the storage the history is written to
   * @param nodeHistory whether trie node history is kept as well as value history
   */
  public ArchiveHistoryWriter(final SegmentedKeyValueStorage db, final boolean nodeHistory) {
    this(db, WRITER_THREADS, nodeHistory);
  }

  ArchiveHistoryWriter(
      final SegmentedKeyValueStorage db, final int threads, final boolean nodeHistory) {
    this.db = db;
    this.nodeHistory = nodeHistory;
    final AtomicInteger threadNumber = new AtomicInteger();
    this.writers =
        new ThreadPoolExecutor(
            threads,
            threads,
            0L,
            TimeUnit.MILLISECONDS,
            // bounded, and the importer writes itself when it is full, so history keeps up
            new ArrayBlockingQueue<>(QUEUE_CAPACITY),
            r -> {
              final Thread t = new Thread(r, "archive-history-" + threadNumber.incrementAndGet());
              t.setDaemon(true);
              return t;
            },
            new ThreadPoolExecutor.CallerRunsPolicy());
  }

  public static Bytes suffix(final BlockHeader header) {
    return Bytes.concatenate(
        Bytes.ofUnsignedLong(header.getNumber()),
        header.getBlockHash().getBytes().slice(0, TAG_BYTES));
  }

  @Override
  public boolean wantsNodeHistory() {
    return nodeHistory;
  }

  @Override
  public void onTrieLogSaved(
      final BlockHeader header, final TrieLog trieLog, final TrieNodeCapture capture) {
    final long number = header.getNumber();
    synchronized (queued) {
      checkCoverage(number);
      queued.merge(number, 1, Integer::sum);
    }
    writers.execute(
        () -> {
          boolean failed = false;
          try {
            write(header, trieLog, capture);
          } catch (final RuntimeException e) {
            failed = true;
            LOG.error("Archive history write failed for block {}", number, e);
          } finally {
            synchronized (queued) {
              queued.computeIfPresent(number, (k, c) -> c == 1 ? null : c - 1);
              coverageAfter(number, failed);
              queued.notifyAll();
            }
          }
        });
  }

  /**
   * The lowest block a past read may ask for: reads below it error. A read at a block needs the
   * history of every block after it.
   *
   * @return the lowest readable block
   */
  public long lowestReadable() {
    return lowestReadable(db);
  }

  /**
   * As {@link #lowestReadable()}, read from a snapshot so it agrees with the history in it.
   *
   * @param storage the storage to read the coverage from
   * @return the lowest readable block
   */
  public long lowestReadable(final SegmentedKeyValueStorage storage) {
    return storage
        .get(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_LOW)
        .map(v -> Bytes.wrap(v).toLong() - 1)
        .orElse(0L);
  }

  /**
   * A snapshot that holds the history of every block after {@code block} up to {@code head}, or
   * empty if history for some of those blocks is still being written. Taken while no write of a
   * block above {@code block} is in flight, so none can land half in the snapshot.
   *
   * @param snappable the storage to snapshot, which this writer writes to
   * @param block the block to read at
   * @param head the head block
   * @return the snapshot, if consistent
   */
  public Optional<SnappedKeyValueStorage> snapshotFor(
      final SnappableKeyValueStorage snappable, final long block, final long head) {
    synchronized (queued) {
      if (block < head && !queued.subMap(block, false, head, true).isEmpty()) {
        return Optional.empty();
      }
      return Optional.of(snappable.takeSnapshot());
    }
  }

  /**
   * Waits until the history of every block above {@code block} queued so far is written, so a read
   * at {@code block} doesn't miss a row and answer with a newer value.
   *
   * @param block the block to read at
   */
  public void awaitWrittenAbove(final long block) {
    synchronized (queued) {
      // only what is queued now: later blocks keep arriving during an import
      final Set<Long> waitFor = new HashSet<>(queued.tailMap(block, false).keySet());
      try {
        while (waitFor.stream().anyMatch(queued::containsKey)) {
          queued.wait();
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Waits for queued writes, before the storage they write to closes. */
  public void drain() {
    synchronized (queued) {
      try {
        while (!queued.isEmpty()) {
          queued.wait();
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public void close() {
    drain();
    writers.shutdown();
  }

  // Before the first block after startup: a gap since the last covered block, from a crash or a
  // sync that wrote no history, moves the low end up to this block. Guarded by queued.
  private void checkCoverage(final long number) {
    if (coverageChecked) {
      return;
    }
    coverageChecked = true;
    final Optional<Long> low =
        db.get(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_LOW).map(v -> Bytes.wrap(v).toLong());
    final Optional<Long> high =
        db.get(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_HIGH).map(v -> Bytes.wrap(v).toLong());
    persistedHigh = high.orElse(-1L);
    highestWritten = persistedHigh;
    if (low.isEmpty()) {
      putLong(COVERAGE_LOW, number);
      LOG.info("Archive history coverage starts at block {}", number);
    } else if (high.isPresent() && number > high.get() + 1) {
      putLong(COVERAGE_LOW, number);
      LOG.warn(
          "Archive history has no blocks {} to {}, past reads below block {} now fail",
          high.get() + 1,
          number - 1,
          number - 1);
    }
  }

  // After a block's history is written or has failed. Guarded by queued.
  private void coverageAfter(final long number, final boolean failed) {
    if (failed) {
      // reads at the failed block or above don't need its history
      putLong(COVERAGE_LOW, number + 1);
      LOG.error("Archive history for block {} is missing, past reads below it now fail", number);
    }
    highestWritten = Math.max(highestWritten, number);
    final long high =
        queued.isEmpty() ? highestWritten : Math.min(highestWritten, queued.firstKey() - 1);
    if (high > persistedHigh) {
      putLong(COVERAGE_HIGH, high);
      persistedHigh = high;
    }
  }

  private void putLong(final byte[] key, final long value) {
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key, Bytes.ofUnsignedLong(value).toArrayUnsafe());
    tx.commit();
  }

  private void write(
      final BlockHeader header, final TrieLog trieLog, final TrieNodeCapture capture) {
    // each history key is written once, by one writer, so conflict checks would be wasted work
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    final Bytes suffix = suffix(header);
    long rows = writeValues(tx, trieLog, suffix);
    if (nodeHistory && capture != null) {
      rows += writeNodes(tx, capture, header.getNumber(), suffix);
    }
    tx.commit();
    rowsWritten.add(rows);
    blocksWritten.increment();
    if (header.getNumber() % LOG_INTERVAL_BLOCKS == 0) {
      LOG.info(
          "Archive history block={} blocksWritten={} rowsWritten={} nodes full={} diff={} absent={}"
              + " dropped={} stale={}",
          header.getNumber(),
          blocksWritten.sum(),
          rowsWritten.sum(),
          fullNodes.sum(),
          diffNodes.sum(),
          absentNodes.sum(),
          droppedNodes.sum(),
          staleNodes.sum());
    }
  }

  private long writeValues(
      final SegmentedKeyValueStorageTransaction tx, final TrieLog trieLog, final Bytes suffix) {
    long rows = 0;
    for (final Map.Entry<Address, ? extends TrieLog.LogTuple<AccountValue>> change :
        trieLog.<TrieLog.LogTuple<AccountValue>>getAccountChanges().entrySet()) {
      final Bytes prior = encode(change.getValue().getPrior());
      if (prior.equals(encode(change.getValue().getUpdated()))) {
        continue;
      }
      tx.put(
          ACCOUNT_INFO_STATE_ARCHIVE,
          Bytes.concatenate(change.getKey().addressHash().getBytes(), suffix).toArrayUnsafe(),
          prior.toArrayUnsafe());
      rows++;
    }
    for (final Map.Entry<
            Address, ? extends Map<StorageSlotKey, ? extends TrieLog.LogTuple<UInt256>>>
        account : trieLog.<TrieLog.LogTuple<UInt256>>getStorageChanges().entrySet()) {
      final Bytes accountHash = account.getKey().addressHash().getBytes();
      for (final var slot : account.getValue().entrySet()) {
        final TrieLog.LogTuple<UInt256> value = slot.getValue();
        if (value.isUnchanged()) {
          continue;
        }
        final UInt256 prior = value.getPrior();
        tx.put(
            ACCOUNT_STORAGE_ARCHIVE,
            Bytes.concatenate(accountHash, slot.getKey().getSlotHash().getBytes(), suffix)
                .toArrayUnsafe(),
            prior == null || prior.isZero() ? new byte[0] : prior.toMinimalBytes().toArrayUnsafe());
        rows++;
      }
    }
    return rows;
  }

  /**
   * Writes the nodes the block changed: each holds the node as it was before the block, whole, as a
   * diff against the node's next version, or as an absent marker.
   */
  private long writeNodes(
      final SegmentedKeyValueStorageTransaction tx,
      final TrieNodeCapture capture,
      final long block,
      final Bytes suffix) {
    final Set<Bytes> keys = new HashSet<>(capture.written().keySet());
    keys.addAll(capture.loaded().keySet());
    // a stale write isn't the node's next version: the node was dropped, so keep its prior whole
    final Set<Bytes> stale = capture.stale();
    staleNodes.add(stale.size());
    long rows = 0;
    for (final Bytes key : keys) {
      final Bytes prior = capture.loaded().get(key);
      final Bytes node = stale.contains(key) ? null : capture.written().get(key);
      if ((prior == null && node == null) || (prior != null && prior.equals(node))) {
        continue;
      }
      final Bytes value;
      if (prior == null) {
        value = Bytes.of(NODE_ABSENT);
        absentNodes.increment();
      } else {
        if (node == null) {
          droppedNodes.increment();
        }
        final Bytes patch =
            node != null && !isFullAnchor(key, block) ? BinaryDiffCodec.encode(node, prior) : null;
        if (patch != null && patch.size() < prior.size()) {
          value = Bytes.concatenate(Bytes.of(NODE_DIFF), patch);
          diffNodes.increment();
        } else {
          value = Bytes.concatenate(Bytes.of(NODE_FULL), prior);
          fullNodes.increment();
        }
      }
      tx.put(
          TRIE_BRANCH_STORAGE_ARCHIVE,
          Bytes.concatenate(key, NODE_SEPARATOR, suffix).toArrayUnsafe(),
          value.toArrayUnsafe());
      rows++;
    }
    return rows;
  }

  // about one version in sixteen is stored whole, so a read never applies a long chain of diffs
  private boolean isFullAnchor(final Bytes key, final long block) {
    return Math.floorMod(key.hashCode() * 31 + (int) block * 0x9E3779B1, FULL_INTERVAL) == 0;
  }

  // the flat DB's account encoding; empty for an account that does not exist
  private Bytes encode(final AccountValue account) {
    if (account == null) {
      return Bytes.EMPTY;
    }
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeLongScalar(account.getNonce());
    out.writeUInt256Scalar(account.getBalance().toUInt256());
    out.writeBytes(account.getStorageRoot().getBytes());
    out.writeBytes(account.getCodeHash().getBytes());
    out.endList();
    return out.encoded();
  }
}
