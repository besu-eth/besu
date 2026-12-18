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

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent;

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
public class ArchiveHistoryWriter implements TrieLogEvent.TrieLogObserver, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveHistoryWriter.class);

  public static final int TAG_BYTES = 4;
  public static final int SUFFIX_BYTES = 8 + TAG_BYTES;
  public static final int WRITER_THREADS = 4;
  private static final int QUEUE_CAPACITY = 64;
  private static final long LOG_INTERVAL_BLOCKS = 1000;

  // Short keys never match a history row, whose keys are a 32 byte hash and a 12 byte suffix.
  private static final byte[] COVERAGE_LOW = "archive-coverage-low".getBytes(UTF_8);
  private static final byte[] COVERAGE_HIGH = "archive-coverage-high".getBytes(UTF_8);

  private final SegmentedKeyValueStorage db;
  private final ExecutorService writers;
  // blocks whose history is queued or being written, with a count for forks at the same height
  private final TreeMap<Long, Integer> queued = new TreeMap<>();
  private final LongAdder blocksWritten = new LongAdder();
  private final LongAdder rowsWritten = new LongAdder();

  // Guarded by queued. Reads are allowed from low - 1 up. Every block from low to high executed on
  // the chain as it is now has its history written.
  private long low;
  private long high;
  private long highestWritten;
  private boolean closed;

  /**
   * Creates the writer and checks its coverage against the chain, so a gap left by a crash or by
   * running without history is found before any read.
   *
   * @param db the storage to write to
   * @param chainHead the number of the chain head the world state is at
   */
  public ArchiveHistoryWriter(final SegmentedKeyValueStorage db, final long chainHead) {
    this(db, chainHead, WRITER_THREADS);
  }

  ArchiveHistoryWriter(final SegmentedKeyValueStorage db, final long chainHead, final int threads) {
    this.db = db;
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
    loadCoverage(chainHead);
  }

  public static Bytes suffix(final BlockHeader header) {
    return suffix(header.getNumber(), header.getBlockHash());
  }

  private static Bytes suffix(final long number, final Hash blockHash) {
    return Bytes.concatenate(
        Bytes.ofUnsignedLong(number), blockHash.getBytes().slice(0, TAG_BYTES));
  }

  @Override
  public void onTrieLogAdded(final TrieLogEvent event) {
    final TrieLog trieLog = event.layer();
    final Optional<Long> maybeNumber = trieLog.getBlockNumber();
    if (maybeNumber.isEmpty()) {
      LOG.error(
          "Archive history skipped the trie log of block {}, which has no block number",
          trieLog.getBlockHash());
      return;
    }
    final long number = maybeNumber.get();
    synchronized (queued) {
      if (closed) {
        // the next start finds this block missing from the coverage
        LOG.debug("Archive history is closed, block {} is not written", number);
        return;
      }
      beforeBlock(number);
      // a raw trie log save reports an empty, unfrozen layer, so the block's history is missing
      if (trieLog instanceof TrieLogLayer layer && !layer.isFrozen()) {
        afterBlock(number, true);
        return;
      }
      queued.merge(number, 1, Integer::sum);
    }
    writers.execute(
        () -> {
          boolean written = false;
          try {
            write(number, trieLog);
            written = true;
          } catch (final RuntimeException e) {
            LOG.error("Archive history write failed for block {}", number, e);
          } finally {
            // also on an Error, which then carries on up
            synchronized (queued) {
              queued.computeIfPresent(number, (k, c) -> c == 1 ? null : c - 1);
              afterBlock(number, !written);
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
    synchronized (queued) {
      return low - 1;
    }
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
    synchronized (queued) {
      closed = true;
    }
    drain();
    writers.shutdown();
  }

  // A gap since the last covered block means no read below the chain head can be answered.
  private void loadCoverage(final long chainHead) {
    final Optional<Long> storedLow = readLong(COVERAGE_LOW);
    final long storedHigh = readLong(COVERAGE_HIGH).orElse(-1L);
    low = storedLow.orElse(chainHead + 1);
    if (storedLow.isEmpty()) {
      LOG.info("Archive history coverage starts after block {}", chainHead);
    } else if (storedHigh < chainHead) {
      low = Math.max(low, chainHead + 1);
      LOG.warn(
          "Archive history has no blocks {} to {}, past reads below block {} now fail",
          storedHigh + 1,
          chainHead,
          chainHead);
    }
    high = Math.max(storedHigh, chainHead);
    highestWritten = high;
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_LOW, Bytes.ofUnsignedLong(low).toArrayUnsafe());
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, COVERAGE_HIGH, Bytes.ofUnsignedLong(high).toArrayUnsafe());
    tx.commit();
  }

  // A block at or below the covered high is executed again after a reorg. It must read as a gap
  // if the node stops before its history is written, so high drops first. Guarded by queued.
  private void beforeBlock(final long number) {
    if (number <= high) {
      high = number - 1;
      persist(COVERAGE_HIGH, high);
    }
  }

  // After a block's history is written or has failed. Guarded by queued.
  private void afterBlock(final long number, final boolean failed) {
    if (failed && number + 1 > low) {
      // reads at the failed block or above don't need its history
      low = number + 1;
      persist(COVERAGE_LOW, low);
      LOG.error("Archive history for block {} is missing, past reads below it now fail", number);
    }
    highestWritten = Math.max(highestWritten, number);
    final long covered =
        queued.isEmpty() ? highestWritten : Math.min(highestWritten, queued.firstKey() - 1);
    if (covered > high) {
      high = covered;
      persist(COVERAGE_HIGH, high);
    }
  }

  // Coverage is also kept in memory, so a failed write is logged and never reaches the importer.
  private void persist(final byte[] key, final long value) {
    try {
      final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
      tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key, Bytes.ofUnsignedLong(value).toArrayUnsafe());
      tx.commit();
    } catch (final RuntimeException e) {
      LOG.error("Archive history could not store its coverage", e);
    }
  }

  private Optional<Long> readLong(final byte[] key) {
    return db.get(ACCOUNT_INFO_STATE_ARCHIVE, key).map(v -> Bytes.wrap(v).toLong());
  }

  private void write(final long number, final TrieLog trieLog) {
    // each history key is written once, by one writer, so conflict checks would be wasted work
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    final long rows = writeValues(tx, trieLog, suffix(number, trieLog.getBlockHash()));
    tx.commit();
    rowsWritten.add(rows);
    blocksWritten.increment();
    if (number % LOG_INTERVAL_BLOCKS == 0) {
      LOG.info(
          "Archive history block={} blocksWritten={} rowsWritten={}",
          number,
          blocksWritten.sum(),
          rowsWritten.sum());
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

  // the flat DB's account encoding; empty for an account that does not exist
  private Bytes encode(final AccountValue account) {
    return account == null ? Bytes.EMPTY : RLP.encode(account::writeTo);
  }
}
