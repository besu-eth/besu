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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;

import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Which blocks each kind of archive history covers, and which blocks' history is being written.
 * Each kind has its own {@link Range}, since each can start at a different block, but they share
 * one lock so a read can wait until every kind's history up to the head is written.
 */
public class ArchiveHistoryCoverage {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveHistoryCoverage.class);

  private final SegmentedKeyValueStorage db;
  private final Object lock = new Object();
  // guarded by lock
  private final List<Range> ranges = new ArrayList<>();

  /**
   * Creates the coverage, kept beside the history.
   *
   * @param db the storage the history and its coverage are written to
   */
  public ArchiveHistoryCoverage(final SegmentedKeyValueStorage db) {
    this.db = db;
  }

  /**
   * Opens the range of one kind of history and checks it against the chain, so a gap left by a
   * crash or by running without history is found before any read.
   *
   * @param keyPrefix the prefix of the range's stored keys, which end in {@code -low} and {@code
   *     -high}
   * @param name how the history is named in logs
   * @param chainHead the number of the chain head the world state is at
   * @return the range
   */
  public Range openRange(final String keyPrefix, final String name, final long chainHead) {
    final Range range = new Range(keyPrefix, name, chainHead);
    synchronized (lock) {
      ranges.add(range);
    }
    return range;
  }

  /**
   * A snapshot that holds every kind of history for every block after {@code block} up to {@code
   * head}. Waits for those blocks' history to be written, so a read at {@code block} doesn't miss a
   * row and answer with a newer value. A block is queued before the head moves to it, so later
   * blocks never hold this up; only a block at or below {@code head} saved later does, such as a
   * fork block being validated or a block run again after a reorg.
   *
   * @param snappable the storage to snapshot, which the history is written to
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
    synchronized (lock) {
      final long deadline = System.nanoTime() + timeout.toNanos();
      try {
        while (block < head && isWriting(block, head)) {
          final long remaining = deadline - System.nanoTime();
          if (remaining <= 0) {
            return Optional.empty();
          }
          TimeUnit.NANOSECONDS.timedWait(lock, remaining);
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return Optional.empty();
      }
      // no block in (block, head] is being written, so none can land in the snapshot halfway
      return Optional.of(snappable.takeSnapshot());
    }
  }

  // Guarded by lock.
  private boolean isWriting(final long block, final long head) {
    for (final Range range : ranges) {
      if (!range.inFlight.subMap(block, false, head, true).isEmpty()) {
        return true;
      }
    }
    return false;
  }

  /**
   * The blocks one kind of history covers. The state can be rebuilt from {@code floor - 1} up:
   * every block from {@code floor} to {@code high} executed on the chain as it is now has its
   * history written. A gap raises the floor, which never moves down.
   */
  public final class Range {
    private final byte[] lowKey;
    private final byte[] highKey;
    private final String name;
    // blocks whose history is queued or being written, with a count for forks at the same height
    private final TreeMap<Long, Integer> inFlight = new TreeMap<>();

    // guarded by lock
    private long floor;
    private long high;
    private long highestFinished;
    private boolean closed;
    // a block came without a number, so the next block's number is the first one known
    private boolean unnumbered;

    private Range(final String keyPrefix, final String name, final long chainHead) {
      // Short keys never match a history row, whose keys are a hash and a 12 byte suffix.
      this.lowKey = (keyPrefix + "-low").getBytes(UTF_8);
      this.highKey = (keyPrefix + "-high").getBytes(UTF_8);
      this.name = name;
      synchronized (lock) {
        load(chainHead);
      }
    }

    /**
     * Records a block whose history is about to be written.
     *
     * @param number the block number
     * @return true if its history is to be written, false once the range is closed
     */
    public boolean queueWrite(final long number) {
      synchronized (lock) {
        knowBlock(number);
        // also once closed, so the next start finds a block run again below high missing
        lowerHighBelow(number);
        if (closed) {
          LOG.debug("{} is closed, block {} is not written", name, number);
          return false;
        }
        inFlight.merge(number, 1, Integer::sum);
        return true;
      }
    }

    /**
     * Records the end of a block's write.
     *
     * @param number the block number
     * @param written whether its history was written
     */
    public void finishWrite(final long number, final boolean written) {
      synchronized (lock) {
        inFlight.computeIfPresent(number, (k, c) -> c == 1 ? null : c - 1);
        updateAfterWrite(number, !written);
        lock.notifyAll();
      }
    }

    /**
     * Records a block whose history can't be written, such as one whose changes aren't known.
     *
     * @param number the block number
     */
    public void markMissing(final long number) {
      synchronized (lock) {
        knowBlock(number);
        lowerHighBelow(number);
        if (!closed) {
          updateAfterWrite(number, true);
        }
      }
    }

    /** Records a block whose number isn't known, which stops past reads until the next block. */
    public void markUnnumbered() {
      synchronized (lock) {
        unnumbered = true;
      }
    }

    /**
     * Whether the world state at {@code block} can be rebuilt from this history, which needs the
     * history of every block after it.
     *
     * @param block the block number
     * @return true if the range covers every block after {@code block}
     */
    public boolean hasStateAt(final long block) {
      synchronized (lock) {
        // until a numbered block shows where the skipped one was, no past state can be rebuilt
        return !unnumbered && block >= floor - 1;
      }
    }

    /** Stops queueing writes and waits for the queued ones. */
    public void close() {
      synchronized (lock) {
        closed = true;
      }
      drain();
    }

    /** Waits for queued writes, before the storage they write to closes. */
    public void drain() {
      synchronized (lock) {
        try {
          while (!inFlight.isEmpty()) {
            lock.wait();
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }

    // The skipped block is at or below this one, so reads below this one can't be answered.
    private void knowBlock(final long number) {
      if (unnumbered) {
        unnumbered = false;
        raiseFloor(number + 1);
      }
    }

    // A gap since the last covered block means no read below the chain head can be answered.
    private void load(final long chainHead) {
      final Optional<Long> storedFloor = read(lowKey);
      final long storedHigh = read(highKey).orElse(-1L);
      floor = storedFloor.orElse(chainHead + 1);
      if (storedFloor.isEmpty()) {
        LOG.info("{} coverage starts after block {}", name, chainHead);
      } else if (storedHigh < chainHead) {
        floor = Math.max(floor, chainHead + 1);
        LOG.warn(
            "{} has no blocks {} to {}, past reads below block {} now fail",
            name,
            storedHigh + 1,
            chainHead,
            chainHead);
      }
      high = Math.max(storedHigh, chainHead);
      highestFinished = high;
      final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
      tx.put(ACCOUNT_INFO_STATE_ARCHIVE, lowKey, Bytes.ofUnsignedLong(floor).toArrayUnsafe());
      tx.put(ACCOUNT_INFO_STATE_ARCHIVE, highKey, Bytes.ofUnsignedLong(high).toArrayUnsafe());
      tx.commit();
    }

    // A block at or below the covered high is executed again after a reorg. It must read as a gap
    // if the node stops before its history is written, so high drops first.
    private void lowerHighBelow(final long number) {
      if (number <= high) {
        high = number - 1;
        store(highKey, high);
      }
    }

    private void updateAfterWrite(final long number, final boolean failed) {
      if (failed) {
        // reads at the failed block or above don't need its history
        raiseFloor(number + 1);
        LOG.error("{} for block {} is missing, past reads below it now fail", name, number);
      }
      highestFinished = Math.max(highestFinished, number);
      final long covered =
          inFlight.isEmpty() ? highestFinished : Math.min(highestFinished, inFlight.firstKey() - 1);
      if (covered > high) {
        high = covered;
        store(highKey, high);
      }
    }

    private void raiseFloor(final long value) {
      if (value > floor) {
        floor = value;
        store(lowKey, floor);
      }
    }

    // Coverage is also kept in memory, so a failed write is logged and never reaches the importer.
    private void store(final byte[] key, final long value) {
      try {
        final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
        tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key, Bytes.ofUnsignedLong(value).toArrayUnsafe());
        tx.commit();
      } catch (final RuntimeException e) {
        LOG.error("{} could not store its coverage", name, e);
      }
    }

    private Optional<Long> read(final byte[] key) {
      return db.get(ACCOUNT_INFO_STATE_ARCHIVE, key).map(v -> Bytes.wrap(v).toLong());
    }
  }
}
