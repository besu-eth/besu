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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Which blocks one kind of archive history covers: every block from the floor to the last block
 * seen, on the chain as it is now, has its rows written unless it is pending. The floor never moves
 * down.
 *
 * <p>Stored as one value when a block starts, so a restart writes the last blocks again. A pending
 * block holds reads below it and is written again on the next start. History problems lower the
 * coverage; they never fail import or startup.
 */
public class ArchiveHistoryCoverage implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveHistoryCoverage.class);

  private static final Duration CLOSE_WAIT = Duration.ofSeconds(10);
  // the floor and the last block seen, then a hash and number per pending block
  private static final int HEADER_BYTES = 2 * Long.BYTES;
  private static final int PENDING_BYTES = Bytes32.SIZE + Long.BYTES;

  private final SegmentedKeyValueStorage db;
  private final byte[] key;
  private final String name;
  private final Duration closeWait;
  private final Object lock = new Object();

  // guarded by lock
  private final Map<Hash, Pending> pending = new HashMap<>();
  private long floor;
  private long lastSeen;
  private boolean closed;

  // A block whose rows aren't written.
  private static final class Pending {
    private final long number;
    private boolean writing;

    private Pending(final long number) {
      this.number = number;
    }
  }

  /**
   * Opens the coverage. Blocks imported since the last run without this history raise the floor;
   * blocks a crash cut off are pending again.
   *
   * @param db the storage the history and its coverage are written to
   * @param keyPrefix the prefix of the coverage key
   * @param name how the history is named in logs
   * @param chainHead the number of the chain head the world state is at
   */
  public ArchiveHistoryCoverage(
      final SegmentedKeyValueStorage db,
      final String keyPrefix,
      final String name,
      final long chainHead) {
    this(db, keyPrefix, name, chainHead, CLOSE_WAIT);
  }

  // package-private for tests, which don't wait as long to close
  ArchiveHistoryCoverage(
      final SegmentedKeyValueStorage db,
      final String keyPrefix,
      final String name,
      final long chainHead,
      final Duration closeWait) {
    this.closeWait = closeWait;
    this.db = db;
    this.key = (keyPrefix + "-" + ArchiveHistoryTag.FORMAT).getBytes(UTF_8);
    // the key shares a table with 44 and 76 byte history rows
    if (key.length == 44 || key.length == 76) {
      throw new IllegalArgumentException(
          "Key prefix " + keyPrefix + " makes the coverage key as long as a history row");
    }
    this.name = name;
    synchronized (lock) {
      load(chainHead);
    }
  }

  /**
   * Whether every block after {@code block} has its rows written, counting writes in progress as
   * written; {@link #awaitWritesAfter} waits for them.
   *
   * @param block the block number
   * @return true if the state at {@code block} can be rebuilt once writes in progress finish
   */
  public boolean hasStateAt(final long block) {
    synchronized (lock) {
      return coversAfter(block);
    }
  }

  /**
   * Waits for the blocks after {@code block} up to {@code head} to be written, so the state at
   * {@code block} can be read. Then take a snapshot and check that its world state block hash is
   * that of this same head, not of the blockchain's current one. The number alone misses a reorg.
   *
   * @param block the number of the block to read at
   * @param head the number of the head block
   * @param timeout how long to wait
   * @return true if they are all written; false if not, or on a timeout or interrupt
   */
  public boolean awaitWritesAfter(final long block, final long head, final Duration timeout) {
    synchronized (lock) {
      if (!awaitWhile(() -> isWriting(block, head), timeout)) {
        return false;
      }
      if (lastSeen < head) {
        LOG.debug("{} never saw head {}, read at {} refused", name, head, block);
        return false;
      }
      return coversAfter(block);
    }
  }

  // Guarded by lock.
  private boolean isWriting(final long block, final long head) {
    return pending.values().stream()
        .anyMatch(p -> p.writing && p.number > block && p.number <= head);
  }

  // Guarded by lock. Writes in progress are waited for by the caller.
  private boolean coversAfter(final long block) {
    return block >= floor - 1
        && pending.values().stream().noneMatch(p -> !p.writing && block < p.number);
  }

  /**
   * Starts writing a block's history, keeping the block pending until its rows commit.
   *
   * @param number the block number
   * @param blockHash the block hash
   * @return true if the caller writes the block, then calls {@link #finishWrite} once
   */
  public synchronized boolean startWrite(final long number, final Hash blockHash) {
    final boolean start;
    final byte[] state;
    synchronized (lock) {
      if (number > lastSeen + 1) {
        // such as blocks below a snap pivot, which were never executed
        startCoverageAt(number);
      }
      lastSeen = Math.max(lastSeen, number);
      final Pending block = pending.computeIfAbsent(blockHash, h -> new Pending(number));
      // a block saved again while it is written holds the same rows
      start = !closed && !block.writing;
      block.writing |= start;
      state = encode();
    }
    // outside lock, as a commit can stall; synchronized keeps stores in order
    store(state);
    return start;
  }

  /**
   * Finishes a write {@link #startWrite} began. A block not written stays pending.
   *
   * @param blockHash the block hash
   * @param written whether the block's rows committed
   */
  public void finishWrite(final Hash blockHash, final boolean written) {
    synchronized (lock) {
      final Pending block = pending.get(blockHash);
      if (block == null || !block.writing) {
        return;
      }
      block.writing = false;
      // stored with the next change; a crash before then rewrites the block
      if (written) {
        pending.remove(blockHash);
      }
      lock.notifyAll();
    }
  }

  /**
   * Whether the history closed, so a queued write should stop.
   *
   * @return true once closed
   */
  public boolean isClosed() {
    synchronized (lock) {
      return closed;
    }
  }

  /**
   * The blocks whose rows aren't written, including any being written now.
   *
   * @return a copy of their numbers, by hash
   */
  public Map<Hash, Long> pendingBlocks() {
    synchronized (lock) {
      final Map<Hash, Long> blocks = new HashMap<>();
      pending.forEach((hash, block) -> blocks.put(hash, block.number));
      return blocks;
    }
  }

  /**
   * Gives up on a pending block whose history can't be written, raising the floor above it. A block
   * being written is left to its write.
   *
   * @param blockHash the block hash
   */
  public void markUnrecoverable(final Hash blockHash) {
    synchronized (lock) {
      final Pending block = pending.get(blockHash);
      if (block == null || block.writing) {
        return;
      }
      pending.remove(blockHash);
      raiseFloor(block.number + 1);
      LOG.warn(
          "{} can't recover block {} ({}), past reads below block {} now fail",
          name,
          block.number,
          blockHash,
          block.number);
    }
  }

  /**
   * Drops a pending block that was never imported, keeping the floor: importing it starts its write
   * again. A block being written is left to its write.
   *
   * @param blockHash the block hash
   */
  public void dropUnimported(final Hash blockHash) {
    synchronized (lock) {
      final Pending block = pending.get(blockHash);
      if (block == null || block.writing) {
        return;
      }
      pending.remove(blockHash);
    }
  }

  /**
   * Gives up every block seen so far, as when the world state is cleared. A resync can then follow
   * another branch below the last block seen, which leaves no gap to notice.
   */
  public synchronized void dropSeen() {
    final byte[] state;
    synchronized (lock) {
      if (floor <= lastSeen) {
        LOG.warn("{} is dropped, past reads below block {} fail", name, lastSeen);
      }
      raiseFloor(lastSeen + 1);
      state = encode();
    }
    store(state);
  }

  /**
   * Stops new writes and waits, for a bounded time, for those committing. Stores nothing, as a
   * commit that finds the disk full would hang the shutdown hook.
   */
  @Override
  public void close() {
    synchronized (lock) {
      closed = true;
      if (!awaitWhile(() -> pending.values().stream().anyMatch(b -> b.writing), closeWait)) {
        LOG.warn("{} closed with blocks still being written", name);
      }
    }
  }

  // Guarded by lock. False on a timeout or interrupt.
  private boolean awaitWhile(final BooleanSupplier condition, final Duration timeout) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    try {
      while (condition.getAsBoolean()) {
        final long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          return false;
        }
        TimeUnit.NANOSECONDS.timedWait(lock, remaining);
      }
      return true;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  // Blocks imported since the last run without this history have no rows.
  private void load(final long chainHead) {
    floor = 0;
    lastSeen = -1;
    readStored();
    if (lastSeen < chainHead) {
      startCoverageAt(chainHead + 1);
      lastSeen = chainHead;
    }
    store(encode());
  }

  private void startCoverageAt(final long number) {
    if (floor <= lastSeen) {
      LOG.warn("{} has no block {}, past reads below it fail", name, number - 1);
    }
    raiseFloor(number);
  }

  private void raiseFloor(final long value) {
    floor = Math.max(floor, value);
  }

  // The whole state each time, so the next store repairs a failed one.
  private void store(final byte[] state) {
    try {
      final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
      tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key, state);
      tx.commit();
    } catch (final RuntimeException e) {
      LOG.error("{} could not store its coverage", name, e);
    }
  }

  private byte[] encode() {
    final List<Bytes> parts = new ArrayList<>();
    parts.add(Bytes.ofUnsignedLong(floor));
    parts.add(Bytes.ofUnsignedLong(lastSeen));
    pending.forEach(
        (hash, block) -> {
          parts.add(hash.getBytes());
          parts.add(Bytes.ofUnsignedLong(block.number));
        });
    return Bytes.concatenate(parts.toArray(Bytes[]::new)).toArrayUnsafe();
  }

  // Missing or malformed coverage is none, so coverage starts above the head.
  private void readStored() {
    final byte[] value = db.get(ACCOUNT_INFO_STATE_ARCHIVE, key).orElse(new byte[0]);
    if (value.length == 0) {
      return;
    }
    if (value.length < HEADER_BYTES || (value.length - HEADER_BYTES) % PENDING_BYTES != 0) {
      LOG.error(
          "{} coverage is damaged ({} bytes), so its earlier history is lost", name, value.length);
      return;
    }
    final Bytes bytes = Bytes.wrap(value);
    floor = bytes.getLong(0);
    lastSeen = bytes.getLong(Long.BYTES);
    for (int at = HEADER_BYTES; at < value.length; at += PENDING_BYTES) {
      pending.put(
          Hash.wrap(Bytes32.wrap(value, at)), new Pending(bytes.getLong(at + Bytes32.SIZE)));
    }
  }
}
