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

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent.TrieLogObserver;
import org.hyperledger.besu.util.log.LogUtil;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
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
 * one, so history keeps up with the import. Its coverage is a range of {@link
 * ArchiveHistoryCoverage}, and {@link #hasStateAt} reports whether it covers every block after a
 * given one on the chain as it is now.
 */
public class ArchiveFlatHistoryWriter implements TrieLogObserver, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveFlatHistoryWriter.class);

  private static final int LOG_INTERVAL_SECONDS = 60;

  private final SegmentedKeyValueStorage db;
  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();
  private final ArchiveHistoryCoverage.Range coverage;
  private final ExecutorService writers;
  private final LongAdder blocksWritten = new LongAdder();
  private final AtomicBoolean shouldLogProgress = new AtomicBoolean(true);

  /**
   * Creates the writer and checks its coverage against the chain, so a gap left by a crash or by
   * running without history is found before any read.
   *
   * <p>Subscribe it before any block after {@code chainHead} is imported: a block saved in between
   * is missed without the coverage knowing.
   *
   * @param db the storage to write to
   * @param coverage the coverage to open this history's range in
   * @param chainHead the number of the chain head the world state is at
   * @param writers the pool that writes history, which this writer shuts down on close
   */
  public ArchiveFlatHistoryWriter(
      final SegmentedKeyValueStorage db,
      final ArchiveHistoryCoverage coverage,
      final long chainHead,
      final ExecutorService writers) {
    this.db = db;
    // the key names predate node history, and stay as they are on disk
    this.coverage = coverage.openRange("archive-coverage", "Archive flat history", chainHead);
    this.writers = writers;
  }

  @Override
  public void onTrieLogAdded(final TrieLogEvent event) {
    final TrieLog trieLog = event.layer();
    final Optional<Long> number = trieLog.getBlockNumber();
    if (number.isEmpty()) {
      markUnnumbered(trieLog);
    } else if (isRawSave(trieLog)) {
      coverage.markMissing(number.get());
    } else if (coverage.queueWrite(number.get())) {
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
    return coverage.hasStateAt(block);
  }

  @Override
  public void close() {
    coverage.close();
    writers.shutdown();
  }

  /** Waits for queued writes, before the storage they write to closes. */
  void drain() {
    coverage.drain();
  }

  private void markUnnumbered(final TrieLog trieLog) {
    LOG.error(
        "Archive flat history skipped the trie log of block {}, which has no block number",
        trieLog.getBlockHash());
    coverage.markUnnumbered();
  }

  // a raw trie log save reports an empty, unfrozen layer, so the block's history is missing
  private boolean isRawSave(final TrieLog trieLog) {
    return trieLog instanceof TrieLogLayer layer && !layer.isFrozen();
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
      coverage.finishWrite(number, written);
    }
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
