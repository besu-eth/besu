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
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogManager;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog.LogTuple;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent.TrieLogObserver;
import org.hyperledger.besu.util.log.LogUtil;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the archive's value history when a block's trie log is first saved: each changed key's
 * value before the block, under a key from {@link ArchiveFlatHistoryKeys}. Reads skip rows of
 * non-canonical blocks. A head roll saves a trie log only for a block that has none, such as
 * genesis or a snap pivot, and that block's rows then hold the rolled changes.
 *
 * <p>Writes run on the caller's pool; once {@link #MAX_QUEUED} wait, the importer writes the next
 * one itself, so history keeps up. A block whose write didn't finish, such as one a crash cut off,
 * is written from its saved trie log on the next start.
 */
public class ArchiveFlatHistoryWriter implements TrieLogObserver, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveFlatHistoryWriter.class);
  // package-private for tests
  static final String COVERAGE_KEY_PREFIX = "archive-flat-coverage";

  private static final int LOG_INTERVAL_SECONDS = 60;

  /** The most blocks queued on or running in the pool at once. */
  static final int MAX_QUEUED = 16;

  private final SegmentedKeyValueStorage db;
  private final TrieLogManager trieLogs;
  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();
  private final ArchiveHistoryTag tags;
  private final ArchiveHistoryCoverage history;
  private final ExecutorService writers;
  // counted here, as a pool that drops a full queue's task would lose a write
  private final Semaphore queued = new Semaphore(MAX_QUEUED);
  private final LongAdder blocksWritten = new LongAdder();
  private final AtomicBoolean shouldLogProgress = new AtomicBoolean(true);

  // copied, as a plugin's trie log can share maps that are cleared when the import ends
  private record BlockChanges(
      Hash blockHash,
      long number,
      Map<Address, LogTuple<AccountValue>> accounts,
      Map<Address, Map<StorageSlotKey, LogTuple<UInt256>>> storage) {

    private BlockChanges(final Hash blockHash, final long number, final TrieLog trieLog) {
      this(
          blockHash,
          number,
          new HashMap<>(trieLog.getAccountChanges()),
          new HashMap<>(trieLog.getStorageChanges()));
    }
  }

  /**
   * Creates the writer, opens its coverage and writes the blocks left pending by the last run.
   * Subscribe it before any block is imported.
   *
   * @param worldStateStorage the storage to write to
   * @param tags the tag that names blocks in history rows
   * @param blockchain the chain, with the world state at its head
   * @param trieLogs the saved trie logs, to write a pending block's history
   * @param writers the pool that writes history, shut down on close. It must hold {@link
   *     #MAX_QUEUED} tasks without dropping any.
   */
  public ArchiveFlatHistoryWriter(
      final BonsaiWorldStateKeyValueStorage worldStateStorage,
      final ArchiveHistoryTag tags,
      final Blockchain blockchain,
      final TrieLogManager trieLogs,
      final ExecutorService writers) {
    this.db = worldStateStorage.getComposedWorldStateStorage();
    this.trieLogs = trieLogs;
    this.writers = writers;
    this.tags = tags;
    this.history =
        new ArchiveHistoryCoverage(
            db, COVERAGE_KEY_PREFIX, "Archive flat history", blockchain.getChainHeadBlockNumber());
    history
        .pendingBlocks()
        .forEach(
            (blockHash, number) ->
                writeSaved(blockHash, number, blockchain.blockIsOnCanonicalChain(blockHash)));
  }

  /**
   * Which blocks this history covers.
   *
   * @return the coverage
   */
  public ArchiveHistoryCoverage coverage() {
    return history;
  }

  @Override
  public void onTrieLogAdded(final TrieLogEvent event) {
    final TrieLog trieLog = event.layer();
    final Optional<Long> number = trieLog.getBlockNumber();
    if (number.isEmpty()) {
      // Besu's trie logs always have one; a plugin's might not. The next block finds the gap.
      LOG.warn(
          "Archive flat history can't write block {}, whose trie log has no block number",
          trieLog.getBlockHash());
    } else if (isRawSave(trieLog)) {
      writeSaved(trieLog.getBlockHash(), number.get(), true);
    } else if (history.startWrite(number.get(), trieLog.getBlockHash())) {
      startHistoryWrite(trieLog.getBlockHash(), number.get(), trieLog);
    }
  }

  @Override
  public void close() {
    history.close();
    writers.shutdown();
  }

  /** Waits until no write is queued on or running in the pool. */
  void drain() {
    queued.acquireUninterruptibly(MAX_QUEUED);
    queued.release(MAX_QUEUED);
  }

  // Writes a block from its saved trie log. Without one, a canonical block is unrecoverable, and
  // any other must run again to become canonical. A failed lookup is retried on the next start.
  private void writeSaved(final Hash blockHash, final long number, final boolean canonical) {
    if (!history.startWrite(number, blockHash)) {
      return;
    }
    final Optional<TrieLog> saved;
    try {
      saved = trieLogs.getTrieLogLayer(blockHash);
    } catch (final RuntimeException e) {
      LOG.error("Archive flat history could not read the trie log of block {}", blockHash, e);
      history.finishWrite(blockHash, false);
      return;
    }
    if (saved.isPresent()) {
      startHistoryWrite(blockHash, number, saved.get());
    } else {
      history.finishWrite(blockHash, false);
      if (canonical) {
        history.markUnrecoverable(blockHash);
      } else {
        history.dropUnimported(blockHash);
      }
    }
  }

  // a raw save reports an empty, unfrozen layer after committing the trie log
  private boolean isRawSave(final TrieLog trieLog) {
    return trieLog instanceof TrieLogLayer layer && !layer.isFrozen();
  }

  private void startHistoryWrite(final Hash blockHash, final long number, final TrieLog trieLog) {
    final BlockChanges changes = new BlockChanges(blockHash, number, trieLog);
    if (!queued.tryAcquire()) {
      writeBlock(changes);
      return;
    }
    try {
      writers.execute(
          () -> {
            try {
              writeBlock(changes);
            } finally {
              queued.release();
            }
          });
    } catch (final RejectedExecutionException e) {
      queued.release();
      writeBlock(changes);
    }
  }

  // finished unwritten, also on an Error, the block stays pending
  private void writeBlock(final BlockChanges changes) {
    boolean written = false;
    try {
      // the storage may close under a write begun after close
      if (!history.isClosed()) {
        writeHistory(changes);
        written = true;
      }
    } catch (final RuntimeException e) {
      LOG.error(
          "Archive flat history write failed for block {}, past reads below it fail until Besu restarts",
          changes.number(),
          e);
    } finally {
      history.finishWrite(changes.blockHash(), written);
    }
  }

  private void writeHistory(final BlockChanges changes) {
    // a block written again puts the same rows, so no conflict checks
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    final Bytes tag = tags.of(changes.blockHash());
    processAccountChanges(tx, changes, tag);
    processStorageChanges(tx, changes, tag);
    tx.commit();
    blocksWritten.increment();
    LogUtil.throttledLog(
        () ->
            LOG.info(
                "Archive flat history block={} blocksWritten={}",
                changes.number(),
                blocksWritten.sum()),
        shouldLogProgress,
        LOG_INTERVAL_SECONDS);
  }

  private void processAccountChanges(
      final SegmentedKeyValueStorageTransaction tx, final BlockChanges changes, final Bytes tag) {
    changes
        .accounts()
        .forEach(
            (address, value) -> {
              // not isUnchanged, which misses accounts the block only read
              final Bytes prior = encodeAccount(value.getPrior());
              if (!prior.equals(encodeAccount(value.getUpdated()))) {
                tx.put(
                    ACCOUNT_INFO_STATE_ARCHIVE,
                    keys.accountKey(address.addressHash(), changes.number(), tag).toArrayUnsafe(),
                    prior.toArrayUnsafe());
              }
            });
  }

  private void processStorageChanges(
      final SegmentedKeyValueStorageTransaction tx, final BlockChanges changes, final Bytes tag) {
    changes
        .storage()
        .forEach(
            (address, slots) -> {
              final Hash accountHash = address.addressHash();
              slots.forEach(
                  (slot, value) -> {
                    // not isUnchanged, which misses a slot set and cleared within the block
                    final Bytes prior = encodeSlot(value.getPrior());
                    if (!prior.equals(encodeSlot(value.getUpdated()))) {
                      tx.put(
                          ACCOUNT_STORAGE_ARCHIVE,
                          keys.storageKey(accountHash, slot.getSlotHash(), changes.number(), tag)
                              .toArrayUnsafe(),
                          prior.toArrayUnsafe());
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
