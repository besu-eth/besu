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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode;

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryWriteQueue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeStrategy;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.util.log.LogUtil;

import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the archive's trie node history from the nodes each block's state root computation loads
 * and writes, handed over by the persist through the {@link TrieNodeStrategy} hooks. Every other
 * strategy call goes to the strategy it wraps.
 *
 * <p>A row holds a node as it was before the block, whole, as a diff against the node's next
 * version, or as an absent marker, under {@code nodeKey ‖ 0x10 ‖ block(8) ‖ tag(4)}. A block is
 * captured each time it is computed, frozen or not, so a fork block validated on a frozen copy has
 * rows when it later becomes canonical; reads skip rows whose block is not canonical.
 *
 * <p>Writes run on the caller's pool through an {@link ArchiveHistoryWriteQueue}. A block whose
 * write a crash cut off can't be written again, as its nodes were captured while it ran, so it
 * raises the floor of this history's coverage.
 */
public class ArchiveNodeHistoryWriter implements TrieNodeStrategy, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveNodeHistoryWriter.class);

  /** Separates a node's key from a row's suffix. Never a nibble, so a node's rows sort together. */
  public static final Bytes NODE_SEPARATOR = Bytes.of(0x10);

  /** A row holding the prior node whole. */
  public static final byte NODE_FULL = 0x00;

  /** A row holding a diff that turns the node's next version back into the prior. */
  public static final byte NODE_DIFF = 0x01;

  /** A row marking a node that did not exist before the block. */
  public static final byte NODE_ABSENT = 0x02;

  private static final Duration CLOSE_WAIT = Duration.ofSeconds(10);
  private static final int FULL_INTERVAL = 16;
  private static final int LOG_INTERVAL_SECONDS = 60;

  private final TrieNodeStrategy base;
  private final SegmentedKeyValueStorage db;
  private final ArchiveHistoryTag tags;
  private final ArchiveHistoryCoverage coverage;
  private final ArchiveHistoryWriteQueue queue;
  private final LongAdder blocksWritten = new LongAdder();
  private final LongAdder fullNodes = new LongAdder();
  private final LongAdder diffNodes = new LongAdder();
  private final LongAdder absentNodes = new LongAdder();
  private final AtomicBoolean shouldLogProgress = new AtomicBoolean(true);

  /**
   * Creates the writer, opens its coverage and settles the blocks left pending by the last run.
   *
   * <p>Install it as the head storage's trie node strategy before any block is imported: a block
   * persisted in between is missed without the coverage knowing.
   *
   * @param base the strategy that reads and writes the head trie nodes
   * @param worldStateStorage the storage to write to
   * @param tags the tag that names blocks in history rows
   * @param blockchain the chain, with the world state at its head
   * @param writers the pool that writes history, shut down on close. It must hold {@link
   *     ArchiveHistoryWriteQueue#MAX_QUEUED} tasks without dropping any.
   */
  public ArchiveNodeHistoryWriter(
      final TrieNodeStrategy base,
      final BonsaiWorldStateKeyValueStorage worldStateStorage,
      final ArchiveHistoryTag tags,
      final Blockchain blockchain,
      final ExecutorService writers) {
    this.base = base;
    this.db = worldStateStorage.getComposedWorldStateStorage();
    this.tags = tags;
    this.queue = new ArchiveHistoryWriteQueue(writers);
    this.coverage =
        new ArchiveHistoryCoverage(
            db,
            "archive-node-coverage",
            "Archive node history",
            blockchain.getChainHeadBlockNumber());
    coverage
        .pendingBlocks()
        .forEach((blockHash, number) -> settle(blockHash, number, worldStateStorage, blockchain));
  }

  // The coverage is stored when a block starts, so the last block is pending even if it finished.
  private void settle(
      final Hash blockHash,
      final long number,
      final BonsaiWorldStateKeyValueStorage worldStateStorage,
      final Blockchain blockchain) {
    if (hasRows(blockHash, number) || keepsStateRoot(blockHash, blockchain)) {
      if (coverage.startWrite(number, blockHash)) {
        coverage.finishWrite(blockHash, true);
      }
    } else if (blockchain.blockIsOnCanonicalChain(blockHash)
        || worldStateStorage.getTrieLog(blockHash).isPresent()) {
      // with a trie log, a block can become canonical without running again
      coverage.markUnrecoverable(blockHash);
    } else {
      coverage.dropUnimported(blockHash);
    }
  }

  // A block that changes the state changes the root node, and its rows all commit at once.
  private boolean hasRows(final Hash blockHash, final long number) {
    return db.containsKey(
        TRIE_BRANCH_STORAGE_ARCHIVE,
        Bytes.concatenate(NODE_SEPARATOR, suffix(number, blockHash)).toArrayUnsafe());
  }

  private boolean keepsStateRoot(final Hash blockHash, final Blockchain blockchain) {
    return blockchain
        .getBlockHeader(blockHash)
        .flatMap(
            header ->
                blockchain
                    .getBlockHeader(header.getParentHash())
                    .filter(parent -> parent.getStateRoot().equals(header.getStateRoot())))
        .isPresent();
  }

  @Override
  public boolean capturesNodes() {
    return true;
  }

  @Override
  public void onNodesCaptured(final BlockHeader blockHeader, final TrieNodeCapture capture) {
    final long number = blockHeader.getNumber();
    final Hash blockHash = blockHeader.getBlockHash();
    if (coverage.startWrite(number, blockHash)) {
      queue.execute(() -> writeBlock(number, blockHash, capture));
    }
  }

  /**
   * Which blocks this history covers.
   *
   * @return the coverage
   */
  public ArchiveHistoryCoverage coverage() {
    return coverage;
  }

  @Override
  public void close() {
    // bounded, as a commit that finds the disk full never returns during shutdown
    if (!queue.drain(CLOSE_WAIT)) {
      LOG.warn("Archive node history closed with blocks not written, past proofs will be lost");
    }
    coverage.close();
    queue.shutdown();
  }

  @Override
  public Optional<Bytes> getTrieNode(
      final SegmentedKeyValueStorage storage, final Bytes key, final Bytes32 nodeHash) {
    return base.getTrieNode(storage, key, nodeHash);
  }

  @Override
  public void putTrieNode(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key,
      final Bytes32 nodeHash,
      final Bytes node) {
    base.putTrieNode(storage, transaction, key, nodeHash, node);
  }

  @Override
  public void removeTrieNode(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final Bytes key) {
    base.removeTrieNode(storage, transaction, key);
  }

  @Override
  public NodeLoader wrapNodeLoader(
      final Hash stateRoot, final NodeLoader loader, final Function<Bytes, Bytes> keyOf) {
    return base.wrapNodeLoader(stateRoot, loader, keyOf);
  }

  @Override
  public void onBlockPersist(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final BlockHeader blockHeader) {
    base.onBlockPersist(storage, transaction, blockHeader);
  }

  @Override
  public void onBeforeCommit(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction) {
    base.onBeforeCommit(storage, transaction);
  }

  @Override
  public void onRollback(final SegmentedKeyValueStorageTransaction transaction) {
    base.onRollback(transaction);
  }

  private void writeBlock(final long number, final Hash blockHash, final TrieNodeCapture capture) {
    boolean written = false;
    try {
      // the storage may close under a write begun after close
      if (!coverage.isClosed()) {
        writeHistory(number, blockHash, capture);
        written = true;
      }
    } catch (final RuntimeException e) {
      LOG.error(
          "Archive node history write failed for block {}, past proofs below it now fail",
          number,
          e);
    } finally {
      // also on an Error, which then carries on up
      coverage.finishWrite(blockHash, written);
    }
  }

  private void writeHistory(
      final long number, final Hash blockHash, final TrieNodeCapture capture) {
    // each history key is written once, by one writer, so conflict checks would be wasted work
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    processNodeChanges(tx, capture, number, suffix(number, blockHash));
    tx.commit();
    blocksWritten.increment();
    LogUtil.throttledLog(
        () ->
            LOG.info(
                "Archive node history block={} blocksWritten={} nodes full={} diff={} absent={}",
                number,
                blocksWritten.sum(),
                fullNodes.sum(),
                diffNodes.sum(),
                absentNodes.sum()),
        shouldLogProgress,
        LOG_INTERVAL_SECONDS);
  }

  // Each node the block changed: its prior whole, as a diff against its next version, or absent.
  private void processNodeChanges(
      final SegmentedKeyValueStorageTransaction tx,
      final TrieNodeCapture capture,
      final long block,
      final Bytes suffix) {
    final Set<Bytes> keys = new HashSet<>(capture.written().keySet());
    keys.addAll(capture.loaded().keySet());
    // a stale write isn't the node's next version: the node was dropped, so keep its prior whole
    final Set<Bytes> stale = capture.stale();
    for (final Bytes key : keys) {
      final Bytes prior = capture.loaded().get(key);
      final Bytes node = stale.contains(key) ? null : capture.written().get(key);
      if ((prior == null && node == null) || (prior != null && prior.equals(node))) {
        continue;
      }
      tx.put(
          TRIE_BRANCH_STORAGE_ARCHIVE,
          Bytes.concatenate(key, NODE_SEPARATOR, suffix).toArrayUnsafe(),
          encodePrior(key, block, prior, node).toArrayUnsafe());
    }
  }

  private Bytes encodePrior(
      final Bytes key, final long block, final Bytes prior, final Bytes node) {
    if (prior == null) {
      absentNodes.increment();
      return Bytes.of(NODE_ABSENT);
    }
    final Bytes patch =
        node != null && !isFullAnchor(key, block) ? BinaryDiffCodec.encode(node, prior) : null;
    if (patch != null && patch.size() < prior.size()) {
      diffNodes.increment();
      return Bytes.concatenate(Bytes.of(NODE_DIFF), patch);
    }
    fullNodes.increment();
    return Bytes.concatenate(Bytes.of(NODE_FULL), prior);
  }

  // about one version in sixteen is stored whole, so a read never applies a long chain of diffs
  private boolean isFullAnchor(final Bytes key, final long block) {
    return Math.floorMod(key.hashCode() * 31 + (int) block * 0x9E3779B1, FULL_INTERVAL) == 0;
  }

  private Bytes suffix(final long block, final Hash blockHash) {
    return Bytes.concatenate(Bytes.ofUnsignedLong(block), tags.of(blockHash));
  }
}
