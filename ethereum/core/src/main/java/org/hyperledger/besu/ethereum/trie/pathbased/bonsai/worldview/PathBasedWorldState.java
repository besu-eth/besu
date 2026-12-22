/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview;

import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage.WORLD_BLOCK_HASH_KEY;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage.WORLD_BLOCK_NUMBER_KEY;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage.WORLD_ROOT_HASH_KEY;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListOverlay;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.DefaultStateRootCommitter;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.TrieDisabledStateRootCommitter;
import org.hyperledger.besu.ethereum.trie.common.StateRootMismatchException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.TrieNodeCapture;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiSnapshotWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.StorageSubscriber;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.TrieBranchSegments;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.PathBasedWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache.PathBasedWorldStateCacheManager;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.WorldStateKeyValueStorage;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;
import org.hyperledger.besu.plugin.services.worldstate.StateRootComputation;
import org.hyperledger.besu.plugin.services.worldstate.TrieBranchType;

import java.util.Optional;
import java.util.stream.Stream;

import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class PathBasedWorldState
    implements MutableWorldState, BonsaiWorldView, StorageSubscriber {

  private static final Logger LOG = LoggerFactory.getLogger(PathBasedWorldState.class);

  protected static final DefaultStateRootCommitter DEFAULT_STATE_ROOT_COMMITTER =
      new DefaultStateRootCommitter();

  /**
   * Resolves the committer used by the no-arg {@link #persist(BlockHeader)} and the frozen {@link
   * #rootHash()} / {@link #frontierRootHash()} recomputes. In flat (trie-disabled) mode the
   * dedicated {@link TrieDisabledStateRootCommitter} collects flat writes without touching any
   * trie; otherwise the default trie-based committer is used.
   */
  protected StateRootCommitter resolveDefaultCommitter() {
    return isTrieDisabled()
        ? TrieDisabledStateRootCommitter.INSTANCE
        : DEFAULT_STATE_ROOT_COMMITTER;
  }

  protected BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage;
  protected final PathBasedWorldStateCacheManager worldStateCacheManager;
  protected final TrieLogManager trieLogManager;
  protected PathBasedWorldStateUpdateAccumulator<?> accumulator;

  protected Hash worldStateRootHash;
  protected Hash worldStateBlockHash;

  /**
   * The root of a frozen world state with its accumulator applied. The tries stay rooted at
   * worldStateRootHash, because a frozen world state never stores the nodes of this root.
   */
  private Hash frozenRootHash;

  // configuration parameters for the world state.
  protected WorldStateConfig worldStateConfig;

  /*
   * Indicates whether the world state is in "frozen" mode.
   *
   * When `isStorageFrozen` is true:
   * - Changes to accounts, code, or slots will not affect the underlying storage.
   * - The state root can still be recalculated, and a trie log can be generated.
   * - All modifications are temporary and will be lost once the world state is discarded.
   */
  protected boolean isStorageFrozen;

  private volatile TrieNodeCapture nodeCapture;

  /**
   * The node capture of the state root computation running in a persist, if any.
   *
   * @return the capture, or null when none is kept
   */
  public TrieNodeCapture getNodeCapture() {
    return nodeCapture;
  }

  /**
   * Records the nodes tries on this state load and write into {@code capture}, or stops with null.
   *
   * @param capture the capture, or null
   */
  public void setNodeCapture(final TrieNodeCapture capture) {
    nodeCapture = capture;
  }

  private boolean deferTrieLog;
  private Runnable trieLogWrite = () -> {};

  protected PathBasedWorldState(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final PathBasedWorldStateCacheManager worldStateCacheManager,
      final TrieLogManager trieLogManager,
      final WorldStateConfig worldStateConfig) {
    this.worldStateKeyValueStorage = worldStateKeyValueStorage;
    this.worldStateRootHash =
        Hash.wrap(
            Bytes32.wrap(
                worldStateKeyValueStorage
                    .getWorldStateRootHash()
                    .orElse(getEmptyTrieHash().getBytes())));
    this.worldStateBlockHash = worldStateKeyValueStorage.getWorldStateBlockHash().orElse(Hash.ZERO);
    this.worldStateCacheManager = worldStateCacheManager;
    this.trieLogManager = trieLogManager;
    this.worldStateConfig = worldStateConfig;
    this.isStorageFrozen = false;
  }

  /**
   * Sets the updater strategy for this world state. Called once during construction to solve the
   * chicken-and-egg problem of needing a world-state reference ({@code this}) when constructing the
   * updater.
   *
   * @param accumulator the updater to use (either an accumulator or a BAL-backed updater)
   */
  public void setAccumulator(final PathBasedWorldStateUpdateAccumulator<?> accumulator) {
    this.accumulator = accumulator;
  }

  /**
   * Returns the world state block hash of this world state
   *
   * @return the world state block hash.
   */
  public Hash getWorldStateBlockHash() {
    return worldStateBlockHash;
  }

  /**
   * Returns the world state root hash of this world state
   *
   * @return the world state root hash.
   */
  public Hash getWorldStateRootHash() {
    return worldStateRootHash;
  }

  /**
   * Determines whether the current world state is directly modifying the "head" state of the
   * blockchain. A world state modifying the head directly updates the latest state of the node,
   * while a world state derived from a snapshot or historical view (e.g., layered or snapshot world
   * state) does not directly modify the head
   *
   * @return {@code true} if the current world state is modifying the head, {@code false} otherwise.
   */
  @Override
  public boolean isModifyingHeadWorldState() {
    return isModifyingHeadWorldState(worldStateKeyValueStorage);
  }

  private boolean isModifyingHeadWorldState(
      final WorldStateKeyValueStorage worldStateKeyValueStorage) {
    return !(worldStateKeyValueStorage instanceof BonsaiSnapshotWorldStateKeyValueStorage);
  }

  @Override
  public boolean isStorageFrozen() {
    return isStorageFrozen;
  }

  /**
   * Leaves the trie log of the block persisted next to {@link #takeTrieLogWrite()}, for the caller
   * to write once it has found the block valid. Only a frozen world state defers it: any other
   * writes its trie log ahead of the state it persists. It is not deferred either if the trie log
   * manager cannot defer it.
   */
  public void deferTrieLog() {
    deferTrieLog = isStorageFrozen && trieLogManager.canDeferTrieLog();
  }

  /**
   * Hands over the write of a deferred trie log.
   *
   * @return the write, which does nothing if no trie log was deferred
   */
  public Runnable takeTrieLogWrite() {
    final Runnable write = trieLogWrite;
    trieLogWrite = () -> {};
    return write;
  }

  /**
   * Reset the worldState to this block header
   *
   * @param blockHeader block to use
   */
  public void resetWorldStateTo(final BlockHeader blockHeader) {
    worldStateBlockHash = blockHeader.getBlockHash();
    worldStateRootHash = blockHeader.getStateRoot();
    frozenRootHash = null;
  }

  @Override
  public BonsaiWorldStateKeyValueStorage getWorldStateStorage() {
    return worldStateKeyValueStorage;
  }

  public PathBasedWorldStateUpdateAccumulator<?> getAccumulator() {
    return accumulator;
  }

  public boolean isTrieDisabled() {
    return worldStateConfig.isTrieDisabled();
  }

  @Override
  public MutableWorldState disableTrie() {
    this.worldStateConfig.setTrieDisabled(true);
    return this;
  }

  @Override
  public void persist(final BlockHeader blockHeader) {
    persist(blockHeader, resolveDefaultCommitter());
  }

  @Override
  public void persist(final BlockHeader blockHeader, final StateRootCommitter committer) {
    persist(blockHeader, committer, true);
  }

  /**
   * Persists a state rolled to a block. No trie log is saved, as the changes are the roll's, not
   * the block's own.
   *
   * @param blockHeader the block the state was rolled to
   */
  public void persistRolled(final BlockHeader blockHeader) {
    persist(blockHeader, resolveDefaultCommitter(), false);
  }

  protected void persist(
      final BlockHeader blockHeader,
      final StateRootCommitter committer,
      final boolean saveTrieLog) {
    LOG.atDebug()
        .setMessage("Persist world state for block {}")
        .addArgument(() -> Optional.ofNullable(blockHeader))
        .log();

    // node history comes from what this computation loads and writes, frozen or not. Its rows hold
    // a block's change from its parent, so a roll across several blocks, or back, gives none.
    final TrieNodeStrategy trieNodeStrategy = worldStateKeyValueStorage.getTrieNodeStrategy();
    final TrieNodeCapture capture =
        blockHeader != null
                && !isTrieDisabled()
                && trieNodeStrategy.capturesNodes()
                && blockHeader.getParentHash().equals(worldStateBlockHash)
            ? new TrieNodeCapture()
            : null;
    nodeCapture = capture;
    // no other writer races a persist, so it needs no conflict checks
    final BonsaiWorldStateKeyValueStorage.Updater stateUpdater =
        worldStateKeyValueStorage.batchUpdater();
    try {
      final StateRootComputation computation;
      try {
        computation = committer.compute(this, blockHeader, accumulator);
      } finally {
        nodeCapture = null;
      }
      if (!isStorageFrozen()) {
        // Trie-disabled persists write no trie nodes, so skip the trie-node strategy hook.
        if (blockHeader != null && !isTrieDisabled()) {
          stateUpdater.beginBlockPersist(blockHeader);
        }
        computation.applyTo(stateUpdater);
      }
      final Hash calculatedRootHash = computation.root();
      stageWorldStateKeys(
          stateUpdater, committer.getTrieBranchType(), blockHeader, calculatedRootHash);

      if (blockHeader != null) {
        verifyWorldStateRoot(calculatedRootHash, blockHeader);
        if (capture != null) {
          // before the commit, so a read that sees this block's state finds its history queued
          trieNodeStrategy.onNodesCaptured(blockHeader, capture);
        }
        if (deferTrieLog) {
          trieLogWrite = trieLogManager.deferTrieLog(accumulator, calculatedRootHash, blockHeader);
        } else if (saveTrieLog) {
          // Trie log first, ahead of composed state, in case of an abnormal shutdown.
          trieLogManager.saveTrieLog(accumulator, calculatedRootHash, blockHeader, this);
        }
      }

      stateUpdater.commitComposedOnly();
      // Advance in-memory head only after trielog + composed commit succeeded, so a failing
      // observer (e.g. TrieLogPruner during EthScheduler shutdown) cannot leave a half-updated
      // worldstate that later cascades into MerkleTrieException / heal.
      setWorldStateHead(blockHeader, calculatedRootHash);
      if (blockHeader != null && !isStorageFrozen) {
        worldStateCacheManager.addCachedLayer(blockHeader, calculatedRootHash, this);
      }
    } catch (final RuntimeException | Error e) {
      try {
        stateUpdater.rollback();
      } catch (final IllegalStateException e1) {
        // no op
      }
      throw e;
    } finally {
      accumulator.reset();
      frozenRootHash = null;
    }
  }

  private void stageWorldStateKeys(
      final BonsaiWorldStateKeyValueStorage.Updater stateUpdater,
      final TrieBranchType trieBranchType,
      final BlockHeader blockHeader,
      final Hash calculatedRootHash) {
    final SegmentIdentifier trieBranchSegment = TrieBranchSegments.segmentFor(trieBranchType);
    if (blockHeader != null) {
      stateUpdater
          .getWorldStateTransaction()
          .put(
              trieBranchSegment,
              WORLD_BLOCK_HASH_KEY,
              blockHeader.getBlockHash().getBytes().toArrayUnsafe());
    } else {
      stateUpdater.getWorldStateTransaction().remove(trieBranchSegment, WORLD_BLOCK_HASH_KEY);
    }
    stateUpdater
        .getWorldStateTransaction()
        .put(trieBranchSegment, WORLD_ROOT_HASH_KEY, calculatedRootHash.getBytes().toArrayUnsafe());
    stateUpdater
        .getWorldStateTransaction()
        .put(
            trieBranchSegment,
            WORLD_BLOCK_NUMBER_KEY,
            Bytes.ofUnsignedLong(blockHeader == null ? 0L : blockHeader.getNumber())
                .toArrayUnsafe());
  }

  private void setWorldStateHead(final BlockHeader blockHeader, final Hash calculatedRootHash) {
    worldStateBlockHash = blockHeader == null ? null : blockHeader.getBlockHash();
    worldStateRootHash = calculatedRootHash;
  }

  protected void verifyWorldStateRoot(final Hash calculatedStateRoot, final BlockHeader header) {
    if (!worldStateConfig.isTrieDisabled() && !calculatedStateRoot.equals(header.getStateRoot())) {
      throw new StateRootMismatchException(header.getStateRoot(), calculatedStateRoot);
    }
  }

  @Override
  public PathBasedWorldStateUpdateAccumulator<?> updater() {
    return accumulator;
  }

  protected static final KeyValueStorageTransaction noOpTx =
      new KeyValueStorageTransaction() {

        @Override
        public void put(final byte[] key, final byte[] value) {
          // no-op
        }

        @Override
        public void remove(final byte[] key) {
          // no-op
        }

        @Override
        public void commit() throws StorageException {
          // no-op
        }

        @Override
        public void rollback() {
          // no-op
        }

        @Override
        public void close() {
          // no-op
        }
      };

  protected static final SegmentedKeyValueStorageTransaction noOpSegmentedTx =
      new SegmentedKeyValueStorageTransaction() {

        @Override
        public void put(
            final SegmentIdentifier segmentIdentifier, final byte[] key, final byte[] value) {
          // no-op
        }

        @Override
        public void remove(final SegmentIdentifier segmentIdentifier, final byte[] key) {
          // no-op
        }

        @Override
        public void commit() throws StorageException {
          // no-op
        }

        @Override
        public void rollback() {
          // no-op
        }

        @Override
        public void close() {
          // no-op
        }
      };

  public Hash blockHash() {
    return worldStateBlockHash;
  }

  @Override
  public Stream<StreamableAccount> streamAccounts(final Bytes32 startKeyHash, final int limit) {
    throw new RuntimeException("storage format do not provide account streaming.");
  }

  @Override
  public UInt256 getPriorStorageValue(final Address address, final UInt256 storageKey) {
    return getStorageValue(address, storageKey);
  }

  @Override
  public void close() {
    try {
      if (!isModifyingHeadWorldState()) {
        this.worldStateKeyValueStorage.close();
        if (isStorageFrozen) {
          closeFrozenStorage();
        }
      }
    } catch (Exception e) {
      // no op
    }
  }

  private void closeFrozenStorage() {
    try {
      final BonsaiWorldStateLayerStorage worldStateLayerStorage =
          (BonsaiWorldStateLayerStorage) worldStateKeyValueStorage;
      if (!isModifyingHeadWorldState(worldStateLayerStorage.getParentWorldStateStorage())) {
        worldStateLayerStorage.getParentWorldStateStorage().close();
      }
    } catch (Exception e) {
      // no op
    }
  }

  @Override
  public Hash frontierRootHash() {
    return resolveDefaultCommitter().compute(this, null, accumulator.copy()).root();
  }

  @Override
  public Hash rootHash() {
    if (isStorageFrozen && accumulator.isAccumulatorStateChanged()) {
      frozenRootHash = resolveDefaultCommitter().compute(this, null, accumulator.copy()).root();
      accumulator.resetAccumulatorStateChanged();
    }
    return frozenRootHash != null ? frozenRootHash : worldStateRootHash;
  }

  /**
   * Configures the current world state to operate in "frozen" mode.
   *
   * <p>In this mode: - Changes (to accounts, code, or slots) are isolated and not applied to the
   * underlying storage. - The state root can be recalculated, and a trie log can be generated, but
   * updates will not affect the world state storage. - All modifications are temporary and will be
   * lost once the world state is discarded.
   *
   * <p>Use Cases: - Calculating the state root after updates without altering the storage. -
   * Generating a trie log.
   *
   * @return The current world state in "frozen" mode.
   */
  @Override
  public abstract MutableWorldState freezeStorage();

  @Override
  public abstract Account get(final Address address);

  @Override
  public abstract UInt256 getStorageValue(final Address address, final UInt256 storageKey);

  @Override
  public abstract Optional<UInt256> getStorageValueByStorageSlotKey(
      final Address address, final StorageSlotKey storageSlotKey);

  @Override
  public abstract Optional<Code> getCode(@NotNull final Address address, final Hash codeHash);

  /**
   * Attaches a Block Access List overlay to this world state, replacing its accumulator with a
   * BAL-aware one. Must be called after the world state has been resolved (and rolled) to the
   * target block, so that overlay values never interfere with trie-log replay.
   *
   * @param blockAccessListOverlay the overlay to attach
   */
  public abstract void applyBlockAccessListOverlay(BlockAccessListOverlay blockAccessListOverlay);

  protected abstract Hash getEmptyTrieHash();
}
