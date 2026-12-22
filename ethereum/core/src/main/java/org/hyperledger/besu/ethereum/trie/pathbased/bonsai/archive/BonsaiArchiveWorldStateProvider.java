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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive;

import org.hyperledger.besu.config.GenesisConfigOptions;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.plugins.PluginProvidedServices;
import org.hyperledger.besu.ethereum.proof.WorldStateProof;
import org.hyperledger.besu.ethereum.proof.WorldStateProofProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveFlatHistoryWriter;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveHistoricalStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveHistoryReader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryStore;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryStore.ArchivedBlock;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveTrieNodeWriter;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.StorageSubscriber;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.NoOpBonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ExtraStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BonsaiArchiveWorldStateProvider extends BonsaiWorldStateProvider {

  private static final Logger LOG = LoggerFactory.getLogger(BonsaiArchiveWorldStateProvider.class);

  /** Blocks a block must be buried under before it is archived on chains without finality. */
  static final long CONFIRMATION_DEPTH = 128;

  private static final Duration HISTORY_WAIT = Duration.ofSeconds(5);

  private final BonsaiWorldStateKeyValueStorage archiveReadStorage;
  private final BonsaiCodeCache codeCache;
  private final WorldStateConfig historyWorldStateConfig;
  private final ArchiveHistoryTag historyTags;
  private final ArchiveFlatHistoryWriter historyWriter;
  private final long historySubscription;
  private final long storageSubscription;

  private final ArchiveNodeHistoryStore archiveHistoryStore;
  private final ArchiveHistoryReader archiveHistoryReader;
  private final Optional<ArchiveTrieNodeStrategy> archiveTrieNodeStrategy;
  private final boolean instantFinality;
  private final LongSupplier networkHead;
  // a moment without peers drops the network head to ours, which would end capture
  private final AtomicLong highestNetworkHead = new AtomicLong();

  public BonsaiArchiveWorldStateProvider(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final Blockchain blockchain,
      final DataStorageConfiguration dataStorageConfiguration,
      final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader,
      final PluginProvidedServices pluginProvidedServices,
      final EvmConfiguration evmConfiguration,
      final BonsaiCodeCache codeCache,
      final MetricsSystem metricsSystem,
      final Optional<Long> amsterdamMilestone,
      final Supplier<ExecutorService> trieCapturePool,
      final ExecutorService flatHistoryWriters,
      final GenesisConfigOptions genesisConfigOptions,
      final LongSupplier networkHead) {
    super(
        worldStateKeyValueStorage,
        blockchain,
        dataStorageConfiguration.getExtraStorageConfiguration(),
        bonsaiCachedMerkleTrieLoader,
        pluginProvidedServices,
        evmConfiguration,
        codeCache,
        amsterdamMilestone);
    this.codeCache = codeCache;
    this.instantFinality = hasInstantFinality(genesisConfigOptions);
    this.networkHead = networkHead;
    // history serves values only: it holds no trie nodes
    this.historyWorldStateConfig =
        WorldStateConfig.newBuilder(worldStateConfig).trieDisabled(true).build();
    final BonsaiArchiveReadFlatDbStrategyProvider archiveProvider =
        new BonsaiArchiveReadFlatDbStrategyProvider(metricsSystem, dataStorageConfiguration);
    archiveProvider.loadFlatDbStrategy(worldStateKeyValueStorage.getComposedWorldStateStorage());
    this.archiveReadStorage =
        new BonsaiWorldStateKeyValueStorage(
            archiveProvider,
            worldStateKeyValueStorage.getComposedWorldStateStorage(),
            worldStateKeyValueStorage.getTrieLogStorage(),
            worldStateKeyValueStorage.getCacheManager(),
            worldStateKeyValueStorage.getCurrentVersion());
    final SegmentedKeyValueStorage liveStorage =
        worldStateKeyValueStorage.getComposedWorldStateStorage();
    this.historyTags = ArchiveHistoryTag.load(liveStorage);
    this.historyWriter =
        new ArchiveFlatHistoryWriter(
            worldStateKeyValueStorage, historyTags, blockchain, trieLogManager, flatHistoryWriters);
    this.historySubscription = trieLogManager.subscribe(historyWriter);
    // not on a trie log clear, as an offline prune does that and keeps the state
    this.storageSubscription =
        worldStateKeyValueStorage.subscribe(
            new StorageSubscriber() {
              @Override
              public void onClearStorage() {
                historyWriter.coverage().dropSeen();
              }
            });
    this.archiveHistoryStore = new ArchiveNodeHistoryStore(liveStorage);
    this.archiveHistoryReader = new ArchiveHistoryReader(archiveHistoryStore);
    final ExtraStorageConfiguration.Unstable unstable =
        dataStorageConfiguration.getExtraStorageConfiguration().getUnstable();
    if (unstable.getBonsaiArchiveStateProofsEnabled()) {
      requireCoverageFromGenesis();
      archiveHistoryStore
          .getArchivedBlock()
          .ifPresent(
              last ->
                  LOG.info(
                      "Archived proof history covers blocks 0 to {} ({})",
                      last.number(),
                      last.hash()));
      this.archiveTrieNodeStrategy =
          Optional.of(createInlineStrategy(liveStorage, unstable, trieCapturePool));
    } else {
      this.archiveTrieNodeStrategy = Optional.empty();
    }
    archiveTrieNodeStrategy.ifPresent(worldStateKeyValueStorage::setTrieNodeStrategy);
  }

  private void requireCoverageFromGenesis() {
    // A persisted world state without proof history was synced without proofs; history starts at
    // genesis.
    final boolean statePersisted =
        blockchain.getChainHeadBlockNumber() > 0
            || worldStateKeyValueStorage.getWorldStateBlockHash().isPresent();
    if (statePersisted && archiveHistoryStore.getArchivedBlock().isEmpty()) {
      throw new IllegalStateException(
          "Bonsai archive state proofs need trie-node history from genesis, but this database has"
              + " no proof history. Proofs require a full sync from genesis with archive state"
              + " proofs enabled.");
    }
  }

  private ArchiveTrieNodeStrategy createInlineStrategy(
      final SegmentedKeyValueStorage liveStorage,
      final ExtraStorageConfiguration.Unstable unstable,
      final Supplier<ExecutorService> trieCapturePool) {
    return new ArchiveTrieNodeStrategy(
        new BonsaiTrieNodeStrategy(),
        new ArchiveTrieNodeWriter(
            archiveHistoryStore,
            trieCapturePool.get(),
            unstable.getBonsaiArchiveShallowCheckpointInterval(),
            unstable.getBonsaiArchiveDeepCheckpointInterval()),
        archiveHistoryStore,
        liveStorage,
        this::isFinal);
  }

  // BFT blocks are final on import, unless the chain moves to PoS
  private boolean hasInstantFinality(final GenesisConfigOptions genesisConfigOptions) {
    return (genesisConfigOptions.isQbft() || genesisConfigOptions.isIbft2())
        && genesisConfigOptions.getTerminalTotalDifficulty().isEmpty();
  }

  // Without a finalized block, a block counts as final once it is buried under the confirmation
  // depth. Genesis can't be reorged.
  @VisibleForTesting
  boolean isFinal(final long block) {
    if (instantFinality || block == 0L) {
      return true;
    }
    return blockchain
        .getFinalized()
        .flatMap(blockchain::getBlockHeader)
        .map(finalized -> block <= finalized.getNumber())
        .orElseGet(() -> block <= highestNetworkHead() - CONFIRMATION_DEPTH);
  }

  private long highestNetworkHead() {
    return highestNetworkHead.accumulateAndGet(networkHead.getAsLong(), Math::max);
  }

  @Override
  public void close() {
    // drains queued history writes before the storage they write to closes
    trieLogManager.unsubscribe(historySubscription);
    historyWriter.close();
    worldStateKeyValueStorage.unSubscribe(storageSubscription);
    archiveTrieNodeStrategy.ifPresent(ArchiveTrieNodeStrategy::close);
    super.close();
  }

  @Override
  public Optional<MutableWorldState> getWorldState(final WorldStateQueryParams queryParams) {
    if (isServedFromHistory(queryParams)) {
      final BlockHeader header = queryParams.getBlockHeader();
      // no consistent view of history is no answer, rather than a wrong one
      return openHistory(header.getNumber()).map(storage -> historyWorldState(storage, header));
    }
    return super.getWorldState(queryParams);
  }

  private boolean isServedFromHistory(final WorldStateQueryParams queryParams) {
    final BlockHeader header = queryParams.getBlockHeader();
    if (header == null
        || queryParams.shouldWorldStateUpdateHead()
        || queryParams.getBlockAccessListOverlay().isPresent()) {
      return false;
    }
    final long head = blockchain.getChainHeadHeader().getNumber();
    final long maxLayers = trieLogManager.getMaxLayersToLoad();
    final boolean insideWindow = head - header.getNumber() < maxLayers;
    // A block run on a view without a trie computes the wrong state root, and block validation
    // asks for the parent of a sibling payload this way. Inside Bonsai's window it has a real
    // trie, from a cached layer or a trie log roll.
    if (insideWindow && !historyHasTrie()) {
      return false;
    }
    // a recent block's state held in memory is cheaper than history; the cache keeps one block
    // more than Bonsai serves
    final boolean cached = worldStateCacheManager.contains(header.getBlockHash()) && insideWindow;
    return header.getNumber() < head
        && !cached
        // history holds canonical blocks only, read against a head state at the chain head
        && isCanonicalBlock(header)
        && worldStateKeyValueStorage
            .getWorldStateBlockHash()
            .filter(blockchain.getChainHeadHash()::equals)
            .isPresent();
  }

  // history holds values only until node history can be read
  private boolean historyHasTrie() {
    return false;
  }

  private MutableWorldState historyWorldState(
      final ArchiveHistoricalStorage storage, final BlockHeader header) {
    final BonsaiWorldState worldState =
        new BonsaiWorldState(
            storage,
            NoOpBonsaiCachedMerkleTrieLoader.INSTANCE,
            worldStateCacheManager,
            trieLogManager,
            evmConfiguration,
            historyWorldStateConfig,
            codeCache);
    worldState.resetWorldStateTo(header);
    // frozen, so a block run on it keeps only its trie log. The layer holds the storage open, which
    // is then closed with it.
    worldState.freezeStorage();
    try {
      storage.close();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
    return worldState;
  }

  /**
   * A view of the state at {@code block} on a snapshot that holds the head and the history of every
   * block after {@code block} up to that head, so a block landing mid read can't leak into it.
   * Empty when history below the block is not kept, or is still being written.
   */
  private Optional<ArchiveHistoricalStorage> openHistory(final long block) {
    // a reorg moves the head through several states, so look again for a while if it moves
    final long deadline = System.nanoTime() + HISTORY_WAIT.toNanos();
    long remaining;
    while ((remaining = deadline - System.nanoTime()) > 0) {
      final BlockHeader head = blockchain.getChainHeadHeader();
      if (!historyWriter
          .coverage()
          .awaitWritesAfter(block, head.getNumber(), Duration.ofNanos(remaining))) {
        break;
      }
      final ArchiveHistoricalStorage storage =
          new ArchiveHistoricalStorage(
              worldStateKeyValueStorage,
              ((SnappableKeyValueStorage) worldStateKeyValueStorage.getComposedWorldStateStorage())
                  .takeSnapshot(),
              block,
              blockchain::getBlockHashByNumber,
              historyTags);
      if (storage.getWorldStateBlockHash().filter(head.getBlockHash()::equals).isPresent()) {
        return Optional.of(storage);
      }
      // the head moved after it was read: look again
      closeQuietly(storage);
    }
    LOG.debug("History after block {} is not kept or not written yet", block);
    return Optional.empty();
  }

  private static void closeQuietly(final AutoCloseable closeable) {
    try {
      closeable.close();
    } catch (final Exception e) {
      LOG.debug("Closing history snapshot failed", e);
    }
  }

  @Override
  public boolean isWorldStateAvailable(final Hash rootHash, final Hash blockHash) {
    return super.isWorldStateAvailable(rootHash, blockHash) || isReadableFromHistory(blockHash);
  }

  private boolean isReadableFromHistory(final Hash blockHash) {
    return blockchain
        .getBlockHeader(blockHash)
        .filter(this::isCanonicalBlock)
        .filter(header -> header.getNumber() <= blockchain.getChainHeadHeader().getNumber())
        .filter(header -> historyWriter.coverage().hasStateAt(header.getNumber()))
        .isPresent();
  }

  @Override
  public <U> Optional<U> getAccountProof(
      final BlockHeader blockHeader,
      final Address accountAddress,
      final List<UInt256> accountStorageKeys,
      final Function<Optional<WorldStateProof>, ? extends Optional<U>> mapper) {
    final long blockNumber = blockHeader.getNumber();
    final Optional<ArchivedBlock> last = archiveHistoryStore.getArchivedBlock();
    // Archived nodes are the canonical chain's, so a fork block at an archived height isn't served.
    // Nodes are hash checked on read, so a reorg past the archive fails rather than misleads.
    if (last.filter(archived -> blockNumber <= archived.number()).isEmpty()
        || !isCanonicalBlock(blockHeader)) {
      return super.getAccountProof(blockHeader, accountAddress, accountStorageKeys, mapper);
    }
    final WorldStateStorageCoordinator coordinator =
        new BonsaiArchiveReadWorldStateStorageCoordinator(
            archiveReadStorage, archiveHistoryReader, blockNumber);
    final WorldStateProofProvider proofProvider = new WorldStateProofProvider(coordinator);
    return mapper.apply(
        proofProvider.getAccountProof(
            blockHeader.getStateRoot(),
            blockHeader.getBlockHash(),
            accountAddress,
            accountStorageKeys));
  }

  private boolean isCanonicalBlock(final BlockHeader blockHeader) {
    return blockchain
        .getBlockHashByNumber(blockHeader.getNumber())
        .filter(blockHeader.getBlockHash()::equals)
        .isPresent();
  }
}
