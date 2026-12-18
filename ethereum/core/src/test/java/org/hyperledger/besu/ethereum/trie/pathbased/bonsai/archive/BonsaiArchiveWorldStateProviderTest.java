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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.BonsaiArchiveWorldStateProvider.CONFIRMATION_DEPTH;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage.WORLD_BLOCK_HASH_KEY;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveHistoricalStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryStore;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryStore.ArchivedBlock;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveTrieNodeCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiSnapshotWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.flat.BonsaiFullFlatDbStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.patricia.SimpleMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.worldstate.ImmutableDataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ImmutableExtraStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class BonsaiArchiveWorldStateProviderTest {

  private static final long MAX_LAYERS = 512L;
  private static final long CHAIN_HEAD = 10000L;

  private Blockchain blockchain;
  private BlockHeader chainHeadHeader;
  private BonsaiArchiveWorldStateProvider provider;
  private BonsaiWorldStateKeyValueStorage worldStateStorage;
  private Long seededProgress;
  // history starts at this block and runs to the head
  private long coverageFloor = 1;
  private boolean seedWorldStateBlockHash = true;
  private String genesisConfig = "{\"config\":{}}";
  private LongSupplier networkHead = () -> CHAIN_HEAD;
  private Supplier<ExecutorService> capturePool = () -> Executors.newFixedThreadPool(2);

  @BeforeEach
  void setup() {
    blockchain = mock(Blockchain.class);
    chainHeadHeader = new BlockHeaderTestFixture().number(CHAIN_HEAD).buildHeader();
    when(blockchain.getChainHeadHeader()).thenReturn(chainHeadHeader);
    when(blockchain.getChainHeadBlockNumber()).thenReturn(CHAIN_HEAD);
    when(blockchain.getChainHeadHash()).thenReturn(chainHeadHeader.getHash());
    when(blockchain.getBlockHeader(chainHeadHeader.getHash()))
        .thenReturn(Optional.of(chainHeadHeader));

    provider = createProvider();
  }

  @Test
  void pastBlockWithHistoryIsServedFromHistoryWithoutTrie() {
    final BlockHeader past = canonicalPastBlock(5);

    final var result =
        provider.getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(past));

    assertThat(result).isPresent();
    final BonsaiWorldState worldState = (BonsaiWorldState) result.get();
    assertThat(
            ((BonsaiSnapshotWorldStateKeyValueStorage) worldState.getWorldStateStorage())
                .getParentWorldStateStorage())
        .isInstanceOf(ArchiveHistoricalStorage.class);
    assertThat(worldState.isTrieDisabled()).isTrue();
  }

  @Test
  void uncachedParentInsideTheWindowIsLeftToBonsaiWhileProofsAreOff() {
    final BlockHeader parent = canonicalPastBlock(CHAIN_HEAD - 1);

    // Bonsai's roll runs (and finds no trie log here); a value-only history view would not
    assertThatThrownBy(
            () ->
                provider.getWorldState(
                    WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(parent)))
        .isInstanceOf(MerkleTrieException.class)
        .hasStackTraceContaining("rollFullWorldStateToBlockHash");
  }

  @Test
  void pastBlockBelowTheCoverageFloorIsNotServed() {
    setCoverageStart(10);
    final BlockHeader below = canonicalPastBlock(8);
    final BlockHeader atFloor = canonicalPastBlock(9);

    assertThat(
            provider.getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(below)))
        .isEmpty();
    assertThat(
            provider.getWorldState(
                WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(atFloor)))
        .isPresent();
  }

  @Test
  void pastBlockOffTheCanonicalChainIsNotServed() {
    final BlockHeader fork =
        new BlockHeaderTestFixture().number(5).extraData(Bytes.of(9)).buildHeader();
    canonicalPastBlock(5);

    assertThat(
            provider.getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(fork)))
        .isEmpty();
  }

  @Test
  void worldStateIsAvailableByCoverage() {
    setCoverageStart(10);
    final BlockHeader below = canonicalPastBlock(8);
    final BlockHeader atFloor = canonicalPastBlock(9);
    final BlockHeader unknown = new BlockHeaderTestFixture().number(11).buildHeader();

    assertThat(provider.isWorldStateAvailable(below.getStateRoot(), below.getHash())).isFalse();
    assertThat(provider.isWorldStateAvailable(atFloor.getStateRoot(), atFloor.getHash())).isTrue();
    assertThat(provider.isWorldStateAvailable(unknown.getStateRoot(), unknown.getHash())).isFalse();
  }

  @Test
  void historyViewIsTrieDisabledWithProofsOn() {
    seededProgress = 4L;
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);
    final BlockHeader past = canonicalPastBlock(5);

    final BonsaiWorldState worldState =
        (BonsaiWorldState)
            proofsProvider
                .getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(past))
                .orElseThrow();

    assertThat(worldState.isTrieDisabled()).isTrue();
    proofsProvider.close();
  }

  private void setCoverageStart(final long block) {
    coverageFloor = block;
    provider.close();
    provider = createProvider();
  }

  private BlockHeader canonicalPastBlock(final long number) {
    final BlockHeader header = new BlockHeaderTestFixture().number(number).buildHeader();
    canonical(header);
    when(blockchain.getBlockHeader(header.getHash())).thenReturn(Optional.of(header));
    return header;
  }

  @Test
  void recentQuery_returnsBonsaiWorldStateBackedByMainStorage() {
    final var result =
        provider.getWorldState(
            WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(chainHeadHeader));

    assertThat(result).isPresent();
    final BonsaiWorldState worldState = (BonsaiWorldState) result.get();
    assertThat(worldState.getWorldStateStorage().getFlatDbStrategy())
        .isInstanceOf(BonsaiFullFlatDbStrategy.class);
  }

  @Test
  void headUpdateQuery_returnsBonsaiWorldStateBackedByMainStorage() {
    final var result =
        provider.getWorldState(
            WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(chainHeadHeader));

    assertThat(result).isPresent();
    final BonsaiWorldState worldState = (BonsaiWorldState) result.get();
    assertThat(worldState.getWorldStateStorage().getFlatDbStrategy())
        .isInstanceOf(BonsaiFullFlatDbStrategy.class);
  }

  @Test
  void archiveProof_failurePropagates() {
    final long queryBlockNumber = CHAIN_HEAD - MAX_LAYERS - 1;
    final BlockHeader historicalHeader =
        new BlockHeaderTestFixture().number(queryBlockNumber).buildHeader();
    final var liveStorage = worldStateStorage.getComposedWorldStateStorage();
    final var tx = liveStorage.startTransaction();
    new ArchiveNodeHistoryStore(liveStorage)
        .saveArchiveProgress(
            tx, new ArchivedBlock(queryBlockNumber, historicalHeader.getBlockHash()));
    tx.commit();
    when(blockchain.getBlockHashByNumber(queryBlockNumber))
        .thenReturn(Optional.of(historicalHeader.getBlockHash()));

    final RuntimeException failure = new RuntimeException("proof failure");
    assertThatThrownBy(
            () ->
                provider.getAccountProof(
                    historicalHeader,
                    Address.ZERO,
                    List.of(),
                    proof -> {
                      throw failure;
                    }))
        .isSameAs(failure);
  }

  @Test
  void archiveProof_blockBelowCoverageIsServedFromArchive() {
    final long queryBlockNumber = CHAIN_HEAD - MAX_LAYERS - 1;
    final BlockHeader historicalHeader =
        new BlockHeaderTestFixture().number(queryBlockNumber).buildHeader();
    archiveThrough(new BlockHeaderTestFixture().number(queryBlockNumber + 1).buildHeader());
    canonical(historicalHeader);

    final RuntimeException served = new RuntimeException("served from archive");
    assertThatThrownBy(
            () ->
                provider.getAccountProof(
                    historicalHeader,
                    Address.ZERO,
                    List.of(),
                    proof -> {
                      throw served;
                    }))
        .isSameAs(served);
  }

  @Test
  void archiveProof_blockAboveCoverageFallsBackToRollback() {
    final long queryBlockNumber = CHAIN_HEAD - MAX_LAYERS - 1;
    final BlockHeader historicalHeader =
        new BlockHeaderTestFixture().number(queryBlockNumber).buildHeader();
    archiveThrough(new BlockHeaderTestFixture().number(queryBlockNumber - 1).buildHeader());

    // The archived path would run the mapper; the rollback fallback can't reach this block.
    final Optional<Object> result =
        provider.getAccountProof(
            historicalHeader,
            Address.ZERO,
            List.of(),
            proof -> {
              throw new AssertionError("archived proof served past coverage");
            });

    assertThat(result).isEmpty();
  }

  @Test
  void archiveProof_provesAccountFromArchivedRoot() {
    final BlockHeader header = archiveSingleAccountRoot(Wei.of(7));

    assertThat(provider.getAccountProof(header, Address.ZERO, List.of(), proof -> proof))
        .hasValueSatisfying(
            proof ->
                assertThat(proof.getStateTrieAccountValue())
                    .hasValueSatisfying(
                        account -> assertThat(account.getBalance()).isEqualTo(Wei.of(7))));
  }

  @Test
  void archiveProof_reorgPastTheArchiveFails() {
    final BlockHeader archived = archiveSingleAccountRoot(Wei.of(7));
    // the canonical block at the archived height after a reorg the archive missed
    final BlockHeader reorged =
        new BlockHeaderTestFixture()
            .number(archived.getNumber())
            .stateRoot(Hash.hash(Bytes.of(1)))
            .buildHeader();
    canonical(reorged);

    assertThatThrownBy(
            () -> provider.getAccountProof(reorged, Address.ZERO, List.of(), proof -> proof))
        .isInstanceOf(MerkleTrieException.class);
  }

  // Archives a one-account world state as the canonical block below the head's trie-log window.
  private BlockHeader archiveSingleAccountRoot(final Wei balance) {
    final SimpleMerklePatriciaTrie<Bytes32, Bytes> trie = new SimpleMerklePatriciaTrie<>(b -> b);
    final Bytes account =
        RLP.encode(
            new PatriciaTrieAccountValue(0, balance, Hash.EMPTY_TRIE_HASH, Hash.EMPTY)::writeTo);
    final Bytes32 key = Bytes32.wrap(Address.ZERO.addressHash().getBytes());
    trie.put(key, account);
    // a single-leaf trie's root is the only node in the proof
    final Bytes rootNode = trie.getValueWithProof(key).getProofRelatedNodes().getFirst();
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .number(CHAIN_HEAD - MAX_LAYERS - 1)
            .stateRoot(Hash.wrap(trie.getRootHash()))
            .buildHeader();
    final var liveStorage = worldStateStorage.getComposedWorldStateStorage();
    final var tx = liveStorage.startTransaction();
    final ArchiveNodeHistoryStore historyStore = new ArchiveNodeHistoryStore(liveStorage);
    historyStore.putEncoded(
        tx,
        ArchiveNodeKey.historyKey(ArchiveNodeKey.account(Bytes.EMPTY), header.getNumber()),
        ArchiveNodeHistoryStore.encodeStoredValue(0, ArchiveTrieNodeCodec.encodeFull(rootNode)));
    historyStore.saveArchiveProgress(tx, new ArchivedBlock(header.getNumber(), header.getHash()));
    tx.commit();
    canonical(header);
    return header;
  }

  private void archiveThrough(final BlockHeader last) {
    final var liveStorage = worldStateStorage.getComposedWorldStateStorage();
    final var tx = liveStorage.startTransaction();
    new ArchiveNodeHistoryStore(liveStorage)
        .saveArchiveProgress(tx, new ArchivedBlock(last.getNumber(), last.getHash()));
    tx.commit();
    canonical(last);
  }

  private void canonical(final BlockHeader header) {
    when(blockchain.getBlockHashByNumber(header.getNumber()))
        .thenReturn(Optional.of(header.getHash()));
  }

  @Test
  void archiveProof_forkBlockAtArchivedHeightIsNotServedFromArchive() {
    final long queryBlockNumber = CHAIN_HEAD - MAX_LAYERS - 1;
    final BlockHeader fork =
        new BlockHeaderTestFixture().number(queryBlockNumber).extraData(Bytes.of(9)).buildHeader();
    archiveThrough(new BlockHeaderTestFixture().number(queryBlockNumber + 1).buildHeader());
    canonical(new BlockHeaderTestFixture().number(queryBlockNumber).buildHeader());

    // The archived path would run the mapper; the rollback fallback can't reach this block.
    final Optional<Object> result =
        provider.getAccountProof(
            fork,
            Address.ZERO,
            List.of(),
            proof -> {
              throw new AssertionError("canonical archived proof served for a fork block");
            });

    assertThat(result).isEmpty();
  }

  @Test
  void archiveProof_servedWhileLastArchivedBlockIsNotAppendedYet() {
    final long queryBlockNumber = CHAIN_HEAD - MAX_LAYERS - 1;
    final BlockHeader historicalHeader =
        new BlockHeaderTestFixture().number(queryBlockNumber).buildHeader();
    // a block is archived with its world state, before it's appended to the chain
    final BlockHeader archivedNotAppended =
        new BlockHeaderTestFixture().number(CHAIN_HEAD + 1).buildHeader();
    final var liveStorage = worldStateStorage.getComposedWorldStateStorage();
    final var tx = liveStorage.startTransaction();
    new ArchiveNodeHistoryStore(liveStorage)
        .saveArchiveProgress(
            tx, new ArchivedBlock(archivedNotAppended.getNumber(), archivedNotAppended.getHash()));
    tx.commit();
    when(blockchain.getBlockHashByNumber(archivedNotAppended.getNumber()))
        .thenReturn(Optional.empty());
    canonical(historicalHeader);

    final RuntimeException served = new RuntimeException("served from archive");
    assertThatThrownBy(
            () ->
                provider.getAccountProof(
                    historicalHeader,
                    Address.ZERO,
                    List.of(),
                    proof -> {
                      throw served;
                    }))
        .isSameAs(served);
  }

  @Test
  void installsInlineStrategyWhenProofsEnabled() {
    seededProgress = 4L;
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);

    assertThat(proofsProvider.getWorldStateKeyValueStorage().getTrieNodeStrategy())
        .isInstanceOf(ArchiveTrieNodeStrategy.class);
    proofsProvider.close();
  }

  @Test
  void closeShutsDownTheCapturePool() {
    seededProgress = 4L;
    final ExecutorService pool = Executors.newFixedThreadPool(2);
    capturePool = () -> pool;
    createProvider(true).close();

    assertThat(pool.isShutdown()).isTrue();
  }

  @Test
  void leavesDefaultStrategyWhenProofsDisabled() {
    assertThat(provider.getWorldStateKeyValueStorage().getTrieNodeStrategy())
        .isInstanceOf(BonsaiTrieNodeStrategy.class);
  }

  @Test
  void everyQbftBlockIsFinal() {
    genesisConfig = "{\"config\":{\"qbft\":{}}}";

    assertThat(createProvider().isFinal(CHAIN_HEAD)).isTrue();
  }

  @Test
  void everyIbft2BlockIsFinal() {
    genesisConfig = "{\"config\":{\"ibft2\":{}}}";

    assertThat(createProvider().isFinal(CHAIN_HEAD)).isTrue();
  }

  @Test
  void bftBlocksFollowTheDepthOnceTheChainMovesToPos() {
    genesisConfig = "{\"config\":{\"qbft\":{},\"terminalTotalDifficulty\":100}}";

    assertThat(createProvider().isFinal(CHAIN_HEAD)).isFalse();
  }

  @Test
  void cliqueBlocksFollowTheDepth() {
    genesisConfig = "{\"config\":{\"clique\":{}}}";

    assertThat(createProvider().isFinal(CHAIN_HEAD)).isFalse();
  }

  @Test
  void withoutFinalizedBlockOnlyBlocksBuriedUnderTheDepthAreFinal() {
    when(blockchain.getFinalized()).thenReturn(Optional.empty());
    networkHead = () -> 1000L;
    final BonsaiArchiveWorldStateProvider depthProvider = createProvider();

    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH)).isTrue();
    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH + 1)).isFalse();
  }

  @Test
  void aDropInTheNetworkHeadDoesNotUnfinalizeBlocks() {
    when(blockchain.getFinalized()).thenReturn(Optional.empty());
    final AtomicLong head = new AtomicLong(1000L);
    networkHead = head::get;
    final BonsaiArchiveWorldStateProvider depthProvider = createProvider();
    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH)).isTrue();

    // every peer drops, so the network head falls back to our own head
    head.set(500L);

    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH)).isTrue();
    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH + 1)).isFalse();
  }

  @Test
  void genesisIsAlwaysFinal() {
    when(blockchain.getFinalized()).thenReturn(Optional.empty());
    networkHead = () -> 1L;
    final BonsaiArchiveWorldStateProvider depthProvider = createProvider();

    assertThat(depthProvider.isFinal(0L)).isTrue();
    assertThat(depthProvider.isFinal(1L)).isFalse();
  }

  @Test
  void isFinalComparesAgainstImportedFinalized() {
    final BlockHeader finalized = new BlockHeaderTestFixture().number(3).buildHeader();
    when(blockchain.getFinalized()).thenReturn(Optional.of(finalized.getHash()));
    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));

    assertThat(provider.isFinal(3)).isTrue();
    assertThat(provider.isFinal(4)).isFalse();
  }

  @Test
  void finalizedWithoutHeaderFallsBackToTheDepth() {
    final Hash finalizedHash = Hash.hash(Bytes.of(3));
    when(blockchain.getFinalized()).thenReturn(Optional.of(finalizedHash));
    when(blockchain.getBlockHeader(finalizedHash)).thenReturn(Optional.empty());
    networkHead = () -> 1000L;
    final BonsaiArchiveWorldStateProvider depthProvider = createProvider();

    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH)).isTrue();
    assertThat(depthProvider.isFinal(1000L - CONFIRMATION_DEPTH + 1)).isFalse();
  }

  @Test
  void startupFailsWhenProofsEnabledPastGenesisWithoutCoverage() {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(5L);

    assertThatThrownBy(() -> createProvider(true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no proof history");
  }

  @Test
  void startupFailsWhenGenesisWasPersistedWithoutProofs() {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(0L);

    assertThatThrownBy(() -> createProvider(true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no proof history");
  }

  @Test
  void startupSucceedsOnFreshChain() {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(0L);
    seedWorldStateBlockHash = false;

    createProvider(true).close();
  }

  @Test
  void startupSucceedsWithCoverageFromGenesis() {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(5L);
    seededProgress = 4L;

    createProvider(true).close();
  }

  @Test
  void startupIgnoresCoverageWhenProofsDisabled() {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(5L);

    createProvider();
  }

  private BonsaiArchiveWorldStateProvider createProvider() {
    return createProvider(false);
  }

  private BonsaiArchiveWorldStateProvider createProvider(final boolean stateProofsEnabled) {
    final var config =
        ImmutableDataStorageConfiguration.builder()
            .dataStorageFormat(DataStorageFormat.X_BONSAI_ARCHIVE)
            .extraStorageConfiguration(
                ImmutableExtraStorageConfiguration.builder()
                    .maxLayersToLoad(MAX_LAYERS)
                    .unstable(
                        ImmutableExtraStorageConfiguration.Unstable.builder()
                            .bonsaiArchiveStateProofsEnabled(stateProofsEnabled)
                            .build())
                    .build())
            .build();
    worldStateStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(), new NoOpMetricsSystem(), config);

    // Seed the chain head block hash so the head world state is cached under it,
    // allowing non-historical queries to find it via worldStateCacheManager.
    final var tx = worldStateStorage.getComposedWorldStateStorage().startTransaction();
    if (seedWorldStateBlockHash) {
      tx.put(
          TRIE_BRANCH_STORAGE,
          WORLD_BLOCK_HASH_KEY,
          chainHeadHeader.getHash().getBytes().toArrayUnsafe());
    }
    tx.put(
        ACCOUNT_INFO_STATE_ARCHIVE,
        "archive-coverage-low".getBytes(StandardCharsets.UTF_8),
        Bytes.ofUnsignedLong(coverageFloor).toArrayUnsafe());
    tx.put(
        ACCOUNT_INFO_STATE_ARCHIVE,
        "archive-coverage-high".getBytes(StandardCharsets.UTF_8),
        Bytes.ofUnsignedLong(CHAIN_HEAD).toArrayUnsafe());
    if (seededProgress != null) {
      new ArchiveNodeHistoryStore(worldStateStorage.getComposedWorldStateStorage())
          .saveArchiveProgress(tx, new ArchivedBlock(seededProgress, Hash.ZERO));
    }
    tx.commit();

    return new BonsaiArchiveWorldStateProvider(
        worldStateStorage,
        blockchain,
        config,
        null,
        null,
        EvmConfiguration.DEFAULT,
        new BonsaiCodeCache(),
        new NoOpMetricsSystem(),
        Optional.empty(),
        capturePool,
        Executors.newFixedThreadPool(2),
        GenesisConfig.fromConfig(genesisConfig).getConfigOptions(),
        networkHead);
  }
}
