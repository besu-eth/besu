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
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage.WORLD_BLOCK_HASH_KEY;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveHistoricalStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiSnapshotWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.flat.BonsaiFullFlatDbStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.worldstate.ImmutableDataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ImmutableExtraStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class BonsaiArchiveWorldStateProviderTest {

  private static final String FLAT_COVERAGE = "archive-flat-coverage-1";
  private static final String NODE_COVERAGE = "archive-node-coverage-1";
  private static final long MAX_LAYERS = 512L;
  private static final long CHAIN_HEAD = 10000L;

  private Blockchain blockchain;
  private BlockHeader chainHeadHeader;
  private BonsaiArchiveWorldStateProvider provider;
  private BonsaiWorldStateKeyValueStorage worldStateStorage;
  // history starts at this block and runs to the head
  private long coverageFloor = 1;
  private long nodeCoverageFloor = 1;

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
  void historyViewHasATrieWithProofsOn() {
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);
    final BlockHeader past = canonicalPastBlock(5);

    final BonsaiWorldState worldState =
        (BonsaiWorldState)
            proofsProvider
                .getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(past))
                .orElseThrow();

    assertThat(worldState.isTrieDisabled()).isFalse();
    proofsProvider.close();
  }

  @Test
  void uncachedParentInsideTheWindowIsServedFromHistoryWithProofsOn() {
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);
    final BlockHeader parent = canonicalPastBlock(CHAIN_HEAD - 1);

    final BonsaiWorldState worldState =
        (BonsaiWorldState)
            proofsProvider
                .getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(parent))
                .orElseThrow();

    assertThat(
            ((BonsaiSnapshotWorldStateKeyValueStorage) worldState.getWorldStateStorage())
                .getParentWorldStateStorage())
        .isInstanceOf(ArchiveHistoricalStorage.class);
    proofsProvider.close();
  }

  @Test
  void aBlockWithValueHistoryButNoNodeHistoryIsNotServedWithProofsOn() {
    nodeCoverageFloor = 5;
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);
    final BlockHeader covered = canonicalPastBlock(4);
    final BlockHeader uncovered = canonicalPastBlock(3);

    assertThat(proofsProvider.isWorldStateAvailable(covered.getStateRoot(), covered.getHash()))
        .isTrue();
    assertThat(
            proofsProvider.getWorldState(
                WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(covered)))
        .isPresent();
    assertThat(proofsProvider.isWorldStateAvailable(uncovered.getStateRoot(), uncovered.getHash()))
        .isFalse();
    assertThat(
            proofsProvider.getWorldState(
                WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(uncovered)))
        .isEmpty();
    proofsProvider.close();
  }

  @Test
  void clearingTheWorldStateDropsValueAndNodeHistory() {
    final BonsaiArchiveWorldStateProvider proofsProvider = createProvider(true);

    worldStateStorage.clear();

    assertThat(storedFloor(FLAT_COVERAGE)).isEqualTo(CHAIN_HEAD + 1);
    assertThat(storedFloor(NODE_COVERAGE)).isEqualTo(CHAIN_HEAD + 1);
    proofsProvider.close();
  }

  private long storedFloor(final String coverage) {
    return worldStateStorage
        .getComposedWorldStateStorage()
        .get(ACCOUNT_INFO_STATE_ARCHIVE, coverage.getBytes(StandardCharsets.UTF_8))
        .map(value -> Bytes.wrap(value).getLong(0))
        .orElseThrow();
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

  private void canonical(final BlockHeader header) {
    when(blockchain.getBlockHashByNumber(header.getNumber()))
        .thenReturn(Optional.of(header.getHash()));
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
    tx.put(
        TRIE_BRANCH_STORAGE,
        WORLD_BLOCK_HASH_KEY,
        chainHeadHeader.getHash().getBytes().toArrayUnsafe());
    // the floor and the last block seen of each history, with no block pending
    Map.of(FLAT_COVERAGE, coverageFloor, NODE_COVERAGE, nodeCoverageFloor)
        .forEach(
            (key, floor) ->
                tx.put(
                    ACCOUNT_INFO_STATE_ARCHIVE,
                    key.getBytes(StandardCharsets.UTF_8),
                    Bytes.concatenate(Bytes.ofUnsignedLong(floor), Bytes.ofUnsignedLong(CHAIN_HEAD))
                        .toArrayUnsafe()));
    tx.commit();

    return new BonsaiArchiveWorldStateProvider(
        worldStateStorage,
        blockchain,
        config,
        null,
        null,
        EvmConfiguration.DEFAULT,
        new BonsaiCodeCache(),
        Optional.empty(),
        () -> Executors.newFixedThreadPool(2),
        Executors.newFixedThreadPool(2));
  }
}
