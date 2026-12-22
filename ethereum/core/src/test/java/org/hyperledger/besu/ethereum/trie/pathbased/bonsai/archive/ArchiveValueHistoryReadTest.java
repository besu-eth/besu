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

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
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
import org.hyperledger.besu.ethereum.trie.forest.ForestWorldStateArchive;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveHistoricalStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiSnapshotWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.worldstate.ImmutableDataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ImmutableExtraStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Builds chains in a Forest archive and in the Bonsai archive from the same changes, then checks
 * that every past block reads the same values in both.
 */
class ArchiveValueHistoryReadTest {
  private static final long MAX_LAYERS = 2;
  private static final Address A = address(0xa1);
  private static final Address B = address(0xb2);
  private static final Address C = address(0xc3);
  private static final List<Address> ADDRESSES = List.of(A, B, C);
  private static final int SLOTS = 4;

  private final Map<Hash, BlockHeader> headers = new HashMap<>();
  private final Map<Long, Hash> canonical = new HashMap<>();
  private long head;

  private Blockchain blockchain;
  private ForestWorldStateArchive forest;
  private BonsaiArchiveWorldStateProvider provider;

  @BeforeEach
  void setUp() {
    blockchain = mock(Blockchain.class);
    when(blockchain.getBlockHeader(org.mockito.ArgumentMatchers.any(Hash.class)))
        .thenAnswer(inv -> Optional.ofNullable(headers.get(inv.<Hash>getArgument(0))));
    when(blockchain.getBlockHashByNumber(org.mockito.ArgumentMatchers.anyLong()))
        .thenAnswer(inv -> Optional.ofNullable(canonical.get(inv.<Long>getArgument(0))));
    when(blockchain.getChainHeadHash()).thenAnswer(inv -> canonical.get(head));
    when(blockchain.getChainHeadHeader()).thenAnswer(inv -> headers.get(canonical.get(head)));
    when(blockchain.getChainHeadBlockNumber()).thenAnswer(inv -> head);

    forest = InMemoryKeyValueStorageProvider.createInMemoryWorldStateArchive();
    final var config =
        ImmutableDataStorageConfiguration.builder()
            .dataStorageFormat(DataStorageFormat.X_BONSAI_ARCHIVE)
            .extraStorageConfiguration(
                ImmutableExtraStorageConfiguration.builder().maxLayersToLoad(MAX_LAYERS).build())
            .build();
    final BonsaiWorldStateKeyValueStorage storage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(), new NoOpMetricsSystem(), config);
    provider =
        new BonsaiArchiveWorldStateProvider(
            storage,
            blockchain,
            config,
            new BonsaiCachedMerkleTrieLoader(new NoOpMetricsSystem()),
            null,
            EvmConfiguration.DEFAULT,
            new BonsaiCodeCache(),
            new NoOpMetricsSystem(),
            Optional.empty(),
            () -> {
              throw new IllegalStateException("no proofs");
            },
            Executors.newFixedThreadPool(2),
            GenesisConfig.fromConfig("{\"config\":{}}").getConfigOptions(),
            () -> 0L);
  }

  @AfterEach
  void tearDown() {
    provider.close();
  }

  @Test
  void everyPastBlockReadsLikeForest() {
    chainOf(8, 0);

    assertAllBlocksMatchForest();
  }

  @Test
  void aPastBlockIsServedFromHistory() {
    chainOf(8, 0);

    final MutableWorldState state = pastState(2).orElseThrow();

    final BonsaiWorldState bonsai = (BonsaiWorldState) state;
    assertThat(
            ((BonsaiSnapshotWorldStateKeyValueStorage) bonsai.getWorldStateStorage())
                .getParentWorldStateStorage())
        .isInstanceOf(ArchiveHistoricalStorage.class);
    assertThat(bonsai.isTrieDisabled()).isTrue();
  }

  @Test
  void aReorgLeavesOnlyTheCanonicalChainVisible() {
    chainOf(7, 0);
    final long fork = 3;
    // blocks 4 to 8 on another fork, longer than the first
    final Hash forkPoint = canonical.get(fork);
    final Map<Long, Hash> original = new HashMap<>(canonical);
    long parent = fork;
    Hash parentHash = forkPoint;
    for (long number = fork + 1; number <= 8; number++) {
      parentHash = addBlock(headers.get(parentHash), 1, number).getHash();
      canonical.put(number, parentHash);
      head = number;
      parent = number;
    }
    assertThat(parent).isEqualTo(8);
    assertThat(canonical.get(5L)).isNotEqualTo(original.get(5L));

    assertAllBlocksMatchForest();
    // the abandoned fork's rows are still there, under their own hash tags
    final Bytes accountKey = Hash.hash(A.getBytes()).getBytes();
    final long rowsAtHeightFive =
        provider
            .getWorldStateKeyValueStorage()
            .getComposedWorldStateStorage()
            .streamKeys(ACCOUNT_INFO_STATE_ARCHIVE)
            .filter(k -> k.length == 44)
            .filter(k -> Bytes.wrap(k, 32, 8).toLong() == 5)
            .filter(k -> Bytes.wrap(k, 0, 32).equals(accountKey))
            .count();
    assertThat(rowsAtHeightFive).isEqualTo(2);
  }

  @Test
  void aBlockNotOnTheCanonicalChainIsNotServedFromHistory() {
    chainOf(8, 0);
    final BlockHeader sibling = addBlock(headers.get(canonical.get(2L)), 1, 3);

    assertThat(
            provider.getWorldState(
                WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(sibling)))
        .isEmpty();
  }

  @Test
  void theHeadIsServedByTheHeadState() {
    chainOf(4, 0);

    final BonsaiWorldState state =
        (BonsaiWorldState)
            provider
                .getWorldState(
                    WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(
                        headers.get(canonical.get(head))))
                .orElseThrow();

    assertThat(
            ((BonsaiSnapshotWorldStateKeyValueStorage) state.getWorldStateStorage())
                .getParentWorldStateStorage())
        .isNotInstanceOf(ArchiveHistoricalStorage.class);
  }

  @Test
  void clearingTheWorldStateDropsItsHistoryButClearingTrieLogsDoesNot() {
    chainOf(8, 0);
    final BlockHeader past = headers.get(canonical.get(2L));
    final BonsaiWorldStateKeyValueStorage storage = provider.getWorldStateKeyValueStorage();

    storage.clearTrieLog();
    assertThat(provider.isWorldStateAvailable(past.getStateRoot(), past.getHash())).isTrue();

    storage.clear();
    assertThat(provider.isWorldStateAvailable(past.getStateRoot(), past.getHash())).isFalse();
  }

  private Optional<MutableWorldState> pastState(final long number) {
    return provider.getWorldState(
        WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(
            headers.get(canonical.get(number))));
  }

  private void assertAllBlocksMatchForest() {
    for (long number = 0; number < head; number++) {
      final BlockHeader header = headers.get(canonical.get(number));
      final MutableWorldState bonsai = pastState(number).orElseThrow();
      final MutableWorldState expected =
          forest
              .getWorldState(
                  WorldStateQueryParams.withStateRootAndBlockHashAndNoUpdateNodeHead(
                      header.getStateRoot(), header.getHash()))
              .orElseThrow();
      for (final Address address : ADDRESSES) {
        assertSameAccount(number, address, expected.get(address), bonsai.get(address));
      }
      closeQuietly(bonsai);
    }
  }

  private static void closeQuietly(final AutoCloseable closeable) {
    try {
      closeable.close();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static void assertSameAccount(
      final long block, final Address address, final Account expected, final Account actual) {
    final String where = "block " + block + " account " + address;
    assertThat(actual == null).as(where + " exists").isEqualTo(expected == null);
    if (expected == null) {
      return;
    }
    assertThat(actual.getNonce()).as(where + " nonce").isEqualTo(expected.getNonce());
    assertThat(actual.getBalance()).as(where + " balance").isEqualTo(expected.getBalance());
    for (int slot = 0; slot < SLOTS; slot++) {
      assertThat(actual.getStorageValue(UInt256.valueOf(slot)))
          .as(where + " slot " + slot)
          .isEqualTo(expected.getStorageValue(UInt256.valueOf(slot)));
    }
  }

  // A canonical chain of blocks 0 to last, each changing some accounts and slots
  private void chainOf(final long last, final int variant) {
    BlockHeader parent = null;
    for (long number = 0; number <= last; number++) {
      parent = addBlock(parent, variant, number);
      canonical.put(number, parent.getHash());
      head = number;
    }
  }

  // Applies the changes of block `number` to the parent's state in both archives
  private BlockHeader addBlock(final BlockHeader parent, final int variant, final long number) {
    final Consumer<WorldUpdater> changes = changesOf(number, variant);

    final MutableWorldState forestState =
        parent == null
            ? forest.getWorldState()
            : forest
                .getWorldState(
                    WorldStateQueryParams.withStateRootAndBlockHashAndNoUpdateNodeHead(
                        parent.getStateRoot(), parent.getHash()))
                .orElseThrow();
    final WorldUpdater forestUpdater = forestState.updater();
    changes.accept(forestUpdater);
    forestUpdater.commit();
    forestState.persist(null);
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .number(number)
            .parentHash(parent == null ? Hash.ZERO : parent.getHash())
            .stateRoot(forestState.rootHash())
            .extraData(Bytes.of(variant))
            .buildHeader();
    headers.put(header.getHash(), header);

    final MutableWorldState bonsai =
        parent == null
            ? provider.getWorldState()
            : provider
                .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(parent))
                .orElseThrow();
    final WorldUpdater updater = bonsai.updater();
    changes.accept(updater);
    updater.commit();
    bonsai.persist(header);
    return header;
  }

  private static Consumer<WorldUpdater> changesOf(final long number, final int variant) {
    return updater -> {
      final long salt = number * 10 + variant;
      if (number == 0) {
        for (final Address address : ADDRESSES) {
          final MutableAccount account = updater.createAccount(address, 1, Wei.of(100));
          account.setStorageValue(UInt256.ZERO, UInt256.valueOf(7));
        }
        return;
      }
      final MutableAccount a = updater.getOrCreate(A);
      a.setBalance(Wei.of(100 + salt));
      a.setStorageValue(UInt256.valueOf(number % SLOTS), UInt256.valueOf(salt + 1));
      // a slot cleared, then another set again
      if (number % 3 == 0) {
        a.setStorageValue(UInt256.ZERO, UInt256.ZERO);
      }
      // B changes every other block, and only its nonce, so most blocks leave it unchanged
      if (number % 2 == 0) {
        updater.getOrCreate(B).setNonce(number);
      }
      // C is deleted at block 4 and created again at block 6
      if (number == 4) {
        updater.deleteAccount(C);
      } else if (number == 6) {
        updater.createAccount(C, 1, Wei.of(5)).setStorageValue(UInt256.ONE, UInt256.valueOf(9));
      }
    };
  }

  private static Address address(final int seed) {
    return Address.fromHexString(String.format("0x%040x", seed));
  }
}
