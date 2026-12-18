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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.proof.WorldStateProof;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier;
import org.hyperledger.besu.ethereum.trie.forest.ForestWorldStateArchive;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveHistoricalStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiSnapshotWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ImmutableDataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.ImmutableExtraStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * With node history on, builds chains in a Forest archive and in the Bonsai archive from the same
 * changes, then checks that every past block has the same root, values and proofs in both, and that
 * a block can be run on a past state.
 */
class BonsaiArchiveStateProofIntegrationTest {
  private static final long MAX_LAYERS = 2;
  private static final Address A = address(0xa1);
  private static final Address B = address(0xb2);
  private static final Address C = address(0xc3);
  // its hash starts with 0x10, so the rows of the account trie root share a prefix with the rows of
  // its storage trie nodes
  private static final Address D = addressHashedTo0x10();
  private static final List<Address> ADDRESSES = List.of(A, B, C, D);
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
    final var config = config();
    provider =
        newProvider(
            new BonsaiWorldStateKeyValueStorage(
                new InMemoryKeyValueStorageProvider(), new NoOpMetricsSystem(), config));
  }

  private DataStorageConfiguration config() {
    return ImmutableDataStorageConfiguration.builder()
        .dataStorageFormat(DataStorageFormat.X_BONSAI_ARCHIVE)
        .extraStorageConfiguration(
            ImmutableExtraStorageConfiguration.builder()
                .maxLayersToLoad(MAX_LAYERS)
                .unstable(
                    ImmutableExtraStorageConfiguration.Unstable.builder()
                        .bonsaiArchiveStateProofsEnabled(true)
                        .build())
                .build())
        .build();
  }

  private BonsaiArchiveWorldStateProvider newProvider(
      final BonsaiWorldStateKeyValueStorage storage) {
    return new BonsaiArchiveWorldStateProvider(
        storage,
        blockchain,
        config(),
        new BonsaiCachedMerkleTrieLoader(new NoOpMetricsSystem()),
        null,
        EvmConfiguration.DEFAULT,
        new BonsaiCodeCache(),
        Optional.empty(),
        Executors::newSingleThreadExecutor,
        Executors.newSingleThreadExecutor());
  }

  @AfterEach
  void tearDown() {
    provider.close();
  }

  @Test
  void everyPastBlockHasTheForestRootValuesAndProofs() {
    chainOf(8, 0);

    assertAllBlocksMatchForest();
  }

  @Test
  void aPastBlockIsServedFromHistoryWithATrie() {
    chainOf(8, 0);

    final BonsaiWorldState state = (BonsaiWorldState) pastState(2).orElseThrow();

    assertThat(
            ((BonsaiSnapshotWorldStateKeyValueStorage) state.getWorldStateStorage())
                .getParentWorldStateStorage())
        .isInstanceOf(ArchiveHistoricalStorage.class);
    assertThat(state.isTrieDisabled()).isFalse();
    closeQuietly(state);
  }

  @Test
  void proofsAreRightAfterAReorg() {
    chainOf(7, 0);
    // blocks 4 to 8 on another fork, longer than the first
    Hash parentHash = canonical.get(3L);
    for (long number = 4; number <= 8; number++) {
      parentHash = addBlock(headers.get(parentHash), 1, number).getHash();
      canonical.put(number, parentHash);
      head = number;
    }

    assertAllBlocksMatchForest();
  }

  @Test
  void proofsDoNotNeedTheTrieLogs() {
    chainOf(8, 0);
    // trie logs are pruned, or never existed for a block history was written for
    provider.getWorldStateKeyValueStorage().getTrieLogStorage().clear();

    for (long number = 0; number <= 5; number++) {
      final BlockHeader header = headers.get(canonical.get(number));
      for (final Address address : ADDRESSES) {
        assertSameProof(header, address);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSnapSyncedHeadReadsFromThePivotUp(final boolean restartedAfterSync) {
    final long pivot = 4;
    chainOf(pivot, 0);
    // snap sync leaves the head state at the pivot and no history: copy only the head tables
    final BonsaiWorldStateKeyValueStorage synced =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(), new NoOpMetricsSystem(), config());
    final var source = provider.getWorldStateKeyValueStorage().getComposedWorldStateStorage();
    provider.close();
    // the node starts at genesis and syncs from there
    head = 0;
    provider = newProvider(synced);
    for (final SegmentIdentifier segment :
        List.of(
            KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE,
            KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE,
            KeyValueSegmentIdentifier.CODE_STORAGE,
            KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE)) {
      final var tx = synced.getComposedWorldStateStorage().startTransaction();
      try (var rows = source.stream(segment)) {
        rows.forEach(row -> tx.put(segment, row.getKey(), row.getValue()));
      }
      tx.commit();
    }
    head = pivot;
    if (restartedAfterSync) {
      provider.close();
      provider = newProvider(synced);
    } else {
      provider.resetArchiveStateTo(headers.get(canonical.get(pivot)));
    }

    for (long number = pivot + 1; number <= 9; number++) {
      final BlockHeader block = addBlock(headers.get(canonical.get(number - 1)), 0, number);
      canonical.put(number, block.getHash());
      head = number;
    }

    assertBlocksMatchForest(pivot);
    for (long number = 0; number < pivot; number++) {
      final BlockHeader header = headers.get(canonical.get(number));
      assertThat(pastState(number)).as("state at block " + number).isEmpty();
      assertThat(
              provider.<WorldStateProof>getAccountProof(header, A, List.of(), Function.identity()))
          .as("proof at block " + number)
          .isEmpty();
      assertThat(provider.isWorldStateAvailable(header.getStateRoot(), header.getHash()))
          .as("availability of block " + number)
          .isFalse();
    }
  }

  @Test
  void aSiblingBlockRunOnAHistoryViewHasTheRightStateRoot() {
    chainOf(8, 0);
    final BlockHeader parent = headers.get(canonical.get(3L));

    // the parent is below the window and not cached, so it is read from history
    final BlockHeader sibling = addBlockOnPastState(parent, 1, 4);

    assertThat(sibling.getHash()).isNotEqualTo(canonical.get(4L));
    // the sibling left no trace on what is canonical
    assertAllBlocksMatchForest();
  }

  private Optional<MutableWorldState> pastState(final long number) {
    return provider.getWorldState(
        WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(
            headers.get(canonical.get(number))));
  }

  private void assertAllBlocksMatchForest() {
    assertBlocksMatchForest(0);
  }

  private void assertBlocksMatchForest(final long first) {
    for (long number = first; number <= head; number++) {
      final BlockHeader header = headers.get(canonical.get(number));
      final MutableWorldState bonsai = pastState(number).orElseThrow();
      final MutableWorldState expected =
          forest
              .getWorldState(
                  WorldStateQueryParams.withStateRootAndBlockHashAndNoUpdateNodeHead(
                      header.getStateRoot(), header.getHash()))
              .orElseThrow();
      assertThat(bonsai.rootHash())
          .as("block " + number + " root")
          .isEqualTo(header.getStateRoot());
      for (final Address address : ADDRESSES) {
        assertSameAccount(number, address, expected.get(address), bonsai.get(address));
        assertSameProof(header, address);
      }
      closeQuietly(bonsai);
    }
  }

  private void assertSameProof(final BlockHeader header, final Address address) {
    final List<UInt256> slots = new ArrayList<>();
    for (int slot = 0; slot < SLOTS; slot++) {
      slots.add(UInt256.valueOf(slot));
    }
    final WorldStateProof expected =
        forest
            .<WorldStateProof>getAccountProof(header, address, slots, Function.identity())
            .orElseThrow();
    final WorldStateProof actual =
        provider
            .<WorldStateProof>getAccountProof(header, address, slots, Function.identity())
            .orElseThrow(
                () -> new AssertionError("no proof at " + header.getNumber() + " " + address));
    final String where = "block " + header.getNumber() + " account " + address;
    assertThat(actual.getAccountProof()).as(where + " proof").isEqualTo(expected.getAccountProof());
    assertThat(actual.getStateTrieAccountValue())
        .as(where + " value")
        .isEqualTo(expected.getStateTrieAccountValue());
    for (final UInt256 slot : slots) {
      assertThat(actual.getStorageProof(slot))
          .as(where + " slot " + slot)
          .isEqualTo(expected.getStorageProof(slot));
    }
  }

  // Runs the block on the parent's history view, as validating a fork block off a past state does.
  // Persisting checks the root it computes against the one Forest computed for the same changes.
  private BlockHeader addBlockOnPastState(
      final BlockHeader parent, final int variant, final long number) {
    final Consumer<WorldUpdater> changes = changesOf(number, variant);
    final MutableWorldState forestState =
        forest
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
            .parentHash(parent.getHash())
            .stateRoot(forestState.rootHash())
            .extraData(Bytes.of(variant))
            .buildHeader();
    headers.put(header.getHash(), header);

    try (MutableWorldState bonsai =
        provider
            .getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(parent))
            .orElseThrow()) {
      final WorldUpdater updater = bonsai.updater();
      changes.accept(updater);
      updater.commit();
      bonsai.persist(header);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
    return header;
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
      updater
          .getOrCreate(D)
          .setStorageValue(UInt256.valueOf(number % SLOTS), UInt256.valueOf(salt));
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

  private static Address addressHashedTo0x10() {
    for (int seed = 1; ; seed++) {
      final Address address = address(seed);
      if (address.addressHash().getBytes().get(0) == 0x10) {
        return address;
      }
    }
  }

  private static Address address(final int seed) {
    return Address.fromHexString(String.format("0x%040x", seed));
  }
}
