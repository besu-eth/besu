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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.TrieGenerator;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.storage.StorageProvider;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.TrieIterator;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.FlatDbCacheManager.TrieNode;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.VersionedFlatDbCacheManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class BonsaiCachedMerkleTrieLoaderTest {

  private BonsaiCachedMerkleTrieLoader merkleTrieLoader;
  private final StorageProvider storageProvider = new InMemoryKeyValueStorageProvider();
  private final BonsaiWorldStateKeyValueStorage inMemoryWorldState =
      Mockito.spy(
          new BonsaiWorldStateKeyValueStorage(
              storageProvider,
              new NoOpMetricsSystem(),
              DataStorageConfiguration.DEFAULT_BONSAI_CONFIG));
  private final WorldStateStorageCoordinator worldStateStorageCoordinator =
      new WorldStateStorageCoordinator(inMemoryWorldState);

  final List<Address> accounts =
      List.of(Address.fromHexString("0xdeadbeef"), Address.fromHexString("0xdeadbeee"));

  private MerkleTrie<Bytes, Bytes> trie;

  @BeforeEach
  public void setup() {
    trie =
        TrieGenerator.generateTrie(
            worldStateStorageCoordinator,
            accounts.stream().map(Address::addressHash).collect(Collectors.toList()));
    merkleTrieLoader = new BonsaiCachedMerkleTrieLoader(new NoOpMetricsSystem());
  }

  @Test
  void shouldAddAccountNodesInCacheDuringPreload() {
    merkleTrieLoader.cacheAccountNodes(
        inMemoryWorldState, Hash.wrap(trie.getRootHash()), accounts.get(0));

    final BonsaiWorldStateKeyValueStorage emptyStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG);
    StoredMerklePatriciaTrie<Bytes, Bytes> cachedTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                merkleTrieLoader.getAccountStateTrieNode(
                    emptyStorage, location, Bytes32.wrap(hash)),
            trie.getRootHash(),
            Function.identity(),
            Function.identity());

    final Hash hashAccountZero = accounts.get(0).addressHash();
    assertThat(cachedTrie.get(hashAccountZero.getBytes()))
        .isEqualTo(trie.get(hashAccountZero.getBytes()));
  }

  @Test
  void shouldServeCommittedNodesFromCrossBlockCache() throws Exception {
    final Bytes accountNode = Bytes.fromHexString("0xc58320aaaa01");
    final Bytes storageNode = Bytes.fromHexString("0xc58320bbbb02");
    final Bytes32 accountNodeHash = Bytes32.wrap(Hash.hash(accountNode).getBytes());
    final Bytes32 storageNodeHash = Bytes32.wrap(Hash.hash(storageNode).getBytes());
    final VersionedFlatDbCacheManager cacheManager =
        new VersionedFlatDbCacheManager(100, 100, new NoOpMetricsSystem());
    try (cacheManager;
        BonsaiWorldStateKeyValueStorage emptyStorage =
            new BonsaiWorldStateKeyValueStorage(
                new InMemoryKeyValueStorageProvider(),
                new NoOpMetricsSystem(),
                DataStorageConfiguration.DEFAULT_BONSAI_CONFIG,
                cacheManager)) {
      cacheManager.putTrieNodes(
          List.of(
              new TrieNode(accountNodeHash, accountNode),
              new TrieNode(storageNodeHash, storageNode)));
      await()
          .untilAsserted(
              () -> assertThat(cacheManager.getCacheSize(TRIE_BRANCH_STORAGE)).isEqualTo(2));

      // the BAL state root computation reads through a disabled loader
      for (final BonsaiCachedMerkleTrieLoader loader :
          List.of(merkleTrieLoader, new NoOpBonsaiCachedMerkleTrieLoader())) {
        assertThat(loader.getAccountStateTrieNode(emptyStorage, Bytes.EMPTY, accountNodeHash))
            .contains(accountNode);
        assertThat(
                loader.getAccountStorageTrieNode(
                    emptyStorage, accounts.get(0).addressHash(), Bytes.EMPTY, storageNodeHash))
            .contains(storageNode);
      }
    }
  }

  @Test
  void shouldAddStorageNodesInCacheDuringPreload() {
    final Hash hashAccountZero = accounts.get(0).addressHash();
    final PatriciaTrieAccountValue stateTrieAccountValue =
        PatriciaTrieAccountValue.readFrom(
            RLP.input(trie.get(hashAccountZero.getBytes()).orElseThrow()));
    final StoredMerklePatriciaTrie<Bytes, Bytes> storageTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                inMemoryWorldState.getTrieNode(TrieNodeKey.of(hashAccountZero, location), hash),
            Bytes32.wrap(stateTrieAccountValue.getStorageRoot().getBytes()),
            Function.identity(),
            Function.identity());
    final List<Bytes> originalSlots = new ArrayList<>();
    storageTrie.visitLeafs(
        (keyHash, node) -> {
          merkleTrieLoader.cacheStorageNodes(
              inMemoryWorldState,
              accounts.get(0),
              null,
              new StorageSlotKey(Hash.wrap(keyHash), Optional.empty()));
          originalSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });

    final List<Bytes> cachedSlots = new ArrayList<>();
    final BonsaiWorldStateKeyValueStorage emptyStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_CONFIG);
    final StoredMerklePatriciaTrie<Bytes, Bytes> cachedTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                merkleTrieLoader.getAccountStorageTrieNode(
                    emptyStorage, hashAccountZero, location, Bytes32.wrap(hash)),
            Bytes32.wrap(stateTrieAccountValue.getStorageRoot().getBytes()),
            Function.identity(),
            Function.identity());
    cachedTrie.visitLeafs(
        (keyHash, node) -> {
          cachedSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });
    assertThat(originalSlots).isNotEmpty().isEqualTo(cachedSlots);
  }

  @Test
  void shouldAddStorageNodesInCacheFromAKnownStorageRoot() {
    final Hash hashAccountZero = accounts.get(0).addressHash();
    final Hash storageRoot =
        PatriciaTrieAccountValue.readFrom(
                RLP.input(trie.get(hashAccountZero.getBytes()).orElseThrow()))
            .getStorageRoot();
    final StoredMerklePatriciaTrie<Bytes, Bytes> storageTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                inMemoryWorldState.getTrieNode(TrieNodeKey.of(hashAccountZero, location), hash),
            Bytes32.wrap(storageRoot.getBytes()),
            Function.identity(),
            Function.identity());
    final List<StorageSlotKey> slotKeys = new ArrayList<>();
    final List<Bytes> originalSlots = new ArrayList<>();
    storageTrie.visitLeafs(
        (keyHash, node) -> {
          slotKeys.add(new StorageSlotKey(Hash.wrap(keyHash), Optional.empty()));
          originalSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });

    Mockito.clearInvocations(inMemoryWorldState);
    slotKeys.forEach(
        slotKey ->
            merkleTrieLoader.cacheStorageNodes(
                inMemoryWorldState, accounts.get(0), storageRoot, slotKey));
    // the walk starts from the given root instead of reading the root node by its location
    Mockito.verify(inMemoryWorldState, Mockito.never()).getTrieNodeUnsafe(Mockito.any());

    final List<Bytes> cachedSlots = new ArrayList<>();
    final BonsaiWorldStateKeyValueStorage emptyStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_CONFIG);
    final StoredMerklePatriciaTrie<Bytes, Bytes> cachedTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                merkleTrieLoader.getAccountStorageTrieNode(
                    emptyStorage, hashAccountZero, location, Bytes32.wrap(hash)),
            Bytes32.wrap(storageRoot.getBytes()),
            Function.identity(),
            Function.identity());
    cachedTrie.visitLeafs(
        (keyHash, node) -> {
          cachedSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });
    assertThat(originalSlots).isNotEmpty().isEqualTo(cachedSlots);
  }

  @Test
  void shouldServeTheEmptyNodeWithoutReadingTheStorage() {
    final Hash accountHash = accounts.get(0).addressHash();
    Mockito.clearInvocations(inMemoryWorldState);
    for (final BonsaiCachedMerkleTrieLoader loader :
        List.of(merkleTrieLoader, new NoOpBonsaiCachedMerkleTrieLoader())) {
      assertThat(
              loader.getAccountStateTrieNode(
                  inMemoryWorldState, Bytes.EMPTY, MerkleTrie.EMPTY_TRIE_NODE_HASH))
          .contains(MerkleTrie.EMPTY_TRIE_NODE);
      assertThat(
              loader.getAccountStorageTrieNode(
                  inMemoryWorldState, accountHash, Bytes.EMPTY, MerkleTrie.EMPTY_TRIE_NODE_HASH))
          .contains(MerkleTrie.EMPTY_TRIE_NODE);
    }
    Mockito.verify(inMemoryWorldState, Mockito.never())
        .getTrieNodeFromCacheOrStorage(Mockito.any(), Mockito.any());
  }

  @Test
  void shouldFallbackWhenAccountNodesIsNotInCache() {
    final StoredMerklePatriciaTrie<Bytes, Bytes> cachedTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                merkleTrieLoader.getAccountStateTrieNode(
                    inMemoryWorldState, location, Bytes32.wrap(hash)),
            trie.getRootHash(),
            Function.identity(),
            Function.identity());
    final Hash hashAccountZero = accounts.get(0).addressHash();
    assertThat(cachedTrie.get(hashAccountZero.getBytes()))
        .isEqualTo(trie.get(hashAccountZero.getBytes()));
  }

  @Test
  void shouldFallbackWhenStorageNodesIsNotInCache() {
    final Hash hashAccountZero = accounts.get(0).addressHash();
    final PatriciaTrieAccountValue stateTrieAccountValue =
        PatriciaTrieAccountValue.readFrom(
            RLP.input(trie.get(hashAccountZero.getBytes()).orElseThrow()));
    final StoredMerklePatriciaTrie<Bytes, Bytes> storageTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                inMemoryWorldState.getTrieNode(TrieNodeKey.of(hashAccountZero, location), hash),
            Bytes32.wrap(stateTrieAccountValue.getStorageRoot().getBytes()),
            Function.identity(),
            Function.identity());
    final List<Bytes> originalSlots = new ArrayList<>();
    storageTrie.visitLeafs(
        (keyHash, node) -> {
          originalSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });

    final List<Bytes> cachedSlots = new ArrayList<>();
    final StoredMerklePatriciaTrie<Bytes, Bytes> cachedTrie =
        new StoredMerklePatriciaTrie<>(
            (Bytes location, Bytes32 hash) ->
                merkleTrieLoader.getAccountStorageTrieNode(
                    inMemoryWorldState, hashAccountZero, location, Bytes32.wrap(hash)),
            Bytes32.wrap(stateTrieAccountValue.getStorageRoot().getBytes()),
            Function.identity(),
            Function.identity());
    cachedTrie.visitLeafs(
        (keyHash, node) -> {
          cachedSlots.add(node.getEncodedBytes());
          return TrieIterator.State.CONTINUE;
        });
    assertThat(originalSlots).isNotEmpty().isEqualTo(cachedSlots);
  }
}
