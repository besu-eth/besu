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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.PathBasedWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.LongStream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Retention/eviction behaviour of the world-state cache manager. Uses a test double of {@link
 * PathBasedWorldStateCacheManager} (shared base) because {@link BonsaiWorldStateCacheManager} does
 * not expose a map-injecting constructor; the eviction logic under test lives on the base class.
 */
class BonsaiWorldStateCacheManagerTest {

  private static final int BLOCK_COUNT = 2000;
  private static final long HEAD = BLOCK_COUNT;
  private static final long WATERLINE = HEAD - PathBasedWorldStateCacheManager.RETAINED_LAYERS;

  private final BlockHeader[] headers = new BlockHeader[BLOCK_COUNT + 1];
  private final PathBasedWorldState[] worldStates = new PathBasedWorldState[BLOCK_COUNT + 1];
  private TestCacheManager cacheManager;

  @BeforeEach
  void setUp() {
    final Map<Hash, BonsaiCachedWorldStateView> worldStatesByHash = new ConcurrentHashMap<>();
    final BonsaiWorldStateKeyValueStorage mockStorage =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    cacheManager = new TestCacheManager(mockStorage, worldStatesByHash);

    for (int i = 0; i <= BLOCK_COUNT; i++) {
      final BlockHeader header =
          new BlockHeaderTestFixture().number(i).stateRoot(uniqueStateRoot(i)).buildHeader();
      headers[i] = header;

      final PathBasedWorldState ws = Mockito.mock(PathBasedWorldState.class);
      Mockito.when(ws.isModifyingHeadWorldState()).thenReturn(true);
      Mockito.when(ws.getWorldStateStorage()).thenReturn(mockStorage);
      worldStates[i] = ws;
    }
  }

  @Test
  void stateRootCacheRetainsRecentAndEvictsStale() {
    // Insert first batch — well below the waterline capacity so no entries evicted yet.
    final int readPoint = 200;
    for (int i = 0; i <= readPoint; i++) {
      cacheManager.addCachedLayer(headers[i], headers[i].getStateRoot(), worldStates[i]);
    }

    // Perform reads on entries that will eventually fall below the final waterline.
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(0))).isPresent();
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(50))).isPresent();
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(100))).isPresent();

    // Insert remaining blocks.
    for (int i = readPoint + 1; i <= BLOCK_COUNT; i++) {
      cacheManager.addCachedLayer(headers[i], headers[i].getStateRoot(), worldStates[i]);
    }

    // Read blocks are evicted despite the earlier read.
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(0)))
        .describedAs(
            "block 0 read at block %d then evicted (below waterline %d)", readPoint, WATERLINE)
        .isEmpty();
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(50)))
        .describedAs(
            "block 50 read at block %d then evicted (below waterline %d)", readPoint, WATERLINE)
        .isEmpty();
    assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(100)))
        .describedAs(
            "block 100 read at block %d then evicted (below waterline %d)", readPoint, WATERLINE)
        .isEmpty();

    // All entries below waterline should also be evicted.
    LongStream.range(0, WATERLINE)
        .forEach(
            i ->
                assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(i)))
                    .describedAs("block %d (below waterline %d)", i, WATERLINE)
                    .isEmpty());

    // All entries at or above waterline should be present.
    LongStream.range(WATERLINE, HEAD + 1)
        .forEach(
            i ->
                assertThat(cacheManager.getStorageByRootHash(uniqueStateRoot(i)))
                    .describedAs("block %d (at/above waterline %d)", i, WATERLINE)
                    .isPresent());
  }

  @Test
  void aHistoryViewIsClosedAndNotCachedAsALayer() {
    final Map<Hash, BonsaiCachedWorldStateView> byHash = new ConcurrentHashMap<>();
    final PathBasedWorldStateProvider provider = Mockito.mock(PathBasedWorldStateProvider.class);
    final TestCacheManager manager =
        new TestCacheManager(Mockito.mock(BonsaiWorldStateKeyValueStorage.class), byHash, provider);
    manager.addCachedLayer(headers[1], headers[1].getStateRoot(), worldStates[1]);
    // the layer is gone but the root is still known, as after an eviction race
    byHash.clear();
    final BonsaiWorldStateKeyValueStorage history =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    Mockito.when(history.isHistorical()).thenReturn(true);
    final BonsaiWorldState view = Mockito.mock(BonsaiWorldState.class);
    Mockito.when(view.getWorldStateStorage()).thenReturn(history);
    Mockito.when(provider.getWorldState(Mockito.any())).thenReturn(Optional.of(view));

    assertThat(manager.getStorageByRootHash(uniqueStateRoot(1))).isEmpty();

    Mockito.verify(view).close();
    assertThat(byHash).isEmpty();
  }

  @Test
  void headerByRootHashIsTheCachedBlockOfThatRoot() {
    cacheManager.addCachedLayer(headers[1], headers[1].getStateRoot(), worldStates[1]);

    assertThat(cacheManager.getBlockHeaderByRootHash(uniqueStateRoot(1))).containsSame(headers[1]);
    assertThat(cacheManager.getBlockHeaderByRootHash(uniqueStateRoot(2))).isEmpty();
  }

  @Test
  void headWorldStateIsCachedUnderTheBlockOfItsSnapshot() {
    final BonsaiWorldStateKeyValueStorage rootStorage =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    final BonsaiWorldStateKeyValueStorage headSnapshot =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    // the head moved to block 2 right after the snapshot of block 1 was taken
    Mockito.when(headSnapshot.getWorldStateBlockHash())
        .thenReturn(Optional.of(headers[1].getBlockHash()));
    Mockito.when(rootStorage.getWorldStateBlockHash())
        .thenReturn(Optional.of(headers[2].getBlockHash()));
    final TestCacheManager headCacheManager =
        new TestCacheManager(rootStorage, new ConcurrentHashMap<>(), headSnapshot);

    assertThat(
            headCacheManager.getHeadWorldState(
                blockHash ->
                    Arrays.stream(headers)
                        .filter(header -> header.getBlockHash().equals(blockHash))
                        .findFirst()
                        .map(org.hyperledger.besu.plugin.data.BlockHeader.class::cast)))
        .isPresent();

    assertThat(headCacheManager.contains(headers[2].getBlockHash())).isFalse();
    assertThat(headCacheManager.getStorageByRootHash(headers[1].getStateRoot()))
        .containsSame(headSnapshot);
  }

  @Test
  void headSnapshotIsClosedWhenTheHeaderLookupFails() throws Exception {
    final BonsaiWorldStateKeyValueStorage headSnapshot =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    Mockito.when(headSnapshot.getWorldStateBlockHash())
        .thenReturn(Optional.of(headers[1].getBlockHash()));
    final TestCacheManager headCacheManager =
        new TestCacheManager(
            Mockito.mock(BonsaiWorldStateKeyValueStorage.class),
            new ConcurrentHashMap<>(),
            headSnapshot);

    assertThatThrownBy(
            () ->
                headCacheManager.getHeadWorldState(
                    blockHash -> {
                      throw new IllegalStateException("storage closed");
                    }))
        .isInstanceOf(IllegalStateException.class);

    Mockito.verify(headSnapshot).close();
  }

  @Test
  void resetClosesTheCachedWorldStates() throws Exception {
    final BonsaiWorldStateKeyValueStorage snapshot =
        Mockito.mock(BonsaiWorldStateKeyValueStorage.class);
    final TestCacheManager resetCacheManager =
        new TestCacheManager(
            Mockito.mock(BonsaiWorldStateKeyValueStorage.class),
            new ConcurrentHashMap<>(),
            snapshot);
    resetCacheManager.addCachedLayer(headers[1], headers[1].getStateRoot(), worldStates[1]);

    resetCacheManager.reset();

    assertThat(resetCacheManager.contains(headers[1].getBlockHash())).isFalse();
    Mockito.verify(snapshot).close();
  }

  private static Hash uniqueStateRoot(final long blockNumber) {
    return Hash.wrap(Bytes32.leftPad(Bytes.ofUnsignedLong(blockNumber)));
  }

  private static class TestCacheManager extends PathBasedWorldStateCacheManager {

    private final BonsaiWorldStateKeyValueStorage snapshotStorage;

    TestCacheManager(
        final BonsaiWorldStateKeyValueStorage storage,
        final Map<Hash, BonsaiCachedWorldStateView> map) {
      this(storage, map, storage);
    }

    TestCacheManager(
        final BonsaiWorldStateKeyValueStorage storage,
        final Map<Hash, BonsaiCachedWorldStateView> map,
        final PathBasedWorldStateProvider archive) {
      super(
          archive,
          storage,
          map,
          EvmConfiguration.DEFAULT,
          WorldStateConfig.createStatefulConfigWithTrie());
      this.snapshotStorage = storage;
    }

    TestCacheManager(
        final BonsaiWorldStateKeyValueStorage storage,
        final Map<Hash, BonsaiCachedWorldStateView> map,
        final BonsaiWorldStateKeyValueStorage snapshotStorage) {
      super(
          null,
          storage,
          map,
          EvmConfiguration.DEFAULT,
          WorldStateConfig.createStatefulConfigWithTrie());
      this.snapshotStorage = snapshotStorage;
    }

    @Override
    public PathBasedWorldState createWorldState(
        final PathBasedWorldStateProvider archive,
        final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
        final EvmConfiguration evmConfiguration) {
      return Mockito.mock(PathBasedWorldState.class);
    }

    @Override
    public BonsaiWorldStateKeyValueStorage createLayeredKeyValueStorage(
        final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage) {
      return worldStateKeyValueStorage;
    }

    @Override
    public BonsaiWorldStateKeyValueStorage createSnapshotKeyValueStorage(
        final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage) {
      return snapshotStorage;
    }
  }
}
