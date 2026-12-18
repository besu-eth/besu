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

import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.StorageSubscriber;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.PathBasedWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.plugin.data.BlockHeader;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class PathBasedWorldStateCacheManager implements StorageSubscriber {
  public static final long RETAINED_LAYERS = 512; // at least 256 + typical rollbacks
  private static final Logger LOG = LoggerFactory.getLogger(PathBasedWorldStateCacheManager.class);
  private final PathBasedWorldStateProvider archive;
  private final EvmConfiguration evmConfiguration;
  protected final WorldStateConfig worldStateConfig;
  private final Map<Hash, BlockHeader> stateRootToBlockHeaderCache = new ConcurrentHashMap<>();

  private final BonsaiWorldStateKeyValueStorage rootWorldStateStorage;
  private final Map<Hash, BonsaiCachedWorldStateView> cachedWorldStatesByHash;

  protected PathBasedWorldStateCacheManager(
      final PathBasedWorldStateProvider archive,
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final Map<Hash, BonsaiCachedWorldStateView> cachedWorldStatesByHash,
      final EvmConfiguration evmConfiguration,
      final WorldStateConfig worldStateConfig) {
    worldStateKeyValueStorage.subscribe(this);
    this.rootWorldStateStorage = worldStateKeyValueStorage;
    this.cachedWorldStatesByHash = cachedWorldStatesByHash;
    this.archive = archive;
    this.evmConfiguration = evmConfiguration;
    this.worldStateConfig = worldStateConfig;
  }

  public synchronized void addCachedLayer(
      final BlockHeader blockHeader,
      final Hash worldStateRootHash,
      final PathBasedWorldState forWorldState) {
    final Optional<BonsaiCachedWorldStateView> cachedPathBasedWorldView =
        Optional.ofNullable(this.cachedWorldStatesByHash.get(blockHeader.getBlockHash()));
    if (cachedPathBasedWorldView.isPresent()) {
      // only replace if it is a layered storage
      if (forWorldState.isModifyingHeadWorldState()
          && cachedPathBasedWorldView.get().getWorldStateStorage()
              instanceof BonsaiWorldStateLayerStorage) {
        LOG.atDebug()
            .setMessage("updating layered world state for block {}, state root hash {}")
            .addArgument(blockHeader::toLogString)
            .addArgument(() -> worldStateRootHash.getBytes().toShortHexString())
            .log();
        cachedPathBasedWorldView
            .get()
            .updateWorldStateStorage(
                createSnapshotKeyValueStorage(forWorldState.getWorldStateStorage()));
      }
    } else {
      LOG.atDebug()
          .setMessage("adding layered world state for block {}, state root hash {}")
          .addArgument(blockHeader::toLogString)
          .addArgument(() -> worldStateRootHash.getBytes().toShortHexString())
          .log();
      if (forWorldState.isModifyingHeadWorldState()) {
        cachedWorldStatesByHash.put(
            blockHeader.getBlockHash(),
            new BonsaiCachedWorldStateView(
                blockHeader, createSnapshotKeyValueStorage(forWorldState.getWorldStateStorage())));
      } else {
        // otherwise, add the layer to the cache
        cachedWorldStatesByHash.put(
            blockHeader.getBlockHash(),
            new BonsaiCachedWorldStateView(
                blockHeader,
                ((BonsaiWorldStateLayerStorage) forWorldState.getWorldStateStorage()).clone()));
      }
      // add stateroot -> blockHeader cache entry
      stateRootToBlockHeaderCache.put(blockHeader.getStateRoot(), blockHeader);
    }
    scrubCachedLayers(blockHeader.getNumber());
  }

  private synchronized void scrubCachedLayers(final long newMaxHeight) {
    final long waterline = newMaxHeight - RETAINED_LAYERS;
    if (cachedWorldStatesByHash.size() > RETAINED_LAYERS) {
      cachedWorldStatesByHash.values().stream()
          .filter(layer -> layer.getBlockNumber() < waterline)
          .toList()
          .forEach(
              layer -> {
                cachedWorldStatesByHash.remove(layer.getBlockHash());
                layer.close();
              });
    }
    stateRootToBlockHeaderCache.values().removeIf(h -> h.getNumber() < waterline);
  }

  public Optional<PathBasedWorldState> getWorldState(final Hash blockHash) {
    if (cachedWorldStatesByHash.containsKey(blockHash)) {
      // return a new worldstate using worldstate storage and an isolated copy of the updater
      return Optional.ofNullable(cachedWorldStatesByHash.get(blockHash))
          .map(
              cached ->
                  createWorldState(
                      archive,
                      createLayeredKeyValueStorage(cached.getWorldStateStorage()),
                      evmConfiguration));
    }
    LOG.atDebug()
        .setMessage("did not find worldstate in cache for {}")
        .addArgument(blockHash.getBytes().toShortHexString())
        .log();

    return Optional.empty();
  }

  public Optional<PathBasedWorldState> getNearestWorldState(final BlockHeader blockHeader) {
    LOG.atDebug()
        .setMessage("getting nearest worldstate for {}")
        .addArgument(blockHeader::toLogString)
        .log();

    return Optional.ofNullable(
            cachedWorldStatesByHash.get(blockHeader.getParentHash())) // search parent block
        .map(BonsaiCachedWorldStateView::getWorldStateStorage)
        .or(
            () -> {
              // or else search the nearest state in the cache
              LOG.atDebug()
                  .setMessage("searching cache for nearest worldstate for {}")
                  .addArgument(blockHeader::toLogString)
                  .log();

              final List<BonsaiCachedWorldStateView> cachedPathBasedWorldViews =
                  new ArrayList<>(cachedWorldStatesByHash.values());
              return cachedPathBasedWorldViews.stream()
                  .sorted(
                      Comparator.comparingLong(
                          view -> Math.abs(blockHeader.getNumber() - view.getBlockNumber())))
                  .map(BonsaiCachedWorldStateView::getWorldStateStorage)
                  .findFirst();
            })
        .map(
            storage ->
                createWorldState( // wrap the state in a layered worldstate
                    archive, createLayeredKeyValueStorage(storage), evmConfiguration));
  }

  public Optional<PathBasedWorldState> getHeadWorldState(
      final Function<Hash, Optional<BlockHeader>> hashBlockHeaderFunction) {

    LOG.atDebug().setMessage("getting head worldstate").log();

    // the block hash is read from the snapshot, so a head persist in between cannot pair the
    // snapshot with another block
    final BonsaiWorldStateKeyValueStorage headSnapshot =
        createSnapshotKeyValueStorage(rootWorldStateStorage);
    final Optional<BlockHeader> maybeHeadHeader;
    try {
      maybeHeadHeader = headSnapshot.getWorldStateBlockHash().flatMap(hashBlockHeaderFunction);
    } catch (final RuntimeException e) {
      closeSnapshot(headSnapshot);
      throw e;
    }
    if (maybeHeadHeader.isEmpty()) {
      closeSnapshot(headSnapshot);
      return Optional.empty();
    }
    final BlockHeader blockHeader = maybeHeadHeader.get();
    addCachedHeadSnapshot(blockHeader, headSnapshot);
    return getWorldState(blockHeader.getBlockHash());
  }

  private synchronized void addCachedHeadSnapshot(
      final BlockHeader blockHeader, final BonsaiWorldStateKeyValueStorage headSnapshot) {
    final BonsaiCachedWorldStateView cachedView =
        cachedWorldStatesByHash.get(blockHeader.getBlockHash());
    if (cachedView == null) {
      cachedWorldStatesByHash.put(
          blockHeader.getBlockHash(), new BonsaiCachedWorldStateView(blockHeader, headSnapshot));
      stateRootToBlockHeaderCache.put(blockHeader.getStateRoot(), blockHeader);
    } else if (cachedView.getWorldStateStorage() instanceof BonsaiWorldStateLayerStorage) {
      cachedView.updateWorldStateStorage(headSnapshot);
    } else {
      closeSnapshot(headSnapshot);
    }
    scrubCachedLayers(blockHeader.getNumber());
  }

  private static void closeSnapshot(final BonsaiWorldStateKeyValueStorage snapshot) {
    try {
      snapshot.close();
    } catch (final Exception e) {
      LOG.warn("Failed to close head world state snapshot", e);
    }
  }

  public boolean contains(final Hash blockHash) {
    return cachedWorldStatesByHash.containsKey(blockHash);
  }

  public void reset() {
    // each view holds a storage snapshot, closed once the world states using it are closed
    this.cachedWorldStatesByHash.values().forEach(BonsaiCachedWorldStateView::close);
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  public void primeRootToBlockHashCache(final Blockchain blockchain, final int numEntries) {
    // prime the stateroot-to-blockhash cache
    long head = blockchain.getChainHeadHeader().getNumber();
    for (long i = head; i > Math.max(0, head - numEntries); i--) {
      blockchain
          .getBlockHeader(i)
          .ifPresent(header -> stateRootToBlockHeaderCache.put(header.getStateRoot(), header));
    }
  }

  /**
   * Returns the worldstate for the supplied root hash. If the worldstate is not already in cache,
   * this method will attempt to fetch it and add it to the cache. synchronized to prevent
   * concurrent loads/adds to the cache of the same root hash.
   *
   * @param rootHash rootHash to supply worldstate storage for
   * @return Optional worldstate storage
   */
  public synchronized Optional<BonsaiWorldStateKeyValueStorage> getStorageByRootHash(
      final Hash rootHash) {
    return Optional.ofNullable(stateRootToBlockHeaderCache.get(rootHash))
        .flatMap(
            header ->
                Optional.ofNullable(cachedWorldStatesByHash.get(header.getBlockHash()))
                    .map(BonsaiCachedWorldStateView::getWorldStateStorage)
                    .or(
                        () -> {
                          // if not cached already, maybe fetch and cache this worldstate
                          final var maybeWorldState =
                              archive
                                  .getWorldState(withBlockHeaderAndNoUpdateNodeHead(header))
                                  .map(BonsaiWorldState.class::cast);
                          if (maybeWorldState.isEmpty()) {
                            return Optional.empty();
                          }
                          final BonsaiWorldState worldState = maybeWorldState.get();
                          if (worldState.getWorldStateStorage().isHistorical()) {
                            // a history view is a snapshot of one read, not a layer to keep
                            worldState.close();
                            return Optional.empty();
                          }
                          addCachedLayer(header, header.getStateRoot(), worldState);
                          return Optional.of(worldState.getWorldStateStorage());
                        }));
  }

  /**
   * Returns the header of a cached world state by its state root, without lock.
   *
   * @param rootHash the state root of the world state
   * @return the header, empty when the cache has no block with this root
   */
  public Optional<BlockHeader> getBlockHeaderByRootHash(final Hash rootHash) {
    return Optional.ofNullable(stateRootToBlockHeaderCache.get(rootHash));
  }

  @Override
  public void onClearStorage() {
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  @Override
  public void onClearFlatDatabaseStorage() {
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  @Override
  public void onClearTrieLog() {
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  @Override
  public void onClearTrie() {
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  @Override
  public void onCloseStorage() {
    this.cachedWorldStatesByHash.clear();
    this.stateRootToBlockHeaderCache.clear();
  }

  public abstract PathBasedWorldState createWorldState(
      final PathBasedWorldStateProvider archive,
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final EvmConfiguration evmConfiguration);

  public abstract BonsaiWorldStateKeyValueStorage createLayeredKeyValueStorage(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage);

  public abstract BonsaiWorldStateKeyValueStorage createSnapshotKeyValueStorage(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage);
}
