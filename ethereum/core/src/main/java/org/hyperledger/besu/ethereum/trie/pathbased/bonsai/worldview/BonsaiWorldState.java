/*
 * Copyright ConsenSys AG.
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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListOverlay;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.NoOpMerkleTrie;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.NoOpBonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.bal.BonsaiBalWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache.PathBasedWorldStateCacheManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.frontier.CachingFrontierStorageRootTracker;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.frontier.FrontierRootHashTracker;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.frontier.FrontierStorageRootTracker;
import org.hyperledger.besu.ethereum.trie.patricia.ParallelStoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Function;
import java.util.function.Supplier;

import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;

@SuppressWarnings("rawtypes")
public class BonsaiWorldState extends PathBasedWorldState {

  protected BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader;
  private final BonsaiCodeCache codeCache;
  private final EvmConfiguration evmConfiguration;
  private final FrontierRootHashTracker frontierRootHashTracker;

  public BonsaiWorldState(
      final BonsaiWorldStateProvider archive,
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final EvmConfiguration evmConfiguration,
      final WorldStateConfig worldStateConfig,
      final BonsaiCodeCache codeCache) {
    this(
        worldStateKeyValueStorage,
        archive.getCachedMerkleTrieLoader(),
        archive.getWorldStateCacheManager(),
        archive.getTrieLogManager(),
        evmConfiguration,
        worldStateConfig,
        codeCache);
  }

  public BonsaiWorldState(
      final BonsaiWorldStateKeyValueStorage worldStateKeyValueStorage,
      final BonsaiCachedMerkleTrieLoader bonsaiCachedMerkleTrieLoader,
      final PathBasedWorldStateCacheManager worldStateCacheManager,
      final TrieLogManager trieLogManager,
      final EvmConfiguration evmConfiguration,
      final WorldStateConfig worldStateConfig,
      final BonsaiCodeCache codeCache) {
    super(worldStateKeyValueStorage, worldStateCacheManager, trieLogManager, worldStateConfig);
    this.bonsaiCachedMerkleTrieLoader = bonsaiCachedMerkleTrieLoader;
    this.worldStateKeyValueStorage = worldStateKeyValueStorage;
    this.evmConfiguration = evmConfiguration;
    final BonsaiWorldStateUpdateAccumulator acc =
        new BonsaiWorldStateUpdateAccumulator(
            this,
            (addr, value) ->
                this.bonsaiCachedMerkleTrieLoader.preLoadAccount(
                    getWorldStateStorage(), worldStateRootHash, addr),
            (addr, value) ->
                this.bonsaiCachedMerkleTrieLoader.preLoadStorageSlot(
                    getWorldStateStorage(), addr, startingStorageRoot(addr), value),
            evmConfiguration,
            codeCache);
    this.setAccumulator(acc);
    final FrontierStorageRootTracker frontierStorageRootTracker =
        worldStateConfig.isTrieDisabled()
            ? FrontierStorageRootTracker.NO_OP
            : new CachingFrontierStorageRootTracker(
                acc,
                (addressHash, baseRoot) ->
                    createFrontierTrie(
                        (location, key) ->
                            bonsaiCachedMerkleTrieLoader.getAccountStorageTrieNode(
                                getWorldStateStorage(), addressHash, location, key),
                        Bytes32.wrap(baseRoot.getBytes())));
    this.frontierRootHashTracker =
        new FrontierRootHashTracker(
            acc,
            rootHash ->
                createFrontierTrie(
                    (location, hash) ->
                        bonsaiCachedMerkleTrieLoader.getAccountStateTrieNode(
                            getWorldStateStorage(), location, hash),
                    rootHash),
            frontierStorageRootTracker);
    // Keep frontier-derived caches aligned with accumulator resets.
    acc.setCommittedTransactionListener(frontierRootHashTracker);
    this.codeCache = codeCache;
  }

  /**
   * The root of the storage trie the block's slot changes apply to: the storage root the
   * accumulator loaded, or the empty root if the account did not exist or the block cleared its
   * storage. Null if the accumulator has not loaded the account.
   */
  private Hash startingStorageRoot(final Address address) {
    if (accumulator.getStorageToClear().contains(address)) {
      return Hash.EMPTY_TRIE_HASH;
    }
    final var accountValue = accumulator.getAccountsToUpdate().get(address);
    if (accountValue == null) {
      return null;
    }
    final BonsaiAccount prior = accountValue.getPrior();
    return prior == null ? Hash.EMPTY_TRIE_HASH : prior.getStorageRoot();
  }

  @Override
  public void persist(final BlockHeader blockHeader, final StateRootCommitter committer) {
    frontierRootHashTracker.reset();
    super.persist(blockHeader, committer);
  }

  @Override
  public Hash frontierRootHash() {
    return frontierRootHashTracker.frontierRootHash(worldStateRootHash);
  }

  @Override
  public void applyBlockAccessListOverlay(final BlockAccessListOverlay blockAccessListOverlay) {
    setAccumulator(
        new BonsaiBalWorldStateUpdateAccumulator(
            this, evmConfiguration, codeCache, blockAccessListOverlay));
  }

  @Override
  public Optional<Code> getCode(@NotNull final Address address, final Hash codeHash) {
    final Optional<Code> code = getWorldStateStorage().getCode(codeHash, address.addressHash());
    if (code.isPresent()) {
      return code;
    }
    // a stored account always has its code, running empty code instead would fork
    if (isStoredCodeHash(address, codeHash)) {
      throw new MissingCodeException(address, codeHash);
    }
    return Optional.empty();
  }

  private boolean isStoredCodeHash(final Address address, final Hash codeHash) {
    final Account account = get(address);
    return account != null && account.getCodeHash().equals(codeHash);
  }

  @Override
  public BonsaiWorldStateKeyValueStorage getWorldStateStorage() {
    return worldStateKeyValueStorage;
  }

  @Override
  public Account get(final Address address) {
    return getWorldStateStorage()
        .getAccount(address.addressHash())
        .map(bytes -> BonsaiAccount.fromRLP(accumulator, address, bytes, true, codeCache))
        .orElse(null);
  }

  @Override
  public UInt256 getStorageValue(final Address address, final UInt256 storageKey) {
    return getStorageValueByStorageSlotKey(address, new StorageSlotKey(storageKey))
        .orElse(UInt256.ZERO);
  }

  @Override
  public Optional<UInt256> getStorageValueByStorageSlotKey(
      final Address address, final StorageSlotKey storageSlotKey) {
    return getWorldStateStorage()
        .getStorageValueByStorageSlotKey(address.addressHash(), storageSlotKey)
        .map(UInt256::fromBytes);
  }

  public Optional<UInt256> getStorageValueByStorageSlotKey(
      final Supplier<Optional<Hash>> storageRootSupplier,
      final Address address,
      final StorageSlotKey storageSlotKey) {
    return getWorldStateStorage()
        .getStorageValueByStorageSlotKey(storageRootSupplier, address.addressHash(), storageSlotKey)
        .map(UInt256::fromBytes);
  }

  @Override
  public UInt256 getPriorStorageValue(final Address address, final UInt256 storageKey) {
    return getStorageValue(address, storageKey);
  }

  @Override
  public Map<Bytes32, Bytes> getAllAccountStorage(final Address address, final Hash rootHash) {
    final MerkleTrie<Bytes, Bytes> storageTrie =
        createTrie(
            (location, key) ->
                getWorldStateStorage()
                    .getTrieNode(TrieNodeKey.of(address.addressHash(), location), key),
            Bytes32.wrap(rootHash.getBytes()));
    return storageTrie.entriesFrom(Bytes32.ZERO, Integer.MAX_VALUE);
  }

  @Override
  public MutableWorldState freezeStorage() {
    this.isStorageFrozen = true;
    this.worldStateKeyValueStorage = new BonsaiWorldStateLayerStorage(getWorldStateStorage());
    return this;
  }

  /**
   * Loads the trie nodes on the path of a storage slot into the trie node cache, on the calling
   * thread.
   *
   * @param address the account
   * @param storageSlotKey the slot
   */
  public void loadStorageTriePath(final Address address, final StorageSlotKey storageSlotKey) {
    if (get(address) instanceof BonsaiAccount account) {
      bonsaiCachedMerkleTrieLoader.cacheStorageNodes(
          getWorldStateStorage(), address, account.getStorageRoot(), storageSlotKey);
    }
  }

  /**
   * Loads the account, its code and the account trie nodes on its path, on the calling thread.
   *
   * @param address the account
   */
  public void loadAccountAndTriePath(final Address address) {
    final Account account = get(address);
    if (account != null) {
      account.getCode();
    }
    bonsaiCachedMerkleTrieLoader.cacheAccountNodes(
        getWorldStateStorage(), worldStateRootHash, address);
  }

  public void disableCacheMerkleTrieLoader() {
    this.bonsaiCachedMerkleTrieLoader = NoOpBonsaiCachedMerkleTrieLoader.INSTANCE;
  }

  /**
   * Frontier receipt computation is inherently sequential (each receipt depends on the prior
   * transaction's state root), so its tries skip the parallel implementation and its ForkJoinPool
   * scheduling overhead.
   */
  private MerkleTrie<Bytes, Bytes> createFrontierTrie(
      final NodeLoader nodeLoader, final Bytes32 rootHash) {
    if (worldStateConfig.isTrieDisabled()) {
      return new NoOpMerkleTrie<>();
    }
    return new StoredMerklePatriciaTrie<>(
        nodeLoader, rootHash, Function.identity(), Function.identity());
  }

  /** Account state trie rooted at the current world state root. */
  public MerkleTrie<Bytes, Bytes> createAccountStateTrie() {
    return createTrie(
        wrapNodeLoader(
            (location, hash) ->
                bonsaiCachedMerkleTrieLoader.getAccountStateTrieNode(
                    getWorldStateStorage(), location, hash),
            Function.identity()),
        Bytes32.wrap(worldStateRootHash.getBytes()),
        BlockProcessingExecutors.accountTrieForkJoinPool());
  }

  /** Storage trie for the given account rooted at the provided storage root. */
  public MerkleTrie<Bytes, Bytes> createStorageTrie(
      final Hash accountHash, final Hash storageRoot) {
    return createTrie(
        wrapNodeLoader(
            (location, key) ->
                bonsaiCachedMerkleTrieLoader.getAccountStorageTrieNode(
                    getWorldStateStorage(), accountHash, location, key),
            location -> TrieNodeKey.of(accountHash, location)),
        Bytes32.wrap(storageRoot.getBytes()),
        BlockProcessingExecutors.storageTrieForkJoinPool());
  }

  private NodeLoader wrapNodeLoader(final NodeLoader loader, final Function<Bytes, Bytes> keyOf) {
    return getWorldStateStorage()
        .getTrieNodeStrategy()
        .wrapNodeLoader(worldStateRootHash, loader, keyOf);
  }

  private MerkleTrie<Bytes, Bytes> createTrie(final NodeLoader nodeLoader, final Bytes32 rootHash) {
    return createTrie(nodeLoader, rootHash, BlockProcessingExecutors.accountTrieForkJoinPool());
  }

  private MerkleTrie<Bytes, Bytes> createTrie(
      final NodeLoader nodeLoader, final Bytes32 rootHash, final ForkJoinPool forkJoinPool) {
    if (worldStateConfig.isTrieDisabled()) {
      return new NoOpMerkleTrie<>();
    }
    if (worldStateConfig.isParallelStateRootComputationEnabled()) {
      return new ParallelStoredMerklePatriciaTrie<>(
          nodeLoader, rootHash, Function.identity(), Function.identity(), forkJoinPool);
    }
    return new StoredMerklePatriciaTrie<>(
        nodeLoader, rootHash, Function.identity(), Function.identity());
  }

  public Hash hashAndSavePreImage(final Bytes value) {
    // by default do not save has preImages
    return Hash.hash(value);
  }

  @Override
  protected Hash getEmptyTrieHash() {
    return Hash.EMPTY_TRIE_HASH;
  }

  @Override
  public BonsaiCodeCache codeCache() {
    return codeCache;
  }
}
