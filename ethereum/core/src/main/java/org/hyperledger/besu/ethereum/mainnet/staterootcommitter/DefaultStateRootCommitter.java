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
package org.hyperledger.besu.ethereum.mainnet.staterootcommitter;

import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldView.encodeTrieValue;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.RangeManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.TrieNodeCapture;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.PathBasedWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.StorageConsumingMap;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;
import org.hyperledger.besu.plugin.services.worldstate.StateRootComputation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiFunction;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.rlp.RLP;
import org.apache.tuweni.units.bigints.UInt256;

/** Bonsai path-based root from accumulated block updates (no BAL background). */
public class DefaultStateRootCommitter implements StateRootCommitter {

  private final BiFunction<BonsaiWorldState, Address, Hash> addressHasher;

  public DefaultStateRootCommitter() {
    this((bonsai, address) -> address.addressHash());
  }

  public DefaultStateRootCommitter(
      final BiFunction<BonsaiWorldState, Address, Hash> addressHasher) {
    this.addressHasher = addressHasher;
  }

  @Override
  public StateRootComputation compute(
      final MutableWorldState mutableWorldState,
      final BlockHeader blockHeader,
      final WorldUpdater worldUpdater) {
    final PathBasedWorldStateUpdateAccumulator<?> accumulator =
        (PathBasedWorldStateUpdateAccumulator<?>)
            Objects.requireNonNull(
                worldUpdater, "Path-based state root committers require a non-null WorldUpdater");
    final BonsaiWorldState bonsai = (BonsaiWorldState) mutableWorldState;
    final List<StateRootComputations.UpdaterWrite> writes = new ArrayList<>();
    final Hash root =
        new DefaultComputation(
                bonsai, (BonsaiWorldStateUpdateAccumulator) accumulator, addressHasher)
            .executeInto(writes);
    return StateRootComputations.pathBased(root, writes);
  }

  private static final class DefaultComputation {

    private final BonsaiWorldState bonsai;
    private final BonsaiWorldStateUpdateAccumulator worldStateUpdater;
    private final BiFunction<BonsaiWorldState, Address, Hash> addressHasher;

    /** Lock-free queue; storage futures and account staging may append concurrently. */
    private final ConcurrentLinkedQueue<StateRootComputations.UpdaterWrite> writes =
        new ConcurrentLinkedQueue<>();

    /**
     * Futures for storage-trie updates, keyed by address. Launched eagerly so storage I/O overlaps
     * with the sequential account trie staging loop.
     */
    private final Map<Address, CompletableFuture<Hash>> storageFutures = new ConcurrentHashMap<>();

    /** Strategy that persists deferred writes, or drops them when storage is frozen. */
    private final WriteSink sink;

    DefaultComputation(
        final BonsaiWorldState bonsai,
        final BonsaiWorldStateUpdateAccumulator worldStateUpdater,
        final BiFunction<BonsaiWorldState, Address, Hash> addressHasher) {
      this.bonsai = bonsai;
      this.worldStateUpdater = worldStateUpdater;
      this.addressHasher = addressHasher;
      this.sink = bonsai.isStorageFrozen() ? new FrozenSink() : new PersistingSink(writes);
    }

    Hash executeInto(final List<StateRootComputations.UpdaterWrite> writeSink) {
      clearStorage();
      if (!sink.isFrozen()) {
        collectCodeWrites();
      }

      final MerkleTrie<Bytes, Bytes> accountTrie = bonsai.createAccountStateTrie();

      // Step 1: launch storage trie updates concurrently for every account whose storage changed.
      for (final Map.Entry<Address, StorageConsumingMap<StorageSlotKey, BonsaiValue<UInt256>>>
          storageAccountUpdate : worldStateUpdater.getStorageToUpdate().entrySet()) {
        final Address address = storageAccountUpdate.getKey();
        final BonsaiValue<BonsaiAccount> accountValue =
            worldStateUpdater.getAccountsToUpdate().get(address);
        if (accountValue == null) {
          continue;
        }
        if (hasStorageChange(address, storageAccountUpdate.getValue())) {
          storageFutures.put(
              address,
              CompletableFuture.supplyAsync(
                  () -> updateStorageTrie(address, storageAccountUpdate.getValue()),
                  BlockProcessingExecutors.storageTrieExecutor()));
        } else if (accountValue.getUpdated() != null) {
          // an earlier computation on this accumulator can have left the root of slots written
          // back since
          accountValue
              .getUpdated()
              .setStorageRoot(startingStorageRoot(address, accountValue.getPrior()));
        }
      }

      // Step 2: remove deleted accounts directly; defer updates to join storage futures inline.
      for (final Map.Entry<Address, BonsaiValue<BonsaiAccount>> accountUpdate :
          worldStateUpdater.getAccountsToUpdate().entrySet()) {
        final Address address = accountUpdate.getKey();
        final BonsaiValue<BonsaiAccount> accountValue = accountUpdate.getValue();
        if (isUnchanged(address, accountValue)) {
          // an unchanged account keeps its leaf and flat entry, rewriting them only costs time
          continue;
        }
        final Hash addressHash = addressHasher.apply(bonsai, address);
        try {
          if (accountValue.getUpdated() == null) {
            final CompletableFuture<Hash> storageFuture = storageFutures.get(address);
            if (storageFuture != null) {
              storageFuture.join();
            }
            sink.removeAccountInfoState(addressHash);
            accountTrie.remove(addressHash.getBytes());
          } else {
            accountTrie.putDeferred(
                addressHash.getBytes(),
                ignored -> resolveUpdatedAccount(address, addressHash, accountValue));
          }
        } catch (MerkleTrieException e) {
          throw new MerkleTrieException(
              e.getMessage(), Optional.of(address), e.getHash(), e.getLocation());
        }
      }

      commitTrie(
          accountTrie,
          Function.identity(),
          (location, hash, value) -> u -> u.putTrieNode(location, hash, value));
      writeSink.addAll(writes);
      return Hash.wrap(accountTrie.getRootHash());
    }

    private Optional<Bytes> resolveUpdatedAccount(
        final Address address,
        final Hash addressHash,
        final BonsaiValue<BonsaiAccount> accountValue) {
      final BonsaiAccount updatedAccount = accountValue.getUpdated();
      final CompletableFuture<Hash> storageFuture = storageFutures.get(address);
      if (storageFuture != null) {
        final Hash newStorageRoot = storageFuture.join();
        updatedAccount.setStorageRoot(newStorageRoot);
      }

      final Bytes accountValueBytes = updatedAccount.serializeAccount();
      sink.putAccountInfoState(addressHash, accountValueBytes);
      return Optional.of(accountValueBytes);
    }

    private Hash updateStorageTrie(
        final Address updatedAddress,
        final StorageConsumingMap<StorageSlotKey, BonsaiValue<UInt256>> storageUpdates) {

      final boolean accountDeleted =
          worldStateUpdater.getAccountsToUpdate().get(updatedAddress).getUpdated() == null;
      if (accountDeleted && sink.isFrozen()) {
        return Hash.EMPTY_TRIE_HASH;
      }

      final Hash updatedAddressHash = updatedAddress.addressHash();
      final BonsaiAccount accountOriginal =
          worldStateUpdater.getAccountsToUpdate().get(updatedAddress).getPrior();
      final boolean storageCleared = worldStateUpdater.getStorageToClear().contains(updatedAddress);
      final MerkleTrie<Bytes, Bytes> storageTrie =
          bonsai.createStorageTrie(
              updatedAddressHash, startingStorageRoot(updatedAddress, accountOriginal));

      for (final Map.Entry<StorageSlotKey, BonsaiValue<UInt256>> storageUpdate :
          storageUpdates.entrySet()) {
        final Hash slotHash = storageUpdate.getKey().getSlotHash();
        final UInt256 updatedStorage = storageUpdate.getValue().getUpdated();
        try {
          if (storageCleared || !storageUpdate.getValue().isUnchanged()) {
            if (updatedStorage == null || updatedStorage.equals(UInt256.ZERO)) {
              sink.removeStorageValueBySlotHash(updatedAddressHash, slotHash);
              storageTrie.remove(slotHash.getBytes());
            } else {
              sink.putStorageValueBySlotHash(updatedAddressHash, slotHash, updatedStorage);
              storageTrie.put(slotHash.getBytes(), encodeTrieValue(updatedStorage));
            }
          }
        } catch (MerkleTrieException e) {
          throw new MerkleTrieException(
              e.getMessage(), Optional.of(updatedAddress), e.getHash(), e.getLocation());
        }
      }

      if (!accountDeleted) {
        commitTrie(
            storageTrie,
            location -> TrieNodeKey.of(updatedAddressHash, location),
            (location, nodeHash, value) ->
                u -> u.putTrieNode(TrieNodeKey.of(updatedAddressHash, location), nodeHash, value));
      }
      return accountDeleted ? Hash.EMPTY_TRIE_HASH : Hash.wrap(storageTrie.getRootHash());
    }

    /**
     * Commits the trie through the sink, and records the nodes it writes when node history is kept.
     * Frozen storage is included: a block run on a frozen copy is the one whose history is kept, so
     * its commit still runs, in memory.
     */
    private void commitTrie(
        final MerkleTrie<Bytes, Bytes> trie,
        final Function<Bytes, Bytes> keyOf,
        final TrieWriteOf writeOf) {
      final TrieNodeCapture capture = bonsai.getNodeCapture();
      if (capture == null) {
        sink.commitTrie(trie, writeOf);
      } else if (sink.isFrozen()) {
        trie.commit((location, hash, value) -> capture.written(keyOf.apply(location), value));
      } else {
        sink.commitTrie(
            trie,
            (location, hash, value) -> {
              capture.written(keyOf.apply(location), value);
              return writeOf.apply(location, hash, value);
            });
      }
    }

    /** The root of the account's storage trie before the block's slot changes. */
    private Hash startingStorageRoot(final Address address, final BonsaiAccount prior) {
      return prior == null || worldStateUpdater.getStorageToClear().contains(address)
          ? Hash.EMPTY_TRIE_HASH
          : prior.getStorageRoot();
    }

    private boolean hasStorageChange(
        final Address address, final Map<StorageSlotKey, BonsaiValue<UInt256>> slots) {
      if (worldStateUpdater.getStorageToClear().contains(address)) {
        return true;
      }
      for (final BonsaiValue<UInt256> slot : slots.values()) {
        if (slot.isChanged()) {
          return true;
        }
      }
      return false;
    }

    /** Whether the block left the account's trie value and storage as it found them. */
    private boolean isUnchanged(final Address address, final BonsaiValue<BonsaiAccount> value) {
      return !storageFutures.containsKey(address)
          && !worldStateUpdater.getStorageToClear().contains(address)
          && BonsaiAccount.trieValueEquals(value.getPrior(), value.getUpdated());
    }

    private void clearStorage() {
      for (final Address address : worldStateUpdater.getStorageToClear()) {
        final BonsaiAccount oldAccount =
            bonsai
                .getWorldStateStorage()
                .getAccount(address.addressHash())
                .map(
                    bytes ->
                        BonsaiAccount.fromRLP(bonsai, address, bytes, true, bonsai.codeCache()))
                .orElse(null);
        if (oldAccount == null) {
          continue;
        }
        final Hash addressHash = addressHasher.apply(bonsai, address);
        final MerkleTrie<Bytes, Bytes> storageTrie =
            bonsai.createStorageTrie(addressHash, oldAccount.getStorageRoot());
        try {
          StorageConsumingMap<StorageSlotKey, BonsaiValue<UInt256>> storageToDelete = null;
          Bytes32 nextKeyHash = Bytes32.ZERO;
          while (true) {
            final Map<Bytes32, Bytes> entriesToDelete = storageTrie.entriesFrom(nextKeyHash, 256);
            if (entriesToDelete.isEmpty()) {
              break;
            }
            if (storageToDelete == null) {
              storageToDelete =
                  worldStateUpdater
                      .getStorageToUpdate()
                      .computeIfAbsent(
                          address,
                          add ->
                              new StorageConsumingMap<>(
                                  address,
                                  new ConcurrentHashMap<>(),
                                  worldStateUpdater.getStoragePreloader()));
            }
            Bytes32 lastKeyHash = null;
            for (final Map.Entry<Bytes32, Bytes> slot : entriesToDelete.entrySet()) {
              final StorageSlotKey storageSlotKey =
                  new StorageSlotKey(Hash.wrap(slot.getKey()), Optional.empty());
              final UInt256 slotValue =
                  UInt256.fromBytes(Bytes32.leftPad(RLP.decodeValue(slot.getValue())));
              sink.removeStorageValueBySlotHash(addressHash, storageSlotKey.getSlotHash());
              storageToDelete
                  .computeIfAbsent(storageSlotKey, key -> new BonsaiValue<>(slotValue, null, true))
                  .setPrior(slotValue);
              lastKeyHash = slot.getKey();
            }
            entriesToDelete.keySet().forEach(storageTrie::remove);
            if (entriesToDelete.size() < 256) {
              break;
            }
            final Optional<Bytes32> maybeNextKeyHash = RangeManager.incrementBytes32(lastKeyHash);
            if (maybeNextKeyHash.isEmpty()) {
              break;
            }
            nextKeyHash = maybeNextKeyHash.get();
          }
        } catch (MerkleTrieException e) {
          throw new MerkleTrieException(
              e.getMessage(), Optional.of(address), e.getHash(), e.getLocation());
        }
      }
    }

    private void collectCodeWrites() {
      for (final Map.Entry<Address, BonsaiValue<Bytes>> codeUpdate :
          worldStateUpdater.getCodeToUpdate().entrySet()) {
        final Bytes updatedCode = codeUpdate.getValue().getUpdated();
        final Hash accountHash = codeUpdate.getKey().addressHash();
        final Bytes priorCode = codeUpdate.getValue().getPrior();

        if (Objects.equals(priorCode, updatedCode)
            || (codeIsEmpty(priorCode) && codeIsEmpty(updatedCode))) {
          continue;
        }

        if (codeIsEmpty(updatedCode)) {
          final Hash priorCodeHash = Hash.hash(priorCode);
          sink.removeCode(accountHash, priorCodeHash);
        } else {
          final Hash codeHash = Hash.hash(updatedCode);
          sink.putCode(accountHash, codeHash, updatedCode);
        }
      }
    }

    private static boolean codeIsEmpty(final Bytes value) {
      return value == null || value.isEmpty();
    }
  }
}
