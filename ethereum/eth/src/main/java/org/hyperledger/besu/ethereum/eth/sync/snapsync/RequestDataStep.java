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
package org.hyperledger.besu.ethereum.eth.sync.snapsync;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.snap.RetryingGetAccountRangeFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.snap.RetryingGetBytecodeFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.snap.RetryingGetStorageRangeFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.snap.RetryingGetTrieNodeFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.task.EthTask;
import org.hyperledger.besu.ethereum.eth.messages.snap.AccountRangeMessage;
import org.hyperledger.besu.ethereum.eth.messages.snap.StorageRangeMessage;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.AccountRangeDataRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.BytecodeRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.SnapDataRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.SnapRequestContext;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.StorageRangeDataRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.heal.AccountFlatDatabaseHealingRangeRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.heal.StorageFlatDatabaseHealingRangeRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.heal.TrieNodeHealingRequest;
import org.hyperledger.besu.ethereum.proof.WorldStateProofProvider;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.RangeManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.worldstate.FlatDbMode;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.services.tasks.Task;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.Lists;
import kotlin.collections.ArrayDeque;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RequestDataStep {
  private static final Logger LOG = LoggerFactory.getLogger(RequestDataStep.class);
  private final WorldStateStorageCoordinator worldStateStorageCoordinator;
  private final SnapSyncProcessState fastSyncState;
  private final SnapRequestContext downloadState;
  private final SnapSyncConfiguration snapSyncConfiguration;
  private final MetricsSystem metricsSystem;
  private final EthContext ethContext;
  private final WorldStateProofProvider worldStateProofProvider;

  public RequestDataStep(
      final EthContext ethContext,
      final WorldStateStorageCoordinator worldStateStorageCoordinator,
      final SnapSyncProcessState fastSyncState,
      final SnapRequestContext downloadState,
      final SnapSyncConfiguration snapSyncConfiguration,
      final MetricsSystem metricsSystem) {
    this.worldStateStorageCoordinator = worldStateStorageCoordinator;
    this.fastSyncState = fastSyncState;
    this.downloadState = downloadState;
    this.snapSyncConfiguration = snapSyncConfiguration;
    this.metricsSystem = metricsSystem;
    this.ethContext = ethContext;
    this.worldStateProofProvider = new WorldStateProofProvider(worldStateStorageCoordinator);
  }

  public CompletableFuture<Task<SnapDataRequest>> requestAccount(
      final Task<SnapDataRequest> requestTask) {

    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();
    final AccountRangeDataRequest accountDataRequest =
        (AccountRangeDataRequest) requestTask.getData();
    final EthTask<AccountRangeMessage.AccountRangeData> getAccountTask =
        RetryingGetAccountRangeFromPeerTask.forAccountRange(
            ethContext,
            accountDataRequest.getStartKeyHash(),
            accountDataRequest.getEndKeyHash(),
            blockHeader,
            metricsSystem);
    downloadState.addOutstandingTask(getAccountTask);
    return getAccountTask
        .run()
        .orTimeout(10, TimeUnit.SECONDS)
        .handle(
            (response, error) -> {
              downloadState.removeOutstandingTask(getAccountTask);
              if (response != null) {
                // an exception would restart snap sync, so the request is retried instead
                try {
                  accountDataRequest.setRootHash(blockHeader.getStateRoot());
                  accountDataRequest.addResponse(
                      worldStateProofProvider, response.accounts(), response.proofs());
                } catch (final Exception e) {
                  LOG.error("Error while processing account range response", e);
                }
              }
              if (error != null) {
                LOG.atDebug()
                    .setMessage("Error handling account download accounts ({} - {}) task: {}")
                    .addArgument(accountDataRequest.getStartKeyHash())
                    .addArgument(accountDataRequest.getEndKeyHash())
                    .addArgument(error)
                    .log();
              }
              return requestTask;
            });
  }

  public CompletableFuture<List<Task<SnapDataRequest>>> requestStorage(
      final List<Task<SnapDataRequest>> requestTasks) {
    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();
    final Hash stateRoot = blockHeader.getStateRoot();
    // Peers send nothing for an account without storage, which would never complete its requests,
    // so the requests of an account that a refresh proved empty at this pivot are completed here.
    final List<StorageRangeDataRequest> requestsToSend = new ArrayList<>();
    for (final Task<SnapDataRequest> task : requestTasks) {
      // the storage pipelines only carry storage range requests
      final StorageRangeDataRequest request = (StorageRangeDataRequest) task.getData();
      if (isProvenWithoutStorage(request.getAccountHash(), stateRoot)) {
        request.setRootHash(stateRoot);
        request.addResponse(
            downloadState, worldStateProofProvider, new TreeMap<>(), new ArrayDeque<>());
      } else {
        requestsToSend.add(request);
      }
    }
    if (requestsToSend.isEmpty()) {
      return CompletableFuture.completedFuture(requestTasks);
    }
    final List<Hash> accountHashes =
        requestsToSend.stream()
            .map(StorageRangeDataRequest::getAccountHash)
            .collect(Collectors.toList());
    final Bytes32 minRange =
        requestsToSend.size() == 1
            ? requestsToSend.get(0).getStartKeyHash()
            : RangeManager.MIN_RANGE;
    final Bytes32 maxRange =
        requestsToSend.size() == 1 ? requestsToSend.get(0).getEndKeyHash() : RangeManager.MAX_RANGE;
    final List<Bytes32> accountHashesAsBytes32 =
        accountHashes.stream()
            .map(hash -> Bytes32.wrap(hash.getBytes()))
            .collect(Collectors.toList());
    final EthTask<StorageRangeMessage.SlotRangeData> getStorageRangeTask =
        RetryingGetStorageRangeFromPeerTask.forStorageRange(
            ethContext, accountHashesAsBytes32, minRange, maxRange, blockHeader, metricsSystem);
    downloadState.addOutstandingTask(getStorageRangeTask);
    return getStorageRangeTask
        .run()
        .orTimeout(10, TimeUnit.SECONDS)
        .handle(
            (response, error) -> {
              downloadState.removeOutstandingTask(getStorageRangeTask);
              if (response != null) {
                final ArrayDeque<NavigableMap<Bytes32, Bytes>> slots = new ArrayDeque<>();
                /*
                 * Checks if the response represents an "empty range".
                 *
                 * An "empty range" is defined as a response where at least one proof exists
                 * and either no slots are present, or the first slot is empty
                 */
                try {
                  final boolean isEmptyRange =
                      (response.slots().isEmpty() || response.slots().get(0).isEmpty())
                          && !response.proofs().isEmpty();
                  if (isEmptyRange) { // empty range detected
                    slots.add(new TreeMap<>());
                  } else {
                    slots.addAll(response.slots());
                  }
                  for (int i = 0; i < slots.size(); i++) {
                    final StorageRangeDataRequest request = requestsToSend.get(i);
                    request.setRootHash(stateRoot);
                    request.addResponse(
                        downloadState,
                        worldStateProofProvider,
                        slots.get(i),
                        i < slots.size() - 1 ? new ArrayDeque<>() : response.proofs());
                  }
                  if (response.slots().isEmpty() && response.proofs().isEmpty()) {
                    refreshOutdatedStorageRoots(requestsToSend, stateRoot);
                  }
                } catch (final Exception e) {
                  LOG.error("Error while processing storage range response", e);
                }
              }
              if (error != null) {
                LOG.atDebug()
                    .setMessage("Error handling storage range request task: {}")
                    .addArgument(error)
                    .log();
              }
              return requestTasks;
            });
  }

  private boolean isProvenWithoutStorage(final Hash accountHash, final Hash stateRoot) {
    return downloadState
        .getRefreshedStorageRoot(accountHash)
        .filter(
            refreshed ->
                refreshed.stateRoot().equals(stateRoot)
                    && refreshed.storageRoot().equals(MerkleTrie.EMPTY_TRIE_NODE_HASH))
        .isPresent();
  }

  /**
   * A peer that sends neither slots nor proofs has no storage to give for the requested accounts,
   * as is the case for an account whose storage was cleared since the pivot its storage root is
   * from. A peer that cannot serve the request answers the same way, so the storage roots that may
   * be outdated are refreshed to tell the two apart. A root already proven at this pivot cannot be
   * outdated and is not refreshed.
   */
  private void refreshOutdatedStorageRoots(
      final List<StorageRangeDataRequest> requests, final Hash stateRoot) {
    for (final StorageRangeDataRequest request : requests) {
      if (!request.isStorageRootValidAt(stateRoot)) {
        downloadState.requestStorageRootRefresh(request.getAccountHash());
      }
    }
  }

  public CompletableFuture<List<Task<SnapDataRequest>>> requestCode(
      final List<Task<SnapDataRequest>> requestTasks) {
    final List<Bytes32> codeHashes =
        requestTasks.stream()
            .map(Task::getData)
            .map(BytecodeRequest.class::cast)
            .map(BytecodeRequest::getCodeHash)
            .distinct()
            .collect(Collectors.toList());
    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();
    final EthTask<Map<Bytes32, Bytes>> getByteCodeTask =
        RetryingGetBytecodeFromPeerTask.forByteCode(
            ethContext, codeHashes, blockHeader, metricsSystem);
    downloadState.addOutstandingTask(getByteCodeTask);
    return getByteCodeTask
        .run()
        .orTimeout(10, TimeUnit.SECONDS)
        .handle(
            (response, error) -> {
              downloadState.removeOutstandingTask(getByteCodeTask);
              if (response != null) {
                for (Task<SnapDataRequest> requestTask : requestTasks) {
                  final BytecodeRequest request = (BytecodeRequest) requestTask.getData();
                  request.setRootHash(blockHeader.getStateRoot());
                  if (response.containsKey(request.getCodeHash())) {
                    request.setCode(response.get(request.getCodeHash()));
                  }
                }
              }
              if (error != null) {
                LOG.atDebug()
                    .setMessage("Error handling code request task: {}")
                    .addArgument(error)
                    .log();
              }
              return requestTasks;
            });
  }

  public CompletableFuture<List<Task<SnapDataRequest>>> requestTrieNodeByPath(
      final List<Task<SnapDataRequest>> requestTasks) {

    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();
    final Map<Bytes, List<Bytes>> message = new HashMap<>();
    requestTasks.stream()
        .map(Task::getData)
        .map(TrieNodeHealingRequest.class::cast)
        .map(TrieNodeHealingRequest::getTrieNodePath)
        .forEach(
            path -> {
              final List<Bytes> bytes =
                  message.computeIfAbsent(path.get(0), k -> Lists.newArrayList());
              if (path.size() > 1) {
                bytes.add(path.get(1));
              }
            });
    final EthTask<Map<Bytes, Bytes>> getTrieNodeFromPeerTask =
        RetryingGetTrieNodeFromPeerTask.forTrieNodes(
            ethContext, message, blockHeader, metricsSystem);
    downloadState.addOutstandingTask(getTrieNodeFromPeerTask);
    return getTrieNodeFromPeerTask
        .run()
        .orTimeout(10, TimeUnit.SECONDS)
        .handle(
            (response, error) -> {
              downloadState.removeOutstandingTask(getTrieNodeFromPeerTask);
              if (response != null) {
                for (final Task<SnapDataRequest> task : requestTasks) {
                  final TrieNodeHealingRequest request = (TrieNodeHealingRequest) task.getData();
                  final Bytes matchingData = response.get(request.getPathId());
                  if (matchingData != null) {
                    request.setData(matchingData);
                  }
                }
              }
              if (error != null) {
                LOG.atDebug()
                    .setMessage("Error handling trie node request task: {}")
                    .addArgument(error)
                    .log();
              }
              return requestTasks;
            });
  }

  /**
   * Retrieves local accounts from the flat database and generates the necessary proof, updates the
   * data request with the retrieved information, and returns the modified data request task.
   *
   * <p>Reading a range and proving it against the trie is local work that only depends on the
   * request, so it runs on the computation threads and several ranges are checked at once.
   *
   * @param requestTask request data to fill
   * @return data request with local accounts
   */
  public CompletableFuture<Task<SnapDataRequest>> requestLocalFlatAccounts(
      final Task<SnapDataRequest> requestTask) {
    return ethContext
        .getScheduler()
        .scheduleComputationTask(
            () -> {
              loadLocalFlatAccounts(requestTask);
              return requestTask;
            });
  }

  private void loadLocalFlatAccounts(final Task<SnapDataRequest> requestTask) {

    final AccountFlatDatabaseHealingRangeRequest accountDataRequest =
        (AccountFlatDatabaseHealingRangeRequest) requestTask.getData();
    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();

    // the map comes back sorted, and copying it into another one would sort every entry again
    final NavigableMap<Bytes32, Bytes> accounts =
        worldStateStorageCoordinator.isMatchingFlatMode(FlatDbMode.FULL)
            ? worldStateStorageCoordinator
                .getStrategy(BonsaiWorldStateKeyValueStorage.class)
                .streamFlatAccounts(
                    accountDataRequest.getStartKeyHash(),
                    accountDataRequest.getEndKeyHash(),
                    snapSyncConfiguration.getLocalFlatAccountCountToHealPerRequest())
            : new TreeMap<>();

    final List<Bytes> proofs = new ArrayList<>();
    if (!accounts.isEmpty()) {
      // generate range proof if accounts are present; it must cover the path of the start key,
      // which is not an account in a range that continues a previous one
      proofs.addAll(
          worldStateProofProvider.getAccountProofRelatedNodes(
              blockHeader.getStateRoot(), accountDataRequest.getStartKeyHash()));
      proofs.addAll(
          worldStateProofProvider.getAccountProofRelatedNodes(
              blockHeader.getStateRoot(), accounts.lastKey()));
    }

    accountDataRequest.setRootHash(blockHeader.getStateRoot());
    accountDataRequest.addLocalData(worldStateProofProvider, accounts, new ArrayDeque<>(proofs));
  }

  /**
   * Retrieves local storage slots from the flat database and generates the necessary proof, updates
   * the data request with the retrieved information, and returns the modified data request task.
   *
   * <p>Like {@link #requestLocalFlatAccounts}, this runs on the computation threads.
   *
   * @param requestTask request data to fill
   * @return data request with local slots
   */
  public CompletableFuture<Task<SnapDataRequest>> requestLocalFlatStorages(
      final Task<SnapDataRequest> requestTask) {
    return ethContext
        .getScheduler()
        .scheduleComputationTask(
            () -> {
              loadLocalFlatStorages(requestTask);
              return requestTask;
            });
  }

  private void loadLocalFlatStorages(final Task<SnapDataRequest> requestTask) {

    final StorageFlatDatabaseHealingRangeRequest storageDataRequest =
        (StorageFlatDatabaseHealingRangeRequest) requestTask.getData();
    final BlockHeader blockHeader = fastSyncState.getPivotBlockHeader().get();

    storageDataRequest.setRootHash(blockHeader.getStateRoot());

    // the map comes back sorted, and copying it into another one would sort every entry again
    final NavigableMap<Bytes32, Bytes> slots =
        worldStateStorageCoordinator.isMatchingFlatMode(FlatDbMode.FULL)
            ? worldStateStorageCoordinator
                .getStrategy(BonsaiWorldStateKeyValueStorage.class)
                .streamFlatStorages(
                    storageDataRequest.getAccountHash(),
                    storageDataRequest.getStartKeyHash(),
                    storageDataRequest.getEndKeyHash(),
                    snapSyncConfiguration.getLocalFlatStorageCountToHealPerRequest())
            : new TreeMap<>();

    final List<Bytes> proofs = new ArrayList<>();
    if (!slots.isEmpty()) {
      // generate range proof if slots are present; it must cover the path of the start key,
      // which is not a slot in a range that continues a previous one
      proofs.addAll(
          worldStateProofProvider.getStorageProofRelatedNodes(
              storageDataRequest.getStorageRoot(),
              Bytes32.wrap(storageDataRequest.getAccountHash().getBytes()),
              storageDataRequest.getStartKeyHash()));
      proofs.addAll(
          worldStateProofProvider.getStorageProofRelatedNodes(
              storageDataRequest.getStorageRoot(),
              Bytes32.wrap(storageDataRequest.getAccountHash().getBytes()),
              slots.lastKey()));
    }
    storageDataRequest.addLocalData(worldStateProofProvider, slots, new ArrayDeque<>(proofs));
  }
}
