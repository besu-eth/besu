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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.AccountChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.StorageChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListAccountLookup;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.patricia.ParallelStoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BalStateRootCommitterCancellationTest {

  private static final int ACCOUNTS = 8;
  private static final int SLOTS_PER_ACCOUNT = 50;

  private final ExecutorService stateRootExecutor = Executors.newSingleThreadExecutor();
  private final ExecutorService storageExecutor = Executors.newSingleThreadExecutor();
  // one worker, so the account trie resolves accounts one at a time
  private final ForkJoinPool accountTriePool = new ForkJoinPool(1);

  // one worker, so the storage trie applies its updates one subtree at a time
  private final ForkJoinPool storageTriePool = new ForkJoinPool(1);

  // a storage future completes inside its task, so the computation can close the parent before
  // a finished task returns; a task that has not started by then is one the close did not wait for
  private final AtomicInteger submittedStorageTasks = new AtomicInteger();
  private final AtomicInteger startedStorageTasks = new AtomicInteger();
  private final Executor storageTrieExecutor =
      task -> {
        submittedStorageTasks.incrementAndGet();
        storageExecutor.execute(
            () -> {
              startedStorageTasks.incrementAndGet();
              task.run();
            });
      };

  private final BlockHeader parentHeader = new BlockHeaderTestFixture().number(0).buildHeader();
  private final BlockHeader blockHeader =
      new BlockHeaderTestFixture().number(1).parentHash(parentHeader.getHash()).buildHeader();

  private final BonsaiWorldState parentWorldState = mock(BonsaiWorldState.class);
  private final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
  private final ProtocolContext protocolContext = mock(ProtocolContext.class);

  private final CountDownLatch parentClosed = new CountDownLatch(1);
  private final AtomicBoolean closed = new AtomicBoolean();
  private final AtomicInteger unstartedStorageTasksAtClose = new AtomicInteger(-1);
  private final AtomicInteger storageTrieWorkAfterClose = new AtomicInteger();

  private final AtomicReference<BalStateRootCommitter> committer = new AtomicReference<>();
  private final AtomicInteger slotWrites = new AtomicInteger();
  private final AtomicInteger leafEncodings = new AtomicInteger();
  private final AtomicInteger storageTrieRoots = new AtomicInteger();
  private Supplier<MerkleTrie<Bytes, Bytes>> storageTrieFactory;

  @BeforeEach
  void setUp() {
    final MutableBlockchain blockchain = mock(MutableBlockchain.class);
    when(blockchain.getBlockHeader(parentHeader.getHash())).thenReturn(Optional.of(parentHeader));
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(worldStateArchive.getWorldState(any(WorldStateQueryParams.class)))
        .thenReturn(Optional.of(parentWorldState));

    final BonsaiWorldStateKeyValueStorage storage = mock(BonsaiWorldStateKeyValueStorage.class);
    when(storage.getAccount(any())).thenReturn(Optional.empty());
    when(parentWorldState.getWorldStateStorage()).thenReturn(storage);
    when(storage.getTrieNodeStrategy()).thenReturn(new BonsaiTrieNodeStrategy());
    when(parentWorldState.createAccountStateTrie())
        .thenAnswer(
            invocation ->
                new ParallelStoredMerklePatriciaTrie<Bytes, Bytes>(
                    (location, hash) -> Optional.empty(),
                    Function.identity(),
                    Function.identity(),
                    accountTriePool));
    when(parentWorldState.createStorageTrie(any(), any()))
        .thenAnswer(
            invocation -> {
              recordStorageTrieWork();
              return storageTrieFactory.get();
            });
    doAnswer(
            invocation -> {
              unstartedStorageTasksAtClose.set(
                  submittedStorageTasks.get() - startedStorageTasks.get());
              closed.set(true);
              parentClosed.countDown();
              return null;
            })
        .when(parentWorldState)
        .close();
  }

  @AfterEach
  void tearDown() {
    stateRootExecutor.shutdownNow();
    storageExecutor.shutdownNow();
    accountTriePool.shutdownNow();
    storageTriePool.shutdownNow();
  }

  @Test
  void cancelBeforeTheComputationRunsNeverOpensTheParentWorldState() throws Exception {
    final CountDownLatch stateRootThreadBusy = new CountDownLatch(1);
    stateRootExecutor.execute(
        () -> {
          try {
            stateRootThreadBusy.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    final BalStateRootCommitter balCommitter = newCommitter(storageBal());
    balCommitter.start();
    balCommitter.cancel();
    stateRootThreadBusy.countDown();

    // the executor is single-threaded, so this runs after the computation's task has finished
    stateRootExecutor.submit(() -> {}).get(10, TimeUnit.SECONDS);

    verify(worldStateArchive, never()).getWorldState(any(WorldStateQueryParams.class));
    assertComputeThrowsCancellation(balCommitter);
  }

  @ParameterizedTest(name = "storageFrozen={0}")
  @ValueSource(booleans = {true, false})
  void cancelWhileAStorageTrieIsHashedSkipsTheOtherTasks(final boolean storageFrozen)
      throws Exception {
    // the parallel trie applies the slots when it hashes its nodes, which cancels on its first leaf
    storageTrieFactory = () -> parallelStorageTrie(true);
    final BalStateRootCommitter balCommitter = newCommitter(storageBal(), storageFrozen);
    balCommitter.start();

    assertThat(parentClosed.await(10, TimeUnit.SECONDS)).isTrue();
    assertStorageTasksFinishedBeforeTheParentClosed();
    verify(parentWorldState, times(1)).createStorageTrie(any(), any());
    assertComputeThrowsCancellation(balCommitter);
  }

  @ParameterizedTest(name = "storageFrozen={0}")
  @ValueSource(booleans = {true, false})
  void cancelDuringAStorageTrieUpdateStopsBeforeItsRootAndSkipsTheOtherTasks(
      final boolean storageFrozen) throws Exception {
    // the sequential trie applies each slot as it is written, which cancels on the first one
    storageTrieFactory = this::sequentialStorageTrieCancellingOnFirstWrite;
    final BalStateRootCommitter balCommitter = newCommitter(storageBal(), storageFrozen);
    balCommitter.start();

    assertThat(parentClosed.await(10, TimeUnit.SECONDS)).isTrue();
    assertStorageTasksFinishedBeforeTheParentClosed();
    assertThat(slotWrites).hasValue(SLOTS_PER_ACCOUNT);
    assertThat(storageTrieRoots).hasValue(0);
    verify(parentWorldState, times(1)).createStorageTrie(any(), any());
    assertComputeThrowsCancellation(balCommitter);
  }

  @ParameterizedTest(name = "storageFrozen={0}")
  @ValueSource(booleans = {true, false})
  void cancelFromBlockProcessingWhileAStorageTaskRunsStopsBeforeItsRootAndSkipsTheOtherTasks(
      final boolean storageFrozen) throws Exception {
    final CountDownLatch storageTaskRunning = new CountDownLatch(1);
    final CountDownLatch cancelCalled = new CountDownLatch(1);
    storageTrieFactory =
        () -> {
          storageTaskRunning.countDown();
          try {
            assertThat(cancelCalled.await(10, TimeUnit.SECONDS)).isTrue();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return parallelStorageTrie(false);
        };
    final BalStateRootCommitter balCommitter = newCommitter(storageBal(), storageFrozen);
    balCommitter.start();

    assertThat(storageTaskRunning.await(10, TimeUnit.SECONDS)).isTrue();
    balCommitter.cancel();
    cancelCalled.countDown();

    assertComputeThrowsCancellation(balCommitter);
    assertThat(parentClosed.await(10, TimeUnit.SECONDS)).isTrue();
    assertStorageTasksFinishedBeforeTheParentClosed();
    assertThat(leafEncodings).hasValue(0);
    verify(parentWorldState, times(1)).createStorageTrie(any(), any());
  }

  @Test
  void cancelDuringAccountResolutionStopsTheRemainingAccounts() throws Exception {
    final AtomicInteger resolvedAccounts = new AtomicInteger();
    final List<AccountChanges> accounts = new ArrayList<>();
    for (int i = 0; i < 64; i++) {
      final AccountChanges changes = mock(AccountChanges.class);
      when(changes.address()).thenReturn(Address.fromHexString(String.format("0x%040x", i + 1)));
      when(changes.storageChanges()).thenReturn(List.of());
      when(changes.balanceChanges()).thenReturn(List.of());
      when(changes.codeChanges()).thenReturn(List.of());
      when(changes.hasAnyChange()).thenReturn(true);
      // read first when an account is resolved
      when(changes.nonceChanges())
          .thenAnswer(
              invocation -> {
                if (resolvedAccounts.incrementAndGet() == 1) {
                  committer.get().cancel();
                }
                return List.of();
              });
      accounts.add(changes);
    }
    final BalStateRootCommitter balCommitter = newCommitter(new BlockAccessList(accounts));
    balCommitter.start();

    assertThat(parentClosed.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(resolvedAccounts).hasValue(1);
    assertComputeThrowsCancellation(balCommitter);
  }

  private BalStateRootCommitter newCommitter(final BlockAccessList bal) {
    return newCommitter(bal, true);
  }

  private BalStateRootCommitter newCommitter(
      final BlockAccessList bal, final boolean storageFrozen) {
    final BalStateRootCommitter balCommitter =
        new BalStateRootCommitter(
            protocolContext,
            blockHeader,
            BlockAccessListAccountLookup.of(bal),
            storageFrozen,
            stateRootExecutor,
            storageTrieExecutor);
    committer.set(balCommitter);
    return balCommitter;
  }

  private MerkleTrie<Bytes, Bytes> parallelStorageTrie(final boolean cancelOnFirstLeafEncoding) {
    // leaf values are encoded when the trie hashes the leaves it built from the staged updates
    final Function<Bytes, Bytes> countingSerializer =
        value -> {
          recordStorageTrieWork();
          if (leafEncodings.incrementAndGet() == 1 && cancelOnFirstLeafEncoding) {
            committer.get().cancel();
          }
          return value;
        };
    return new ParallelStoredMerklePatriciaTrie<>(
        (location, hash) -> Optional.empty(),
        countingSerializer,
        Function.identity(),
        storageTriePool);
  }

  private MerkleTrie<Bytes, Bytes> sequentialStorageTrieCancellingOnFirstWrite() {
    final StoredMerklePatriciaTrie<Bytes, Bytes> trie =
        spy(
            new StoredMerklePatriciaTrie<Bytes, Bytes>(
                (location, hash) -> Optional.empty(), Function.identity(), Function.identity()));
    doAnswer(
            invocation -> {
              recordStorageTrieWork();
              if (slotWrites.incrementAndGet() == 1) {
                committer.get().cancel();
              }
              return invocation.callRealMethod();
            })
        .when(trie)
        .put(any(Bytes.class), any(Bytes.class));
    doAnswer(
            invocation -> {
              storageTrieRoots.incrementAndGet();
              return invocation.callRealMethod();
            })
        .when(trie)
        .getRootHash();
    return trie;
  }

  private void recordStorageTrieWork() {
    if (closed.get()) {
      storageTrieWorkAfterClose.incrementAndGet();
    }
  }

  private void assertStorageTasksFinishedBeforeTheParentClosed() throws InterruptedException {
    assertThat(unstartedStorageTasksAtClose).hasValue(0);
    storageExecutor.shutdown();
    assertThat(storageExecutor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    assertThat(storageTrieWorkAfterClose).hasValue(0);
  }

  private static BlockAccessList storageBal() {
    final List<AccountChanges> accounts = new ArrayList<>();
    for (int i = 0; i < ACCOUNTS; i++) {
      final List<SlotChanges> slots = new ArrayList<>();
      for (int slot = 0; slot < SLOTS_PER_ACCOUNT; slot++) {
        slots.add(
            new SlotChanges(
                new StorageSlotKey(UInt256.valueOf(slot)),
                List.of(new StorageChange(0, UInt256.valueOf(slot + 1L)))));
      }
      accounts.add(
          new AccountChanges(
              Address.fromHexString(String.format("0x%040x", i + 1)),
              slots,
              List.of(),
              List.of(),
              List.of(),
              List.of()));
    }
    return new BlockAccessList(accounts);
  }

  private void assertComputeThrowsCancellation(final BalStateRootCommitter balCommitter) {
    assertThatThrownBy(
            () ->
                balCommitter.compute(
                    mock(MutableWorldState.class), blockHeader, mock(WorldUpdater.class)))
        .isInstanceOf(CancellationException.class);
  }
}
