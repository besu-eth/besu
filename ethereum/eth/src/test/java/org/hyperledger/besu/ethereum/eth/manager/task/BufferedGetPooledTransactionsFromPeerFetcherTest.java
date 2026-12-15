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
package org.hyperledger.besu.ethereum.eth.manager.task;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.eth.manager.task.BufferedGetPooledTransactionsFromPeerFetcher.MAX_HASHES;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.CodeDelegationListLimit;
import org.hyperledger.besu.ethereum.core.kzg.CellMask;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.core.transactions.TransactionAnnouncements;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutor;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResult;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetPooledTransactionsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.messages.GetPooledTransactionsMessage;
import org.hyperledger.besu.ethereum.eth.transactions.FrameClaimCheck;
import org.hyperledger.besu.ethereum.eth.transactions.PeerTransactionTracker;
import org.hyperledger.besu.ethereum.eth.transactions.ProofGasBudget;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAnnouncement;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolMetrics;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.metrics.StubMetricsSystem;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class BufferedGetPooledTransactionsFromPeerFetcherTest {

  private @Mock EthPeer ethPeer;
  private @Mock EthPeer otherPeer;
  private @Mock TransactionPool transactionPool;
  private @Mock EthContext ethContext;
  private @Mock EthPeers ethPeers;
  private @Mock PeerTaskExecutor peerTaskExecutor;

  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final EthScheduler ethScheduler = new DeterministicEthScheduler();

  private BufferedGetPooledTransactionsFromPeerFetcher fetcher;
  private PeerTransactionTracker transactionTracker;

  @BeforeEach
  public void setup() {
    lenient()
        .when(transactionPool.codeDelegationListLimit())
        .thenReturn(CodeDelegationListLimit.UNLIMITED);
    when(ethContext.getEthPeers()).thenReturn(ethPeers);
    when(ethContext.getScheduler()).thenReturn(ethScheduler);
    when(ethPeers.getMaxPeers()).thenReturn(25);
    when(ethPeer.isDisconnected()).thenReturn(false);
    when(ethPeer.getId()).thenReturn(Bytes.of(1));
    transactionTracker =
        new PeerTransactionTracker(TransactionPoolConfiguration.DEFAULT, ethPeers, ethScheduler);
    transactionTracker.onPeerConnected(ethPeer);
    when(ethContext.getPeerTaskExecutor()).thenReturn(peerTaskExecutor);
    fetcher =
        new BufferedGetPooledTransactionsFromPeerFetcher(
            ethContext,
            ethPeer,
            transactionPool,
            transactionTracker,
            new FrameClaimCheck(
                transactionPool,
                transactionTracker,
                new ProofGasBudget(() -> 25),
                new TransactionPoolMetrics(new StubMetricsSystem())),
            EthProtocolConfiguration.DEFAULT_MAX_TRANSACTIONS_MESSAGE_SIZE);
  }

  @Test
  public void requestTransactionShouldStartTaskWhenUnknownTransaction() {
    final Transaction transaction = generator.transaction();
    final List<Transaction> taskResult = List.of(transaction);
    final PeerTaskExecutorResult<List<Transaction>> peerTaskResult =
        new PeerTaskExecutorResult<>(
            Optional.of(taskResult), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer));

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(peerTaskResult);

    // Add hashes to the transaction tracker as if they were announced by the peer
    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(List.of(transaction)));
    fetcher.requestTransactions();

    verify(peerTaskExecutor)
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));

    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool, times(1)).addRemoteTransactions(taskResult);

    assertThat(transactionTracker.hasPeerSeenAnnouncement(ethPeer, transaction.getHash())).isTrue();
  }

  @Test
  public void requestTransactionShouldDisconnectPeerThatReturnsAFalseClaim() {
    final Transaction transaction = frameTransaction();
    final List<Transaction> taskResult = List.of(transaction);
    final PeerTaskExecutorResult<List<Transaction>> peerTaskResult =
        new PeerTaskExecutorResult<>(
            Optional.of(taskResult), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer));
    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(peerTaskResult);
    when(transactionPool.firstFalseClaim(taskResult)).thenReturn(Optional.of(transaction));

    announceFrameTransaction(transaction);
    fetcher.requestTransactions();

    verify(ethPeer).disconnect(DisconnectReason.SUBPROTOCOL_TRIGGERED_INVALID_PROOF);
    verify(transactionPool, never()).addRemoteTransactions(any());
    assertThat(transactionTracker.hasPeerSeenTransaction(ethPeer, transaction.getHash())).isFalse();
  }

  @Test
  public void requestTransactionShouldDropAFrameTransactionOverThePeersProofGasBudget() {
    final Transaction transaction = generator.transaction();
    final Transaction overBudget = frameTransactionWithLeanSphincsProofs(302);
    final List<Transaction> taskResult = List.of(transaction, overBudget);
    final PeerTaskExecutorResult<List<Transaction>> peerTaskResult =
        new PeerTaskExecutorResult<>(
            Optional.of(taskResult), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer));
    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(peerTaskResult);

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(List.of(transaction)));
    announceFrameTransaction(overBudget);
    fetcher.requestTransactions();

    verify(transactionPool, never()).firstFalseClaim(any());
    verify(transactionPool).addRemoteTransactions(List.of(transaction));
    assertThat(transactionTracker.hasPeerSeenTransaction(ethPeer, transaction.getHash())).isTrue();
    assertThat(transactionTracker.hasPeerSeenTransaction(ethPeer, overBudget.getHash())).isFalse();
  }

  @Test
  public void requestTransactionShouldNotVerifyATransactionSeenWhileRequested() {
    final Transaction transaction = frameTransaction();
    final List<Transaction> taskResult = List.of(transaction);
    final PeerTaskExecutorResult<List<Transaction>> peerTaskResult =
        new PeerTaskExecutorResult<>(
            Optional.of(taskResult), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer));
    transactionTracker.onPeerConnected(otherPeer);
    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenAnswer(
            unused -> {
              transactionTracker.markTransactionsAsSeen(otherPeer, List.of(transaction.getHash()));
              return peerTaskResult;
            });

    announceFrameTransaction(transaction);
    fetcher.requestTransactions();

    verify(transactionPool, never()).firstFalseClaim(any());
    verify(ethPeer, never()).disconnect(any(DisconnectReason.class));
    verify(transactionPool).addRemoteTransactions(List.of());
  }

  @Test
  public void requestTransactionShouldSplitRequestIntoSeveralTasks() {
    final List<Transaction> transactions =
        IntStream.range(0, MAX_HASHES + 1).mapToObj(unused -> generator.transaction()).toList();

    // Add hashes to the transaction tracker as if they were announced by the peer
    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    final var taskResult1 = transactions.subList(0, MAX_HASHES);

    final var taskResult2 = transactions.subList(MAX_HASHES, transactions.size());

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(taskResult1), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(taskResult2), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(2))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(taskResult1);
    verify(transactionPool).addRemoteTransactions(taskResult2);
  }

  @Test
  public void requestTransactionShouldSplitRequestWhenCumulativeSizeExceedsLimit() {
    final int maxSize = EthProtocolConfiguration.DEFAULT_MAX_TRANSACTIONS_MESSAGE_SIZE;
    final List<Transaction> transactions =
        IntStream.range(0, 3).mapToObj(unused -> generator.transaction()).toList();

    // Two announcements whose combined size exceeds the limit; the third fits in a second batch
    final long halfPlusOne = maxSize / 2L + 1;
    transactionTracker.receivedAnnouncements(
        ethPeer,
        List.of(
            TransactionAnnouncements.create(
                transactions.get(0).getHash(), TransactionType.FRONTIER, halfPlusOne),
            TransactionAnnouncements.create(
                transactions.get(1).getHash(), TransactionType.FRONTIER, halfPlusOne),
            TransactionAnnouncements.create(
                transactions.get(2).getHash(), TransactionType.FRONTIER, 1L)));

    final var firstBatch = transactions.subList(0, 2);
    final var secondBatch = transactions.subList(2, 3);

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(firstBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(secondBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(2))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(firstBatch);
    verify(transactionPool).addRemoteTransactions(secondBatch);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactionShouldDiscardOversizedAnnouncementAndNotLoopForever() {
    final int maxSize = EthProtocolConfiguration.DEFAULT_MAX_TRANSACTIONS_MESSAGE_SIZE;
    final Transaction transaction = generator.transaction();

    // Announcement whose size exceeds the message size limit — the peer cannot return it
    transactionTracker.receivedAnnouncements(
        ethPeer,
        List.of(
            TransactionAnnouncements.create(
                transaction.getHash(), TransactionType.FRONTIER, (long) maxSize + 1)));

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(List.of()), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    // Exactly one request is made; the oversized transaction is never added to the pool
    verify(peerTaskExecutor)
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestOnlyNotAlreadySeenTransactions() {
    final List<Transaction> transactions =
        IntStream.range(0, MAX_HASHES + 1).mapToObj(unused -> generator.transaction()).toList();

    // tx index to mark as already seen
    final int alreadySeenTxIndex = MAX_HASHES / 2;

    // Add hashes to the transaction tracker as if they were announced by the peer,
    // there should be 2 requests, but we will mark one as already seen,
    // so we only expect one sent.
    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    transactionTracker.markTransactionsAsSeen(
        ethPeer, List.of(transactions.get(alreadySeenTxIndex).getHash()));

    final var taskResult = new ArrayList<>(transactions);
    taskResult.remove(alreadySeenTxIndex);

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(taskResult), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    verify(peerTaskExecutor)
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(taskResult);
  }

  @Test
  public void requestTransactionsShouldRetryForRemainingHashesInBatch() {
    final List<Transaction> transactions =
        IntStream.range(0, 10).mapToObj(unused -> generator.transaction()).toList();

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    final var firstBatch = transactions.subList(0, 5);
    final var secondBatch = transactions.subList(5, 10);

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(firstBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(secondBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    final ArgumentCaptor<GetPooledTransactionsFromPeerTask> tasks =
        ArgumentCaptor.forClass(GetPooledTransactionsFromPeerTask.class);
    verify(peerTaskExecutor, times(2)).executeAgainstPeer(tasks.capture(), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    assertThat(requestedHashes(tasks.getAllValues().get(0)))
        .containsExactlyElementsOf(transactions.stream().map(Transaction::getHash).toList());
    assertThat(requestedHashes(tasks.getAllValues().get(1)))
        .containsExactlyElementsOf(secondBatch.stream().map(Transaction::getHash).toList());
    verify(transactionPool).addRemoteTransactions(firstBatch);
    verify(transactionPool).addRemoteTransactions(secondBatch);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactionsShouldNotRetryWhenPeerReturnsTheWholeBatch() {
    final List<Transaction> transactions =
        IntStream.range(0, 10).mapToObj(unused -> generator.transaction()).toList();

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    // the peer answers with every requested transaction, in the order requested
    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenAnswer(
            invocation -> {
              final List<Hash> requested = requestedHashes(invocation.getArgument(0));
              final List<Transaction> response =
                  requested.stream()
                      .map(
                          hash ->
                              transactions.stream()
                                  .filter(tx -> tx.getHash().equals(hash))
                                  .findFirst()
                                  .orElseThrow())
                      .toList();
              return new PeerTaskExecutorResult<>(
                  Optional.of(response), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer));
            });

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(1))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
  }

  private static List<Hash> requestedHashes(final GetPooledTransactionsFromPeerTask task) {
    final List<Hash> hashes = new ArrayList<>();
    ((GetPooledTransactionsMessage) task.getRequestMessage(Set.of()))
        .pooledTransactions()
        .forEach(hashes::add);
    return hashes;
  }

  @Test
  public void requestTransactionsShouldAbortRetryOnEmptyResponse() {
    final List<Transaction> transactions =
        IntStream.range(0, 4).mapToObj(unused -> generator.transaction()).toList();

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    final var firstBatch = transactions.subList(0, 2);

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(firstBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(List.of()), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)));

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(2))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(firstBatch);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactionsShouldAbortRetryOnFailureResponse() {
    final List<Transaction> transactions =
        IntStream.range(0, 4).mapToObj(unused -> generator.transaction()).toList();

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    final var firstBatch = transactions.subList(0, 2);

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(firstBatch), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.empty(), PeerTaskExecutorResponseCode.PEER_DISCONNECTED, List.of()));

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(2))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(firstBatch);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactionsShouldDropGapsBeforeLastReturnedTransaction() {
    // From the spec: gaps before the last returned transaction are assumed unavailable (not
    // retried)
    final List<Transaction> transactions =
        IntStream.range(0, 4).mapToObj(unused -> generator.transaction()).toList();

    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(transactions));

    // Peer returns t0 and t2, skipping t1 (gap), then t3 on retry
    final var firstResponse = List.of(transactions.get(0), transactions.get(2));
    final var secondResponse = List.of(transactions.get(3));

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(firstResponse), PeerTaskExecutorResponseCode.SUCCESS, List.of(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(secondResponse),
                PeerTaskExecutorResponseCode.SUCCESS,
                List.of(ethPeer)));

    fetcher.requestTransactions();

    verify(peerTaskExecutor, times(2))
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    // t1 (the gap before last returned t2) is dropped and never added to the pool
    verify(transactionPool).addRemoteTransactions(firstResponse);
    verify(transactionPool).addRemoteTransactions(secondResponse);
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactions_shouldAbortWhenPeerReturnsUnrequestedTransaction() {
    // peer returns a tx whose hash is NOT in the requested batch.
    // The backward search fails to find it; the fix clears the batch so the loop terminates.
    final List<Transaction> requested =
        IntStream.range(0, 2).mapToObj(unused -> generator.transaction()).toList();
    final Transaction unrequestedTransaction = generator.transaction();

    transactionTracker.receivedAnnouncements(ethPeer, TransactionAnnouncements.create(requested));

    when(peerTaskExecutor.executeAgainstPeer(
            any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(List.of(unrequestedTransaction)),
                PeerTaskExecutorResponseCode.SUCCESS,
                List.of(ethPeer)));

    fetcher.requestTransactions();

    // Exactly one request — loop aborts after the hash is not found in the batch
    verify(peerTaskExecutor)
        .executeAgainstPeer(any(GetPooledTransactionsFromPeerTask.class), eq(ethPeer));
    verifyNoMoreInteractions(peerTaskExecutor);
    verify(transactionPool).addRemoteTransactions(List.of(unrequestedTransaction));
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void requestTransactionShouldNotStartTaskWhenTransactionAlreadySeen1() {
    final Transaction transaction = generator.transaction();

    // Firstly mark the transaction as already seen by this peer
    transactionTracker.markTransactionsAsSeen(ethPeer, List.of(transaction.getHash()));

    // Try to add the announcement for the same transaction
    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(List.of(transaction)));
    fetcher.requestTransactions();

    verifyNoInteractions(peerTaskExecutor);
    verify(transactionPool, never()).addRemoteTransactions(List.of(transaction));
  }

  @Test
  public void requestTransactionShouldNotStartTaskWhenTransactionAlreadySeen2() {
    final Transaction transaction = generator.transaction();

    // Firstly add the announcement for the transaction
    transactionTracker.receivedAnnouncements(
        ethPeer, TransactionAnnouncements.create(List.of(transaction)));

    // Only after mark the transaction as already seen by this peer
    transactionTracker.markTransactionsAsSeen(ethPeer, List.of(transaction.getHash()));

    fetcher.requestTransactions();

    verifyNoInteractions(peerTaskExecutor);
    verify(transactionPool, never()).addRemoteTransactions(List.of(transaction));
  }

  private void verifyNoMoreTransactionPoolInteractions() {
    // Every message is decoded against the pool's authorization list limit, so reading it is
    // expected; anything else, such as adding a transaction, still has to be verified.
    verify(transactionPool, atLeast(0)).codeDelegationListLimit();
    verifyNoMoreInteractions(transactionPool);
  }

  // Without blobs, a frame transaction holds no cells.
  private void announceFrameTransaction(final Transaction transaction) {
    transactionTracker.receivedAnnouncements(
        ethPeer,
        List.of(
            new TransactionAnnouncement(
                transaction.getHash(),
                transaction.getType(),
                (long) transaction.getSizeForAnnouncement(),
                CellMask.EMPTY)));
  }

  // A peer's budget, 64 times MAX_VERIFY_GAS, covers 301 leanSPHINCS proofs.
  private static Transaction frameTransactionWithLeanSphincsProofs(final int count) {
    final List<Frame> proofs =
        IntStream.range(0, count)
            .mapToObj(
                key ->
                    new Frame(
                        Frame.MODE_PROOF,
                        0,
                        Optional.of(Address.LEANSPHINCS_VERIFIER),
                        ProofFrames.LEANSPHINCS_PROOF_GAS,
                        0L,
                        Wei.ZERO,
                        Bytes.concatenate(Bytes32.leftPad(Bytes.ofUnsignedInt(key)), Bytes32.ZERO)))
            .toList();
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .sender(Address.fromHexString("0x00000000000000000000000000000000000f4a3e"))
        .nonce(0)
        .maxPriorityFeePerGas(Wei.of(1))
        .maxFee(Wei.of(2))
        .frames(proofs)
        .build();
  }

  private static Transaction frameTransaction() {
    final SignatureAlgorithm algorithm = SignatureAlgorithmFactory.getInstance();
    return new TransactionTestFixture()
        .type(TransactionType.FRAME)
        .createTransaction(
            algorithm.createKeyPair(algorithm.createPrivateKey(BigInteger.valueOf(0x8141))));
  }
}
