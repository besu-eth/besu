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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.datatypes.TransactionType.BLOB;
import static org.hyperledger.besu.datatypes.TransactionType.FRAME;
import static org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction.toTransactionList;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.eth.manager.ChainState;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.PeerReputation;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class TransactionBroadcasterTest {
  private static final Long FIXED_RANDOM_SEED = 0L;
  @Mock private EthContext ethContext;
  @Mock private EthPeers ethPeers;
  @Mock private EthScheduler ethScheduler;
  @Mock private PeerTransactionTracker transactionTracker;
  @Mock private TransactionsMessageSender transactionsMessageSender;
  @Mock private NewPooledTransactionHashesMessageSender newPooledTransactionHashesMessageSender;

  private final EthPeer ethPeer = mockPeer();
  private final EthPeer ethPeer2 = mockPeer();
  private final EthPeer ethPeer3 = mockPeer();
  private final BlockDataGenerator generator = new BlockDataGenerator();

  private TransactionBroadcaster txBroadcaster;
  private ArgumentCaptor<Runnable> sendTaskCapture;

  @BeforeEach
  public void setUp() {
    sendTaskCapture = ArgumentCaptor.forClass(Runnable.class);
    doNothing().when(ethScheduler).scheduleSyncWorkerTask(sendTaskCapture.capture());

    when(ethContext.getEthPeers()).thenReturn(ethPeers);
    when(ethContext.getScheduler()).thenReturn(ethScheduler);

    // we use the fixed random seed to have a predictable shuffle of peers
    txBroadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED);
  }

  @Test
  public void doNotRelayTransactionsWhenPoolIsEmpty() {
    Collection<PendingTransaction> pendingTxs = setupTransactionPool(0, 0);

    txBroadcaster.relayTransactionPoolTo(ethPeer, pendingTxs);

    verifyNothingSent();
  }

  @Test
  public void relayTransactionHashesFromPool() {
    Collection<PendingTransaction> pendingTxs = setupTransactionPool(1, 1);
    List<Transaction> txs = toTransactionList(pendingTxs);

    txBroadcaster.relayTransactionPoolTo(ethPeer, pendingTxs);

    verifyTransactionAddedToPeerHashSendingQueue(ethPeer, txs);

    sendTaskCapture.getValue().run();

    verify(newPooledTransactionHashesMessageSender).sendTransactionAnnouncementsToPeer(ethPeer);
    verifyNoInteractions(transactionsMessageSender);
  }

  @Test
  public void onTransactionsAddedWithNoPeersDoesNothing() {
    when(ethPeers.peerCount()).thenReturn(0);

    txBroadcaster.onTransactionsAdded(toTransactionList(setupTransactionPool(1, 1)));

    verifyNothingSent();
  }

  /**
   * Regression test for the race condition that caused an IndexOutOfBoundsException in
   * TransactionBroadcaster.onTransactionsAdded.
   *
   * <p>The race: {@code peerCount()} is called first to calculate {@code
   * numPeersToSendFullTransactions = sqrt(peerCount)}. Then {@code streamAvailablePeers()} is
   * called to get the actual peer list. Between these two calls, peers can disconnect, so {@code
   * streamAvailablePeers()} may return fewer peers than {@code peerCount()} indicated.
   *
   * <p>Before the fix, {@code peers.subList(0, numPeersToSendFullTransactions)} would throw {@link
   * IndexOutOfBoundsException} when {@code numPeersToSendFullTransactions > peers.size()}. The fix
   * clamps the index with {@code Math.min(numPeersToSendFullTransactions, peers.size())}.
   */
  @Test
  public void onTransactionsAddedDoesNotThrowWhenPeersDisconnectBetweenCountAndStream() {
    // Simulate: peerCount() returns 9 (so numPeersToSendFullTransactions = sqrt(9) = 3),
    // but by the time streamAvailablePeers() is called, only 2 peers remain.
    // Before the fix this triggered: IndexOutOfBoundsException from subList(0, 3) on a list of 2.
    when(ethPeers.peerCount()).thenReturn(9);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2).map(EthPeerImmutableAttributes::from));

    List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));

    // Must not throw IndexOutOfBoundsException
    txBroadcaster.onTransactionsAdded(txs);

    // All available peers should receive the transactions (as full or hash-only)
    sendTaskCapture.getAllValues().forEach(Runnable::run);
  }

  @Test
  public void onTransactionsAddedWithOnly2PeersSendFullTransactions() {
    when(ethPeers.peerCount()).thenReturn(2);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2).map(EthPeerImmutableAttributes::from));

    List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));

    txBroadcaster.onTransactionsAdded(txs);
    // the shuffled hash only peer list is always:
    // [ethPeer, ethPeer2]
    // so ethPeer is full transaction peer and ethPeer2 is hash only peer
    verifyTransactionAddedToPeerSendingQueue(ethPeer, txs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer2, txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(transactionsMessageSender).sendTransactionsToPeer(ethPeer);
    verify(newPooledTransactionHashesMessageSender).sendTransactionAnnouncementsToPeer(ethPeer2);
  }

  @Test
  public void onTransactionsAddedWithMorePeersSendFullTransactionsAndTransactionHashes() {
    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));

    txBroadcaster.onTransactionsAdded(txs);
    // the shuffled hash only peer list is always:
    // [ethPeer3, ethPeer2, ethPeer]
    // so ethPeer and ethPeer2 are moved to the mixed broadcast list
    verifyTransactionAddedToPeerSendingQueue(ethPeer3, txs);
    verifyTransactionAddedToPeerSendingQueue(ethPeer2, txs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer, txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(transactionsMessageSender, times(2)).sendTransactionsToPeer(any(EthPeer.class));
    verify(newPooledTransactionHashesMessageSender)
        .sendTransactionAnnouncementsToPeer(any(EthPeer.class));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("fullAndHashOnlyBroadcastTransactions")
  public void onTransactionsAddedWithMixedTransactionBroadcastKind(
      final String name, final Transaction fullBroadcastTx, final Transaction hashBroadcastTx) {
    List<EthPeer> peers = List.of(ethPeer, ethPeer2, ethPeer3);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(peers.stream().map(EthPeerImmutableAttributes::from));

    List<Transaction> fullBroadcastTxs = List.of(fullBroadcastTx);
    List<Transaction> hashBroadcastTxs = List.of(hashBroadcastTx);

    List<Transaction> mixedTxs = new ArrayList<>(fullBroadcastTxs);
    mixedTxs.addAll(hashBroadcastTxs);

    txBroadcaster.onTransactionsAdded(mixedTxs);
    // the shuffled hash only peer list is always:
    // [ethPeer3, ethPeer2, ethPeer]
    // so ethPeer3 and ethPeer2 are full transaction peers
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer, mixedTxs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer2, hashBroadcastTxs);
    verifyTransactionAddedToPeerSendingQueue(ethPeer2, fullBroadcastTxs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer3, hashBroadcastTxs);
    verifyTransactionAddedToPeerSendingQueue(ethPeer3, fullBroadcastTxs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(newPooledTransactionHashesMessageSender, times(3))
        .sendTransactionAnnouncementsToPeer(any(EthPeer.class));
    ArgumentCaptor<EthPeer> capPeerFullTransaction = ArgumentCaptor.forClass(EthPeer.class);
    verify(transactionsMessageSender, times(2))
        .sendTransactionsToPeer(capPeerFullTransaction.capture());
    List<EthPeer> fullTransactionPeers = new ArrayList<>(capPeerFullTransaction.getAllValues());
    assertThat(fullTransactionPeers).hasSameElementsAs(List.of(ethPeer2, ethPeer3));
  }

  @Test
  public void onTransactionsAddedWithFullBroadcastMaxPeersSendsFullTransactionsToAllPeers() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            3,
            false);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    final List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));
    broadcaster.onTransactionsAdded(txs);

    verifyTransactionAddedToPeerSendingQueue(ethPeer, txs);
    verifyTransactionAddedToPeerSendingQueue(ethPeer2, txs);
    verifyTransactionAddedToPeerSendingQueue(ethPeer3, txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(transactionsMessageSender, times(3)).sendTransactionsToPeer(any(EthPeer.class));
    verifyNoInteractions(newPooledTransactionHashesMessageSender);
  }

  @Test
  public void onTransactionsAddedAboveFullBroadcastMaxPeersUsesSqrt() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            2,
            false);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    final List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));
    broadcaster.onTransactionsAdded(txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(transactionsMessageSender, times(2)).sendTransactionsToPeer(any(EthPeer.class));
    verify(newPooledTransactionHashesMessageSender)
        .sendTransactionAnnouncementsToPeer(any(EthPeer.class));
  }

  @Test
  public void onRemoteTransactionsAddedWithRelayAsHashesAnnouncesHashesToAllPeers() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            3,
            true);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    final List<Transaction> txs = toTransactionList(setupTransactionPool(0, 2));
    broadcaster.onRemoteTransactionsAdded(txs);

    verifyTransactionAddedToPeerHashSendingQueue(ethPeer, txs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer2, txs);
    verifyTransactionAddedToPeerHashSendingQueue(ethPeer3, txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(newPooledTransactionHashesMessageSender, times(3))
        .sendTransactionAnnouncementsToPeer(any(EthPeer.class));
    verifyNoInteractions(transactionsMessageSender);
  }

  @Test
  public void onRemoteTransactionsAddedWithRelayAsHashesAboveFullBroadcastMaxPeersRelaysNormally() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            2,
            true);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    final List<Transaction> txs = toTransactionList(setupTransactionPool(1, 1));
    broadcaster.onRemoteTransactionsAdded(txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    // sqrt(3) peers get full txs, the other one the hashes
    verify(transactionsMessageSender, times(2)).sendTransactionsToPeer(any(EthPeer.class));
    verify(newPooledTransactionHashesMessageSender)
        .sendTransactionAnnouncementsToPeer(any(EthPeer.class));
  }

  @Test
  public void onRemoteTransactionsAddedWithRelayAsHashesAndNoPeersDoesNothing() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            8,
            true);

    when(ethPeers.peerCount()).thenReturn(0);

    broadcaster.onRemoteTransactionsAdded(toTransactionList(setupTransactionPool(0, 2)));

    verifyNothingSent();
  }

  @Test
  public void onRemoteTransactionsAddedWithoutRelayAsHashesDelegatesToFullBroadcast() {
    final TransactionBroadcaster broadcaster =
        new TransactionBroadcaster(
            ethContext,
            transactionTracker,
            transactionsMessageSender,
            newPooledTransactionHashesMessageSender,
            FIXED_RANDOM_SEED,
            3,
            false);

    when(ethPeers.peerCount()).thenReturn(3);
    when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(ethPeer, ethPeer2, ethPeer3).map(EthPeerImmutableAttributes::from));

    final List<Transaction> txs = toTransactionList(setupTransactionPool(0, 2));
    broadcaster.onRemoteTransactionsAdded(txs);

    sendTaskCapture.getAllValues().forEach(Runnable::run);

    verify(transactionsMessageSender, times(3)).sendTransactionsToPeer(any(EthPeer.class));
    verifyNoInteractions(newPooledTransactionHashesMessageSender);
  }

  /**
   * One transaction sent in full and one announced by hash only. EIP-8141 propagates a frame
   * transaction with blobs like a blob transaction, and one without blobs like any other.
   */
  static Stream<Arguments> fullAndHashOnlyBroadcastTransactions() {
    final BlockDataGenerator generator = new BlockDataGenerator();
    final KeyPair keys = SignatureAlgorithmFactory.getInstance().generateKeyPair();
    return Stream.of(
        Arguments.of(
            "EIP-1559 and blob",
            generator.transaction(TransactionType.EIP1559),
            generator.transaction(BLOB)),
        Arguments.of(
            "frame without and with blobs",
            new TransactionTestFixture().type(FRAME).createTransaction(keys),
            new TransactionTestFixture()
                .type(FRAME)
                .versionedHashes(Optional.of(List.of(VersionedHash.DEFAULT_VERSIONED_HASH)))
                .createTransaction(keys)));
  }

  private void verifyNothingSent() {
    verifyNoInteractions(
        transactionTracker, transactionsMessageSender, newPooledTransactionHashesMessageSender);
  }

  private Set<PendingTransaction> setupTransactionPool(
      final int numLocalTransactions, final int numRemoteTransactions) {
    Set<PendingTransaction> pendingTxs = createPendingTransactionList(numLocalTransactions, true);
    pendingTxs.addAll(createPendingTransactionList(numRemoteTransactions, false));

    return pendingTxs;
  }

  private Set<PendingTransaction> createPendingTransactionList(final int num, final boolean local) {
    return IntStream.range(0, num)
        .mapToObj(unused -> generator.transaction())
        .map(tx -> local ? new PendingTransaction.Local(tx) : new PendingTransaction.Remote(tx))
        .collect(Collectors.toSet());
  }

  @SuppressWarnings("unchecked")
  private void verifyTransactionAddedToPeerSendingQueue(
      final EthPeer peer, final Collection<Transaction> transactions) {

    ArgumentCaptor<List<Transaction>> trackedTransactions = ArgumentCaptor.forClass(List.class);
    verify(transactionTracker).addToPeerSendQueue(eq(peer), trackedTransactions.capture());
    assertThat(trackedTransactions.getValue()).containsExactlyInAnyOrderElementsOf(transactions);
  }

  @SuppressWarnings("unchecked")
  private void verifyTransactionAddedToPeerHashSendingQueue(
      final EthPeer peer, final Collection<Transaction> transactions) {

    ArgumentCaptor<List<Transaction>> trackedTransactions = ArgumentCaptor.forClass(List.class);
    verify(transactionTracker)
        .addToPeerAnnouncementsSendQueue(eq(peer), trackedTransactions.capture());
    assertThat(trackedTransactions.getValue()).containsExactlyInAnyOrderElementsOf(transactions);
  }

  private EthPeer mockPeer() {
    EthPeer ethPeer = mock(EthPeer.class);
    ChainState chainState = mock(ChainState.class);

    when(ethPeer.chainState()).thenReturn(chainState);
    when(chainState.getEstimatedHeight()).thenReturn(0L);
    when(chainState.getEstimatedTotalDifficulty()).thenReturn(Difficulty.of(0));
    when(ethPeer.getReputation()).thenReturn(new PeerReputation());
    PeerConnection connection = mock(PeerConnection.class);
    when(ethPeer.getConnection()).thenReturn(connection);
    return ethPeer;
  }
}
