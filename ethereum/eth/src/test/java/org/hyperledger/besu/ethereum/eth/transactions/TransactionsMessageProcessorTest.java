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
package org.hyperledger.besu.ethereum.eth.transactions;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofMinutes;
import static java.time.Instant.now;
import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.eth.core.transactions.SetCodeTransactionFixture.createSetCodeTransaction;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.CodeDelegationListLimit;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.eth.messages.TransactionsMessage;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;
import org.hyperledger.besu.metrics.StubMetricsSystem;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class TransactionsMessageProcessorTest {

  @Mock private TransactionPool transactionPool;
  @Mock private PeerTransactionTracker transactionTracker;
  @Mock private EthPeer peer1;

  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final Transaction transaction1 = generator.transaction();
  private final Transaction transaction2 = generator.transaction();
  private final Transaction transaction3 = generator.transaction();
  private static final Bytes TRANSACTIONS_MESSAGE_WITH_AUTHORIZATION_CHAIN_ID_OVERFLOW =
      Bytes.fromHexString(
          "0xf9014db9014a04f9014683301824800285012a05f2008307a1209471562b71999873db5b286df957af199ec94617f78080c0f8d9f87ba101000000000000000000000000000000000000000000000000000000000000000094000000000000000000000000000000000000aaaa0101a0f7e3e597fc097e71ed6c26b14b25e5395bc8510d58b9136af439e12715f2d721a06cf7c3d7939bfdb784373effc0ebb0bd7549691a513f395e3cdabf8602724987f85a8094000000000000000000000000000000000000bbbb8001a05011890f198f0356a887b0779bde5afa1ed04e6acb1e3f37f8f18c7b6f521b98a056c3fa3456b103f3ef4a0acb4b647b9cab9ec4bc68fbcdf1e10b49fb2bcbcf6180a0df13441160d9e36a96c4f27f7be42f0a67de1b27345d32e562d7a7e80cc61332a04160c3339755fd0f41d852dff56da6b71a975eda6fefdf1d00ba6d8b3ce3e0d2");

  private static final Bytes PEER_ID = Bytes.of(1);

  private TransactionsMessageProcessor messageHandler;
  private StubMetricsSystem metricsSystem;
  private final ProofGasBudget budget = new ProofGasBudget(() -> 25);
  private FrameClaimCheck frameClaimCheck;

  @BeforeEach
  public void setup() {
    lenient()
        .when(transactionPool.codeDelegationListLimit())
        .thenReturn(CodeDelegationListLimit.UNLIMITED);
    lenient().when(peer1.getId()).thenReturn(PEER_ID);
    metricsSystem = new StubMetricsSystem();
    frameClaimCheck =
        new FrameClaimCheck(
            transactionPool, transactionTracker, budget, new TransactionPoolMetrics(metricsSystem));

    messageHandler =
        new TransactionsMessageProcessor(
            transactionTracker,
            transactionPool,
            frameClaimCheck,
            new TransactionPoolMetrics(metricsSystem),
            EthProtocolConfiguration.DEFAULT_MAX_TRANSACTIONS_PER_MESSAGE);
  }

  @Test
  public void shouldMarkAllReceivedTransactionsAsSeen() {
    when(transactionTracker.receivedTransactions(
            peer1, asList(transaction1, transaction2, transaction3)))
        .thenReturn(asList(transaction1, transaction2, transaction3));

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, transaction2, transaction3)),
        now(),
        ofMinutes(1));

    verify(transactionTracker)
        .receivedTransactions(peer1, asList(transaction1, transaction2, transaction3));
  }

  @Test
  public void shouldAddReceivedTransactionsToTransactionPool() {
    when(transactionTracker.receivedTransactions(
            peer1, asList(transaction1, transaction2, transaction3)))
        .thenReturn(asList(transaction1, transaction2, transaction3));

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, transaction2, transaction3)),
        now(),
        ofMinutes(1));

    verify(transactionPool).addRemoteTransactions(asList(transaction1, transaction2, transaction3));
  }

  @Test
  public void shouldIgnoreExpiredMessage() {
    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, transaction2, transaction3)),
        now().minus(ofMinutes(1)),
        ofMillis(1));
    verifyNoInteractions(transactionTracker);
    verifyNoMoreTransactionPoolInteractions();
    assertThat(
            metricsSystem.getCounterValue(
                TransactionPoolMetrics.EXPIRED_MESSAGES_COUNTER_NAME,
                TransactionsMessageProcessor.METRIC_LABEL))
        .isEqualTo(1);
  }

  @Test
  public void shouldAddOnlyFreshTransactionsToPool() {
    // Tracker deduplicates: only transaction1 is fresh; transaction2 and transaction3 already seen
    when(transactionTracker.receivedTransactions(
            peer1, asList(transaction1, transaction2, transaction3)))
        .thenReturn(singletonList(transaction1));

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, transaction2, transaction3)),
        now(),
        ofMinutes(1));

    verify(transactionPool).addRemoteTransactions(singletonList(transaction1));
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void shouldDisconnectPeerThatSendsAFalseClaimBeforeMarkingTransactionsAsSeen() {
    final Transaction frameTransaction = frameTransaction();
    when(transactionPool.firstFalseClaim(any())).thenReturn(Optional.of(frameTransaction));

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, frameTransaction)),
        now(),
        ofMinutes(1));

    verify(transactionPool)
        .firstFalseClaim(
            argThat(
                transactions ->
                    Transaction.toHashList(transactions)
                        .equals(List.of(frameTransaction.getHash()))));
    verify(peer1).disconnect(DisconnectReason.SUBPROTOCOL_TRIGGERED_INVALID_PROOF);
    verify(transactionTracker, never()).receivedTransactions(any(), any());
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void shouldNotCheckClaimsOfSeenFrameTransactions() {
    final Transaction frameTransaction = frameTransaction();
    when(transactionTracker.alreadySeenTransaction(frameTransaction.getHash())).thenReturn(true);
    when(transactionTracker.receivedTransactions(eq(peer1), any())).thenReturn(List.of());

    messageHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(List.of(frameTransaction)), now(), ofMinutes(1));

    verify(transactionPool, never()).firstFalseClaim(any());
    verify(peer1, never()).disconnect(any());
  }

  @Test
  public void shouldAddUnseenFrameTransactionWhoseClaimsHold() {
    final Transaction frameTransaction = frameTransaction();
    when(transactionTracker.receivedTransactions(eq(peer1), any()))
        .thenAnswer(invocation -> invocation.getArgument(1));
    when(transactionPool.addRemoteTransactions(any()))
        .thenReturn(Map.of(frameTransaction.getHash(), ValidationResult.valid()));

    messageHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(List.of(frameTransaction)), now(), ofMinutes(1));

    verify(transactionPool).firstFalseClaim(any());
    verify(peer1, never()).disconnect(any());
    verify(transactionPool)
        .addRemoteTransactions(
            argThat(
                transactions ->
                    Transaction.toHashList(transactions)
                        .equals(List.of(frameTransaction.getHash()))));
    assertThat(budget.reserve(PEER_ID, Hash.ZERO, ProofGasBudget.PEER_GAS)).isTrue();
  }

  @Test
  public void shouldKeepChargingTheVerifiedProofsOfARejectedFrameTransaction() {
    final Transaction frameTransaction = frameTransaction();
    when(transactionTracker.receivedTransactions(eq(peer1), any()))
        .thenAnswer(invocation -> invocation.getArgument(1));
    when(transactionPool.addRemoteTransactions(any()))
        .thenReturn(
            Map.of(
                frameTransaction.getHash(),
                ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW)));
    when(transactionPool.proofsHold(any())).thenReturn(true);

    messageHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(List.of(frameTransaction)), now(), ofMinutes(1));

    final long gasLeft = ProofGasBudget.PEER_GAS - Secp256k1ProtocolVerifier.GAS_COST;
    assertThat(budget.reserve(PEER_ID, Hash.ZERO, gasLeft + 1)).isFalse();
    assertThat(budget.reserve(PEER_ID, Hash.ZERO, gasLeft)).isTrue();
  }

  @Test
  public void shouldDropFrameTransactionsOverThePeersBudgetUnverifiedAndUnseen() {
    final Transaction frameTransaction = frameTransaction();
    budget.reserve(PEER_ID, Hash.ZERO, ProofGasBudget.PEER_GAS);
    when(transactionTracker.receivedTransactions(peer1, List.of(transaction1)))
        .thenReturn(List.of(transaction1));

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(asList(transaction1, frameTransaction)),
        now(),
        ofMinutes(1));

    verify(transactionTracker).receivedTransactions(peer1, List.of(transaction1));
    verify(transactionPool).addRemoteTransactions(List.of(transaction1));
    verifyNoMoreTransactionPoolInteractions();
  }

  @Test
  public void shouldDisconnectPeerWhenTooManyTransactionsInMessage() {
    final int maxPerMessage = 2;
    final TransactionsMessageProcessor strictHandler =
        new TransactionsMessageProcessor(
            transactionTracker,
            transactionPool,
            frameClaimCheck,
            new TransactionPoolMetrics(metricsSystem),
            maxPerMessage);

    final List<Transaction> tooMany = new ArrayList<>();
    for (int i = 0; i < maxPerMessage + 1; i++) {
      tooMany.add(generator.transaction());
    }

    strictHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(tooMany), now(), ofMinutes(1));

    verify(peer1).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    verifyNoMoreTransactionPoolInteractions();
    verifyNoInteractions(transactionTracker);
  }

  @Test
  public void shouldDisconnectPeerWhenAuthorizationListExceedsLimit() {
    // The attack in the report: a gas limit of 0 allows no authorization at all.
    when(transactionPool.codeDelegationListLimit()).thenReturn(gasLimit -> 0);

    messageHandler.processTransactionsMessage(
        peer1,
        TransactionsMessage.create(singletonList(createSetCodeTransaction(0, 3))),
        now(),
        ofMinutes(1));

    verify(peer1).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    verifyNoMoreTransactionPoolInteractions();
    verifyNoInteractions(transactionTracker);
  }

  @Test
  public void shouldAcceptMessageWithExactlyMaxTransactions() {
    final int maxPerMessage = 2;
    final TransactionsMessageProcessor strictHandler =
        new TransactionsMessageProcessor(
            transactionTracker,
            transactionPool,
            frameClaimCheck,
            new TransactionPoolMetrics(metricsSystem),
            maxPerMessage);
    when(transactionTracker.receivedTransactions(peer1, asList(transaction1, transaction2)))
        .thenReturn(asList(transaction1, transaction2));

    strictHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(asList(transaction1, transaction2)), now(), ofMinutes(1));

    verify(transactionPool).addRemoteTransactions(asList(transaction1, transaction2));
    verify(peer1, never()).disconnect(any());
  }

  @Test
  public void shouldDisconnectPeerWhenAddRemoteTransactionsThrowsRuntimeException() {
    when(transactionTracker.receivedTransactions(peer1, asList(transaction1, transaction2)))
        .thenReturn(asList(transaction1, transaction2));
    doThrow(new RuntimeException("simulated unexpected error"))
        .when(transactionPool)
        .addRemoteTransactions(any());

    messageHandler.processTransactionsMessage(
        peer1, TransactionsMessage.create(asList(transaction1, transaction2)), now(), ofMinutes(1));

    verify(peer1).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
  }

  @Test
  public void shouldDisconnectPeerWhenCodeDelegationAuthorizationChainIdOverflows() {
    final TransactionsMessage transactionsMessage =
        TransactionsMessage.readFrom(
            new RawMessage(
                EthProtocolMessages.TRANSACTIONS,
                TRANSACTIONS_MESSAGE_WITH_AUTHORIZATION_CHAIN_ID_OVERFLOW));

    messageHandler.processTransactionsMessage(peer1, transactionsMessage, now(), ofMinutes(1));

    verify(peer1).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    verifyNoMoreTransactionPoolInteractions();
    verifyNoInteractions(transactionTracker);
  }

  /** A frame transaction with an unsigned proof: the mocked pool judges its claim. */
  private static Transaction frameTransaction() {
    final Address sender = Address.fromHexString("0x00000000000000000000000000000000000f4a3e");
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .sender(sender)
        .nonce(0)
        .maxPriorityFeePerGas(Wei.of(1))
        .maxFee(Wei.of(2))
        .frames(
            List.of(
                ProofFrames.secp256k1(sender),
                new Frame(
                    Frame.MODE_VERIFY,
                    Frame.APPROVE_SCOPE_MASK,
                    Optional.empty(),
                    5_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)))
        .build();
  }

  private void verifyNoMoreTransactionPoolInteractions() {
    // Every message is decoded against the pool's authorization list limit, so reading it is
    // expected; anything else, such as adding a transaction, still has to be verified.
    verify(transactionPool, atLeast(0)).codeDelegationListLimit();
    verifyNoMoreInteractions(transactionPool);
  }
}
