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
package org.hyperledger.besu.ethereum.eth.transactions.layered;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.hyperledger.besu.datatypes.TransactionType.BLOB;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.ADDED;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.ALREADY_KNOWN;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.REJECTED_UNDERPRICED_REPLACEMENT;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.AddReason.MOVE;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.AddReason.NEW;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredRemovalReason.PoolRemovalReason.DROPPED;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredRemovalReason.PoolRemovalReason.INVALIDATED;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredRemovalReason.PoolRemovalReason.REPLACED;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.INVALID_TX_EVALUATION_TOO_LONG;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.transactions.BlobCache;
import org.hyperledger.besu.ethereum.eth.transactions.ImmutableTransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionAddedListener;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionDroppedListener;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactions;
import org.hyperledger.besu.ethereum.eth.transactions.RemovalReason;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionEventNotifier;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolMetrics;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolReplacementHandler;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.SequencedMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;

public class LayeredPendingTransactionsTest extends BaseTransactionPoolTest {

  protected static final int MAX_TRANSACTIONS = 5;
  protected static final int MAX_PRIORITIZED_BLOB_TRANSACTIONS = MAX_TRANSACTIONS + 1;
  protected static final int MAX_CAPACITY_BYTES = 150_000;
  protected static final Wei DEFAULT_BASE_FEE = Wei.of(100);
  protected static final int LIMITED_TRANSACTIONS_BY_SENDER = 4;
  protected static final String REMOTE = "remote";
  protected static final String LOCAL = "local";
  protected static final String NO_PRIORITY = "no";
  protected final PendingTransactionAddedListener listener =
      mock(PendingTransactionAddedListener.class);
  protected final PendingTransactionDroppedListener droppedListener =
      mock(PendingTransactionDroppedListener.class);
  private final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);

  private final TransactionPoolConfiguration poolConf =
      ImmutableTransactionPoolConfiguration.builder()
          .maxPrioritizedTransactions(MAX_TRANSACTIONS)
          .maxPrioritizedTransactionsByType(Map.of(BLOB, MAX_PRIORITIZED_BLOB_TRANSACTIONS))
          .maxFutureBySender(MAX_TRANSACTIONS)
          .build();

  private final TransactionPoolConfiguration senderLimitedConfig =
      ImmutableTransactionPoolConfiguration.builder()
          .maxPrioritizedTransactions(MAX_TRANSACTIONS)
          .maxPrioritizedTransactionsByType(Map.of(BLOB, MAX_PRIORITIZED_BLOB_TRANSACTIONS))
          .maxFutureBySender(LIMITED_TRANSACTIONS_BY_SENDER)
          .build();

  private final TransactionPoolConfiguration smallPoolConfig =
      ImmutableTransactionPoolConfiguration.builder()
          .maxPrioritizedTransactions(MAX_TRANSACTIONS)
          .maxPrioritizedTransactionsByType(Map.of(BLOB, MAX_PRIORITIZED_BLOB_TRANSACTIONS))
          .maxFutureBySender(LIMITED_TRANSACTIONS_BY_SENDER)
          .pendingTransactionsLayerMaxCapacityBytes(MAX_CAPACITY_BYTES)
          .build();

  private LayeredPendingTransactions senderLimitedTransactions;
  private LayeredPendingTransactions pendingTransactions;
  private LayeredPendingTransactions smallPendingTransactions;
  private CreatedLayers senderLimitedLayers;
  private CreatedLayers layers;
  private CreatedLayers smallLayers;
  private TransactionPoolMetrics txPoolMetrics;

  private static BlockHeader mockBlockHeader() {
    final BlockHeader blockHeader = mock(BlockHeader.class);
    when(blockHeader.getBaseFee()).thenReturn(Optional.of(DEFAULT_BASE_FEE));
    return blockHeader;
  }

  private ProtocolContext mockProtocolContext() {
    final ProtocolContext protocolContext = mock(ProtocolContext.class);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    return protocolContext;
  }

  private CreatedLayers createLayers(final TransactionPoolConfiguration poolConfig) {
    final TransactionEventNotifier transactionEventNotifier =
        new TransactionEventNotifier(ethScheduler);

    final BiFunction<PendingTransaction, PendingTransaction, Boolean> transactionReplacementTester =
        (t1, t2) ->
            new TransactionPoolReplacementHandler(
                    poolConf.getPriceBump(), poolConfig.getBlobPriceBump())
                .shouldReplace(t1, t2, mockBlockHeader());

    final EvictCollectorLayer evictCollector =
        new EvictCollectorLayer(txPoolMetrics, transactionEventNotifier.newEmitter());

    final SparseTransactions sparseTransactions =
        new SparseTransactions(
            poolConfig,
            evictCollector,
            txPoolMetrics,
            transactionReplacementTester,
            new BlobCache(),
            transactionEventNotifier.newEmitter());

    final ReadyTransactions readyTransactions =
        new ReadyTransactions(
            poolConfig,
            sparseTransactions,
            txPoolMetrics,
            transactionReplacementTester,
            new BlobCache(),
            transactionEventNotifier.newEmitter());

    final BaseFeePrioritizedTransactions prioritizedTransactions =
        new BaseFeePrioritizedTransactions(
            poolConfig,
            LayeredPendingTransactionsTest::mockBlockHeader,
            readyTransactions,
            txPoolMetrics,
            transactionReplacementTester,
            FeeMarket.london(0L),
            new BlobCache(),
            MiningConfiguration.newDefault().setMinTransactionGasPrice(DEFAULT_MIN_GAS_PRICE),
            senderBalanceChecker,
            transactionEventNotifier.newEmitter());
    return new CreatedLayers(
        prioritizedTransactions,
        readyTransactions,
        sparseTransactions,
        evictCollector,
        transactionEventNotifier);
  }

  @BeforeEach
  public void setup() {

    txPoolMetrics = new TransactionPoolMetrics(metricsSystem);

    layers = createLayers(poolConf);
    senderLimitedLayers = createLayers(senderLimitedConfig);
    smallLayers = createLayers(smallPoolConfig);

    final ProtocolContext protocolContext = mockProtocolContext();

    pendingTransactions =
        new LayeredPendingTransactions(
            protocolContext, poolConf, layers.prioritizedTransactions, ethScheduler);

    senderLimitedTransactions =
        new LayeredPendingTransactions(
            protocolContext,
            senderLimitedConfig,
            senderLimitedLayers.prioritizedTransactions,
            ethScheduler);

    smallPendingTransactions =
        new LayeredPendingTransactions(
            protocolContext, smallPoolConfig, smallLayers.prioritizedTransactions, ethScheduler);
  }

  @Test
  public void returnExclusivelyLocalTransactionsWhenAppropriate() {
    final Transaction localTransaction0 = createTransaction(0, KEYS2);
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(localTransaction0), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(1);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(2);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction1), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(3);

    final List<Transaction> localTransactions = pendingTransactions.getLocalTransactions();
    assertThat(localTransactions.size()).isEqualTo(1);
  }

  @Test
  public void addRemoteTransactions() {
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(1);

    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(1);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction1), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(2);

    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(2);
  }

  @Test
  public void getNotPresentTransaction() {
    assertThat(pendingTransactions.getTransactionByHash(Hash.EMPTY_TRIE_HASH)).isEmpty();
  }

  @Test
  public void getTransactionByHash() {
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());
    assertTransactionPending(pendingTransactions, transaction0);
  }

  @Test
  public void frameTransactionVariantIsAlreadyKnownAndNotFoundByItsPayloadHash() {
    final Transaction pooled = createFrameTransaction(0, Wei.of(5000L), Wei.of(500L), KEYS1);
    final Transaction variant = ProofFrames.withProof(pooled, 0, Bytes.repeat((byte) 1, 65));
    assertThat(variant.getHash()).isEqualTo(pooled.getHash());

    pendingTransactions.addTransaction(createRemotePendingTransaction(pooled), Optional.empty());
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(variant), Optional.empty()))
        .isEqualTo(ALREADY_KNOWN);

    assertThat(pendingTransactions.getTransactionByPayloadHash(pooled.getPayloadHash()))
        .hasValueSatisfying(
            found -> assertThat(found.getPayloadHash()).isEqualTo(pooled.getPayloadHash()));
    assertThat(pendingTransactions.getTransactionByPayloadHash(variant.getPayloadHash())).isEmpty();
    assertThat(pendingTransactions.getTransactionByPayloadHash(pooled.getHash())).isEmpty();

    // a block may include either variant
    pendingTransactions.manageBlockAdded(
        mockBlockHeader(), List.of(variant), List.of(), FeeMarket.london(0L));
    assertThat(pendingTransactions.getTransactionByHash(pooled.getHash())).isEmpty();
    assertThat(pendingTransactions.getTransactionByPayloadHash(pooled.getPayloadHash())).isEmpty();
  }

  @Test
  public void replacedFrameTransactionIsNotFoundByItsPayloadHash() {
    final Transaction replaced = createFrameTransaction(0, Wei.of(5000L), Wei.of(500L), KEYS1);
    final Transaction replacement =
        createFrameTransaction(0, Wei.of(10_000L), Wei.of(1000L), KEYS1);

    pendingTransactions.addTransaction(createRemotePendingTransaction(replaced), Optional.empty());
    assertThat(
            pendingTransactions
                .addTransaction(createRemotePendingTransaction(replacement), Optional.empty())
                .isReplacement())
        .isTrue();

    assertThat(pendingTransactions.getTransactionByPayloadHash(replaced.getPayloadHash()))
        .isEmpty();
    assertThat(pendingTransactions.getTransactionByPayloadHash(replacement.getPayloadHash()))
        .hasValueSatisfying(
            found -> assertThat(found.getPayloadHash()).isEqualTo(replacement.getPayloadHash()));

    pendingTransactions.reset();
    assertThat(pendingTransactions.getTransactionByPayloadHash(replacement.getPayloadHash()))
        .isEmpty();
  }

  @Test
  public void otherTransactionsAreFoundByTheirHashAsPayloadHash() {
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());

    assertThat(pendingTransactions.getTransactionByPayloadHash(transaction0.getHash()))
        .contains(transaction0);
  }

  @Test
  public void evictTransactionsWhenSizeLimitExceeded() {
    final List<Transaction> firstTxs = new ArrayList<>(MAX_TRANSACTIONS);

    smallLayers.eventNotifier().subscribePendingTransactionDropped(droppedListener);

    for (int i = 0; i < MAX_TRANSACTIONS; i++) {
      final Account sender = mock(Account.class);
      when(sender.getNonce()).thenReturn((long) i);
      final var tx =
          createTransactionOfSize(
              i,
              DEFAULT_BASE_FEE.add(i),
              (int) smallPoolConfig.getPendingTransactionsLayerMaxCapacityBytes() + 1,
              SIGNATURE_ALGORITHM.generateKeyPair());
      smallPendingTransactions.addTransaction(
          createRemotePendingTransaction(tx), Optional.of(sender));
      firstTxs.add(tx);
      assertTransactionPending(smallPendingTransactions, tx);
    }

    assertThat(smallPendingTransactions.size()).isEqualTo(MAX_TRANSACTIONS);

    final Transaction lastBigTx =
        createTransactionOfSize(
            0,
            DEFAULT_MIN_GAS_PRICE.multiply(1000),
            (int) smallPoolConfig.getPendingTransactionsLayerMaxCapacityBytes(),
            SIGNATURE_ALGORITHM.generateKeyPair());
    final Account lastSender = mock(Account.class);
    when(lastSender.getNonce()).thenReturn(0L);
    smallPendingTransactions.addTransaction(
        createRemotePendingTransaction(lastBigTx), Optional.of(lastSender));
    assertTransactionPending(smallPendingTransactions, lastBigTx);

    assertTransactionNotPending(smallPendingTransactions, firstTxs.get(0));
    assertThat(
            getRemovedCount(
                REMOTE, NO_PRIORITY, DROPPED.label(), smallLayers.evictedCollector.name()))
        .isEqualTo(1);
    // before get evicted definitively, the tx moves to the lower layers, where it does not fix,
    // until is discarded
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, MOVE, smallLayers.readyTransactions.name()))
        .isEqualTo(1);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, MOVE, smallLayers.sparseTransactions.name()))
        .isEqualTo(1);
    assertThat(smallLayers.evictedCollector.getEvictedTransactions())
        .map(PendingTransaction::getTransaction)
        .contains(firstTxs.get(0));
    verify(droppedListener).onTransactionDropped(firstTxs.get(0), DROPPED);
  }

  @Test
  public void notifyAddedBeforeDroppedWhenAddedTransactionIsEvicted() {
    smallLayers.eventNotifier().subscribePendingTransactionAdded(listener);
    smallLayers.eventNotifier().subscribePendingTransactionDropped(droppedListener);

    // the nonce gap makes the tx go to the sparse layer, where it does not fit, so it evicts itself
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(0L);
    final Transaction evictedOnAdd =
        createTransactionOfSize(
            1,
            DEFAULT_BASE_FEE,
            (int) smallPoolConfig.getPendingTransactionsLayerMaxCapacityBytes() + 1,
            SIGNATURE_ALGORITHM.generateKeyPair());
    assertThat(
            smallPendingTransactions.addTransaction(
                createRemotePendingTransaction(evictedOnAdd), Optional.of(sender)))
        .isEqualTo(ADDED);
    assertTransactionNotPending(smallPendingTransactions, evictedOnAdd);

    final InOrder inOrder = inOrder(listener, droppedListener);
    inOrder.verify(listener).onTransactionAdded(evictedOnAdd);
    inOrder.verify(droppedListener).onTransactionDropped(evictedOnAdd, DROPPED);
    verifyNoMoreInteractions(listener, droppedListener);

    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, smallLayers.sparseTransactions.name()))
        .isEqualTo(1);
    assertThat(
            getRemovedCount(
                REMOTE, NO_PRIORITY, DROPPED.label(), smallLayers.evictedCollector.name()))
        .isEqualTo(1);
  }

  @Test
  public void gapFillingDoesNotPromoteATransactionThatDoesNotPassThePromotionFilter() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(0L);

    // under-priced for the prioritized layer, and with a nonce gap, so it parks in sparse
    final Transaction underpriced = createTransaction(1, Wei.of(10), KEYS1);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(underpriced), Optional.of(sender)))
        .isEqualTo(ADDED);
    assertThat(layers.sparseTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(underpriced);

    // closing the gap promotes only what passes the prioritized layer's promotion filter
    final Transaction gapFiller = createTransaction(0, DEFAULT_BASE_FEE, KEYS1);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(gapFiller), Optional.of(sender)))
        .isEqualTo(ADDED);

    assertThat(layers.prioritizedTransactions.getByScore())
        .map(PendingTransaction::getTransaction)
        .containsExactly(gapFiller);
    assertThat(layers.sparseTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(underpriced);
  }

  @Test
  public void promotionOfTheNextReadyTransactionHonorsThePromotionFilter() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(0L);

    final Transaction first = createTransaction(0, DEFAULT_BASE_FEE, KEYS1);
    pendingTransactions.addTransaction(createRemotePendingTransaction(first), Optional.of(sender));

    // rejected by the prioritized layer's filter on the direct path, so it parks in ready
    final Transaction underpriced = createTransaction(1, Wei.of(10), KEYS1);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(underpriced), Optional.of(sender));
    assertThat(layers.readyTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(underpriced);

    // the single-transaction promotion gap filling uses must leave it in ready.
    // Per the promoteFor contract the passed filter includes the per-type budget check
    final int[] remainingPromotionsPerType =
        layers.prioritizedTransactions.getRemainingPromotionsPerType();
    final PendingTransaction promoted =
        layers.readyTransactions.promoteFor(
            first.getSender(),
            first.getNonce(),
            remainingPromotionsPerType,
            candidate ->
                remainingPromotionsPerType[candidate.getTransaction().getType().ordinal()] > 0
                    && layers.prioritizedTransactions.promotionFilter(candidate));
    assertThat(promoted).isNull();
    assertThat(layers.readyTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(underpriced);
  }

  @Test
  public void gapFillingPromotionChainStopsAtTheFirstTransactionRejectedByTheFilter() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(0L);

    final Transaction second = createTransaction(1, DEFAULT_BASE_FEE, KEYS1);
    final Transaction underpriced = createTransaction(2, Wei.of(10), KEYS1);
    pendingTransactions.addTransaction(createRemotePendingTransaction(second), Optional.of(sender));
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(underpriced), Optional.of(sender));
    assertThat(layers.sparseTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(second, underpriced);

    // filling the gap promotes the chain only up to the first tx rejected by the filter
    final Transaction gapFiller = createTransaction(0, DEFAULT_BASE_FEE, KEYS1);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(gapFiller), Optional.of(sender));

    assertThat(layers.prioritizedTransactions.getByScore())
        .map(PendingTransaction::getTransaction)
        .containsExactlyInAnyOrder(gapFiller, second);
    assertThat(layers.sparseTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(underpriced);
  }

  @Test
  public void txsMovingToNextLayerWhenFirstIsFull() {
    final List<Transaction> txs = new ArrayList<>(MAX_TRANSACTIONS + 1);

    layers.eventNotifier().subscribePendingTransactionDropped(droppedListener);

    for (int i = 0; i < MAX_TRANSACTIONS + 1; i++) {
      final Account sender = mock(Account.class);
      when(sender.getNonce()).thenReturn((long) i);
      final var tx =
          createTransaction(i, DEFAULT_BASE_FEE.add(i), SIGNATURE_ALGORITHM.generateKeyPair());
      pendingTransactions.addTransaction(createRemotePendingTransaction(tx), Optional.of(sender));
      txs.add(tx);
      assertTransactionPending(pendingTransactions, tx);
    }

    assertThat(pendingTransactions.size()).isEqualTo(MAX_TRANSACTIONS + 1);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(MAX_TRANSACTIONS + 1);

    // one tx moved to the ready layer since the prioritized was full
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, MOVE, layers.readyTransactions.name()))
        .isEqualTo(1);

    // first tx is the lowest value one so it is the first to be moved to ready
    assertThat(layers.readyTransactions.contains(txs.get(0))).isTrue();
    verifyNoInteractions(droppedListener);
  }

  @Test
  public void addTransactionForMultipleSenders() {
    final var transactionSenderA = createTransaction(0, KEYS1);
    final var transactionSenderB = createTransaction(0, KEYS2);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transactionSenderA), Optional.empty()))
        .isEqualTo(ADDED);
    assertTransactionPending(pendingTransactions, transactionSenderA);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transactionSenderB), Optional.empty()))
        .isEqualTo(ADDED);
    assertTransactionPending(pendingTransactions, transactionSenderB);
  }

  @Test
  public void dropIfTransactionTooFarInFutureForTheSender() {
    final var futureTransaction =
        createTransaction(poolConf.getTxPoolMaxFutureTransactionByAccount() + 1);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(futureTransaction), Optional.empty()))
        .isEqualTo(NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER);
    assertTransactionNotPending(pendingTransactions, futureTransaction);
  }

  @Test
  public void dropIfReconciledTransactionTooFarInFutureForTheSender() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(8L);

    final var sparseTransaction = createTransaction(10);
    assertThat(
            senderLimitedTransactions.addTransaction(
                createRemotePendingTransaction(sparseTransaction), Optional.of(sender)))
        .isEqualTo(ADDED);
    assertTransactionPending(senderLimitedTransactions, sparseTransaction);

    // the sender nonce goes back, so the reconciliation re-adds the pending transaction with a
    // gap that is no more allowed for the sender
    when(sender.getNonce()).thenReturn(2L);

    final var futureTransaction = createTransaction(11);
    assertThat(
            senderLimitedTransactions.addTransaction(
                createRemotePendingTransaction(futureTransaction), Optional.of(sender)))
        .isEqualTo(NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER);
    assertTransactionNotPending(senderLimitedTransactions, sparseTransaction);
    assertTransactionNotPending(senderLimitedTransactions, futureTransaction);
    assertThat(senderLimitedTransactions.size()).isEqualTo(0);
  }

  @Test
  public void dropAlreadyConfirmedTransaction() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(5L);

    final Transaction oldTransaction = createTransaction(2);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(oldTransaction), Optional.of(sender)))
        .isEqualTo(ALREADY_KNOWN);
    assertThat(pendingTransactions.size()).isEqualTo(0);
    assertTransactionNotPending(pendingTransactions, oldTransaction);
  }

  @Test
  public void notifyListenerWhenRemoteTransactionAdded() {
    layers.eventNotifier().subscribePendingTransactionAdded(listener);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());

    verify(listener).onTransactionAdded(transaction0);
  }

  @Test
  public void notifyListenerWhenLocalTransactionAdded() {
    layers.eventNotifier().subscribePendingTransactionAdded(listener);

    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transaction0), Optional.empty());

    verify(listener).onTransactionAdded(transaction0);
  }

  @Test
  public void notNotifyListenerAfterUnsubscribe() {
    final long id = layers.eventNotifier().subscribePendingTransactionAdded(listener);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());

    verify(listener).onTransactionAdded(transaction0);

    layers.eventNotifier().unsubscribePendingTransactionAdded(id);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction1), Optional.empty());

    verifyNoMoreInteractions(listener);
  }

  @Test
  public void notSelectReplacedTransaction() {
    final Transaction transaction1 = createTransaction(0, KEYS1);
    final Transaction transaction1b = createTransactionReplacement(transaction1, KEYS1);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction1), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction1b), Optional.empty());

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              assertThat(pendingTxs)
                  .map(PendingTransaction::getTransaction)
                  .containsExactly(transaction1b);
              return Map.of(pendingTxs.get(0), SELECTED);
            }));
  }

  @Test
  public void selectTransactionsFromSameSenderInNonceOrder() {
    final Transaction transaction0 = createTransaction(0, KEYS1);
    final Transaction transaction1 = createTransaction(1, KEYS1);
    final Transaction transaction2 = createTransaction(2, KEYS1);

    // add out of order
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transaction2), Optional.empty());
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transaction1), Optional.empty());
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transaction0), Optional.empty());

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              assertThat(pendingTxs)
                  .map(PendingTransaction::getTransaction)
                  .containsExactly(transaction0, transaction1, transaction2);
              return pendingTxs.stream()
                  .collect(Collectors.toMap(Function.identity(), pt -> SELECTED));
            }));
  }

  @Test
  public void notForceNonceOrderWhenSendersDiffer() {
    final Account sender2 = mock(Account.class);
    when(sender2.getNonce()).thenReturn(1L);

    final Transaction transactionSender1 =
        createTransaction(0, DEFAULT_MIN_GAS_PRICE.multiply(2), KEYS1);
    final Transaction transactionSender2 =
        createTransaction(1, DEFAULT_MIN_GAS_PRICE.multiply(4), KEYS2);

    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transactionSender1), Optional.empty());
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transactionSender2), Optional.of(sender2));

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              assertThat(pendingTxs)
                  .map(PendingTransaction::getTransaction)
                  .containsExactly(transactionSender2, transactionSender1);

              return pendingTxs.stream()
                  .collect(Collectors.toMap(Function.identity(), pt -> SELECTED));
            }));
  }

  @Test
  public void invalidTransactionIsDeletedFromPendingTransactions() {
    final var pendingTx0 = createRemotePendingTransaction(transaction0);
    pendingTransactions.addTransaction(pendingTx0, Optional.empty());

    final var droppedTxCollector = new DroppedTransactionCollector();
    layers.eventNotifier().subscribePendingTransactionDropped(droppedTxCollector);

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              assertThat(pendingTxs).containsExactly(pendingTx0);
              return Map.of(
                  pendingTx0,
                  TransactionSelectionResult.invalid(UPFRONT_GAS_COST_EXCEEDS_BALANCE.name()));
            }));

    // assert that first tx is removed from the pool
    assertThat(droppedTxCollector.droppedTransactions)
        .containsExactly(entry(transaction0, INVALIDATED));
    assertThat(pendingTransactions.getPendingTransactions()).isEmpty();
  }

  @Test
  public void lateInvalidResultIsProcessedWhenTheEvaluationCompletes() {
    final var pendingTx0 = createRemotePendingTransaction(transaction0);
    pendingTransactions.addTransaction(pendingTx0, Optional.empty());

    // the evaluation of the tx is still running when the selection returns
    final var lateResult = new CompletableFuture<TransactionSelectionResult>();
    pendingTransactions.selectTransactions(pendingTxs -> Map.of(pendingTx0, lateResult));

    assertThat(pendingTransactions.getTransactionByHash(transaction0.getHash())).isPresent();

    // the tx is removed only once its evaluation completes
    lateResult.complete(INVALID_TX_EVALUATION_TOO_LONG);

    assertThat(pendingTransactions.getTransactionByHash(transaction0.getHash())).isEmpty();
  }

  @Test
  public void temporarilyInvalidTransactionIsKeptInPendingTransactions() {
    final var pendingTx0 = createRemotePendingTransaction(transaction0);
    pendingTransactions.addTransaction(pendingTx0, Optional.empty());

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              assertThat(pendingTxs).containsExactly(pendingTx0);
              return Map.of(
                  pendingTx0,
                  TransactionSelectionResult.invalidPenalized(
                      GAS_PRICE_BELOW_CURRENT_BASE_FEE.name()));
            }));

    assertThat(pendingTransactions.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsExactly(transaction0);
  }

  @Test
  public void lateInvalidResultForReplacedTransactionDoesNotRemoveReplacement() {
    final Transaction tx = createEIP1559Transaction(0, KEYS1, 1);
    final Transaction replacementTx = createTransactionReplacement(tx, KEYS1);
    pendingTransactions.addTransaction(createRemotePendingTransaction(tx), Optional.empty());

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              // replace the tx before the result
              final TransactionAddedResult addResult =
                  pendingTransactions.addTransaction(
                      createRemotePendingTransaction(replacementTx), Optional.empty());
              assertThat(addResult.isReplacement()).isTrue();

              // the result for the evaluated tx arrives after it has been replaced
              return Map.of(
                  pendingTxs.getFirst(),
                  TransactionSelectionResult.invalid(UPFRONT_GAS_COST_EXCEEDS_BALANCE.name()));
            }));

    // there should be no tx with the first hash in the pool
    assertThat(pendingTransactions.getTransactionByHash(tx.getHash())).isEmpty();

    // while the replacement tx should be present
    assertThat(pendingTransactions.getTransactionByHash(replacementTx.getHash())).isPresent();

    // and still selectable
    assertThat(layers.prioritizedTransactions.getByScore())
        .map(PendingTransaction::getTransaction)
        .containsExactly(replacementTx);
  }

  @Test
  public void lateInvalidResultForConfirmedTransactionKeepsFollowingOnesPrioritized() {
    final Transaction tx0 = createEIP1559Transaction(0, KEYS1, 1);
    final Transaction tx1 = createEIP1559Transaction(1, KEYS1, 1);
    pendingTransactions.addTransaction(createRemotePendingTransaction(tx0), Optional.empty());
    pendingTransactions.addTransaction(createRemotePendingTransaction(tx1), Optional.empty());

    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              pendingTransactions.manageBlockAdded(
                  mockBlockHeader(), List.of(tx0), List.of(), FeeMarket.london(0L));

              assertThat(pendingTxs.getFirst().getTransaction()).isEqualTo(tx0);

              // there should be no tx with the first hash in the pool
              assertThat(pendingTransactions.getTransactionByHash(tx0.getHash())).isEmpty();

              // the result for the evaluated tx arrives after its block has been processed
              // this will cause a removal of a non-existing tx, since already removed by the
              // confirmed
              // block
              return Map.of(
                  pendingTxs.getFirst(),
                  TransactionSelectionResult.invalid(UPFRONT_GAS_COST_EXCEEDS_BALANCE.name()));
            }));

    assertThat(layers.prioritizedTransactions.getByScore())
        .map(PendingTransaction::getTransaction)
        .containsExactly(tx1);
  }

  @ParameterizedTest
  @CsvSource({"999, true", "1000, true", "1001, false"})
  public void newHeadDropsFrameTransactionPastItsExpiryDeadline(
      final long blockTimestamp, final boolean kept) {
    // No block is built: the sweep runs on every new head.
    final Transaction expiryTx =
        createFrameTransaction(
            0,
            Wei.of(5000L),
            Wei.of(500L),
            KEYS1,
            List.of(
                new Frame(
                    Frame.MODE_VERIFY,
                    0,
                    Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
                    3_051L,
                    0L,
                    Wei.ZERO,
                    Bytes.ofUnsignedLong(1_000L))));
    final Transaction followingTx = createEIP1559Transaction(1, KEYS1, 1);
    final Transaction otherSenderTx = createEIP1559Transaction(0, KEYS2, 1);
    for (final Transaction tx : List.of(expiryTx, followingTx, otherSenderTx)) {
      assertThat(
              pendingTransactions.addTransaction(
                  createRemotePendingTransaction(tx), Optional.empty()))
          .isEqualTo(ADDED);
    }

    final BlockHeader blockHeader = mockBlockHeader();
    when(blockHeader.getTimestamp()).thenReturn(blockTimestamp);
    pendingTransactions.manageBlockAdded(blockHeader, List.of(), List.of(), FeeMarket.london(0L));

    assertThat(pendingTransactions.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsExactlyInAnyOrderElementsOf(
            kept
                ? List.of(expiryTx, followingTx, otherSenderTx)
                : List.of(followingTx, otherSenderTx));
  }

  @Test
  public void replacementUsesItsOwnExpiryDeadline() {
    final Transaction original = expiringFrameTransaction(1_000L, 5_000L);
    final Transaction replacement = expiringFrameTransaction(2_000L, 10_000L);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(original), Optional.empty()))
        .isEqualTo(ADDED);
    assertThat(
            pendingTransactions
                .addTransaction(createRemotePendingTransaction(replacement), Optional.empty())
                .isReplacement())
        .isTrue();

    advanceExpiryHead(1_001L);
    assertThat(pendingTransactions.getTransactionByHash(original.getHash())).isEmpty();
    assertThat(pendingTransactions.getTransactionByHash(replacement.getHash())).isPresent();
    advanceExpiryHead(2_000L);
    assertThat(pendingTransactions.getTransactionByHash(replacement.getHash())).isPresent();
    advanceExpiryHead(2_001L);
    assertThat(pendingTransactions.getTransactionByHash(replacement.getHash())).isEmpty();
  }

  @Test
  public void resetAndReimportTracksExpiryAgain() {
    final Transaction transaction = expiringFrameTransaction(1_000L, 5_000L);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction), Optional.empty());
    pendingTransactions.reset();
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction), Optional.empty()))
        .isEqualTo(ADDED);
    advanceExpiryHead(1_000L);
    assertThat(pendingTransactions.getTransactionByHash(transaction.getHash())).isPresent();
    advanceExpiryHead(1_001L);
    assertThat(pendingTransactions.getTransactionByHash(transaction.getHash())).isEmpty();
  }

  @Test
  public void earlierHeadDoesNotResurrectExpiredTransaction() {
    final Transaction transaction = expiringFrameTransaction(1_000L, 5_000L);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction), Optional.empty());
    advanceExpiryHead(1_001L);
    advanceExpiryHead(999L);
    assertThat(pendingTransactions.getTransactionByHash(transaction.getHash())).isEmpty();
    // A reorg may explicitly reimport a transaction. Its new pool entry must
    // acquire a deadline again rather than inherit a stale eviction marker.
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction), Optional.empty()))
        .isEqualTo(ADDED);
    advanceExpiryHead(1_001L);
    assertThat(pendingTransactions.getTransactionByHash(transaction.getHash())).isEmpty();
  }

  private Transaction expiringFrameTransaction(final long deadline, final long maxFee) {
    return createFrameTransaction(
        0,
        Wei.of(maxFee),
        Wei.of(maxFee / 10),
        KEYS1,
        List.of(
            new Frame(
                Frame.MODE_VERIFY,
                0,
                Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
                3_051L,
                0L,
                Wei.ZERO,
                Bytes.ofUnsignedLong(deadline))));
  }

  private void advanceExpiryHead(final long timestamp) {
    final BlockHeader header = mockBlockHeader();
    when(header.getTimestamp()).thenReturn(timestamp);
    pendingTransactions.manageBlockAdded(header, List.of(), List.of(), FeeMarket.london(0L));
  }

  @Test
  public void latePenaltyForReAddedTransactionDoesNotStopPromotionsFromReady() {
    final KeyPair keys3 = SIGNATURE_ALGORITHM.generateKeyPair();
    final Transaction lowFeeTx = createEIP1559Transaction(0, KEYS1, 1);
    pendingTransactions.addTransaction(createRemotePendingTransaction(lowFeeTx), Optional.empty());

    final List<PendingTransaction> evaluatedTxs = new ArrayList<>();
    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs -> {
              evaluatedTxs.addAll(pendingTxs);
              return Map.of();
            }));

    // the evaluated tx is removed, then added again as a new instance that lands in ready
    pendingTransactions.selectTransactions(
        completedResults(
            pendingTxs ->
                Map.of(
                    pendingTxs.getFirst(),
                    TransactionSelectionResult.invalid(UPFRONT_GAS_COST_EXCEEDS_BALANCE.name()))));
    final List<Transaction> highFeeTxs = new ArrayList<>(MAX_TRANSACTIONS);
    for (int nonce = 0; nonce < MAX_TRANSACTIONS; nonce++) {
      final Transaction highFeeTx = createEIP1559Transaction(nonce, KEYS2, 3);
      highFeeTxs.add(highFeeTx);
      pendingTransactions.addTransaction(
          createRemotePendingTransaction(highFeeTx), Optional.empty());
    }
    pendingTransactions.addTransaction(createRemotePendingTransaction(lowFeeTx), Optional.empty());
    final Transaction readyTx = createEIP1559Transaction(0, keys3, 2);
    pendingTransactions.addTransaction(createRemotePendingTransaction(readyTx), Optional.empty());
    assertThat(layers.readyTransactions.getBySender().stream().flatMap(List::stream))
        .map(PendingTransaction::getTransaction)
        .containsExactly(readyTx, lowFeeTx);

    // the penalty for the evaluated instance arrives after it has been re-added
    pendingTransactions.selectTransactions(
        completedResults(
            unused ->
                Map.of(
                    evaluatedTxs.getFirst(),
                    TransactionSelectionResult.invalidPenalized(
                        GAS_PRICE_BELOW_CURRENT_BASE_FEE.name()))));

    // confirming the re-added tx empties its sender in ready, while the freed prioritized slots
    // make ready promote
    pendingTransactions.manageBlockAdded(
        mockBlockHeader(),
        List.of(lowFeeTx, highFeeTxs.get(0), highFeeTxs.get(1)),
        List.of(),
        FeeMarket.london(0L));

    assertThat(layers.prioritizedTransactions.getByScore())
        .map(PendingTransaction::getTransaction)
        .containsExactlyInAnyOrder(
            highFeeTxs.get(2), highFeeTxs.get(3), highFeeTxs.get(4), readyTx);
    assertThat(layers.readyTransactions.getBySender()).isEmpty();
  }

  @Test
  public void returnEmptyOptionalAsMaximumNonceWhenNoTransactionsPresent() {
    assertThat(pendingTransactions.getNextNonceForSender(SENDER1)).isEmpty();
  }

  @Test
  public void replaceTransactionWithSameSenderAndNonce() {
    final Transaction transaction1 = createTransaction(0, DEFAULT_MIN_GAS_PRICE.multiply(4), KEYS1);
    final Transaction transaction1b = createTransactionReplacement(transaction1, KEYS1);
    final Transaction transaction2 = createTransaction(1, DEFAULT_MIN_GAS_PRICE.multiply(2), KEYS1);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction1), Optional.empty()))
        .isEqualTo(ADDED);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction2), Optional.empty()))
        .isEqualTo(ADDED);
    assertThat(
            pendingTransactions
                .addTransaction(createRemotePendingTransaction(transaction1b), Optional.empty())
                .isReplacement())
        .isTrue();

    assertTransactionNotPending(pendingTransactions, transaction1);
    assertTransactionPending(pendingTransactions, transaction1b);
    assertTransactionPending(pendingTransactions, transaction2);
    assertThat(pendingTransactions.size()).isEqualTo(2);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(3);
    assertThat(
            getRemovedCount(
                REMOTE, NO_PRIORITY, REPLACED.label(), layers.prioritizedTransactions.name()))
        .isEqualTo(1);
  }

  @Test
  public void replaceTransactionWithSameSenderAndNonce_multipleReplacements() {
    final int replacedTxCount = 5;
    final List<Transaction> replacedTransactions = new ArrayList<>(replacedTxCount);
    Transaction duplicateTx = createTransaction(0, DEFAULT_BASE_FEE.add(Wei.of(50)), KEYS1);
    for (int i = 0; i < replacedTxCount; i++) {
      replacedTransactions.add(duplicateTx);
      pendingTransactions.addTransaction(
          createRemotePendingTransaction(duplicateTx), Optional.empty());
      duplicateTx = createTransactionReplacement(duplicateTx, KEYS1);
    }

    final Transaction independentTx = createTransaction(1, DEFAULT_BASE_FEE.add(Wei.ONE), KEYS1);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(independentTx), Optional.empty()))
        .isEqualTo(ADDED);
    assertThat(
            pendingTransactions
                .addTransaction(createRemotePendingTransaction(duplicateTx), Optional.empty())
                .isReplacement())
        .isTrue();

    // All txs except the last duplicate should be removed
    replacedTransactions.forEach(tx -> assertTransactionNotPending(pendingTransactions, tx));
    assertTransactionPending(pendingTransactions, duplicateTx);
    // Tx with distinct nonce should be maintained
    assertTransactionPending(pendingTransactions, independentTx);

    assertThat(pendingTransactions.size()).isEqualTo(2);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(replacedTxCount + 2);
    assertThat(
            getRemovedCount(
                REMOTE, NO_PRIORITY, REPLACED.label(), layers.prioritizedTransactions.name()))
        .isEqualTo(replacedTxCount);
  }

  @Test
  public void
      replaceTransactionWithSameSenderAndNonce_multipleReplacementsAddedLocallyAndRemotely() {
    final int replacedTxCount = 5;
    final List<Transaction> replacedTransactions = new ArrayList<>(replacedTxCount);
    int remoteDuplicateCount = 0;
    Transaction replacingTx = createTransaction(0, KEYS1);
    for (int i = 0; i < replacedTxCount; i++) {
      replacedTransactions.add(replacingTx);
      if (i % 2 == 0) {
        pendingTransactions.addTransaction(
            createRemotePendingTransaction(replacingTx), Optional.empty());
        remoteDuplicateCount++;
      } else {
        pendingTransactions.addTransaction(
            createLocalPendingTransaction(replacingTx), Optional.empty());
      }
      replacingTx = createTransactionReplacement(replacingTx, KEYS1);
    }

    final Transaction independentTx = createTransaction(1);
    assertThat(
            pendingTransactions
                .addTransaction(createLocalPendingTransaction(replacingTx), Optional.empty())
                .isReplacement())
        .isTrue();
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(independentTx), Optional.empty()))
        .isEqualTo(ADDED);

    // All txs except the last duplicate should be removed
    replacedTransactions.forEach(tx -> assertTransactionNotPending(pendingTransactions, tx));
    assertTransactionPending(pendingTransactions, replacingTx);

    // Tx with distinct nonce should be maintained
    assertTransactionPending(pendingTransactions, independentTx);

    final int localDuplicateCount = replacedTxCount - remoteDuplicateCount;
    assertThat(pendingTransactions.size()).isEqualTo(2);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(remoteDuplicateCount + 1);
    assertThat(getAddedCount(LOCAL, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(localDuplicateCount + 1);
    assertThat(
            getRemovedCount(
                REMOTE, NO_PRIORITY, REPLACED.label(), layers.prioritizedTransactions.name()))
        .isEqualTo(remoteDuplicateCount);
    assertThat(
            getRemovedCount(
                LOCAL, NO_PRIORITY, REPLACED.label(), layers.prioritizedTransactions.name()))
        .isEqualTo(localDuplicateCount);
  }

  @Test
  public void notReplaceTransactionWithSameSenderAndNonceWhenGasPriceIsLower() {
    final Transaction transaction1 = createTransaction(0, DEFAULT_MIN_GAS_PRICE.add(1));
    final Transaction transaction1b = createTransaction(0, DEFAULT_MIN_GAS_PRICE);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction1), Optional.empty()))
        .isEqualTo(ADDED);

    layers.eventNotifier().subscribePendingTransactionAdded(listener);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction1b), Optional.empty()))
        .isEqualTo(REJECTED_UNDERPRICED_REPLACEMENT);

    assertTransactionNotPending(pendingTransactions, transaction1b);
    assertTransactionPending(pendingTransactions, transaction1);
    assertThat(pendingTransactions.size()).isEqualTo(1);
    verifyNoInteractions(listener);
  }

  @Test
  public void trackNextNonceForEachSender() {
    // first sender consecutive txs: 0->1->2
    final Account firstSender = mock(Account.class);
    when(firstSender.getNonce()).thenReturn(0L);
    when(firstSender.getAddress()).thenReturn(SENDER1);
    assertNoNextNonceForSender(pendingTransactions, SENDER1);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS1)), Optional.of(firstSender));
    assertNextNonceForSender(pendingTransactions, SENDER1, 1);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(1, KEYS1)), Optional.of(firstSender));
    assertNextNonceForSender(pendingTransactions, SENDER1, 2);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS1)), Optional.of(firstSender));
    assertNextNonceForSender(pendingTransactions, SENDER1, 3);

    // second sender not in orders: 3->0->2->1
    final Account secondSender = mock(Account.class);
    when(secondSender.getNonce()).thenReturn(0L);
    when(secondSender.getAddress()).thenReturn(SENDER2);
    assertNoNextNonceForSender(pendingTransactions, SENDER2);
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(3, KEYS2)), Optional.of(secondSender));
    assertNoNextNonceForSender(pendingTransactions, SENDER2);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS2)), Optional.of(secondSender));
    assertNextNonceForSender(pendingTransactions, SENDER2, 1);

    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS2)), Optional.of(secondSender));
    assertNextNonceForSender(pendingTransactions, SENDER2, 1);

    // tx 1 will fill the nonce gap and all txs will be ready
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(1, KEYS2)), Optional.of(secondSender));
    assertNextNonceForSender(pendingTransactions, SENDER2, 4);
  }

  @Test
  public void correctNonceIsReturned() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(1L);
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender())).isEmpty();
    // since tx 3 is missing, 4 is sparse,
    // note that 0 is already known since sender nonce is 1
    addLocalTransactions(pendingTransactions, sender, 0, 1, 2, 4);
    assertThat(pendingTransactions.size()).isEqualTo(3);
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(3);

    // tx 3 arrives and is added, while 4 is moved to ready
    addLocalTransactions(pendingTransactions, sender, 3);
    assertThat(pendingTransactions.size()).isEqualTo(4);
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(5);

    // when 5 is added, the pool is full, and so 6 and 7 are dropped since too far in future
    addLocalTransactions(pendingTransactions, sender, 5, 6, 7);
    assertThat(pendingTransactions.size()).isEqualTo(5);

    // assert that transactions are pruned by account from the latest future nonce first
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(6);
  }

  @Test
  public void correctNonceIsReturnedForSenderLimitedPool() {
    final Account sender = mock(Account.class);
    when(sender.getNonce()).thenReturn(1L);

    assertThat(senderLimitedTransactions.getNextNonceForSender(transaction2.getSender())).isEmpty();
    // since tx 3 is missing, 4 is sparse,
    // note that 0 is already known since sender nonce is 1
    addLocalTransactions(senderLimitedTransactions, sender, 0, 1, 2, 4);
    assertThat(senderLimitedTransactions.size()).isEqualTo(3);
    assertThat(senderLimitedTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(3);

    // tx 3 arrives and is added, while 4 is moved to ready
    addLocalTransactions(senderLimitedTransactions, sender, 3);
    assertThat(senderLimitedTransactions.size()).isEqualTo(4);
    assertThat(senderLimitedTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(5);

    // for sender max 4 txs are allowed, so 5, 6 and 7 are dropped since too far in future
    addLocalTransactions(senderLimitedTransactions, sender, 5, 6, 7);
    assertThat(senderLimitedTransactions.size()).isEqualTo(4);

    // assert that we drop txs with future nonce first
    assertThat(senderLimitedTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(5);
  }

  @Test
  public void correctNonceIsReturnedWithRepeatedTransactions() {
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender())).isEmpty();
    final Account sender = mock(Account.class);
    addLocalTransactions(pendingTransactions, sender, 0, 1, 2, 1, 0, 4);
    assertThat(pendingTransactions.getNextNonceForSender(transaction2.getSender()))
        .isPresent()
        .hasValue(3);
    addLocalTransactions(pendingTransactions, sender, 3);
  }

  @Test
  public void shouldNotIncrementAddedCounterWhenRemoteTransactionAlreadyPresent() {
    pendingTransactions.addTransaction(
        createLocalPendingTransaction(transaction0), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(1);
    assertThat(getAddedCount(LOCAL, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(1);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isZero();

    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction0), Optional.empty()))
        .isEqualTo(ALREADY_KNOWN);
    assertThat(pendingTransactions.size()).isEqualTo(1);
    assertThat(getAddedCount(LOCAL, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(1);
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isZero();
  }

  @Test
  public void shouldNotIncrementAddedCounterWhenLocalTransactionAlreadyPresent() {
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(transaction0), Optional.empty());
    assertThat(pendingTransactions.size()).isEqualTo(1);
    assertThat(getAddedCount(LOCAL, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isZero();
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(1);

    assertThat(
            pendingTransactions.addTransaction(
                createLocalPendingTransaction(transaction0), Optional.empty()))
        .isEqualTo(ALREADY_KNOWN);
    assertThat(pendingTransactions.size()).isEqualTo(1);
    assertThat(getAddedCount(LOCAL, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isZero();
    assertThat(getAddedCount(REMOTE, NO_PRIORITY, NEW, layers.prioritizedTransactions.name()))
        .isEqualTo(1);
  }

  @Test
  public void doNothingIfTransactionAlreadyPending() {
    final var addedTxs = populateCache(1, 0);
    assertThat(
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(addedTxs[0].transaction),
                Optional.of(addedTxs[0].account)))
        .isEqualTo(ALREADY_KNOWN);
    assertTransactionPending(pendingTransactions, addedTxs[0].transaction);
  }

  @Test
  public void returnsCorrectNextNonceWhenAddedTransactionsHaveGaps() {
    final var addedTxs = populateCache(3, 0, 1);
    assertThat(pendingTransactions.getNextNonceForSender(addedTxs[0].transaction.getSender()))
        .isPresent()
        .hasValue(1);
  }

  @Test
  public void shouldReturnZeroStatusWhenPoolIsEmpty() {
    final PendingTransactions.Status status = pendingTransactions.getStatus();
    assertThat(status.pendingCount()).isZero();
    assertThat(status.queuedCount()).isZero();
  }

  @Test
  public void shouldCountAllTransactionsAsPendingWhenNoncesAreSequential() {
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS1)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(1, KEYS1)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS1)), Optional.empty());

    final PendingTransactions.Status status = pendingTransactions.getStatus();
    assertThat(status.pendingCount()).isEqualTo(3);
    assertThat(status.queuedCount()).isZero();
  }

  @Test
  public void shouldCountTransactionsBeyondNonceGapAsQueued() {
    // nonce 0 lands in prioritized/ready (pending), nonce 2 lands in sparse with gap=1 (queued)
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS1)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS1)), Optional.empty());

    final PendingTransactions.Status status = pendingTransactions.getStatus();
    assertThat(status.pendingCount()).isEqualTo(1);
    assertThat(status.queuedCount()).isEqualTo(1);
  }

  @Test
  public void shouldAggregatePendingAndQueuedAcrossMultipleSenders() {
    // SENDER1: nonces 0, 1 — sequential, all pending
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS1)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(1, KEYS1)), Optional.empty());
    // SENDER2: nonces 0, 2 — gap at 1: 1 pending, 1 queued
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS2)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS2)), Optional.empty());

    final PendingTransactions.Status status = pendingTransactions.getStatus();
    assertThat(status.pendingCount()).isEqualTo(3);
    assertThat(status.queuedCount()).isEqualTo(1);
  }

  @Test
  public void shouldMoveTxFromQueuedToPendingWhenGapIsFilled() {
    // start with a gap: nonce 0 pending, nonce 2 queued
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(0, KEYS1)), Optional.empty());
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(2, KEYS1)), Optional.empty());

    assertThat(pendingTransactions.getStatus().pendingCount()).isEqualTo(1);
    assertThat(pendingTransactions.getStatus().queuedCount()).isEqualTo(1);

    // fill the gap: nonce 1 arrives, nonce 2 is promoted from sparse to ready/prioritized
    pendingTransactions.addTransaction(
        createRemotePendingTransaction(createTransaction(1, KEYS1)), Optional.empty());

    final PendingTransactions.Status status = pendingTransactions.getStatus();
    assertThat(status.pendingCount()).isEqualTo(3);
    assertThat(status.queuedCount()).isZero();
  }

  @Test
  public void shouldUnderPurgeIfWorldStateNotAvailableWhenCheckingConfirmedCodeDelegations() {
    // sender1 adds one tx and one code delegation to the pool, both have the same nonce
    final Transaction tx1 = createEIP1559Transaction(0, KEYS1, 1);
    final Transaction eip7702Tx =
        createEIP7702Transaction(0, KEYS2, 1, List.of(CODE_DELEGATION_SENDER_1));

    pendingTransactions.addTransaction(createRemotePendingTransaction(eip7702Tx), Optional.empty());
    pendingTransactions.addTransaction(createRemotePendingTransaction(tx1), Optional.empty());

    assertThat(pendingTransactions.getStatus().pendingCount()).isEqualTo(2);

    // now let's pretend a block is imported with only the EIP-7702 tx confirmed
    // and that the world state is not available for that block
    when(worldStateArchive.getWorldState(any())).thenReturn(Optional.empty());

    final BlockHeader mockBlockHeader = mockBlockHeader();
    when(mockBlockHeader.getStateRoot()).thenReturn(Hash.ZERO);
    pendingTransactions.manageBlockAdded(
        mockBlockHeader, List.of(eip7702Tx), List.of(), FeeMarket.london(0L));

    // since without the world state we cannot check the nonce of the code delegation, the txpool
    // under-purge and tx1 should still be present in the pool even if its nonce is now invalid
    assertThat(pendingTransactions.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsExactly(tx1);
  }

  @Test
  public void shouldUnderPurgeIfWorldStateThrowsWhenCheckingConfirmedCodeDelegations() {
    final Transaction tx1 = createEIP1559Transaction(0, KEYS1, 1);
    final Transaction eip7702Tx =
        createEIP7702Transaction(0, KEYS2, 1, List.of(CODE_DELEGATION_SENDER_1));

    pendingTransactions.addTransaction(createRemotePendingTransaction(eip7702Tx), Optional.empty());
    pendingTransactions.addTransaction(createRemotePendingTransaction(tx1), Optional.empty());

    assertThat(pendingTransactions.getStatus().pendingCount()).isEqualTo(2);

    when(worldStateArchive.getWorldState(any()))
        .thenThrow(new RuntimeException("simulated world state failure"));

    final BlockHeader mockBlockHeader = mockBlockHeader();
    when(mockBlockHeader.getStateRoot()).thenReturn(Hash.ZERO);
    pendingTransactions.manageBlockAdded(
        mockBlockHeader, List.of(eip7702Tx), List.of(), FeeMarket.london(0L));

    // getWorldState() threw before authority nonces could be checked; pool under-purges
    // but manageBlockAdded must still complete — tx1 remains (sender-only reconciliation)
    assertThat(pendingTransactions.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsExactly(tx1);
  }

  private TransactionAndAccount[] populateCache(final int numTxs, final long startingNonce) {
    return populateCache(numTxs, KEYS1, startingNonce, OptionalLong.empty());
  }

  private TransactionAndAccount[] populateCache(
      final int numTxs, final long startingNonce, final long missingNonce) {
    return populateCache(numTxs, KEYS1, startingNonce, OptionalLong.of(missingNonce));
  }

  private TransactionAndAccount[] populateCache(
      final int numTxs,
      final KeyPair keys,
      final long startingNonce,
      final OptionalLong maybeGapNonce) {
    final List<TransactionAndAccount> addedTransactions = new ArrayList<>(numTxs);
    for (int i = 0; i < numTxs; i++) {
      final long nonce = startingNonce + i;
      if (maybeGapNonce.isEmpty() || maybeGapNonce.getAsLong() != nonce) {
        final var transaction = createTransaction(nonce, keys);
        final Account sender = mock(Account.class);
        when(sender.getNonce()).thenReturn(startingNonce);
        final var res =
            pendingTransactions.addTransaction(
                createRemotePendingTransaction(transaction), Optional.of(sender));
        assertTransactionPending(pendingTransactions, transaction);
        assertThat(res).isEqualTo(ADDED);
        addedTransactions.add(new TransactionAndAccount(transaction, sender));
      }
    }
    return addedTransactions.toArray(TransactionAndAccount[]::new);
  }

  private static PendingTransactions.PendingTransactionsSelector completedResults(
      final Function<List<PendingTransaction>, Map<PendingTransaction, TransactionSelectionResult>>
          selector) {
    return candidateTxs ->
        selector.apply(candidateTxs).entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry -> CompletableFuture.completedFuture(entry.getValue())));
  }

  record TransactionAndAccount(Transaction transaction, Account account) {}

  record CreatedLayers(
      AbstractPrioritizedTransactions prioritizedTransactions,
      ReadyTransactions readyTransactions,
      SparseTransactions sparseTransactions,
      EvictCollectorLayer evictedCollector,
      TransactionEventNotifier eventNotifier) {}

  static class DroppedTransactionCollector implements PendingTransactionDroppedListener {
    final SequencedMap<Transaction, RemovalReason> droppedTransactions = new LinkedHashMap<>();

    @Override
    public void onTransactionDropped(final Transaction transaction, final RemovalReason reason) {
      droppedTransactions.put(transaction, reason);
    }
  }
}
