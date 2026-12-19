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
package org.hyperledger.besu.ethereum.eth.transactions.layered;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.eth.transactions.BlobCache;
import org.hyperledger.besu.ethereum.eth.transactions.ImmutableTransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolMetrics;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolReplacementHandler;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The prioritized layer charges a sender's cached balance only for transactions it keeps, and gives
 * that charge back when the transaction leaves the layer.
 */
public class PrioritizedSenderBalanceChargeTest extends BaseTransactionPoolTest {

  private static final Wei GAS_PRICE = Wei.of(100);
  private static final int MAX_PRIORITIZED = 2;

  private final ProtocolSchedule protocolSchedule = mock(ProtocolSchedule.class);
  private final ProtocolSpec protocolSpec = mock(ProtocolSpec.class);
  private final GasCalculator gasCalculator = mock(GasCalculator.class);
  private final ProtocolContext protocolContext = mock(ProtocolContext.class);
  private final MutableBlockchain blockchain = mock(MutableBlockchain.class);
  private final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
  private final MutableWorldState worldState = mock(MutableWorldState.class);
  private final BlockHeader chainHeadHeader = new BlockHeaderTestFixture().buildHeader();

  private SenderBalanceChecker.WorldStateChecker balanceChecker;
  private GasPricePrioritizedTransactions prioritized;
  private ReadyTransactions ready;
  private LayeredPendingTransactions pool;

  @BeforeEach
  void setup() {
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(blockchain.getChainHeadHeader()).thenReturn(chainHeadHeader);
    when(worldStateArchive.getWorldState(any())).thenReturn(Optional.of(worldState));
    when(protocolSchedule.getByBlockHeader(chainHeadHeader)).thenReturn(protocolSpec);
    when(protocolSpec.getGasCalculator()).thenReturn(gasCalculator);
    when(gasCalculator.blobGasCost(0)).thenReturn(0L);

    balanceChecker = new SenderBalanceChecker.WorldStateChecker(protocolSchedule, protocolContext);

    final TransactionPoolConfiguration poolConfig =
        ImmutableTransactionPoolConfiguration.builder()
            .maxPrioritizedTransactions(MAX_PRIORITIZED)
            .maxFutureBySender(8)
            .build();
    final TransactionPoolMetrics metrics = new TransactionPoolMetrics(metricsSystem);
    final var replacementTester =
        (java.util.function.BiFunction<PendingTransaction, PendingTransaction, Boolean>)
            (existing, incoming) ->
                new TransactionPoolReplacementHandler(
                        poolConfig.getPriceBump(), poolConfig.getBlobPriceBump())
                    .shouldReplace(existing, incoming, chainHeadHeader);

    final SparseTransactions sparse =
        new SparseTransactions(
            poolConfig,
            new EndLayer(metrics, transactionEventNotifier.newEmitter()),
            metrics,
            replacementTester,
            new BlobCache(),
            transactionEventNotifier.newEmitter());
    ready =
        new ReadyTransactions(
            poolConfig,
            sparse,
            metrics,
            replacementTester,
            new BlobCache(),
            transactionEventNotifier.newEmitter());
    prioritized =
        new GasPricePrioritizedTransactions(
            poolConfig,
            ready,
            metrics,
            replacementTester,
            new BlobCache(),
            MiningConfiguration.newDefault().setMinTransactionGasPrice(Wei.ONE),
            balanceChecker,
            transactionEventNotifier.newEmitter());
    pool = new LayeredPendingTransactions(protocolContext, poolConfig, prioritized, ethScheduler);
  }

  @Test
  public void transactionRejectedForCapacityDoesNotChargeTheSender() {
    fillPrioritizedWithExpensiveTransactions();
    final Transaction cheap = tx(KEYS1, 0, GAS_PRICE);
    setBalance(SENDER1, cheap.getUpfrontCost(0L));

    pool.addTransaction(createRemotePendingTransaction(cheap), Optional.empty());

    assertThat(inLayer(prioritized, cheap)).isFalse();
    assertThat(inLayer(ready, cheap)).isTrue();
    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(cheap))).isTrue();
  }

  @Test
  public void promotionCandidateThatDoesNotFitDoesNotChargeTheSender() {
    final Transaction held0 = tx(KEYS1, 0, GAS_PRICE);
    final Transaction held1 = tx(KEYS1, 1, GAS_PRICE);
    final Transaction blocker = tx(KEYS2, 0, GAS_PRICE.multiply(10));
    setBalance(SENDER1, held0.getUpfrontCost(0L).add(held1.getUpfrontCost(0L)));
    setBalance(SENDER2, blocker.getUpfrontCost(0L));

    // Fill the layer, then park the sender's transactions in the ready layer.
    pool.addTransaction(createRemotePendingTransaction(blocker), Optional.empty());
    final KeyPair otherKeys = SIGNATURE_ALGORITHM.generateKeyPair();
    final Transaction other = tx(otherKeys, 0, GAS_PRICE.multiply(10));
    setBalance(Util.publicKeyToAddress(otherKeys.getPublicKey()), other.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(other), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(held0), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(held1), Optional.empty());
    assertThat(inLayer(ready, held0)).isTrue();

    // One free slot. Promotion keeps one ready transaction and must not charge the one left behind.
    pool.removeInvalidated(List.of(prioritized.getByHash(blocker.getHash()).orElseThrow()));
    pool.manageBlockAdded(chainHeadHeader, List.of(), List.of(), FeeMarket.legacy());

    final boolean held0Prioritized = inLayer(prioritized, held0);
    final boolean held1Prioritized = inLayer(prioritized, held1);
    assertThat(held0Prioritized ^ held1Prioritized).isTrue();
    final Transaction leftBehind = held0Prioritized ? held1 : held0;
    assertThat(inLayer(ready, leftBehind)).isTrue();
    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(leftBehind)))
        .isTrue();
  }

  @Test
  public void evictedPrioritizedTransactionGivesItsChargeBack() {
    final Transaction kept = tx(KEYS1, 0, GAS_PRICE);
    setBalance(SENDER1, kept.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(kept), Optional.empty());
    assertThat(inLayer(prioritized, kept)).isTrue();

    final Transaction better0 = tx(KEYS2, 0, GAS_PRICE.multiply(10));
    final Transaction better1 =
        tx(SIGNATURE_ALGORITHM.generateKeyPair(), 0, GAS_PRICE.multiply(10));
    setBalance(better0.getSender(), better0.getUpfrontCost(0L));
    setBalance(better1.getSender(), better1.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(better0), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(better1), Optional.empty());

    assertThat(inLayer(prioritized, kept)).isFalse();
    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(kept))).isTrue();
  }

  @Test
  public void invalidatedPrioritizedTransactionGivesItsChargeBack() {
    final Transaction kept = tx(KEYS1, 0, GAS_PRICE);
    final Transaction follower = tx(KEYS1, 1, GAS_PRICE);
    setBalance(SENDER1, kept.getUpfrontCost(0L).add(follower.getUpfrontCost(0L)));
    pool.addTransaction(createRemotePendingTransaction(kept), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(follower), Optional.empty());
    assertThat(inLayer(prioritized, kept)).isTrue();
    assertThat(inLayer(prioritized, follower)).isTrue();

    pool.removeInvalidated(List.of(prioritized.getByHash(kept.getHash()).orElseThrow()));

    assertThat(inLayer(prioritized, kept)).isFalse();
    assertThat(inLayer(prioritized, follower)).isFalse();
    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(kept))).isTrue();
  }

  @Test
  public void resetClearsChargesSoTheSenderCanBeCheckedAgain() {
    final Transaction kept = tx(KEYS1, 0, GAS_PRICE);
    setBalance(SENDER1, kept.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(kept), Optional.empty());

    pool.reset();

    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(kept))).isTrue();
  }

  @Test
  public void reconcileKeepsPrioritizedTransactionsWhenTheBalanceCoversThemExactly() {
    final Transaction first = tx(KEYS1, 0, GAS_PRICE);
    final Transaction second = tx(KEYS1, 1, GAS_PRICE);
    setBalance(SENDER1, first.getUpfrontCost(0L).add(second.getUpfrontCost(0L)));
    pool.addTransaction(createRemotePendingTransaction(first), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(second), Optional.empty());
    assertThat(inLayer(prioritized, first)).isTrue();
    assertThat(inLayer(prioritized, second)).isTrue();

    // World-state nonce moved to 1 while the pool still starts this sender at 0, so both
    // transactions are removed and the still-valid one is added back.
    final Account account = mock(Account.class);
    when(account.getNonce()).thenReturn(1L);
    final Transaction incoming = tx(KEYS1, 2, GAS_PRICE);
    pool.addTransaction(createRemotePendingTransaction(incoming), Optional.of(account));

    assertThat(inLayer(prioritized, second)).isTrue();
  }

  @Test
  public void replacementGivesBackTheReplacedTransactionCharge() {
    final Transaction original = tx(KEYS1, 0, GAS_PRICE);
    setBalance(SENDER1, original.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(original), Optional.empty());
    assertThat(inLayer(prioritized, original)).isTrue();

    final Transaction replacement = tx(KEYS1, 0, GAS_PRICE.multiply(2));
    pool.addTransaction(createRemotePendingTransaction(replacement), Optional.empty());

    assertThat(inLayer(prioritized, replacement)).isTrue();
    // The replaced charge is given back. The replacement itself is not charged on this path, so the
    // sender can still pay the original cost.
    assertThat(balanceChecker.hasEnoughBalanceFor(createRemotePendingTransaction(original)))
        .isTrue();
  }

  @Test
  public void cheaperReplacementPromotesTheSendersNextTransactionWhenASlotIsFree() {
    final Transaction waiting = tx(KEYS1, 1, GAS_PRICE);
    final Transaction original = tx(KEYS1, 0, GAS_PRICE.multiply(2), waiting.getUpfrontCost(0L));
    // Covers the original only. The waiting transaction does not fit beside it.
    setBalance(SENDER1, original.getUpfrontCost(0L));
    pool.addTransaction(createRemotePendingTransaction(original), Optional.empty());
    pool.addTransaction(createRemotePendingTransaction(waiting), Optional.empty());
    assertThat(inLayer(ready, waiting)).isTrue();

    // 10% gas-price bump, with the transferred value dropped, so the replacement costs less.
    final Transaction replacement =
        tx(KEYS1, 0, GAS_PRICE.multiply(2).multiply(11).divide(10), Wei.ZERO);
    assertThat(replacement.getUpfrontCost(0L).compareTo(original.getUpfrontCost(0L))).isNegative();
    pool.addTransaction(createRemotePendingTransaction(replacement), Optional.empty());

    assertThat(inLayer(prioritized, replacement)).isTrue();
    assertThat(inLayer(prioritized, waiting)).isTrue();
  }

  private void fillPrioritizedWithExpensiveTransactions() {
    for (int i = 0; i < MAX_PRIORITIZED; i++) {
      final KeyPair keys = SIGNATURE_ALGORITHM.generateKeyPair();
      final Transaction expensive = tx(keys, 0, GAS_PRICE.multiply(10));
      setBalance(Util.publicKeyToAddress(keys.getPublicKey()), expensive.getUpfrontCost(0L));
      pool.addTransaction(createRemotePendingTransaction(expensive), Optional.empty());
    }
    assertThat(prioritized.getBySender()).hasSize(MAX_PRIORITIZED);
  }

  private void setBalance(final Address sender, final Wei balance) {
    final Account account = mock(Account.class);
    when(account.getBalance()).thenReturn(balance);
    when(worldState.get(sender)).thenReturn(account);
  }

  private boolean inLayer(final AbstractTransactionsLayer layer, final Transaction transaction) {
    return layer.getBySender().stream()
        .flatMap(List::stream)
        .anyMatch(pending -> pending.getHash().equals(transaction.getHash()));
  }

  private Transaction tx(final KeyPair keys, final long nonce, final Wei gasPrice) {
    return tx(keys, nonce, gasPrice, Wei.ZERO);
  }

  private Transaction tx(
      final KeyPair keys, final long nonce, final Wei gasPrice, final Wei value) {
    return new TransactionTestFixture()
        .nonce(nonce)
        .gasPrice(gasPrice)
        .value(value)
        .createTransaction(keys);
  }
}
