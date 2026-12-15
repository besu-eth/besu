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

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.mainnet.AmsterdamTargetingGasLimitCalculator.EIP_8037_TRANSACTION_TOTAL_GAS_LIMIT_CAP;
import static org.hyperledger.besu.ethereum.mainnet.OsakaTargetingGasLimitCalculator.EIP_7825_TRANSACTION_GAS_LIMIT_CAP;
import static org.hyperledger.besu.ethereum.mainnet.ValidationResult.valid;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.EXCEEDS_BLOCK_GAS_LIMIT;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.EXCEEDS_MAX_TX_BYTES;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.FRAME_VERIFICATION_FAILED;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.GAS_PRICE_TOO_LOW;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.INTERNAL_ERROR;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.INVALID_SIGNATURE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.INVALID_TRANSACTION_FORMAT;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.NONCE_TOO_LOW;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.REPLAY_PROTECTED_SIGNATURE_REQUIRED;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TOTAL_BLOB_GAS_TOO_HIGH;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TRANSACTION_ALREADY_KNOWN;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TRANSACTION_REPLACEMENT_UNDERPRICED;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TX_FEECAP_EXCEEDED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.quality.Strictness.LENIENT;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManagerTestUtil;
import org.hyperledger.besu.ethereum.eth.manager.RespondingEthPeer;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ScheduledProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.CancunGasCalculator;
import org.hyperledger.besu.evm.gascalculator.OsakaGasCalculator;
import org.hyperledger.besu.plugin.services.TransactionPoolValidatorService;
import org.hyperledger.besu.plugin.services.txvalidator.PluginTransactionPoolValidator;
import org.hyperledger.besu.plugin.services.txvalidator.PluginTransactionPoolValidatorFactory;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;
import org.hyperledger.besu.testutil.MockExecutorService;
import org.hyperledger.besu.util.number.Percentage;

import java.math.BigInteger;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;

@SuppressWarnings("unchecked")
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = LENIENT)
public abstract class AbstractTransactionPoolTest extends AbstractTransactionPoolTestBase {

  // The frame senders are funded in txpool-test-genesis.json; the second one has code. The
  // genesis also deploys the canonical EIP-8141 expiry verifier.
  private static final KeyPair FRAME_SENDER_KEY_PAIR =
      SignatureAlgorithmFactory.getInstance()
          .createKeyPair(
              SignatureAlgorithmFactory.getInstance()
                  .createPrivateKey(
                      Bytes32.fromHexString(
                          "0x8f2a55949038a9610f50fb23b5883af3b4ecb3c3bb792cbcefbd1542c692be63")));
  private static final Address FRAME_SENDER =
      Address.fromHexString("0xfe3b557e8fb62b89f4916b721be55ceb828dbd73");
  private static final Address FRAME_SENDER_WITH_CODE =
      Address.fromHexString("0x8141000000000000000000000000000000000001");
  private static final Wei FRAME_SENDER_BALANCE = Wei.fromEth(1_000_000);
  private static final Wei FRAME_FEE_PER_GAS = Wei.of(5000L);
  private static final Wei FRAME_PRIORITY_FEE = Wei.of(1000L);

  @Test
  public void blobCustodyColumnsStartsEmptyAndRoundTripsAfterUpdate() {
    assertThat(transactionPool.getBlobCustodyColumns()).isEmpty();

    final Bytes custodyColumns = Bytes.repeat((byte) 0xAB, 16);
    transactionPool.updateBlobCustodyColumns(custodyColumns);

    assertThat(transactionPool.getBlobCustodyColumns()).contains(custodyColumns);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void localTransactionHappyPath(final boolean noLocalPriority) {
    this.transactionPool = createTransactionPool(b -> b.noLocalPriority(noLocalPriority));
    final Transaction transaction = createTransaction(0);

    givenTransactionIsValid(transaction);

    addAndAssertTransactionViaApiValid(transaction, noLocalPriority);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldReturnLocalTransactionsWhenAppropriate(final boolean noLocalPriority) {
    this.transactionPool = createTransactionPool(b -> b.noLocalPriority(noLocalPriority));
    final Transaction localTransaction2 = createTransaction(2);

    givenTransactionIsValid(localTransaction2);
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertTransactionViaApiValid(localTransaction2, noLocalPriority);
    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    assertThat(transactionPool.count()).isEqualTo(3);
    assertThat(getLocalTransactions()).contains(localTransaction2);
    assertThat(getPriorityTransactions()).hasSize(noLocalPriority ? 0 : 1);
  }

  @Test
  public void shouldRemoveTransactionsFromPendingListWhenIncludedInBlockOnchain() {
    givenTransactionIsValid(transaction0);

    addAndAssertRemoteTransactionsValid(transaction0);

    appendBlock(transaction0);

    assertTransactionNotPending(transaction0);
  }

  @Test
  public void actionRunAfterBlockAddedEventsSeesPoolWithoutConfirmedTransactions() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    final DeterministicEthScheduler ethScheduler =
        (DeterministicEthScheduler) ethContext.getScheduler();
    ethScheduler.disableAutoRun();

    appendBlock(transaction0);

    final AtomicInteger countSeenByAction = new AtomicInteger(-1);
    transactionPool.runAfterBlockAddedEventsProcessed(
        () -> countSeenByAction.set(transactionPool.count()));

    // the block added event is still queued, so the confirmed transaction is still counted
    assertThat(transactionPool.count()).isEqualTo(2);
    assertThat(countSeenByAction).hasValue(-1);

    ethScheduler.runPendingFutures();

    assertThat(countSeenByAction).hasValue(1);
    assertTransactionNotPending(transaction0);
    assertTransactionPending(transaction1);
  }

  @Test
  public void throwingActionDoesNotPreventSubsequentBlockAddedEventsOrActions() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    final DeterministicEthScheduler ethScheduler =
        (DeterministicEthScheduler) ethContext.getScheduler();
    ethScheduler.disableAutoRun();

    transactionPool.runAfterBlockAddedEventsProcessed(
        () -> {
          throw new RuntimeException("boom");
        });
    appendBlock(transaction0);

    final AtomicInteger countSeenBySecondAction = new AtomicInteger(-1);
    transactionPool.runAfterBlockAddedEventsProcessed(
        () -> countSeenBySecondAction.set(transactionPool.count()));

    ethScheduler.runPendingFutures();

    assertThat(countSeenBySecondAction).hasValue(1);
    assertTransactionNotPending(transaction0);
    assertTransactionPending(transaction1);
  }

  @Test
  public void shouldRemoveMultipleTransactionsAddedInOneBlock() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    appendBlock(transaction0, transaction1);

    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
    assertThat(transactionPool.count()).isZero();
  }

  @Test
  public void shouldIgnoreUnknownTransactionsThatAreAddedInABlock() {
    givenTransactionIsValid(transaction0);

    addAndAssertRemoteTransactionsValid(transaction0);

    appendBlock(transaction0, transaction1);

    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
    assertThat(transactionPool.count()).isZero();
  }

  @Test
  public void shouldNotRemovePendingTransactionsWhenABlockAddedToAFork() {
    givenTransactionIsValid(transaction0);

    addAndAssertRemoteTransactionsValid(transaction0);

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    final Block canonicalHead = appendBlock(Difficulty.of(1000), commonParent);
    appendBlock(Difficulty.ONE, commonParent, transaction0);

    verifyChainHeadIs(canonicalHead);

    assertTransactionPending(transaction0);
  }

  @Test
  public void shouldRemovePendingTransactionsFromAllBlocksOnAForkWhenItBecomesTheCanonicalChain() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    final Block originalChainHead = appendBlock(Difficulty.of(1000), commonParent);

    final Block forkBlock1 = appendBlock(Difficulty.ONE, commonParent, transaction0);
    verifyChainHeadIs(originalChainHead);

    final Block forkBlock2 = appendBlock(Difficulty.of(2000), forkBlock1.getHeader(), transaction1);
    verifyChainHeadIs(forkBlock2);

    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
  }

  @Test
  public void shouldReAddTransactionsFromThePreviousCanonicalHeadWhenAReorgOccurs() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transactionOtherSender);

    transactionPool.addTransactionViaApi(transaction0);
    transactionPool.addRemoteTransactions(List.of(transactionOtherSender));

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    final Block originalFork1 = appendBlock(Difficulty.of(1000), commonParent, transaction0);
    final Block originalFork2 =
        appendBlock(Difficulty.ONE, originalFork1.getHeader(), transactionOtherSender);
    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transactionOtherSender);
    assertThat(getLocalTransactions()).isEmpty();

    final Block reorgFork1 = appendBlock(Difficulty.ONE, commonParent);
    verifyChainHeadIs(originalFork2);

    transactionPool.subscribePendingTransactions(listener);
    final Block reorgFork2 = appendBlock(Difficulty.of(2000), reorgFork1.getHeader());
    verifyChainHeadIs(reorgFork2);

    assertTransactionPending(transaction0);
    assertTransactionPending(transactionOtherSender);
    assertThat(getLocalTransactions()).contains(transaction0);
    assertThat(getLocalTransactions()).doesNotContain(transactionOtherSender);
    verify(listener).onTransactionAdded(transaction0);
    verify(listener).onTransactionAdded(transactionOtherSender);
    verifyNoMoreInteractions(listener);
  }

  @Test
  public void shouldNotReAddTransactionsThatAreInBothForksWhenReorgHappens() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    final Block originalFork1 = appendBlock(Difficulty.of(1000), commonParent, transaction0);
    final Block originalFork2 =
        appendBlock(Difficulty.ONE, originalFork1.getHeader(), transaction1);
    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);

    final Block reorgFork1 = appendBlock(Difficulty.ONE, commonParent, transaction0);
    verifyChainHeadIs(originalFork2);

    final Block reorgFork2 = appendBlock(Difficulty.of(2000), reorgFork1.getHeader());
    verifyChainHeadIs(reorgFork2);

    assertTransactionNotPending(transaction0);
    assertTransactionPending(transaction1);
  }

  @ParameterizedTest
  @ValueSource(ints = {60, 70})
  public void shouldRemoveTransactionsConfirmedBelowTheNewHeadOfAReorg(final int forkLength) {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    appendBlock(Difficulty.of(1000), commonParent);

    // the fork confirms both transactions in its first block, then grows past the old head
    Block forkBlock = appendBlock(Difficulty.ONE, commonParent, transaction0, transaction1);
    for (int i = 1; i < forkLength - 1; i++) {
      forkBlock = appendBlock(Difficulty.ONE, forkBlock.getHeader());
    }
    final Block forkHead =
        createBlock(
            Difficulty.of(2000),
            forkBlock.getHeader(),
            stateRootWithSenderNonce(transaction0.getSender(), 2));
    blockchain.appendBlock(forkHead, emptyList());
    verifyChainHeadIs(forkHead);

    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
  }

  @Test
  public void shouldRemoveTransactionsConfirmedByAForkChoiceFarAheadOfTheChainHead() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);

    // blocks stored without moving the chain head, the first one confirms both transactions
    Block block =
        createBlock(
            Difficulty.ONE,
            getHeaderForCurrentChainHead(),
            Hash.EMPTY_TRIE_HASH,
            transaction0,
            transaction1);
    blockchain.storeBlock(block, receiptsOf(block));
    for (int i = 1; i < 69; i++) {
      block = createBlock(Difficulty.ONE, block.getHeader(), Hash.EMPTY_TRIE_HASH);
      blockchain.storeBlock(block, emptyList());
    }
    final Block head =
        createBlock(
            Difficulty.ONE,
            block.getHeader(),
            stateRootWithSenderNonce(transaction0.getSender(), 2));
    blockchain.storeBlock(head, emptyList());

    // a fork choice to a block that is not a child of the chain head moves it with a rewind
    assertThat(blockchain.rewindToBlock(head.getHash())).isTrue();
    verifyChainHeadIs(head);

    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
  }

  @Test
  @EnabledIf("isBaseFeeMarket")
  public void shouldRejectBlobTxAboveMaxBlobsPerTransactionOption() {
    final GasLimitCalculator oneBlobPerTxWhenBuilding =
        new GasLimitCalculator() {
          @Override
          public long nextGasLimit(
              final long currentGasLimit, final long targetGasLimit, final long newBlockNumber) {
            return currentGasLimit;
          }

          @Override
          public long blockBuilderTransactionBlobGasLimit() {
            return new CancunGasCalculator().blobGasCost(1);
          }
        };
    when(protocolSpec.getGasLimitCalculator()).thenReturn(oneBlobPerTxWhenBuilding);
    givenTransactionIsValid(transactionWithBlobs);

    addAndAssertTransactionViaApiInvalid(transactionWithBlobs, TOTAL_BLOB_GAS_TOO_HIGH);
  }

  @Test
  @EnabledIf("isBaseFeeMarket")
  public void shouldReAddBlobTxsWhenReorgHappens() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);
    givenTransactionIsValid(transactionWithBlobs);

    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);
    addAndAssertRemoteTransactionsValid(transactionWithBlobs);

    final BlockHeader commonParent = getHeaderForCurrentChainHead();
    final Block originalFork1 = appendBlock(Difficulty.of(1000), commonParent, transaction0);
    final Block originalFork2 =
        appendBlock(Difficulty.of(10), originalFork1.getHeader(), transaction1);
    final Block originalFork3 =
        appendBlock(Difficulty.of(1), originalFork2.getHeader(), transactionWithBlobs);
    assertTransactionNotPending(transaction0);
    assertTransactionNotPending(transaction1);
    assertTransactionNotPending(transactionWithBlobs);

    final Block reorgFork1 = appendBlock(Difficulty.ONE, commonParent);
    verifyChainHeadIs(originalFork3);

    final Block reorgFork2 = appendBlock(Difficulty.of(2000), reorgFork1.getHeader());
    verifyChainHeadIs(reorgFork2);

    final Block reorgFork3 = appendBlock(Difficulty.of(3000), reorgFork2.getHeader());
    verifyChainHeadIs(reorgFork3);

    assertTransactionPending(transaction0);
    assertTransactionPending(transaction1);
    assertTransactionPending(transactionWithBlobs);

    Optional<Transaction> maybeBlob =
        transactionPool.getTransactionByHash(transactionWithBlobs.getHash());
    assertThat(maybeBlob).isPresent();
    Transaction restoredBlob = maybeBlob.get();
    assertThat(restoredBlob).isEqualTo(transactionWithBlobs);
    assertThat(restoredBlob.getBlobsWithCommitments().get().getBlobProofBundles())
        .isEqualTo(transactionWithBlobs.getBlobsWithCommitments().get().getBlobProofBundles());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void addLocalTransaction_strictReplayProtectionOn_txWithChainId_chainIdIsConfigured(
      final boolean noLocalPriority) {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool =
        createTransactionPool(
            b -> b.strictTransactionReplayProtectionEnabled(true).noLocalPriority(noLocalPriority));
    final Transaction tx = createTransaction(1);
    givenTransactionIsValid(tx);

    addAndAssertTransactionViaApiValid(tx, noLocalPriority);
  }

  @Test
  public void addRemoteTransactions_strictReplayProtectionOn_txWithChainId_chainIdIsConfigured() {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool = createTransactionPool(b -> b.strictTransactionReplayProtectionEnabled(true));
    final Transaction tx = createTransaction(1);
    givenTransactionIsValid(tx);

    addAndAssertRemoteTransactionsValid(tx);
  }

  @Test
  public void shouldNotAddRemoteTransactionsWhenGasPriceBelowMinimum() {
    final Transaction transaction = createTransaction(1, Wei.ONE);
    transactionPool.addRemoteTransactions(singletonList(transaction));

    assertTransactionNotPending(transaction);
    verifyNoMoreInteractions(transactionValidatorFactory);
  }

  @Test
  public void shouldAddRemotePriorityTransactionsWhenGasPriceBelowMinimum() {
    final Transaction transaction = createTransaction(1, Wei.of(7));
    transactionPool =
        createTransactionPool(b -> b.prioritySenders(Set.of(transaction.getSender())));

    givenTransactionIsValid(transaction);

    addAndAssertRemotePriorityTransactionsValid(transaction);
  }

  @Test
  public void shouldNotAddRemoteTransactionsThatAreInvalidAccordingToStateDependentChecks() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);
    when(transactionValidatorFactory
            .get()
            .validateForSender(eq(transaction1), eq(null), any(TransactionValidationParams.class)))
        .thenReturn(ValidationResult.invalid(NONCE_TOO_LOW));
    transactionPool.addRemoteTransactions(asList(transaction0, transaction1));

    assertTransactionPending(transaction0);
    assertTransactionNotPending(transaction1);
    verify(transactionBroadcaster).onTransactionsAdded(singletonList(transaction0));
    verify(transactionValidatorFactory.get())
        .validate(eq(transaction0), any(Optional.class), any(Optional.class), any());
    verify(transactionValidatorFactory.get())
        .validateForSender(eq(transaction0), eq(null), any(TransactionValidationParams.class));
    verify(transactionValidatorFactory.get())
        .validate(eq(transaction1), any(Optional.class), any(Optional.class), any());
    verify(transactionValidatorFactory.get()).validateForSender(eq(transaction1), any(), any());
    verifyNoMoreInteractions(transactionValidatorFactory.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAllowSequenceOfTransactionsWithIncreasingNonceFromSameSender(
      final boolean noLocalPriority) {
    transactionPool = createTransactionPool(b -> b.noLocalPriority(noLocalPriority));
    final Transaction transaction1 = createTransaction(1);
    final Transaction transaction2 = createTransaction(2);
    final Transaction transaction3 = createTransaction(3);

    givenTransactionIsValid(transaction1);
    givenTransactionIsValid(transaction2);
    givenTransactionIsValid(transaction3);

    addAndAssertTransactionViaApiValid(transaction1, noLocalPriority);
    addAndAssertTransactionViaApiValid(transaction2, noLocalPriority);
    addAndAssertTransactionViaApiValid(transaction3, noLocalPriority);
  }

  @Test
  public void
      shouldAllowSequenceOfTransactionsWithIncreasingNonceFromSameSenderWhenSentInBatchOutOfOrder() {
    final Transaction transaction2 = createTransaction(2);

    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);
    givenTransactionIsValid(transaction2);

    addAndAssertRemoteTransactionsValid(transaction2);
    addAndAssertRemoteTransactionsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction1);
  }

  @Test
  public void shouldDiscardRemoteTransactionThatAlreadyExistsBeforeValidation() {
    givenTransactionIsValid(transaction0);
    addAndAssertRemoteTransactionsValid(transaction0);

    verify(transactionValidatorFactory, atLeastOnce()).get();

    clearInvocations(transactionValidatorFactory);

    // trying to re-add the same tx should return transaction already known and no
    // access to the transaction validator factory should be done
    final var result = transactionPool.addRemoteTransactions(singletonList(transaction0));
    assertThat(result.get(transaction0.getHash()))
        .isEqualTo(ValidationResult.invalid(TRANSACTION_ALREADY_KNOWN));

    verifyNoInteractions(transactionValidatorFactory);
  }

  @Test
  public void shouldNotNotifyBatchListenerWhenRemoteTransactionDoesNotReplaceExisting() {
    final Transaction transaction0a = createTransaction(0, Wei.of(100));
    final Transaction transaction0b = createTransaction(0, Wei.of(50));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);

    addAndAssertRemoteTransactionsValid(transaction0a);
    addAndAssertRemoteTransactionInvalid(transaction0b);
  }

  @Test
  public void addedAndDroppedListenersAreNotifiedSynchronouslyInEventOrder() {
    final Transaction transaction0a = createTransaction(0, Wei.of(50));
    final Transaction transaction0b = createTransaction(0, Wei.of(100));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);

    final PendingTransactionDroppedListener droppedListener =
        mock(PendingTransactionDroppedListener.class);
    transactionPool.subscribePendingTransactions(listener);
    transactionPool.subscribeDroppedTransactions(droppedListener);

    // sync listeners do not depend on the services executor
    ((DeterministicEthScheduler) ethScheduler).mockServiceExecutor().setAutoRun(false);

    addAndAssertRemoteTransactionsValid(transaction0a);
    // replaces transaction0a
    addAndAssertRemoteTransactionsValid(transaction0b);
    assertTransactionNotPending(transaction0a);

    verifyAddedThenReplacedNotifications(listener, droppedListener, transaction0a, transaction0b);
  }

  @Test
  public void addedAndDroppedAsyncListenersAreNotifiedAsynchronouslyInEventOrder() {
    final Transaction transaction0a = createTransaction(0, Wei.of(50));
    final Transaction transaction0b = createTransaction(0, Wei.of(100));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);

    final PendingTransactionDroppedListener droppedListener =
        mock(PendingTransactionDroppedListener.class);
    transactionPool.subscribePendingTransactionsAsync(listener);
    transactionPool.subscribeDroppedTransactionsAsync(droppedListener);

    final MockExecutorService servicesExecutor =
        ((DeterministicEthScheduler) ethScheduler).mockServiceExecutor();
    servicesExecutor.setAutoRun(false);

    addAndAssertRemoteTransactionsValid(transaction0a);
    // replaces transaction0a
    addAndAssertRemoteTransactionsValid(transaction0b);
    assertTransactionNotPending(transaction0a);

    // async listeners are not called on the thread that modifies the pool
    verifyNoInteractions(listener, droppedListener);

    servicesExecutor.runPendingFutures();

    verifyAddedThenReplacedNotifications(listener, droppedListener, transaction0a, transaction0b);
  }

  @Test
  public void asyncListenersAreNotNotifiedAfterUnsubscribe() {
    final Transaction transaction0a = createTransaction(0, Wei.of(50));
    final Transaction transaction0b = createTransaction(0, Wei.of(100));
    final Transaction transaction0c = createTransaction(0, Wei.of(200));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);
    givenTransactionIsValid(transaction0c);

    final PendingTransactionDroppedListener droppedListener =
        mock(PendingTransactionDroppedListener.class);
    final long addedId = transactionPool.subscribePendingTransactionsAsync(listener);
    final long droppedId = transactionPool.subscribeDroppedTransactionsAsync(droppedListener);

    addAndAssertRemoteTransactionsValid(transaction0a);
    addAndAssertRemoteTransactionsValid(transaction0b);
    verifyAddedThenReplacedNotifications(listener, droppedListener, transaction0a, transaction0b);

    transactionPool.unsubscribePendingTransactions(addedId);
    transactionPool.unsubscribeDroppedTransactions(droppedId);
    addAndAssertRemoteTransactionsValid(transaction0c);

    verifyNoMoreInteractions(listener, droppedListener);
  }

  @Test
  public void asyncListenersDoNotReceiveEventsQueuedBeforeThePoolWasDisabled() {
    final Transaction transactionBeforeDisable = createTransaction(0, Wei.of(50));
    final Transaction transactionAfterReEnable = createTransaction(0, Wei.of(100));

    givenTransactionIsValid(transactionBeforeDisable);
    givenTransactionIsValid(transactionAfterReEnable);

    transactionPool.subscribePendingTransactionsAsync(listener);

    final MockExecutorService servicesExecutor =
        ((DeterministicEthScheduler) ethScheduler).mockServiceExecutor();
    servicesExecutor.setAutoRun(false);

    addAndAssertRemoteTransactionsValid(transactionBeforeDisable);
    transactionPool.setDisabled();
    transactionPool.setEnabled();
    addAndAssertRemoteTransactionsValid(transactionAfterReEnable);

    servicesExecutor.runPendingFutures();

    verify(listener).onTransactionAdded(transactionAfterReEnable);
    verifyNoMoreInteractions(listener);
  }

  @Test
  public void eventsFromThePendingTransactionsOfADisabledPoolAreNotNotified() {
    final Transaction transaction = createTransaction(0, Wei.of(50));

    final PendingTransactionDroppedListener droppedListener =
        mock(PendingTransactionDroppedListener.class);
    final PendingTransactionAddedListener asyncListener =
        mock(PendingTransactionAddedListener.class);
    transactionPool.subscribePendingTransactions(listener);
    transactionPool.subscribeDroppedTransactions(droppedListener);
    transactionPool.subscribePendingTransactionsAsync(asyncListener);

    final PendingTransactions disabledPendingTransactions = lastCreatedPendingTransactions;
    transactionPool.setDisabled();

    // a late add to the pending transactions instance that was discarded when disabling the pool
    assertThat(
            disabledPendingTransactions.addTransaction(
                new PendingTransaction.Remote(transaction), Optional.empty()))
        .isEqualTo(TransactionAddedResult.ADDED);
    transactionPool.setEnabled();

    verifyNoInteractions(listener, droppedListener, asyncListener);
  }

  @Test
  public void unsubscribingAsyncListenersDoesNotUnsubscribeInternalListeners() {
    final Transaction transaction0a = createTransaction(0, Wei.of(50));
    final Transaction transaction0b = createTransaction(0, Wei.of(100));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);

    // the pool subscribes the broadcaster as dropped listener, it must survive unsubscribing
    // listeners subscribed later
    transactionPool.unsubscribeDroppedTransactions(
        transactionPool.subscribeDroppedTransactionsAsync(
            mock(PendingTransactionDroppedListener.class)));
    transactionPool.unsubscribeDroppedTransactions(
        transactionPool.subscribeDroppedTransactionsAsync(
            mock(PendingTransactionDroppedListener.class)));

    addAndAssertRemoteTransactionsValid(transaction0a);
    addAndAssertRemoteTransactionsValid(transaction0b);

    verify(transactionBroadcaster)
        .onTransactionDropped(eq(transaction0a), argThat(r -> r.label().equals("replaced")));
  }

  private static void verifyAddedThenReplacedNotifications(
      final PendingTransactionAddedListener addedListener,
      final PendingTransactionDroppedListener droppedListener,
      final Transaction replacedTx,
      final Transaction replacementTx) {
    final InOrder inOrder = inOrder(addedListener, droppedListener);
    inOrder.verify(addedListener).onTransactionAdded(replacedTx);
    inOrder
        .verify(droppedListener)
        .onTransactionDropped(eq(replacedTx), argThat(r -> r.label().equals("replaced")));
    inOrder.verify(addedListener).onTransactionAdded(replacementTx);
    inOrder.verifyNoMoreInteractions();
  }

  @Test
  public void droppedListenerIsNotNotifiedAfterUnsubscribe() {
    final Transaction transaction0a = createTransaction(0, Wei.of(50));
    final Transaction transaction0b = createTransaction(0, Wei.of(100));
    final Transaction transaction0c = createTransaction(0, Wei.of(200));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);
    givenTransactionIsValid(transaction0c);

    final PendingTransactionDroppedListener droppedListener =
        mock(PendingTransactionDroppedListener.class);
    final long id = transactionPool.subscribeDroppedTransactions(droppedListener);

    addAndAssertRemoteTransactionsValid(transaction0a);
    addAndAssertRemoteTransactionsValid(transaction0b);
    verify(droppedListener).onTransactionDropped(eq(transaction0a), any());

    transactionPool.unsubscribeDroppedTransactions(id);
    addAndAssertRemoteTransactionsValid(transaction0c);

    verifyNoMoreInteractions(droppedListener);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldNotNotifyBatchListenerWhenLocalTransactionDoesNotReplaceExisting(
      final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(b -> b.minGasPrice(Wei.of(2)).noLocalPriority(noLocalPriority));
    final Transaction transaction0a = createTransaction(0, Wei.of(10));
    final Transaction transaction0b = createTransaction(0, Wei.of(9));

    givenTransactionIsValid(transaction0a);
    givenTransactionIsValid(transaction0b);

    addAndAssertTransactionViaApiValid(transaction0a, noLocalPriority);
    addAndAssertTransactionViaApiInvalid(transaction0b, TRANSACTION_REPLACEMENT_UNDERPRICED);
  }

  /** Encoded overhead around the payload, measured so tests can hit the cap exactly. */
  private int encodedOverheadForLargePayload() {
    final int probePayload = TransactionPoolConfiguration.DEFAULT_TX_POOL_MAX_TX_BYTES;
    final Transaction probe =
        createBaseTransaction(0)
            .payload(Bytes.wrap(new byte[probePayload]))
            .createTransaction(KEY_PAIR1);
    return probe.getSizeForBlockInclusion() - probePayload;
  }

  private Transaction transactionOfEncodedSize(final int targetEncodedSize) {
    // The ECDSA signature's r/s components are minimally RLP-encoded, so their byte length
    // varies (about 1 in 256 times a leading zero byte is dropped) depending on the signed
    // message. Since every payload length signs a different message, the overhead measured
    // against one transaction isn't guaranteed to carry over exactly to another: adjust and
    // re-sign until the actual encoded size lands on the target instead of assuming it will.
    // Resizing alone can never get there for some keys, because the length one byte below the
    // target and the one above both sign to a fixed size that straddles it, so each attempt
    // also alters a payload byte to draw a different signature for the same length.
    int payloadSize = targetEncodedSize - encodedOverheadForLargePayload();
    for (int attempt = 0; attempt < 16; attempt++) {
      final byte[] payload = new byte[payloadSize];
      payload[0] = (byte) attempt;
      final Transaction tx =
          createBaseTransaction(0).payload(Bytes.wrap(payload)).createTransaction(KEY_PAIR1);
      final int actualEncodedSize = tx.getSizeForBlockInclusion();
      if (actualEncodedSize == targetEncodedSize) {
        return tx;
      }
      payloadSize += targetEncodedSize - actualEncodedSize;
    }
    throw new AssertionError(
        "Could not converge on a transaction of encoded size " + targetEncodedSize);
  }

  @Test
  public void shouldRejectLocalTransactionExceedingMaxEncodedSize() {
    final Transaction oversized =
        transactionOfEncodedSize(TransactionPoolConfiguration.DEFAULT_TX_POOL_MAX_TX_BYTES + 1);
    givenTransactionIsValid(oversized);

    addAndAssertTransactionViaApiInvalid(oversized, EXCEEDS_MAX_TX_BYTES);
  }

  @Test
  public void shouldRejectRemoteTransactionExceedingMaxEncodedSize() {
    // The relay case from the report:
    // an oversized transaction arriving over p2p must not be re-broadcast.
    final Transaction oversized =
        transactionOfEncodedSize(TransactionPoolConfiguration.DEFAULT_TX_POOL_MAX_TX_BYTES + 1);
    givenTransactionIsValid(oversized);

    addAndAssertRemoteTransactionInvalid(oversized);
  }

  @Test
  public void shouldAcceptTransactionExactlyAtMaxEncodedSize() {
    // The cap is inclusive:
    // 128 KiB exactly is still accepted, matching the other clients.
    final Transaction atLimit =
        transactionOfEncodedSize(TransactionPoolConfiguration.DEFAULT_TX_POOL_MAX_TX_BYTES);
    givenTransactionIsValid(atLimit);

    addAndAssertTransactionViaApiValid(atLimit, false);
  }

  @Test
  public void shouldHonourConfiguredMaxEncodedSize() {
    final Transaction tx =
        transactionOfEncodedSize(TransactionPoolConfiguration.DEFAULT_TX_POOL_MAX_TX_BYTES);
    givenTransactionIsValid(tx);

    // Same transaction that is fine at the default becomes invalid under a tighter cap.
    transactionPool =
        createTransactionPool(
            b -> b.minGasPrice(Wei.of(2)).txPoolMaxTxBytes(tx.getSizeForBlockInclusion() - 1));

    addAndAssertTransactionViaApiInvalid(tx, EXCEEDS_MAX_TX_BYTES);
  }

  @Test
  public void shouldNotRejectOrdinarySizedTransaction() {
    // Non-regression: the cap must not disturb normal traffic.
    final Transaction ordinary = createTransaction(0);
    givenTransactionIsValid(ordinary);

    addAndAssertTransactionViaApiValid(ordinary, false);
  }

  @Test
  public void shouldRejectLocalTransactionsWhereGasLimitExceedBlockGasLimit() {
    final Transaction transaction0 =
        createBaseTransaction(0).gasLimit(blockGasLimit + 1).createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction0);

    addAndAssertTransactionViaApiInvalid(transaction0, EXCEEDS_BLOCK_GAS_LIMIT);
  }

  @Test
  public void shouldRejectRemoteTransactionsWhereGasLimitExceedBlockGasLimit() {
    final Transaction transaction0 =
        createBaseTransaction(0).gasLimit(blockGasLimit + 1).createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction0);

    addAndAssertRemoteTransactionInvalid(transaction0);
  }

  @Test
  public void shouldAcceptLocalTransactionsEvenIfAnInvalidTransactionWithLowerNonceExists() {
    transactionPool = createTransactionPool(b -> b.noLocalPriority(false));
    final Transaction invalidTx =
        createBaseTransaction(0).gasLimit(blockGasLimit + 1).createTransaction(KEY_PAIR1);

    final Transaction nextTx = createBaseTransaction(1).gasLimit(1).createTransaction(KEY_PAIR1);

    givenTransactionIsValid(invalidTx);
    givenTransactionIsValid(nextTx);

    addAndAssertTransactionViaApiInvalid(invalidTx, EXCEEDS_BLOCK_GAS_LIMIT);
    addAndAssertTransactionViaApiValid(nextTx, false);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectLocalTransactionsWhenNonceTooFarInFuture(final boolean noLocalPriority) {
    transactionPool = createTransactionPool(b -> b.noLocalPriority(noLocalPriority));
    final Transaction transactionFarFuture = createTransaction(Integer.MAX_VALUE);

    givenTransactionIsValid(transactionFarFuture);

    addAndAssertTransactionViaApiInvalid(transactionFarFuture, NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectLocalTransactionWithUnrecoverableSignature(
      final boolean noLocalPriority) {
    transactionPool = createTransactionPool(b -> b.noLocalPriority(noLocalPriority));
    // r = 5 is a valid scalar but not the x-coordinate of any curve point
    final Transaction transaction =
        Transaction.builder()
            .copiedFrom(createTransaction(0))
            .sender(null)
            .signature(
                SignatureAlgorithmFactory.getInstance()
                    .createSignature(BigInteger.valueOf(5), BigInteger.ONE, (byte) 0))
            .build();
    when(transactionValidatorFactory
            .get()
            .validate(eq(transaction), any(Optional.class), any(Optional.class), any()))
        .thenReturn(ValidationResult.invalid(INVALID_SIGNATURE));

    addAndAssertTransactionViaApiInvalid(transaction, INVALID_SIGNATURE);
  }

  @Test
  public void shouldNotNotifyBatchListenerIfNoTransactionsAreAdded() {
    transactionPool.addRemoteTransactions(emptyList());
    verifyNoInteractions(transactionBroadcaster);
  }

  @Test
  public void shouldSendPooledTransactionHashesIfPeerSupportsEth65() {
    EthPeer peer = mock(EthPeer.class);
    when(peer.hasSupportForMessage(EthProtocolMessages.NEW_POOLED_TRANSACTION_HASHES))
        .thenReturn(true);

    givenTransactionIsValid(transaction0);
    transactionPool.addTransactionViaApi(transaction0);
    transactionPool.handleConnect(peer);
    syncTaskCapture.getValue().run();
    verify(newPooledTransactionHashesMessageSender).sendTransactionAnnouncementsToPeer(peer);
  }

  @Test
  public void shouldSendPooledTransactionHashesToNewlyConnectedPeer() {
    givenTransactionIsValid(transaction0);
    givenTransactionIsValid(transaction1);

    transactionPool.addTransactionViaApi(transaction0);
    transactionPool.addRemoteTransactions(Collections.singletonList(transaction1));

    RespondingEthPeer peer = EthProtocolManagerTestUtil.createPeer(ethProtocolManager);
    transactionPool.handleConnect(peer.getEthPeer());

    Set<Transaction> transactionsToSendToPeer = new HashSet<>();
    Transaction tx;
    while ((tx = peerTransactionTracker.claimAnnouncementToSendToPeer(peer.getEthPeer())) != null) {
      transactionsToSendToPeer.add(tx);
    }

    assertThat(transactionsToSendToPeer).contains(transaction0, transaction1);
  }

  @Test
  public void shouldCallValidatorWithExpectedValidationParameters() {
    final ArgumentCaptor<TransactionValidationParams> txValidationParamCaptor =
        ArgumentCaptor.forClass(TransactionValidationParams.class);

    when(transactionValidatorFactory
            .get()
            .validate(eq(transaction0), any(Optional.class), any(Optional.class), any()))
        .thenReturn(valid());
    when(transactionValidatorFactory
            .get()
            .validateForSender(any(), any(), txValidationParamCaptor.capture()))
        .thenReturn(valid());

    final TransactionValidationParams expectedValidationParams =
        TransactionValidationParams.transactionPool();

    transactionPool.addTransactionViaApi(transaction0);

    assertThat(txValidationParamCaptor.getValue())
        .usingRecursiveComparison()
        .isEqualTo(expectedValidationParams);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectLocalTransactionIfFeeCapSetZero(final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(b -> b.txFeeCap(Wei.ZERO).noLocalPriority(noLocalPriority));
    final Transaction transaction = createTransaction(0, Wei.of(1));

    givenTransactionIsValid(transaction);

    addAndAssertTransactionViaApiInvalid(transaction, TX_FEECAP_EXCEEDED);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAcceptLocalZeroFeeTransactionIfFeeCapSetZero(final boolean noLocalPriority) {
    // A zero RPC fee cap still admits zero-gas-price transactions
    transactionPool =
        createTransactionPool(
            b -> b.txFeeCap(Wei.ZERO).minGasPrice(Wei.ZERO).noLocalPriority(noLocalPriority));
    when(protocolSpec.getFeeMarket()).thenReturn(FeeMarket.london(0, Optional.of(Wei.ZERO)));
    whenBlockBaseFeeIs(Wei.ZERO);
    final Transaction transaction = createTransaction(0, Wei.ZERO);

    givenTransactionIsValid(transaction);

    addAndAssertTransactionViaApiValid(transaction, noLocalPriority);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectLocalTransactionIfFeeCapExceeded(final boolean noLocalPriority) {
    final Wei twoEthers = Wei.fromEth(2);
    transactionPool =
        createTransactionPool(b -> b.txFeeCap(twoEthers).noLocalPriority(noLocalPriority));

    final Transaction transactionLocal = createTransaction(0, twoEthers.add(1));

    givenTransactionIsValid(transactionLocal);

    addAndAssertTransactionViaApiInvalid(transactionLocal, TX_FEECAP_EXCEEDED);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAcceptRemoteTransactionEvenIfFeeCapExceeded(final boolean hasPriority) {
    final Wei twoEthers = Wei.fromEth(2);
    final Transaction remoteTransaction = createTransaction(0, twoEthers.add(1));
    final Set<Address> prioritySenders =
        hasPriority ? Set.of(remoteTransaction.getSender()) : Set.of();
    // the RPC fee cap (txFeeCap) must not gate remote txs; the P2P cap is uncapped by default so it
    // does not interfere here
    transactionPool =
        createTransactionPool(b -> b.txFeeCap(twoEthers).prioritySenders(prioritySenders));

    givenTransactionIsValid(remoteTransaction);

    addAndAssertRemoteTransactionsValid(hasPriority, remoteTransaction);
  }

  @Test
  public void shouldRejectRemoteTransactionIfP2pFeeCapExceeded() {
    final Wei twoEthers = Wei.fromEth(2);
    transactionPool = createTransactionPool(b -> b.p2pTxFeeCap(twoEthers));

    final Transaction remoteTransaction = createTransaction(0, twoEthers.add(1));

    givenTransactionIsValid(remoteTransaction);

    // rejected at admission, so neither pooled nor gossiped onward
    addAndAssertRemoteTransactionInvalid(remoteTransaction);
  }

  @Test
  public void shouldAcceptRemoteTransactionIfP2pFeeCapNotExceeded() {
    final Wei twoEthers = Wei.fromEth(2);
    transactionPool = createTransactionPool(b -> b.p2pTxFeeCap(twoEthers));

    final Transaction remoteTransaction = createTransaction(0, twoEthers);

    givenTransactionIsValid(remoteTransaction);

    addAndAssertRemoteTransactionsValid(remoteTransaction);
  }

  @Test
  public void shouldAcceptRemoteTransactionWithVeryHighFeeByDefault() {
    // the default P2P fee cap is Wei.MAX_WEI, so admission is effectively uncapped
    transactionPool = createTransactionPool();

    final Transaction remoteTransaction = createTransaction(0, Wei.fromEth(1_000_000));

    givenTransactionIsValid(remoteTransaction);

    addAndAssertRemoteTransactionsValid(remoteTransaction);
  }

  @Test
  public void shouldRejectFrameTransactionShapeBeforeVerifyingItsProofs() {
    // The pool admits only protocol verifiers.
    final Frame contractVerifier =
        new Frame(
            Frame.MODE_PROOF,
            0,
            Optional.of(FRAME_SENDER_WITH_CODE),
            ProofFrames.SECP256K1_PROOF_GAS,
            0L,
            Wei.ZERO,
            ProofFrames.secp256k1(FRAME_SENDER).data());
    final Transaction frameTransaction =
        createFrameTransaction(
            FRAME_SENDER,
            0,
            List.of(contractVerifier, selfVerifyFrame()),
            FRAME_FEE_PER_GAS.multiply(1_000_000L),
            FRAME_PRIORITY_FEE);

    addAndAssertTransactionViaApiInvalid(frameTransaction, FRAME_MEMPOOL_POLICY_VIOLATION);
    assertThat(addRemoteTransaction(frameTransaction).getInvalidReason())
        .isEqualTo(FRAME_MEMPOOL_POLICY_VIOLATION);
    verifyNoInteractions(transactionValidatorFactory.get());
  }

  @Test
  @EnabledIf("isSequencedPool")
  public void shouldRejectFrameTransactionInSequencedPool() {
    transactionPool =
        createTransactionPool(
            b ->
                b.minGasPrice(Wei.of(2))
                    .txPoolImplementation(TransactionPoolConfiguration.Implementation.SEQUENCED));
    final Transaction frameTransaction = createFrameTransaction(0);
    givenTransactionIsValid(frameTransaction);

    addAndAssertTransactionViaApiInvalid(frameTransaction, FRAME_MEMPOOL_POLICY_VIOLATION);
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldAcceptLocalDirectlyEvaluableFrameTransaction() {
    final Transaction frameTransaction = createFrameTransaction(0);
    givenTransactionIsValid(frameTransaction);

    addAndAssertTransactionViaApiValid(frameTransaction, false);
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldAcceptAndGossipRemoteDirectlyEvaluableFrameTransaction() {
    final Transaction frameTransaction = createFrameTransaction(0);
    givenTransactionIsValid(frameTransaction);

    addAndAssertRemoteTransactionsValid(frameTransaction);
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldReportInternalErrorWhenPluginValidatorThrowsForLocalFrameTransaction() {
    final TransactionPoolValidatorService throwingValidatorService =
        new TransactionPoolValidatorService() {
          @Override
          public PluginTransactionPoolValidator createTransactionValidator() {
            return (transaction, isLocal, hasPriority) -> {
              throw new IllegalStateException(
                  "gas price " + transaction.getGasPrice().orElseThrow());
            };
          }

          @Override
          public void registerPluginTransactionValidatorFactory(
              final PluginTransactionPoolValidatorFactory pluginTransactionPoolValidatorFactory) {}
        };
    transactionPool =
        createTransactionPool(b -> b.transactionPoolValidatorService(throwingValidatorService));
    final Transaction frameTransaction = createFrameTransaction(0);
    givenTransactionIsValid(frameTransaction);

    addAndAssertTransactionViaApiInvalid(frameTransaction, INTERNAL_ERROR);
    verify(transactionBroadcaster, never()).onTransactionsAdded(any());
  }

  static Stream<Arguments> frameTransactionsOutsideSenderPolicy() {
    return Stream.of(
        Arguments.of("nonce gap", createFrameTransaction(1)),
        Arguments.of(
            "balance below max_fee",
            createFrameTransaction(
                FRAME_SENDER,
                0,
                withSenderProof(List.of(selfVerifyFrame(), userOpFrame(50_000L, 0L))),
                FRAME_SENDER_BALANCE.add(1),
                FRAME_PRIORITY_FEE)));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("frameTransactionsOutsideSenderPolicy")
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldRejectFrameTransactionOutsideSenderPolicy(
      final String name, final Transaction frameTransaction) {
    givenTransactionIsValid(frameTransaction);

    assertThat(addRemoteTransaction(frameTransaction).getInvalidReason())
        .isEqualTo(FRAME_MEMPOOL_POLICY_VIOLATION);
    assertTransactionNotPending(frameTransaction);
    verify(transactionBroadcaster, never()).onTransactionsAdded(any());
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldRejectFrameTransactionWhoseClaimDoesNotHold() {
    final Transaction frameTransaction = withFalseProof(createFrameTransaction(0));
    givenTransactionIsValid(frameTransaction);

    assertThat(addRemoteTransaction(frameTransaction).getInvalidReason())
        .isEqualTo(FRAME_VERIFICATION_FAILED);
    assertTransactionNotPending(frameTransaction);
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldFindFrameTransactionWhoseClaimDoesNotHold() {
    final Transaction holds = createFrameTransaction(0);
    final Transaction falseClaim = withFalseProof(createFrameTransaction(1));
    givenTransactionIsValid(holds);
    givenTransactionIsValid(falseClaim);

    assertThat(transactionPool.hasFalseClaim(List.of(createTransaction(0), holds))).isFalse();
    assertThat(transactionPool.hasFalseClaim(List.of(createTransaction(0), holds, falseClaim)))
        .isTrue();
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldFindAProofCopiedFromAnotherFrameTransaction() {
    final Bytes signature = createFrameTransaction(0).getFrames().orElseThrow().getFirst().proof();
    final Transaction copy = ProofFrames.withProof(createFrameTransaction(1), 0, signature);
    givenTransactionIsValid(copy);

    assertThat(transactionPool.hasFalseClaim(List.of(copy))).isTrue();
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldRejectAProofOverAnExplicitMsgWithoutVerifyingIt() {
    final Bytes32 msg = Bytes32.leftPad(Bytes.of(1));
    final SECPSignature signature =
        SignatureAlgorithmFactory.getInstance().sign(msg, FRAME_SENDER_KEY_PAIR);
    final Frame explicitMsgProof =
        new Frame(
            Frame.MODE_PROOF,
            0,
            Optional.of(Address.SECP256K1_VERIFIER),
            ProofFrames.SECP256K1_PROOF_GAS,
            0L,
            Wei.ZERO,
            Bytes.concatenate(
                Bytes32.leftPad(FRAME_SENDER.getBytes()),
                msg,
                Bytes.of(signature.getRecId()),
                UInt256.valueOf(signature.getR()),
                UInt256.valueOf(signature.getS())));
    final Transaction frameTransaction =
        createFrameTransaction(
            FRAME_SENDER,
            0,
            List.of(explicitMsgProof, selfVerifyFrame(), userOpFrame(50_000L, 0L)),
            FRAME_PRIORITY_FEE);

    assertThat(transactionPool.hasFalseClaim(List.of(frameTransaction))).isFalse();
    assertThat(addRemoteTransaction(frameTransaction).getInvalidReason())
        .isEqualTo(FRAME_MEMPOOL_POLICY_VIOLATION);
    // Its claims hold, yet the pool never verified them.
    assertThat(frameTransaction.proofsHoldUnder(protocolVerifiers)).isFalse();
    assertThat(frameTransaction.verifyProofs(protocolVerifiers)).isEmpty();
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldNotVerifyClaimsOfFrameTransactionOutsideTheAdmittedShape() {
    // A proof frame whose limit cannot cover its verifier fails the static check first.
    final Frame underfundedProof =
        new Frame(
            Frame.MODE_PROOF,
            0,
            Optional.of(Address.SECP256K1_VERIFIER),
            0L,
            0L,
            Wei.ZERO,
            ProofFrames.secp256k1(FRAME_SENDER).data());
    final Transaction frameTransaction =
        withFalseProof(
            createFrameTransaction(
                FRAME_SENDER,
                0,
                List.of(underfundedProof, selfVerifyFrame()),
                FRAME_FEE_PER_GAS.multiply(1_000_000L),
                FRAME_PRIORITY_FEE));

    assertThat(transactionPool.hasFalseClaim(List.of(frameTransaction))).isFalse();
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldNotVerifyClaimsOfFrameTransactionThatFailsAnEarlierCheck() {
    final Transaction falseClaim = withFalseProof(createFrameTransaction(0));
    when(transactionValidatorFactory
            .get()
            .validate(eq(falseClaim), any(Optional.class), any(Optional.class), any()))
        .thenReturn(ValidationResult.invalid(INVALID_TRANSACTION_FORMAT));

    assertThat(transactionPool.hasFalseClaim(List.of(falseClaim))).isFalse();
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldLeaveAFrameTransactionWhoseCheckThrowsToThePool() {
    final Transaction falseClaim = withFalseProof(createFrameTransaction(0));
    when(transactionValidatorFactory
            .get()
            .validate(eq(falseClaim), any(Optional.class), any(Optional.class), any()))
        .thenThrow(new RuntimeException("simulated unexpected validation error"));

    assertThat(transactionPool.hasFalseClaim(List.of(falseClaim))).isFalse();
  }

  @ParameterizedTest
  @CsvSource({
    // each dimension fits, though the summed gas limit is above the block gas limit
    "100000, 0, true",
    // the intrinsic gas pushes the execution reservation over the block gas limit
    "0, 0, false",
    "100000, -1, false"
  })
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldCheckFrameTransactionGasReservationsAgainstTheBlockGasLimit(
      final long executionMargin, final long stateMargin, final boolean admitted) {
    final Transaction frameTransaction =
        createFrameTransaction(
            FRAME_SENDER,
            0,
            List.of(
                selfVerifyFrame(),
                userOpFrame(blockGasLimit - executionMargin, blockGasLimit - stateMargin)),
            FRAME_PRIORITY_FEE);
    assertThat(frameTransaction.getGasLimit()).isGreaterThan(blockGasLimit);
    givenTransactionIsValid(frameTransaction);

    final ValidationResult<TransactionInvalidReason> result =
        addRemoteTransaction(frameTransaction);

    if (admitted) {
      assertThat(result).isEqualTo(valid());
      assertTransactionPending(frameTransaction);
    } else {
      assertThat(result.getInvalidReason()).isEqualTo(EXCEEDS_BLOCK_GAS_LIMIT);
      assertTransactionNotPending(frameTransaction);
    }
  }

  @ParameterizedTest
  @CsvSource({"24, true", "23, false"})
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldAdmitFrameTransactionWithExpiryVerifierOnlyIfItsDeadlineLeavesTheMargin(
      final long secondsAfterHead, final boolean admitted) {
    final long deadline = blockchain.getChainHeadHeader().getTimestamp() + secondsAfterHead;
    final Transaction frameTransaction =
        createFrameTransaction(
            FRAME_SENDER,
            0,
            List.of(expiryVerifierFrame(deadline), selfVerifyFrame(), userOpFrame(50_000L, 0L)),
            FRAME_PRIORITY_FEE);
    givenTransactionIsValid(frameTransaction);

    final ValidationResult<TransactionInvalidReason> result =
        addRemoteTransaction(frameTransaction);

    if (admitted) {
      assertThat(result).isEqualTo(valid());
      assertTransactionPending(frameTransaction);
    } else {
      assertThat(result.getInvalidReason()).isEqualTo(FRAME_MEMPOOL_POLICY_VIOLATION);
      assertTransactionNotPending(frameTransaction);
    }
  }

  @ParameterizedTest
  @CsvSource({"110, 110, true", "200, 100, false", "100, 200, false", "109, 110, false"})
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldReplaceFrameTransactionOnlyWhenBothFeesAreBumped(
      final long maxFeePercent, final long priorityFeePercent, final boolean replaces) {
    final Transaction frameTransaction = createFrameTransaction(0);
    final Transaction replacement =
        createFrameTransaction(
            FRAME_SENDER,
            0,
            frameTransaction.getFrames().orElseThrow(),
            frameTransaction.getMaxFee().orElseThrow().multiply(maxFeePercent).divide(100),
            FRAME_PRIORITY_FEE.multiply(priorityFeePercent).divide(100));
    givenTransactionIsValid(frameTransaction);
    givenTransactionIsValid(replacement);
    addAndAssertRemoteTransactionsValid(frameTransaction);

    final ValidationResult<TransactionInvalidReason> result = addRemoteTransaction(replacement);

    if (replaces) {
      assertThat(result).isEqualTo(valid());
      assertTransactionPending(replacement);
      assertTransactionNotPending(frameTransaction);
    } else {
      assertThat(result.getInvalidReason()).isEqualTo(TRANSACTION_REPLACEMENT_UNDERPRICED);
      assertTransactionPending(frameTransaction);
      assertTransactionNotPending(replacement);
    }
  }

  @Test
  @EnabledIf("isLayeredBaseFeeMarket")
  public void shouldNotReplaceFrameTransactionWithEip1559Transaction() {
    final Transaction frameTransaction = createFrameTransaction(0);
    final Transaction eip1559Transaction =
        new TransactionTestFixture()
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .nonce(0)
            .gasLimit(21_000L)
            .maxFeePerGas(Optional.of(FRAME_FEE_PER_GAS.multiply(10)))
            .maxPriorityFeePerGas(Optional.of(FRAME_PRIORITY_FEE.multiply(10)))
            .createTransaction(FRAME_SENDER_KEY_PAIR);
    assertThat(eip1559Transaction.getSender()).isEqualTo(FRAME_SENDER);
    givenTransactionIsValid(frameTransaction);
    givenTransactionIsValid(eip1559Transaction);
    addAndAssertRemoteTransactionsValid(frameTransaction);

    assertThat(addRemoteTransaction(eip1559Transaction).getInvalidReason())
        .isEqualTo(TRANSACTION_REPLACEMENT_UNDERPRICED);
    assertTransactionPending(frameTransaction);
    assertTransactionNotPending(eip1559Transaction);
  }

  private ValidationResult<TransactionInvalidReason> addRemoteTransaction(
      final Transaction transaction) {
    return transactionPool.addRemoteTransactions(List.of(transaction)).get(transaction.getHash());
  }

  /** {@code [proof, self_verify, user_op]} from the funded, codeless frame sender. */
  private static Transaction createFrameTransaction(final long nonce) {
    return createFrameTransaction(
        FRAME_SENDER,
        nonce,
        List.of(selfVerifyFrame(), userOpFrame(50_000L, 0L)),
        FRAME_PRIORITY_FEE);
  }

  /**
   * A frame transaction whose max fee pays {@link #FRAME_FEE_PER_GAS} on all of its gas, its frames
   * after a proof frame with the frame sender's secp256k1 signature.
   */
  private static Transaction createFrameTransaction(
      final Address sender,
      final long nonce,
      final List<Frame> frames,
      final Wei maxPriorityFeePerGas) {
    final List<Frame> withProof = withSenderProof(frames);
    final long gasLimit = FrameTransactionGas.maxGas(withProof, sender);
    return createFrameTransaction(
        sender, nonce, withProof, FRAME_FEE_PER_GAS.multiply(gasLimit), maxPriorityFeePerGas);
  }

  /** The frames as given, with the proof frame at index 0 signed by the frame sender. */
  private static Transaction createFrameTransaction(
      final Address sender,
      final long nonce,
      final List<Frame> frames,
      final Wei maxFee,
      final Wei maxPriorityFeePerGas) {
    final Transaction unsigned =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(nonce)
            .sender(sender)
            .frames(frames)
            .maxPriorityFeePerGas(maxPriorityFeePerGas)
            .maxFee(maxFee)
            .build();
    return ProofFrames.sign(unsigned, 0, FRAME_SENDER_KEY_PAIR);
  }

  private static List<Frame> withSenderProof(final List<Frame> frames) {
    return Stream.concat(Stream.of(ProofFrames.secp256k1(FRAME_SENDER)), frames.stream()).toList();
  }

  /** A proof of the right length keeps the signature hash; r = s = 1 recovers no signer. */
  private static Transaction withFalseProof(final Transaction transaction) {
    return ProofFrames.withProof(
        transaction,
        0,
        Bytes.concatenate(Bytes.of(0), Bytes32.leftPad(Bytes.of(1)), Bytes32.leftPad(Bytes.of(1))));
  }

  /** A self_verify frame whose default code tests the sender's secp256k1 claim. */
  private static Frame selfVerifyFrame() {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        5_000L,
        0L,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  private static Frame expiryVerifierFrame(final long deadline) {
    return new Frame(
        Frame.MODE_VERIFY,
        0,
        Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
        5_000L,
        0L,
        Wei.ZERO,
        Bytes.ofUnsignedLong(deadline));
  }

  private static Frame userOpFrame(final long executionGasLimit, final long stateGasLimit) {
    return new Frame(
        Frame.MODE_SENDER,
        0,
        Optional.of(Address.fromHexString("0x2000000000000000000000000000000000000002")),
        executionGasLimit,
        stateGasLimit,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  @Test
  public void shouldRejectRemoteTransactionWithPositiveFeeWhenP2pFeeCapIsZero() {
    // A zero P2P fee cap means "cap fees to zero", not "disable capping".
    transactionPool = createTransactionPool(b -> b.p2pTxFeeCap(Wei.ZERO).minGasPrice(Wei.ZERO));

    final Transaction remoteTransaction = createTransaction(0, Wei.of(1));

    givenTransactionIsValid(remoteTransaction);

    addAndAssertRemoteTransactionInvalid(remoteTransaction);
  }

  @Test
  public void shouldAcceptRemoteZeroFeeTransactionWhenP2pFeeCapIsZero() {
    // A zero P2P fee cap still admits zero-gas-price transactions (fee <= cap of zero).
    transactionPool = createTransactionPool(b -> b.p2pTxFeeCap(Wei.ZERO).minGasPrice(Wei.ZERO));

    final Transaction remoteTransaction = createTransaction(0, Wei.ZERO);

    givenTransactionIsValid(remoteTransaction);

    addAndAssertRemoteTransactionsValid(remoteTransaction);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAcceptLocalTransactionEvenIfP2pFeeCapExceeded(final boolean noLocalPriority) {
    // the P2P fee cap must not leak into the local (RPC) path; use a high local cap so this holds
    // regardless of the local cap's zero-semantics
    final Wei twoEthers = Wei.fromEth(2);
    transactionPool =
        createTransactionPool(
            b ->
                b.p2pTxFeeCap(twoEthers)
                    .txFeeCap(Wei.fromEth(10))
                    .noLocalPriority(noLocalPriority));

    final Transaction localTransaction = createTransaction(0, twoEthers.add(1));

    givenTransactionIsValid(localTransaction);

    addAndAssertTransactionViaApiValid(localTransaction, noLocalPriority);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void transactionNotRejectedByPluginShouldBeAdded(final boolean noLocalPriority) {
    final TransactionPoolValidatorService transactionPoolValidatorService =
        getTransactionPoolValidatorServiceReturning(null); // null -> not rejecting !!
    this.transactionPool =
        createTransactionPool(
            b ->
                b.noLocalPriority(noLocalPriority)
                    .transactionPoolValidatorService(transactionPoolValidatorService));

    givenTransactionIsValid(transaction0);

    addAndAssertTransactionViaApiValid(transaction0, noLocalPriority);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void transactionRejectedByPluginShouldNotBeAdded(final boolean noLocalPriority) {
    final TransactionPoolValidatorService transactionPoolValidatorService =
        getTransactionPoolValidatorServiceReturning("false");
    this.transactionPool =
        createTransactionPool(
            b ->
                b.noLocalPriority(noLocalPriority)
                    .transactionPoolValidatorService(transactionPoolValidatorService));

    givenTransactionIsValid(transaction0);

    addAndAssertTransactionViaApiInvalid(
        transaction0, TransactionInvalidReason.PLUGIN_TX_POOL_VALIDATOR);
  }

  @Test
  public void remoteTransactionRejectedByPluginShouldNotBeAdded() {
    final TransactionPoolValidatorService transactionPoolValidatorService =
        getTransactionPoolValidatorServiceReturning("false");
    this.transactionPool =
        createTransactionPool(
            b -> b.transactionPoolValidatorService(transactionPoolValidatorService));

    givenTransactionIsValid(transaction0);

    addAndAssertRemoteTransactionInvalid(transaction0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisabledIf("isBaseFeeMarket")
  public void
      addLocalTransaction_strictReplayProtectionOn_txWithoutChainId_chainIdIsConfigured_protectionNotSupportedAtCurrentBlock(
          final boolean noLocalPriority) {
    protocolSupportsTxReplayProtection(1337, false);
    transactionPool =
        createTransactionPool(
            b -> b.strictTransactionReplayProtectionEnabled(true).noLocalPriority(noLocalPriority));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertTransactionViaApiValid(tx, noLocalPriority);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void
      addRemoteTransactions_strictReplayProtectionOff_txWithoutChainId_chainIdIsConfigured() {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool = createTransactionPool(b -> b.strictTransactionReplayProtectionEnabled(false));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertRemoteTransactionsValid(tx);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisabledIf("isBaseFeeMarket")
  public void addLocalTransaction_strictReplayProtectionOff_txWithoutChainId_chainIdIsConfigured(
      final boolean noLocalPriority) {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool =
        createTransactionPool(
            b ->
                b.strictTransactionReplayProtectionEnabled(false).noLocalPriority(noLocalPriority));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertTransactionViaApiValid(tx, noLocalPriority);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void addLocalTransaction_strictReplayProtectionOn_txWithoutChainId_chainIdIsConfigured() {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool = createTransactionPool(b -> b.strictTransactionReplayProtectionEnabled(true));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertTransactionViaApiInvalid(tx, REPLAY_PROTECTED_SIGNATURE_REQUIRED);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void
      addRemoteTransactions_strictReplayProtectionOn_txWithoutChainId_chainIdIsConfigured() {
    protocolSupportsTxReplayProtection(1337, true);
    transactionPool = createTransactionPool(b -> b.strictTransactionReplayProtectionEnabled(true));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertRemoteTransactionsValid(tx);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void
      addRemotePriorityTransactions_strictReplayProtectionOn_txWithoutChainId_chainIdIsConfigured() {
    protocolSupportsTxReplayProtection(1337, true);
    final Transaction tx = createTransactionWithoutChainId(1);
    transactionPool =
        createTransactionPool(
            b ->
                b.strictTransactionReplayProtectionEnabled(true)
                    .prioritySenders(List.of(tx.getSender())));
    givenTransactionIsValid(tx);

    addAndAssertRemotePriorityTransactionsValid(tx);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisabledIf("isBaseFeeMarket")
  public void addLocalTransaction_strictReplayProtectionOn_txWithoutChainId_chainIdIsNotConfigured(
      final boolean noLocalPriority) {
    protocolDoesNotSupportTxReplayProtection();
    transactionPool =
        createTransactionPool(
            b -> b.strictTransactionReplayProtectionEnabled(true).noLocalPriority(noLocalPriority));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertTransactionViaApiValid(tx, noLocalPriority);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void
      addRemoteTransactions_strictReplayProtectionOn_txWithoutChainId_chainIdIsNotConfigured() {
    protocolDoesNotSupportTxReplayProtection();
    transactionPool = createTransactionPool(b -> b.strictTransactionReplayProtectionEnabled(true));
    final Transaction tx = createTransactionWithoutChainId(1);
    givenTransactionIsValid(tx);

    addAndAssertRemoteTransactionsValid(tx);
  }

  @Test
  @DisabledIf("isBaseFeeMarket")
  public void shouldIgnoreEIP1559TransactionWhenNotAllowed() {
    final Transaction transaction =
        createBaseTransaction(1)
            .type(TransactionType.EIP1559)
            .maxFeePerGas(Optional.of(Wei.of(100L)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(50L)))
            .gasLimit(10)
            .gasPrice(null)
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction);

    addAndAssertTransactionViaApiInvalid(transaction, INVALID_TRANSACTION_FORMAT);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisabledIf("isBaseFeeMarket")
  public void shouldAcceptZeroGasPriceFrontierPriorityTransactions(final boolean isLocal) {
    final Transaction transaction = createFrontierTransaction(0, Wei.ZERO);
    transactionPool =
        createTransactionPool(b -> b.prioritySenders(List.of(transaction.getSender())));

    givenTransactionIsValid(transaction);

    if (isLocal) {
      addAndAssertTransactionViaApiValid(transaction, false);
    } else {
      addAndAssertRemoteTransactionsValid(true, transaction);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectZeroGasPriceNoPriorityTransaction(final boolean isLocal) {
    final Transaction transaction = createTransaction(0, Wei.ZERO);
    transactionPool = createTransactionPool(b -> b.noLocalPriority(true));

    givenTransactionIsValid(transaction);

    if (isLocal) {
      addAndAssertTransactionViaApiInvalid(transaction, GAS_PRICE_TOO_LOW);
    } else {
      addAndAssertRemoteTransactionInvalid(transaction);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisabledIf("isBaseFeeMarket")
  public void shouldAcceptZeroGasPriceNoPriorityTransactionWhenMinGasPriceIsZero(
      final boolean isLocal) {
    transactionPool = createTransactionPool(b -> b.minGasPrice(Wei.ZERO).noLocalPriority(true));

    final Transaction transaction = createTransaction(0, Wei.ZERO);

    givenTransactionIsValid(transaction);

    if (isLocal) {
      addAndAssertTransactionViaApiValid(transaction, true);
    } else {
      addAndAssertRemoteTransactionsValid(false, transaction);
    }
  }

  @ParameterizedTest
  @MethodSource("provideHasPriorityAndIsLocal")
  public void shouldAcceptZeroGasPriceFrontierTxsWhenMinGasPriceIsZeroAndLondonWithZeroBaseFee(
      final boolean hasPriority, final boolean isLocal) {
    final Transaction frontierTransaction = createFrontierTransaction(0, Wei.ZERO);
    internalAcceptZeroGasPriceTxsWhenMinGasPriceIsZeroAndZeroBaseFee(
        hasPriority, isLocal, frontierTransaction);
  }

  @ParameterizedTest
  @MethodSource("provideHasPriorityAndIsLocal")
  public void shouldAcceptZeroGasPrice1559TxsWhenMinGasPriceIsZeroAndLondonWithZeroBaseFee(
      final boolean hasPriority, final boolean isLocal) {
    final Transaction transaction = createTransactionBaseFeeMarket(0, Wei.ZERO);
    internalAcceptZeroGasPriceTxsWhenMinGasPriceIsZeroAndZeroBaseFee(
        hasPriority, isLocal, transaction);
  }

  private void internalAcceptZeroGasPriceTxsWhenMinGasPriceIsZeroAndZeroBaseFee(
      final boolean hasPriority, final boolean isLocal, final Transaction transaction) {
    transactionPool =
        createTransactionPool(
            b -> {
              b.minGasPrice(Wei.ZERO);
              if (hasPriority) {
                b.prioritySenders(List.of(transaction.getSender()));
              } else {
                b.noLocalPriority(true);
              }
            });

    when(protocolSpec.getFeeMarket()).thenReturn(FeeMarket.london(0, Optional.of(Wei.ZERO)));
    whenBlockBaseFeeIs(Wei.ZERO);

    givenTransactionIsValid(transaction);
    if (isLocal) {
      addAndAssertTransactionViaApiValid(transaction, !hasPriority);
    } else {
      addAndAssertRemoteTransactionsValid(hasPriority, transaction);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void samePriceTxReplacementWhenPriceBumpIsZeroFrontier(final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(
            b ->
                b.priceBump(Percentage.ZERO)
                    .noLocalPriority(noLocalPriority)
                    .minGasPrice(Wei.ZERO));

    final Transaction transaction1a =
        createBaseTransactionGasPriceMarket(0)
            .gasPrice(Wei.ZERO)
            .to(Optional.of(Address.ALTBN128_ADD))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1a);

    transactionPool.addRemoteTransactions(List.of(transaction1a));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1a);

    final Transaction transaction1b =
        createBaseTransactionGasPriceMarket(0)
            .gasPrice(Wei.ZERO)
            .to(Optional.of(Address.KZG_POINT_EVAL))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1b);

    transactionPool.addRemoteTransactions(List.of(transaction1b));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1b);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @EnabledIf("isBaseFeeMarket")
  public void replaceSamePriceTxWhenPriceBumpIsZeroLondon(final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(
            b ->
                b.priceBump(Percentage.ZERO)
                    .noLocalPriority(noLocalPriority)
                    .minGasPrice(Wei.ZERO));

    final Transaction transaction1a =
        createBaseTransactionBaseFeeMarket(0)
            .maxFeePerGas(Optional.of(Wei.ZERO))
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .to(Optional.of(Address.ALTBN128_ADD))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1a);

    transactionPool.addRemoteTransactions(List.of(transaction1a));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1a);

    final Transaction transaction1b =
        createBaseTransactionBaseFeeMarket(0)
            .maxFeePerGas(Optional.of(Wei.ZERO))
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .to(Optional.of(Address.KZG_POINT_EVAL))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1b);

    transactionPool.addRemoteTransactions(List.of(transaction1b));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1b);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @EnabledIf("isBaseFeeMarket")
  public void replaceSamePriceTxWhenPriceBumpIsZeroLondonToFrontier(final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(
            b ->
                b.priceBump(Percentage.ZERO)
                    .noLocalPriority(noLocalPriority)
                    .minGasPrice(Wei.ZERO));

    final Transaction transaction1a =
        createBaseTransactionBaseFeeMarket(0)
            .maxFeePerGas(Optional.of(Wei.ZERO))
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .to(Optional.of(Address.ALTBN128_ADD))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1a);

    transactionPool.addRemoteTransactions(List.of(transaction1a));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1a);

    final Transaction transaction1b =
        createBaseTransactionGasPriceMarket(0)
            .gasPrice(Wei.ZERO)
            .to(Optional.of(Address.KZG_POINT_EVAL))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1b);

    transactionPool.addRemoteTransactions(List.of(transaction1b));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1b);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @EnabledIf("isBaseFeeMarket")
  public void replaceSamePriceTxWhenPriceBumpIsZeroFrontierToLondon(final boolean noLocalPriority) {
    transactionPool =
        createTransactionPool(
            b ->
                b.priceBump(Percentage.ZERO)
                    .noLocalPriority(noLocalPriority)
                    .minGasPrice(Wei.ZERO));

    final Transaction transaction1a =
        createBaseTransactionGasPriceMarket(0)
            .gasPrice(Wei.ZERO)
            .to(Optional.of(Address.KZG_POINT_EVAL))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1a);

    transactionPool.addRemoteTransactions(List.of(transaction1a));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1a);

    final Transaction transaction1b =
        createBaseTransactionBaseFeeMarket(0)
            .maxFeePerGas(Optional.of(Wei.ZERO))
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .to(Optional.of(Address.ALTBN128_ADD))
            .createTransaction(KEY_PAIR1);

    givenTransactionIsValid(transaction1b);

    transactionPool.addRemoteTransactions(List.of(transaction1b));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsOnly(transaction1b);
  }

  private static Stream<Arguments> provideHasPriorityAndIsLocal() {
    return Stream.of(
        Arguments.of(true, true),
        Arguments.of(true, false),
        Arguments.of(false, true),
        Arguments.of(false, false));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAcceptBaseFeeFloorGasPriceFrontierPriorityTransactions(final boolean isLocal) {
    final Transaction frontierTransaction = createFrontierTransaction(0, BASE_FEE_FLOOR);
    transactionPool =
        createTransactionPool(b -> b.prioritySenders(List.of(frontierTransaction.getSender())));

    givenTransactionIsValid(frontierTransaction);

    if (isLocal) {
      addAndAssertTransactionViaApiValid(frontierTransaction, false);
    } else {
      addAndAssertRemoteTransactionsValid(true, frontierTransaction);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldRejectNoPriorityTxsWhenMaxFeePerGasBelowMinGasPrice(final boolean isLocal) {
    final Wei genesisBaseFee = Wei.of(100L);
    final Wei minGasPrice = Wei.of(200L);
    final Wei lastBlockBaseFee = minGasPrice.add(50L);
    final Wei txMaxFeePerGas = minGasPrice.subtract(1L);

    assertThat(
            addTxAndGetPendingTxsCount(
                genesisBaseFee, minGasPrice, lastBlockBaseFee, txMaxFeePerGas, isLocal, false))
        .isZero();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void shouldAcceptNoPriorityTxsWhenMaxFeePerGasIsAtLeastEqualToMinGasPrice(
      final boolean isLocal) {
    final Wei genesisBaseFee = Wei.of(100L);
    final Wei minGasPrice = Wei.of(200L);
    final Wei lastBlockBaseFee = minGasPrice.add(50L);
    final Wei txMaxFeePerGas = minGasPrice;

    assertThat(
            addTxAndGetPendingTxsCount(
                genesisBaseFee, minGasPrice, lastBlockBaseFee, txMaxFeePerGas, isLocal, false))
        .isEqualTo(1);
  }

  @Test
  public void shouldContinueProcessingBatchWhenOneTransactionThrowsRuntimeException() {
    final Transaction transaction1 = createTransaction(1, Wei.of(7L));
    final Transaction transaction2 = createTransaction(2, Wei.of(7L));
    final Transaction transaction3 = createTransaction(3, Wei.of(7L));

    givenTransactionIsValid(transaction1);
    when(transactionValidatorFactory
            .get()
            .validate(eq(transaction2), any(Optional.class), any(Optional.class), any()))
        .thenThrow(new RuntimeException("simulated unexpected validation error"));
    givenTransactionIsValid(transaction3);

    transactionPool.addRemoteTransactions(List.of(transaction1, transaction2, transaction3));

    assertTransactionPending(transaction1);
    assertTransactionNotPending(transaction2);
    assertTransactionPending(transaction3);
  }

  @Test
  public void addRemoteTransactionsShouldAllowDuplicates() {
    final Transaction transaction1 = createTransaction(1, Wei.of(7L));
    final Transaction transaction2a = createTransaction(2, Wei.of(7L));
    final Transaction transaction2b = createTransaction(2, Wei.of(7L));
    final Transaction transaction3 = createTransaction(3, Wei.of(7L));

    givenTransactionIsValid(transaction1);
    givenTransactionIsValid(transaction2a);
    givenTransactionIsValid(transaction2b);
    givenTransactionIsValid(transaction3);

    transactionPool.addRemoteTransactions(
        List.of(transaction1, transaction2a, transaction2b, transaction3));

    assertThat(transactionPool.getPendingTransactions())
        .map(PendingTransaction::getTransaction)
        .containsExactlyInAnyOrder(transaction1, transaction2a, transaction3);
  }

  @Test
  public void codeDelegationListLimitFollowsChainHeadFork() {
    when(protocolSpec.getGasCalculator()).thenReturn(new OsakaGasCalculator());
    when(protocolSpec.getGasLimitCalculator())
        .thenReturn(transactionGasCaps(EIP_7825_TRANSACTION_GAS_LIMIT_CAP, Long.MAX_VALUE));
    doReturn(Optional.empty()).when(protocolSchedule).getNextProtocolSpec(anyLong());

    // Osaka: 25,000 gas per authorization, tx.gas capped at 2^24 and by the block gas limit.
    assertThat(transactionPool.codeDelegationListLimit().maxCodeDelegations(blockGasLimit))
        .isEqualTo((int) (Math.min(blockGasLimit, EIP_7825_TRANSACTION_GAS_LIMIT_CAP) / 25_000));
  }

  @Test
  public void codeDelegationListLimitAllowsNextScheduledFork() {
    when(protocolSpec.getGasCalculator()).thenReturn(new OsakaGasCalculator());
    when(protocolSpec.getGasLimitCalculator())
        .thenReturn(transactionGasCaps(EIP_7825_TRANSACTION_GAS_LIMIT_CAP, Long.MAX_VALUE));
    final ProtocolSpec amsterdam = mock(ProtocolSpec.class);
    when(amsterdam.getGasCalculator()).thenReturn(new AmsterdamGasCalculator());
    when(amsterdam.getGasLimitCalculator())
        .thenReturn(
            transactionGasCaps(
                EIP_8037_TRANSACTION_TOTAL_GAS_LIMIT_CAP, EIP_7825_TRANSACTION_GAS_LIMIT_CAP));
    final ScheduledProtocolSpec nextFork = mock(ScheduledProtocolSpec.class);
    when(nextFork.spec()).thenReturn(amsterdam);
    doReturn(Optional.of(nextFork)).when(protocolSchedule).getNextProtocolSpec(anyLong());

    // Amsterdam reprices an authorization to 7,816 gas, so its longer lists are not refused early.
    assertThat(transactionPool.codeDelegationListLimit().maxCodeDelegations(blockGasLimit))
        .isEqualTo((int) (Math.min(blockGasLimit, EIP_7825_TRANSACTION_GAS_LIMIT_CAP) / 7_816));
  }

  private static GasLimitCalculator transactionGasCaps(
      final long transactionCap, final long intrinsicCap) {
    return new GasLimitCalculator() {
      @Override
      public long nextGasLimit(
          final long currentGasLimit, final long targetGasLimit, final long newBlockNumber) {
        return currentGasLimit;
      }

      @Override
      public long transactionGasLimitCap() {
        return transactionCap;
      }

      @Override
      public long transactionIntrinsicGasLimitCap() {
        return intrinsicCap;
      }
    };
  }
}
