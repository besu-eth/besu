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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ABSENT_ACCOUNT;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_4;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_5;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_6;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_1;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_1_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_2;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_2_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_3;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_3_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.CONTRACT_ADDRESS;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.CREATOR_CONTRACT;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.EMPTY_ACCOUNT;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.GENESIS_CONFIG;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.MINING_BENEFICIARY;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.MINING_BENEFICIARY_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.PARALLEL_TEST_CONTRACT;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.REVERTED_CREATION_CALLER;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.ImmutableBalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolScheduleBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecAdapters;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.Function;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for optimistic (collision-detection based) parallel block processing. The
 * blocks run on {@link HandoffTransactionProcessor}, which extends {@link
 * OptimisticConcurrentTransactionProcessor} with refreshes. The reuse of speculative results runs
 * on both, the handoff processor with its refreshes before each transaction, as the results each
 * takes differ.
 *
 * <p>Tests are organized into nested classes by category, each extending the appropriate abstract
 * test class to inherit the test methods while providing the optimistic-specific configuration.
 */
class OptimisticParallelBlockProcessorIntegrationTest {

  private static final BalConfiguration OPTIMISTIC_CONFIG =
      ImmutableBalConfiguration.builder().isPerfectParallelizationEnabled(false).build();

  private static String getVariant() {
    return "Optimistic (Collision Detection)";
  }

  @Nested
  @DisplayName("Simple Transfers")
  class SimpleTransfers extends AbstractSimpleTransferTest {
    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }
  }

  @Nested
  @DisplayName("Contract Storage")
  class ContractStorage extends AbstractContractStorageTest {
    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }
  }

  @Nested
  @DisplayName("Storage Dependency (Collision Detection)")
  class StorageDependency extends AbstractStorageDependencyTest {
    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }
  }

  @Nested
  @DisplayName("Mining Beneficiary BAL")
  class MiningBeneficiaryBal extends AbstractMiningBeneficiaryBalTest {
    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }
  }

  @Nested
  @DisplayName("Fee Recipient Delegation")
  class FeeRecipientDelegation extends AbstractFeeRecipientDelegationTest {
    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results")
  class SpeculativeResultReuse extends AbstractParallelBlockProcessorIntegrationTest {
    private final Address sender = Address.fromHexStringStrict(ACCOUNT_GENESIS_1);

    /** Sets slot 0 when called without call data, else reverts while slot 0 is unset. */
    private static final Address SLOT_GATE =
        Address.fromHexStringStrict("0x0000000000000000000000000000000000001111");

    /** Calls the slot gate with call data and reverts if that call reverts. */
    private static final Address SLOT_GATE_CALLER =
        Address.fromHexStringStrict("0x0000000000000000000000000000000000002222");

    @Override
    protected String getVariantName() {
      return getVariant();
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return OPTIMISTIC_CONFIG;
    }

    /** Whether the blocks run on the handoff processor rather than on the optimistic one alone. */
    boolean onHandoff() {
      return false;
    }

    /** The results the optimistic processor takes, or with refreshes, the handoff processor. */
    private int taken(final int optimistic, final int handoff) {
      return onHandoff() ? handoff : optimistic;
    }

    // These tests pin down which results each processor takes, so the handoff processor runs its
    // refreshes before each transaction rather than whenever its worker gets to them.
    @Override
    protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
      if (onHandoff()) {
        return HandoffParallelBlockProcessorIntegrationTest.refreshingInOrder(
            ctx, getBalConfiguration());
      }

      final ProtocolSpec spec =
          ctx.getProtocolSchedule()
              .getByBlockHeader(new BlockHeaderTestFixture().number(0L).buildHeader());
      return new NoFallbackParallelBlockProcessor(
          spec.getTransactionProcessor(),
          spec.getTransactionReceiptFactory(),
          BlockHeader::getCoinbase,
          ctx.getProtocolSchedule(),
          getBalConfiguration()) {
        @Override
        protected Optional<ParallelBlockTransactionProcessor> startParallelExecution(
            final ProtocolContext protocolContext,
            final BlockHeader blockHeader,
            final List<Transaction> transactions,
            final Address miningBeneficiary,
            final BlockHashLookup blockHashLookup,
            final Wei blobGasPrice,
            final Optional<BlockAccessListBuilder> blockAccessListBuilder,
            final Optional<BlockAccessList> blockAccessList,
            final Optional<BlockHeader> maybeParentHeader) {
          final OptimisticConcurrentTransactionProcessor processor =
              new OptimisticConcurrentTransactionProcessor(transactionProcessor);
          processor.runAsyncBlock(
              protocolContext,
              blockHeader,
              transactions,
              miningBeneficiary,
              blockHashLookup,
              blobGasPrice,
              Runnable::run,
              blockAccessListBuilder,
              maybeParentHeader);
          return Optional.of(processor);
        }
      };
    }

    private Transaction transfer(final long nonce, final String to) {
      return createTransferTransaction(
          nonce, 1_000_000_000_000_000_000L, 300_000L, 0L, 5L, to, ACCOUNT_GENESIS_1_KEYPAIR);
    }

    @Test
    @DisplayName("Transfers chained after an earlier one of their sender are reused")
    void chainedTransfersAreReused() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5), transfer(0, ACCOUNT_4), transfer(1, ACCOUNT_5), transfer(2, ACCOUNT_6));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(3);
    }

    @Test
    @DisplayName("A chained transfer is executed again when another sender paid its sender")
    void chainedTransferIsExecutedAgainWhenItsSenderWasPaid() {
      final Transaction payment =
          createTransferTransaction(
              0,
              1_000_000_000_000_000_000L,
              300_000L,
              0L,
              5L,
              ACCOUNT_GENESIS_1,
              ACCOUNT_GENESIS_2_KEYPAIR);

      final ComparisonResult result =
          executeAndCompare(Wei.of(5), transfer(0, ACCOUNT_4), payment, transfer(1, ACCOUNT_5));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("A payment to an account that sent a transaction earlier in the block is reused")
    void paymentToAnAccountThatSentATransactionIsReused() {
      final Address payee = Address.fromHexStringStrict(ACCOUNT_GENESIS_3);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createTransferTransaction(
                  5,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  ACCOUNT_4,
                  ACCOUNT_GENESIS_3_KEYPAIR),
              transfer(0, ACCOUNT_GENESIS_3));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), payee);
      assertThat(result.parWorldState().get(payee).getNonce()).isEqualTo(6);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName(
        "A payment to an account that sent its first transaction earlier in the block is executed"
            + " again")
    void paymentToAnAccountThatSentItsFirstTransactionIsExecutedAgain() {
      final Address payee = Address.fromHexStringStrict(ACCOUNT_GENESIS_2);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createTransferTransaction(
                  0,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  ACCOUNT_4,
                  ACCOUNT_GENESIS_2_KEYPAIR),
              transfer(0, ACCOUNT_GENESIS_2));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), payee);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("Storage writes chained after an earlier one of their sender are reused")
    void chainedStorageWritesAreReused() {
      final Address contract = Address.fromHexStringStrict(CONTRACT_ADDRESS);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(100)),
              createContractCallTransaction(
                  1, contract, "setSlot2", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(200)),
              createContractCallTransaction(
                  2, contract, "setSlot3", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(300)));

      for (int slot = 0; slot < 3; slot++) {
        assertContractStorageMatches(
            result.seqWorldState(), result.parWorldState(), contract, slot);
      }
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(3);
    }

    @Test
    @DisplayName("A chained increment is executed again when another sender wrote the slot")
    void chainedIncrementIsExecutedAgainWhenTheSlotWasWritten() {
      final Address contract = Address.fromHexStringStrict(PARALLEL_TEST_CONTRACT);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(100)),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_2_KEYPAIR, Optional.of(999)),
              createContractCallTransaction(
                  1, contract, "incrementSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.empty()));

      assertContractStorage(result.seqWorldState(), contract, 0, 1000);
      assertContractStorageMatches(result.seqWorldState(), result.parWorldState(), contract, 0);
      // the handoff processor also takes tx 1's set, refreshed on tx 0's write
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(taken(1, 2));
    }

    @Test
    @DisplayName("Credits to an account whose balance changed earlier in the block are reused")
    void creditsToTheSameAccountAreReused() {
      final String recipient = "0xa4664C40AACeBD82A2Db79f0ea36C06Bc6A19Adb";
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, recipient),
              createTransferTransaction(
                  0,
                  2_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  recipient,
                  ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexString(recipient));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName(
        "A transfer of nothing to an account whose balance changed earlier in the block is reused")
    void transferOfNothingToAnAccountWhoseBalanceChangedIsReused() {
      final String recipient = "0xa4664C40AACeBD82A2Db79f0ea36C06Bc6A19Adb";
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, recipient),
              createTransferTransaction(
                  0, 0L, 300_000L, 0L, 5L, recipient, ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexString(recipient));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("A credit to an account whose balance the transaction reads is executed again")
    void creditToAnAccountWhoseBalanceIsReadIsExecutedAgain() {
      // the contract self-destructs to itself, which reads its balance
      final String recipient = "0x0000000000000000000000000000000000007701";
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, recipient),
              createTransferTransaction(
                  0,
                  2_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  recipient,
                  ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexString(recipient));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("Spending from an account whose balance changed earlier in the block is reused")
    void spendingFromAnAccountWhoseBalanceChangedIsReused() {
      // the contract pays 1 wei from its own balance on every call, without reading the balance
      final String payer = "0x0000000000000000000000000000000000007720";
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, payer),
              createTransferTransaction(0, 0L, 300_000L, 0L, 5L, payer, ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexString(payer));
      assertAccountsMatch(
          result.seqWorldState(),
          result.parWorldState(),
          Address.fromHexString("0xa4664C40AACeBD82A2Db79f0ea36C06Bc6A19Adb"));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("A payment to the mining beneficiary after paid priority fees is reused")
    void paymentToTheMiningBeneficiaryIsReused() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(1),
              createTransferTransaction(
                  0,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  2L,
                  10L,
                  ACCOUNT_4,
                  ACCOUNT_GENESIS_1_KEYPAIR),
              createTransferTransaction(
                  0,
                  2_000_000_000_000_000_000L,
                  300_000L,
                  3L,
                  10L,
                  MINING_BENEFICIARY.toHexString(),
                  ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), MINING_BENEFICIARY);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName(
        "A payment to the mining beneficiary that no earlier transaction changed is reused")
    void firstPaymentToTheMiningBeneficiaryIsReused() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(1),
              createTransferTransaction(
                  0,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  2L,
                  10L,
                  MINING_BENEFICIARY.toHexString(),
                  ACCOUNT_GENESIS_1_KEYPAIR));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), MINING_BENEFICIARY);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("A transaction whose sender an earlier one paid is reused")
    void transactionWhoseSenderWasPaidIsReused() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, ACCOUNT_GENESIS_2),
              createTransferTransaction(
                  0,
                  2_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  ACCOUNT_4,
                  ACCOUNT_GENESIS_2_KEYPAIR));

      assertAccountsMatch(
          result.seqWorldState(),
          result.parWorldState(),
          Address.fromHexStringStrict(ACCOUNT_GENESIS_2));
      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexStringStrict(ACCOUNT_4));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("A transaction of the mining beneficiary after paid priority fees is reused")
    void transactionOfTheMiningBeneficiaryIsReused() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(1),
              createTransferTransaction(
                  0,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  2L,
                  10L,
                  ACCOUNT_4,
                  ACCOUNT_GENESIS_1_KEYPAIR),
              createTransferTransaction(
                  0,
                  2_000_000_000_000_000_000L,
                  300_000L,
                  3L,
                  10L,
                  ACCOUNT_5,
                  MINING_BENEFICIARY_KEYPAIR));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), MINING_BENEFICIARY);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName(
        "Zero-fee transactions keep their results when the coinbase account does not exist")
    void zeroFeeTransactionsAreReusedWithAnAbsentCoinbaseAccount() {
      assertThat(createFreshContext().getStateArchive().getWorldState().get(ABSENT_ACCOUNT))
          .isNull();

      // each zero fee credit creates the coinbase account, and state clearing deletes it again
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              ABSENT_ACCOUNT,
              transfer(0, ACCOUNT_4),
              createTransferTransaction(
                  0,
                  1_000_000_000_000_000_000L,
                  300_000L,
                  0L,
                  5L,
                  ACCOUNT_5,
                  ACCOUNT_GENESIS_2_KEYPAIR));

      assertThat(result.parWorldState().get(ABSENT_ACCOUNT)).isNull();
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName(
        "Chained zero-fee transactions keep their results when the coinbase account does not exist")
    void chainedZeroFeeTransactionsAreReusedWithAnAbsentCoinbaseAccount() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5), ABSENT_ACCOUNT, transfer(0, ACCOUNT_4), transfer(1, ACCOUNT_5));

      assertThat(result.parWorldState().get(ABSENT_ACCOUNT)).isNull();
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("A transaction that deleted the empty coinbase account is executed again")
    void transactionThatDeletedTheEmptyCoinbaseAccountIsExecutedAgain() {
      assertThat(createFreshContext().getStateArchive().getWorldState().get(EMPTY_ACCOUNT))
          .isNotNull();

      // the zero fee credit touches the coinbase account, and state clearing deletes it
      final ComparisonResult result =
          executeAndCompare(Wei.of(5), EMPTY_ACCOUNT, transfer(0, ACCOUNT_4));

      assertThat(result.seqWorldState().get(EMPTY_ACCOUNT)).isNull();
      assertThat(result.parWorldState().get(EMPTY_ACCOUNT)).isNull();
    }

    @Test
    @DisplayName(
        "A transaction whose reverted creation read a contract's nonce is executed again when the"
            + " block changed that nonce")
    void revertedCreationReadingAChangedNonceIsExecutedAgain() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              // raises the creator's nonce without creating at the address its CREATE would use
              createTransferTransaction(
                  0, 0L, 1_000_000L, 0L, 5L, CREATOR_CONTRACT, ACCOUNT_GENESIS_2_KEYPAIR),
              // the caller stores the address the creator created at and reverted
              createTransferTransaction(
                  0, 0L, 1_000_000L, 0L, 5L, REVERTED_CREATION_CALLER, ACCOUNT_GENESIS_1_KEYPAIR));

      assertContractStorageMatches(
          result.seqWorldState(),
          result.parWorldState(),
          Address.fromHexStringStrict(REVERTED_CREATION_CALLER),
          0);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("A reverted transaction keeps its speculative result")
    void revertedTransactionIsReused() {
      final Address contract = Address.fromHexStringStrict(CONTRACT_ADDRESS);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(100)),
              createContractCallTransaction(
                  0, contract, "noSuchMethod", ACCOUNT_GENESIS_2_KEYPAIR, Optional.empty()));

      assertThat(result.seqResult().getYield().orElseThrow().getReceipts().get(1).getStatus())
          .as("the call of a missing method reverts")
          .isZero();
      assertAccountsMatch(
          result.seqWorldState(),
          result.parWorldState(),
          Address.fromHexStringStrict(ACCOUNT_GENESIS_2));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("A transaction that reverted on a slot an earlier one set is executed again")
    void revertedTransactionReadingChangedSlotIsExecutedAgain() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              call(SLOT_GATE, Bytes.EMPTY, ACCOUNT_GENESIS_1_KEYPAIR),
              call(SLOT_GATE, Bytes.of(0), ACCOUNT_GENESIS_2_KEYPAIR));

      assertSecondTransactionExecutedAgain(result);
    }

    @Test
    @DisplayName(
        "A transaction whose nested call reverted on a slot an earlier one set is executed again")
    void transactionRevertedInNestedCallIsExecutedAgain() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              call(SLOT_GATE, Bytes.EMPTY, ACCOUNT_GENESIS_1_KEYPAIR),
              call(SLOT_GATE_CALLER, Bytes.EMPTY, ACCOUNT_GENESIS_2_KEYPAIR));

      assertSecondTransactionExecutedAgain(result);
    }

    private void assertSecondTransactionExecutedAgain(final ComparisonResult result) {
      assertThat(result.parResult().getYield().orElseThrow().getReceipts().get(1).getStatus())
          .as("the second transaction passes the gate once the first one set the slot")
          .isEqualTo(1);
      assertThat(result.parResult().getNbParallelizedTransactions())
          .as(
              "the first result is kept, and on the handoff processor the second one too,"
                  + " refreshed on the slot the first one set")
          .contains(taken(1, 2));
    }

    @Test
    @DisplayName("A warm-up executes a transaction whose sender cannot pay its gas at the parent")
    void warmUpExecutesWhenTheSenderCannotPayItsGasAtTheParent() {
      final ExecutionContextTestFixture ctx = createFreshContext();
      final MainnetTransactionProcessor transactionProcessor =
          ctx.getProtocolSchedule()
              .getByBlockHeader(ctx.getBlockchain().getChainHeadHeader())
              .getTransactionProcessor();
      final BlockHeader blockHeader = createBlock(ctx, Hash.ZERO, Wei.of(5)).getHeader();
      // a sender that an earlier transaction of the block funds has nothing at the parent
      final Transaction transaction =
          createTransferTransaction(
              0,
              0L,
              21_000L,
              0L,
              5L,
              ACCOUNT_GENESIS_2,
              SignatureAlgorithmFactory.getInstance().generateKeyPair());

      final TransactionProcessingResult result =
          transactionProcessor.processTransaction(
              ctx.getStateArchive().getWorldState().updater(),
              blockHeader,
              transaction,
              blockHeader.getCoinbase(),
              OperationTracer.NO_TRACING,
              (frame, number) -> Hash.ZERO,
              OptimisticConcurrentTransactionProcessor.WARM_UP_VALIDATION,
              Wei.ZERO,
              Optional.empty());

      assertThat(result.isSuccessful()).as(result.getValidationResult().toString()).isTrue();
    }

    private Transaction call(final Address to, final Bytes payload, final KeyPair keyPair) {
      return Transaction.builder()
          .type(TransactionType.EIP1559)
          .nonce(0)
          .maxPriorityFeePerGas(Wei.ZERO)
          .maxFeePerGas(Wei.of(5))
          .gasLimit(1_000_000L)
          .to(to)
          .value(Wei.ZERO)
          .payload(payload)
          .chainId(BigInteger.valueOf(42))
          .signAndBuild(keyPair);
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results on Osaka")
  class SpeculativeResultReuseOnOsaka extends SpeculativeResultReuse {

    // the optimistic processor runs the blocks before Amsterdam, which carry no block access list
    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      final ObjectNode genesis = JsonUtil.objectNodeFromString(readGenesis());
      ((ObjectNode) genesis.get("config")).remove("amsterdamTime");
      return ExecutionContextTestFixture.builder(GenesisConfig.fromConfig(genesis))
          .dataStorageFormat(DataStorageFormat.BONSAI)
          .build();
    }

    @Override
    protected boolean buildsBlockAccessLists() {
      return false;
    }

    private String readGenesis() {
      try (InputStream genesis = getClass().getResourceAsStream(GENESIS_CONFIG)) {
        return new String(genesis.readAllBytes(), StandardCharsets.UTF_8);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results on EVM v2")
  class SpeculativeResultReuseOnEvmV2 extends SpeculativeResultReuse {

    // EVM v2 runs a transaction's frames on one journal, which must pass on what the transaction
    // observes of balances like the stacked updaters do
    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return evmV2Context();
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results, on the handoff processor")
  class SpeculativeResultReuseOnHandoff extends SpeculativeResultReuse {
    @Override
    boolean onHandoff() {
      return true;
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results with Chain Members Run on the Parent State")
  class SpeculativeResultReuseWithIndependentChainRuns extends SpeculativeResultReuse {
    private final Address sender = Address.fromHexStringStrict(ACCOUNT_GENESIS_1);
    private Executor independentRunExecutor;

    // the runs on the parent state finish before block processing reaches them, as the block's
    // other runs do in these tests, rather than when a busy test machine gets to them
    @BeforeEach
    void runChainMembersOnTheParentState() {
      OptimisticConcurrentTransactionProcessor.independentChainRuns = true;
      independentRunExecutor = OptimisticConcurrentTransactionProcessor.independentRunExecutor;
      OptimisticConcurrentTransactionProcessor.independentRunExecutor = Runnable::run;
    }

    @AfterEach
    void runChainMembersOnlyInTheirChain() {
      OptimisticConcurrentTransactionProcessor.independentChainRuns = false;
      OptimisticConcurrentTransactionProcessor.independentRunExecutor = independentRunExecutor;
    }

    private Transaction transfer(final long nonce, final String to) {
      return createTransferTransaction(
          nonce, 1_000_000_000_000_000_000L, 300_000L, 0L, 5L, to, ACCOUNT_GENESIS_1_KEYPAIR);
    }

    private Transaction paymentToTheSender() {
      return createTransferTransaction(
          0,
          1_000_000_000_000_000_000L,
          300_000L,
          0L,
          5L,
          ACCOUNT_GENESIS_1,
          ACCOUNT_GENESIS_2_KEYPAIR);
    }

    @Override
    @Test
    @DisplayName("A chained transfer whose sender another sender paid is taken from its own run")
    void chainedTransferIsExecutedAgainWhenItsSenderWasPaid() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5), transfer(0, ACCOUNT_4), paymentToTheSender(), transfer(1, ACCOUNT_5));

      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertAccountsMatch(
          result.seqWorldState(), result.parWorldState(), Address.fromHexString(ACCOUNT_5));
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(2);
    }

    @Test
    @DisplayName("Chain members that only share their sender are taken from their own runs")
    void chainMembersSharingOnlyTheirSenderAreTakenFromTheirOwnRuns() {
      final Address contract = Address.fromHexStringStrict(CONTRACT_ADDRESS);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(100)),
              paymentToTheSender(),
              createContractCallTransaction(
                  1, contract, "setSlot2", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(200)),
              createContractCallTransaction(
                  2, contract, "setSlot3", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(300)));

      for (int slot = 0; slot < 3; slot++) {
        assertContractStorageMatches(
            result.seqWorldState(), result.parWorldState(), contract, slot);
      }
      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(3);
    }

    @Test
    @DisplayName("A chain member that read what its predecessor wrote is executed again")
    void chainMemberReadingItsPredecessorsWriteIsExecutedAgain() {
      final Address contract = Address.fromHexStringStrict(PARALLEL_TEST_CONTRACT);
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              createContractCallTransaction(
                  0, contract, "setSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.of(100)),
              paymentToTheSender(),
              createContractCallTransaction(
                  1, contract, "incrementSlot1", ACCOUNT_GENESIS_1_KEYPAIR, Optional.empty()));

      assertContractStorage(result.seqWorldState(), contract, 0, 101);
      assertContractStorageMatches(result.seqWorldState(), result.parWorldState(), contract, 0);
      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }

    @Test
    @DisplayName("A chain member that read its sender's balance is executed again")
    void chainMemberReadingItsSendersBalanceIsExecutedAgain() {
      // stores the balance of the transaction's sender in its slot 0
      final Address balanceRecorder =
          Address.fromHexStringStrict("0x0000000000000000000000000000000000007730");
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              transfer(0, ACCOUNT_4),
              paymentToTheSender(),
              createTransferTransaction(
                  1,
                  0L,
                  300_000L,
                  0L,
                  5L,
                  balanceRecorder.toHexString(),
                  ACCOUNT_GENESIS_1_KEYPAIR));

      assertContractStorageMatches(
          result.seqWorldState(), result.parWorldState(), balanceRecorder, 0);
      assertAccountsMatch(result.seqWorldState(), result.parWorldState(), sender);
      assertThat(result.parResult().getNbParallelizedTransactions()).contains(1);
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results on Osaka, on the handoff processor")
  class SpeculativeResultReuseOnOsakaOnHandoff extends SpeculativeResultReuseOnOsaka {
    @Override
    boolean onHandoff() {
      return true;
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results on EVM v2, on the handoff processor")
  class SpeculativeResultReuseOnEvmV2OnHandoff extends SpeculativeResultReuseOnEvmV2 {
    @Override
    boolean onHandoff() {
      return true;
    }
  }

  @Nested
  @DisplayName("Reuse of Speculative Results with Chain Members Run on the Parent State on EVM v2")
  class SpeculativeResultReuseWithIndependentChainRunsOnEvmV2
      extends SpeculativeResultReuseWithIndependentChainRuns {

    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return evmV2Context();
    }
  }

  @Nested
  @DisplayName(
      "Reuse of Speculative Results with Chain Members Run on the Parent State, on the handoff"
          + " processor")
  class SpeculativeResultReuseWithIndependentChainRunsOnHandoff
      extends SpeculativeResultReuseWithIndependentChainRuns {
    @Override
    boolean onHandoff() {
      return true;
    }
  }

  private static ExecutionContextTestFixture evmV2Context() {
    final GenesisConfig genesisConfig = GenesisConfig.fromResource(GENESIS_CONFIG);
    return ExecutionContextTestFixture.builder(genesisConfig)
        .dataStorageFormat(DataStorageFormat.BONSAI)
        .protocolSchedule(
            new ProtocolScheduleBuilder(
                    genesisConfig.getConfigOptions(),
                    Optional.of(BigInteger.valueOf(42)),
                    ProtocolSpecAdapters.create(0, Function.identity()),
                    false,
                    new EvmConfiguration(
                        32_000L, EvmConfiguration.WorldUpdaterMode.STACKED, true, true),
                    MiningConfiguration.MINING_DISABLED,
                    new BadBlockManager(),
                    false,
                    ImmutableBalConfiguration.builder().build(),
                    new NoOpMetricsSystem())
                .createProtocolSchedule())
        .build();
  }
}
