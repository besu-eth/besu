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
package org.hyperledger.besu.ethereum.mainnet;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListFactory;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.mainnet.blockhash.FrontierPreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.StateRootCommitterFactory;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.referencetests.ReferenceTestWorldState;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Verifies EIP-7928 BAL checks wired in {@link AbstractBlockProcessor}: post-build item-size
 * budget, hash, and related validation.
 */
@ExtendWith(MockitoExtension.class)
class AbstractBlockProcessorBalValidationTest {

  @Mock private ProtocolContext protocolContext;
  @Mock private MutableBlockchain blockchain;
  @Mock private MainnetTransactionProcessor transactionProcessor;
  @Mock private AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory;
  @Mock private ProtocolSchedule protocolSchedule;
  @Mock private ProtocolSpec protocolSpec;
  @Mock private GasCalculator gasCalculator;

  private final MutableWorldState worldState = ReferenceTestWorldState.create(emptyMap());

  @BeforeEach
  void wireProtocolSpec() {
    lenient().when(protocolContext.getBlockchain()).thenReturn(blockchain);
    lenient().when(protocolSchedule.getByBlockHeader(any())).thenReturn(protocolSpec);
    lenient()
        .when(protocolSpec.getBlockRewardProcessor())
        .thenReturn(BlockRewardProcessor.NO_REWARDS);
    lenient()
        .when(protocolSpec.getPreExecutionProcessor())
        .thenReturn(new FrontierPreExecutionProcessor());
    lenient()
        .when(protocolSpec.getStateRootCommitterFactory())
        .thenReturn(new StateRootCommitterFactory(BalConfiguration.DISABLED));
    lenient()
        .when(protocolSpec.getBlockGasAccountingStrategy())
        .thenReturn(BlockGasAccountingStrategy.FRONTIER);
    lenient().when(protocolSpec.getGasCalculator()).thenReturn(gasCalculator);
    lenient().when(gasCalculator.getBlobGasPerBlob()).thenReturn(1L);
    final StateGasCostCalculator stateGasCalc = mock(StateGasCostCalculator.class);
    lenient().when(gasCalculator.stateGasCostCalculator()).thenReturn(stateGasCalc);
    lenient().when(stateGasCalc.transactionExecutionGasLimit()).thenReturn(Long.MAX_VALUE);
    lenient().when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.empty());
    lenient().when(protocolSpec.getRequestProcessorCoordinator()).thenReturn(Optional.empty());
    lenient()
        .when(protocolSpec.getBlockAccessListFactory())
        .thenReturn(Optional.of(new BlockAccessListFactory()));
    lenient()
        .when(protocolSpec.getBlockAccessListValidator())
        .thenAnswer(__ -> MainnetBlockAccessListValidator.create(protocolSchedule));
    lenient()
        .when(transactionReceiptFactory.create(any(), any(), any(), anyLong()))
        .thenAnswer(invocation -> mock(TransactionReceipt.class, Answers.RETURNS_DEEP_STUBS));
  }

  @Test
  void successfulBlockReturnsBuiltBalMatchingHeaderHash() {
    lenient().when(gasCalculator.getBlockAccessListItemCost()).thenReturn(2000L);
    final PartialBlockAccessView partial = partialOneAccountOneSlot(0, testAddress(1), 1L);
    final BlockAccessList.BlockAccessListBuilder builder = BlockAccessList.builder();
    builder.apply(partial);
    final BlockAccessList expectedBal = builder.build();
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .gasLimit(6000L)
            .balHash(BodyValidation.balHash(expectedBal))
            .buildHeader();

    final AtomicInteger txCalls = new AtomicInteger(0);
    final AbstractBlockProcessor processor =
        new BalStubBlockProcessor(
            transactionProcessor,
            transactionReceiptFactory,
            BlockHeader::getCoinbase,
            protocolSchedule,
            BalConfiguration.DEFAULT,
            loc -> {
              txCalls.incrementAndGet();
              assertThat(loc).isZero();
              return TransactionProcessingResult.successful(
                  List.of(),
                  1000L,
                  0L,
                  Bytes.EMPTY,
                  Optional.of(partial),
                  ValidationResult.valid());
            });

    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(blockWithTxs(header, 1, 5_000L))
                .blockAccessList(Optional.empty())
                .build());

    assertThat(result.isSuccessful()).isTrue();
    assertThat(txCalls).hasValue(1);
    assertThat(result.getYield().flatMap(y -> y.getBlockAccessList()))
        .isPresent()
        .get()
        .satisfies(
            bal ->
                assertThat(BodyValidation.balHash(bal))
                    .isEqualTo(header.getBalHash().orElseThrow()));
  }

  @Test
  void overBudgetBalFailsAfterAllTransactionsAreProcessed() {
    lenient().when(gasCalculator.getBlockAccessListItemCost()).thenReturn(2000L);
    final long gasLimit = 16_000L;
    final int maxItems = 8;
    assertThat(gasLimit / 2000L).isEqualTo(maxItems);

    final BlockHeader header =
        new BlockHeaderTestFixture()
            .gasLimit(gasLimit)
            .balHash(Hash.fromHexString("ab".repeat(32)))
            .buildHeader();

    final AtomicInteger txCalls = new AtomicInteger(0);
    final IntFunction<PartialBlockAccessView> partialForIndex =
        loc -> partialOneAccountOneSlot(loc, testAddress(loc + 1L), loc * 100L + 1L);

    final AbstractBlockProcessor processor =
        new BalStubBlockProcessor(
            transactionProcessor,
            transactionReceiptFactory,
            BlockHeader::getCoinbase,
            protocolSchedule,
            BalConfiguration.DEFAULT,
            loc -> {
              txCalls.incrementAndGet();
              return TransactionProcessingResult.successful(
                  List.of(),
                  1000L,
                  0L,
                  Bytes.EMPTY,
                  Optional.of(partialForIndex.apply(loc)),
                  ValidationResult.valid());
            });

    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(blockWithTxs(header, 6, 2000L))
                .blockAccessList(Optional.empty())
                .build());

    assertThat(result.isSuccessful()).isFalse();
    assertThat(result.errorMessage.orElse("")).contains("Block access list size exceeds maximum");
    assertThat(txCalls).hasValue(6);
  }

  @Test
  void afterBuildFailsWhenHeaderBalHashDoesNotMatchConstructedBal() {
    lenient().when(gasCalculator.getBlockAccessListItemCost()).thenReturn(2000L);
    final PartialBlockAccessView partial = partialOneAccountOneSlot(0, testAddress(1), 1L);
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .gasLimit(30_000_000L)
            .balHash(Hash.fromHexString("cd".repeat(32)))
            .buildHeader();

    final AbstractBlockProcessor processor =
        new BalStubBlockProcessor(
            transactionProcessor,
            transactionReceiptFactory,
            BlockHeader::getCoinbase,
            protocolSchedule,
            BalConfiguration.DEFAULT,
            loc ->
                TransactionProcessingResult.successful(
                    List.of(),
                    1000L,
                    0L,
                    Bytes.EMPTY,
                    Optional.of(partial),
                    ValidationResult.valid()));

    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(blockWithTxs(header, 1, 500_000L))
                .blockAccessList(Optional.empty())
                .build());

    assertThat(result.isSuccessful()).isFalse();
    assertThat(result.errorMessage.orElse("")).contains("hash mismatch");
  }

  @ParameterizedTest(name = "supplied reward balance: {0}")
  @ValueSource(strings = {"missing", "incorrect", "correct"})
  void validatesSuppliedRewardBalanceAgainstExecution(final String suppliedReward) {
    final Address beneficiary = testAddress(42);
    final Wei reward = Wei.of(100);
    lenient()
        .when(protocolSpec.getBlockRewardProcessor())
        .thenReturn(BlockRewardProcessor.of(reward));
    lenient().when(gasCalculator.getBlockAccessListItemCost()).thenReturn(2000L);

    // A malicious proposer can make the header hash agree with the supplied but incorrect BAL.
    // Validation must still reject it when execution reconstructs the actual reward balance.
    final BlockAccessList.BlockAccessListBuilder suppliedBuilder = BlockAccessList.builder();
    if (!suppliedReward.equals("missing")) {
      final PartialBlockAccessView.PartialBlockAccessViewBuilder view =
          new PartialBlockAccessView.PartialBlockAccessViewBuilder().withTxIndex(1);
      view.getOrCreateAccountBuilder(beneficiary)
          .withPostBalance(suppliedReward.equals("correct") ? reward : Wei.of(99));
      suppliedBuilder.apply(view.build());
    }
    final BlockAccessList supplied = suppliedBuilder.build();
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .coinbase(beneficiary)
            .gasLimit(30_000_000L)
            .balHash(BodyValidation.balHash(supplied))
            .buildHeader();
    final AbstractBlockProcessor processor =
        new BalStubBlockProcessor(
            transactionProcessor,
            transactionReceiptFactory,
            BlockHeader::getCoinbase,
            protocolSchedule,
            BalConfiguration.DEFAULT,
            __ -> {
              throw new AssertionError("no transactions expected");
            });

    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(blockWithTxs(header, 0, 0))
                .blockAccessList(Optional.of(supplied))
                .build());

    if (suppliedReward.equals("correct")) {
      assertThat(result.isSuccessful()).isTrue();
    } else {
      assertThat(result.isSuccessful()).isFalse();
      assertThat(result.errorMessage.orElse("")).contains("hash mismatch");
    }
  }

  private static Address testAddress(final long suffix) {
    return Address.fromHexString(String.format("0x%040x", suffix));
  }

  private static PartialBlockAccessView partialOneAccountOneSlot(
      final int txIndex, final Address addr, final long slotBase) {
    final PartialBlockAccessView.PartialBlockAccessViewBuilder builder =
        new PartialBlockAccessView.PartialBlockAccessViewBuilder().withTxIndex(txIndex);
    builder
        .getOrCreateAccountBuilder(addr)
        .addStorageChange(new StorageSlotKey(UInt256.valueOf(slotBase)), null, UInt256.ZERO);
    return builder.build();
  }

  private static Block blockWithTxs(
      final BlockHeader header, final int txCount, final long txGasLimit) {
    final Transaction tx = mock(Transaction.class);
    lenient().when(tx.getGasLimit()).thenReturn(txGasLimit);
    lenient().when(tx.getHash()).thenReturn(Hash.EMPTY);
    lenient().when(tx.getType()).thenReturn(TransactionType.FRONTIER);
    lenient().when(tx.getVersionedHashes()).thenReturn(Optional.empty());
    lenient().when(tx.getAccessList()).thenReturn(Optional.empty());
    final List<Transaction> txs = new ArrayList<>();
    for (int i = 0; i < txCount; i++) {
      txs.add(tx);
    }
    return new Block(header, new BlockBody(txs, emptyList(), Optional.empty()));
  }

  private static final class BalStubBlockProcessor extends AbstractBlockProcessor {

    private final IntFunction<TransactionProcessingResult> resultByTxIndex;

    BalStubBlockProcessor(
        final MainnetTransactionProcessor transactionProcessor,
        final TransactionReceiptFactory transactionReceiptFactory,
        final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
        final ProtocolSchedule protocolSchedule,
        final BalConfiguration balConfiguration,
        final IntFunction<TransactionProcessingResult> resultByTxIndex) {
      super(
          transactionProcessor,
          transactionReceiptFactory,
          miningBeneficiaryCalculator,
          protocolSchedule,
          balConfiguration);
      this.resultByTxIndex = resultByTxIndex;
    }

    @Override
    protected TransactionProcessingResult processTransaction(
        final Optional<ParallelBlockTransactionProcessor> parallelProcessor,
        final BlockProcessingContext blockProcessingContext,
        final WorldUpdater transactionUpdater,
        final Wei blobGasPrice,
        final Address miningBeneficiary,
        final Transaction transaction,
        final int location,
        final BlockHashLookup blockHashLookup,
        final Optional<AccessLocationTracker> accessLocationTracker) {
      return resultByTxIndex.apply(location);
    }
  }
}
