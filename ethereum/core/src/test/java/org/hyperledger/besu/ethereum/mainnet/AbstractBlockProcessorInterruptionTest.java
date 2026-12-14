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
package org.hyperledger.besu.ethereum.mainnet;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.BlockValidationResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.blockhash.FrontierPreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.blockhash.PreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessorCoordinator;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.StateRootCommitterFactory;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.referencetests.ReferenceTestWorldState;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.internal.EvmInterruptedException;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;
import java.util.function.IntFunction;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * An EVM execution aborted by the kill switch says nothing about the block being processed: block
 * processing must fail as a local failure, so the block is neither recorded as bad nor reported
 * invalid, whether the interruption hits a transaction or a system call.
 */
@ExtendWith(MockitoExtension.class)
class AbstractBlockProcessorInterruptionTest {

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
    final StateGasCostCalculator stateGasCalc = mock(StateGasCostCalculator.class);
    lenient().when(gasCalculator.stateGasCostCalculator()).thenReturn(stateGasCalc);
    lenient().when(stateGasCalc.transactionExecutionGasLimit()).thenReturn(Long.MAX_VALUE);
    lenient().when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.empty());
    lenient().when(protocolSpec.getRequestProcessorCoordinator()).thenReturn(Optional.empty());
  }

  @Test
  void interruptedTransactionIsALocalFailure() {
    final BlockProcessingResult result =
        processBlockWithOneTransaction(
            TransactionProcessingResult.invalid(
                ValidationResult.invalid(TransactionInvalidReason.EXECUTION_INTERRUPTED)));
    final boolean interruptRestored = Thread.interrupted();

    assertThat(result.isFailed()).isTrue();
    assertThat(result.isLocalFailure()).isTrue();
    assertThat(result.causedBy()).containsInstanceOf(EvmInterruptedException.class);
    assertThat(interruptRestored).isTrue();
  }

  @Test
  void invalidTransactionIsNotALocalFailure() {
    final BlockProcessingResult result =
        processBlockWithOneTransaction(
            TransactionProcessingResult.invalid(
                ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW)));

    assertThat(result.isFailed()).isTrue();
    assertThat(result.isLocalFailure()).isFalse();
  }

  @Test
  void interruptedRequestSystemCallIsALocalFailure() {
    final RequestProcessorCoordinator requestProcessor = mock(RequestProcessorCoordinator.class);
    when(requestProcessor.process(any(), any()))
        .thenThrow(new EvmInterruptedException("EVM execution cancelled by thread interrupt"));
    when(protocolSpec.getRequestProcessorCoordinator()).thenReturn(Optional.of(requestProcessor));

    final BlockProcessingResult result = processEmptyBlock();
    final boolean interruptRestored = Thread.interrupted();

    assertThat(result.isFailed()).isTrue();
    assertThat(result.isLocalFailure()).isTrue();
    assertThat(interruptRestored).isTrue();
  }

  @Test
  void interruptedPreExecutionSystemCallIsALocalFailure() {
    final PreExecutionProcessor preExecutionProcessor = mock(PreExecutionProcessor.class);
    when(preExecutionProcessor.process(any(), any()))
        .thenThrow(new EvmInterruptedException("EVM execution cancelled by thread interrupt"));
    when(protocolSpec.getPreExecutionProcessor()).thenReturn(preExecutionProcessor);

    final BlockProcessingResult result = processEmptyBlock();
    final boolean interruptRestored = Thread.interrupted();

    assertThat(result.isFailed()).isTrue();
    assertThat(result.isLocalFailure()).isTrue();
    assertThat(interruptRestored).isTrue();
  }

  private BlockProcessingResult processEmptyBlock() {
    return processor(
            __ -> {
              throw new AssertionError("the block has no transactions");
            })
        .processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(
                    new Block(
                        new BlockHeaderTestFixture().buildHeader(),
                        new BlockBody(emptyList(), emptyList(), Optional.empty())))
                .blockAccessList(Optional.empty())
                .sequentialExecutionRequested(true)
                .build());
  }

  @Test
  void evmInterruptedExceptionIsALocalFailureWhereverItSurfaces() {
    final EvmInterruptedException interrupted = new EvmInterruptedException("interrupted");

    assertThat(BlockValidationResult.isLocalFailure(interrupted)).isTrue();
    assertThat(BlockValidationResult.isLocalFailure(new RuntimeException(interrupted))).isTrue();
  }

  private BlockProcessingResult processBlockWithOneTransaction(
      final TransactionProcessingResult transactionResult) {
    final Transaction tx = mock(Transaction.class);
    lenient().when(tx.getGasLimit()).thenReturn(21_000L);
    lenient().when(tx.getHash()).thenReturn(Hash.EMPTY);
    lenient().when(tx.getType()).thenReturn(TransactionType.FRONTIER);
    lenient().when(tx.getVersionedHashes()).thenReturn(Optional.empty());
    lenient().when(tx.getAccessList()).thenReturn(Optional.empty());
    final BlockHeader header = new BlockHeaderTestFixture().gasLimit(30_000_000L).buildHeader();

    return processor(__ -> transactionResult)
        .processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(new Block(header, new BlockBody(List.of(tx), emptyList(), Optional.empty())))
                .blockAccessList(Optional.empty())
                .sequentialExecutionRequested(true)
                .build());
  }

  private AbstractBlockProcessor processor(
      final IntFunction<TransactionProcessingResult> resultByTxIndex) {
    return new StubBlockProcessor(
        transactionProcessor,
        transactionReceiptFactory,
        BlockHeader::getCoinbase,
        protocolSchedule,
        BalConfiguration.DEFAULT,
        resultByTxIndex);
  }

  private static final class StubBlockProcessor extends AbstractBlockProcessor {

    private final IntFunction<TransactionProcessingResult> resultByTxIndex;

    StubBlockProcessor(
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
