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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListFactory;
import org.hyperledger.besu.ethereum.mainnet.blockhash.FrontierPreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.blockhash.PreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.StateRootCommitterFactory;
import org.hyperledger.besu.ethereum.referencetests.ReferenceTestWorldState;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.ServiceManager;
import org.hyperledger.besu.plugin.services.BlockImportTracerProvider;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
abstract class AbstractBlockProcessorTest {

  @Mock private ProtocolContext protocolContext;
  @Mock private MutableBlockchain blockchain;
  @Mock private MainnetTransactionProcessor transactionProcessor;
  @Mock private AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory;
  @Mock private ProtocolSchedule protocolSchedule;
  @Mock private ProtocolSpec protocolSpec;
  @Mock private WithdrawalsProcessor withdrawalsProcessor;
  @Mock private BlockRewardProcessor blockRewardProcessor;

  final MutableWorldState worldState = ReferenceTestWorldState.create(emptyMap());
  private TestBlockProcessor blockProcessor;

  @BeforeEach
  void baseSetup() {
    lenient().when(protocolContext.getBlockchain()).thenReturn(blockchain);
    lenient().when(protocolSchedule.getByBlockHeader(any())).thenReturn(protocolSpec);
    // Reject at the reward step so processBlock stops right after withdrawals; these tests only
    // care about withdrawal handling, not the BAL / state-root steps that follow.
    lenient()
        .when(blockRewardProcessor.rewardBeneficiaries(any(), any(), any(), any(), any(), any()))
        .thenReturn(false);
    lenient().when(protocolSpec.getBlockRewardProcessor()).thenReturn(blockRewardProcessor);
    lenient()
        .when(protocolSpec.getPreExecutionProcessor())
        .thenReturn(new FrontierPreExecutionProcessor());
    lenient()
        .when(protocolSpec.getStateRootCommitterFactory())
        .thenReturn(new StateRootCommitterFactory(BalConfiguration.DISABLED));
    blockProcessor =
        new TestBlockProcessor(
            transactionProcessor,
            transactionReceiptFactory,
            BlockHeader::getCoinbase,
            protocolSchedule,
            BalConfiguration.DEFAULT);
  }

  @Test
  void withProcessorAndEmptyWithdrawals_WithdrawalsAreNotProcessed() {
    when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.empty());
    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .build());
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
  }

  @Test
  void withNoProcessorAndEmptyWithdrawals_WithdrawalsAreNotProcessed() {
    when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.empty());
    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .build());
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
  }

  @Test
  void blockTracerFromContextIsUsedInsteadOfBlockImportTracer() {
    final BlockAwareOperationTracer blockTracer = mock(BlockAwareOperationTracer.class);

    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .sequentialExecutionRequested(true)
            .blockTracer(blockTracer)
            .build());

    verify(blockTracer).traceStartBlock(any(), any(BlockHeader.class), any(Address.class));
    verify(protocolContext, never()).getPluginServiceManager();
  }

  @Test
  void blockImportTracerIsUsedWithoutBlockTracerInContext() {
    final BlockAwareOperationTracer importTracer = mock(BlockAwareOperationTracer.class);
    final ServiceManager serviceManager = mock(ServiceManager.class);
    final BlockImportTracerProvider provider = header -> importTracer;
    when(protocolContext.getPluginServiceManager()).thenReturn(serviceManager);
    when(serviceManager.getService(BlockImportTracerProvider.class))
        .thenReturn(Optional.of(provider));

    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .build());

    verify(importTracer).traceStartBlock(any(), any(BlockHeader.class), any(Address.class));
  }

  @Test
  void blockAccessListFactoryFromContextIsUsedWhenTheForkHasNone() {
    // The fork defines no block access list factory (the mocked spec returns empty).
    final BlockAccessListFactory blockAccessListFactory = spy(new BlockAccessListFactory());

    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .blockAccessListFactoryProvider(spec -> Optional.of(blockAccessListFactory))
            .build());

    verify(blockAccessListFactory).newBlockAccessListBuilder();
  }

  @Test
  void withProcessorAndWithdrawals_WithdrawalsAreProcessed() {
    when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.of(withdrawalsProcessor));
    final List<Withdrawal> withdrawals =
        List.of(new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE));
    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(withdrawals))
            .blockAccessList(Optional.empty())
            .build());
    verify(withdrawalsProcessor).processWithdrawals(eq(withdrawals), any(), any(), any());
  }

  @Test
  void withNoProcessorAndWithdrawals_WithdrawalsAreNotProcessed() {
    when(protocolSpec.getWithdrawalsProcessor()).thenReturn(Optional.empty());

    final List<Withdrawal> withdrawals =
        List.of(new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE));
    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(worldState)
            .block(testBlockBuilder(withdrawals))
            .blockAccessList(Optional.empty())
            .build());
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
  }

  @Test
  void preExecutionSystemCallsEndAtATransactionBoundary() {
    // A parallel transaction is imported straight into the block updater's pending state. An
    // account a system call left tracked there would be committed again after the import and
    // write the system call's storage back over the transaction's.
    final MutableWorldState trackedWorldState = mock(MutableWorldState.class);
    final WorldUpdater blockUpdater = mock(WorldUpdater.class);
    lenient().when(trackedWorldState.updater()).thenReturn(blockUpdater);
    final PreExecutionProcessor preExecutionProcessor = mock(PreExecutionProcessor.class);
    when(protocolSpec.getPreExecutionProcessor()).thenReturn(preExecutionProcessor);

    blockProcessor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(protocolContext)
            .worldState(trackedWorldState)
            .block(testBlockBuilder(emptyList()))
            .blockAccessList(Optional.empty())
            .sequentialExecutionRequested(true)
            .build());

    final InOrder inOrder = inOrder(preExecutionProcessor, blockUpdater);
    inOrder.verify(preExecutionProcessor).process(any(), any());
    inOrder.verify(blockUpdater).markTransactionBoundary();
  }

  @Test
  void hasAvailableBlockBudget_delegates2DCheckToStrategy() {
    // EIP-8037: hasAvailableBlockBudget must delegate to
    // BlockGasAccountingStrategy.hasBlockCapacity so that block import uses the same 2D headroom
    // logic as block building.
    final long blockGasLimit = 100_000L;
    final BlockHeader header = new BlockHeaderTestFixture().gasLimit(blockGasLimit).buildHeader();
    final Transaction tx = mock(Transaction.class);
    when(tx.getType()).thenReturn(org.hyperledger.besu.datatypes.TransactionType.EIP1559);
    when(tx.getGasLimit()).thenReturn(50_000L);
    when(tx.getHash()).thenReturn(Hash.fromHexStringLenient("0x1234"));

    final GasCalculator gasCalculator = mock(GasCalculator.class);
    final StateGasCostCalculator stateGasCalc = mock(StateGasCostCalculator.class);
    when(gasCalculator.stateGasCostCalculator()).thenReturn(stateGasCalc);
    when(stateGasCalc.transactionExecutionGasLimit()).thenReturn(Long.MAX_VALUE);
    when(protocolSpec.getGasCalculator()).thenReturn(gasCalculator);

    // Execution=60k, State=40k. Per-dimension: worstCaseExecution = min(MAX, 50k) = 50k.
    // executionAvailable = 100k - 60k = 40k. 50k > 40k → fails AMSTERDAM per-dimension check.
    when(protocolSpec.getBlockGasAccountingStrategy())
        .thenReturn(BlockGasAccountingStrategy.AMSTERDAM);
    assertThat(blockProcessor.hasAvailableBlockBudget(header, tx, 60_000L, 40_000L, protocolSpec))
        .isFalse();

    // txGasLimit=40k: worstCaseExecution=40k <= 40k, worstCaseState=40k <= 60k → passes AMSTERDAM.
    when(tx.getGasLimit()).thenReturn(40_000L);
    assertThat(blockProcessor.hasAvailableBlockBudget(header, tx, 60_000L, 40_000L, protocolSpec))
        .isTrue();

    // Same scenario with FRONTIER (1D check, only execution): 40k <= 100k-60k=40k → passes
    when(protocolSpec.getBlockGasAccountingStrategy())
        .thenReturn(BlockGasAccountingStrategy.FRONTIER);
    assertThat(blockProcessor.hasAvailableBlockBudget(header, tx, 60_000L, 40_000L, protocolSpec))
        .isTrue();
  }

  /**
   * EIP-8141: block import reports a frame transaction's first failure in the reference
   * implementation's order. Its static rules, the proof frames' included, come before the block
   * capacity, and the capacity comes before its fee budget.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("frameTransactionsOverTheBlockCapacity")
  void frameTransactionFailuresAreReportedInTheReferenceOrder(
      final String name, final Transaction transaction, final String expectedError) {
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    final StateGasCostCalculator stateGasCalc = mock(StateGasCostCalculator.class);
    lenient().when(gasCalculator.stateGasCostCalculator()).thenReturn(stateGasCalc);
    lenient().when(stateGasCalc.transactionExecutionGasLimit()).thenReturn(Long.MAX_VALUE);
    lenient().when(protocolSpec.getGasCalculator()).thenReturn(gasCalculator);
    lenient()
        .when(protocolSpec.getBlockGasAccountingStrategy())
        .thenReturn(BlockGasAccountingStrategy.AMSTERDAM);
    when(protocolSpec.getTransactionValidatorFactory())
        .thenReturn(
            new TransactionValidatorFactory(
                gasCalculator,
                GasLimitCalculator.constant(),
                FeeMarket.london(0L),
                false,
                ChainId.of(1),
                Set.of(TransactionType.FRAME),
                Integer.MAX_VALUE));
    final Block block =
        new Block(
            new BlockHeaderTestFixture().gasLimit(20_000L).baseFeePerGas(Wei.of(7)).buildHeader(),
            new BlockBody(List.of(transaction), emptyList()));

    final BlockProcessingResult result =
        blockProcessor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(protocolContext)
                .worldState(worldState)
                .block(block)
                .blockAccessList(Optional.empty())
                .sequentialExecutionRequested(true)
                .build());

    assertThat(result.errorMessage).hasValueSatisfying(m -> assertThat(m).contains(expectedError));
    verifyNoInteractions(transactionProcessor);
  }

  private static Stream<Arguments> frameTransactionsOverTheBlockCapacity() {
    final Bytes32 key = Bytes32.leftPad(Bytes.of(1));
    final Bytes proof = Bytes.wrap(new byte[ProofFrames.SECP256K1_PROOF_SIZE]);
    final Frame proofFrame =
        proofFrame(
            Address.SECP256K1_VERIFIER,
            ProofFrames.proofData(key, Bytes32.ZERO, ProofFrames.SECP256K1_PROOF_SIZE));
    // The nonce passes through the block body encoding, where 2^64-1 is a valid uint64.
    final Transaction nonceOverflow =
        TransactionDecoder.decodeOpaqueBytes(
            TransactionEncoder.encodeOpaqueBytes(
                overTheBlockCapacity(Account.MAX_NONCE, List.of(), List.of()),
                EncodingContext.BLOCK_BODY),
            EncodingContext.BLOCK_BODY);
    return Stream.of(
        Arguments.of(
            "block capacity before the fee budget",
            overTheBlockCapacity(0, List.of(), List.of()),
            BlockProcessingResult.INSUFFICIENT_BLOCK_GAS.errorMessage.orElseThrow()),
        Arguments.of(
            "nonce overflow before the block capacity",
            nonceOverflow,
            "Nonce must be less than 2^64-1"),
        Arguments.of(
            "proof count before the block capacity",
            overTheBlockCapacity(0, List.of(proofFrame), List.of()),
            "proof count 0 does not match proof frame count 1"),
        Arguments.of(
            "proof frame target before the block capacity",
            overTheBlockCapacity(
                0, List.of(proofFrame(Address.ZERO, proofFrame.data())), List.of(proof)),
            "proof frame 0 has no target"),
        Arguments.of(
            "proof frame data length before the block capacity",
            overTheBlockCapacity(
                0,
                List.of(proofFrame(Address.SECP256K1_VERIFIER, proofFrame.claim())),
                List.of(proof)),
            "proof frame 0 data length 64 is not 68"),
        Arguments.of(
            "proof frame key before the block capacity",
            overTheBlockCapacity(
                0,
                List.of(
                    proofFrame(
                        Address.SECP256K1_VERIFIER,
                        ProofFrames.proofData(
                            Bytes32.ZERO, Bytes32.ZERO, ProofFrames.SECP256K1_PROOF_SIZE))),
                List.of(proof)),
            "proof frame 0 has a zero key"),
        Arguments.of(
            "proof length before the block capacity",
            overTheBlockCapacity(0, List.of(proofFrame), List.of(proof.slice(1))),
            "proof 0 length 64 does not match declared length 65"));
  }

  /**
   * A frame transaction behind the given proof frames, whose zero fee budget is short of any base
   * fee and whose last frame's gas exceeds the block's.
   */
  private static Transaction overTheBlockCapacity(
      final long nonce, final List<Frame> proofFrames, final List<Bytes> proofs) {
    final List<Frame> frames = new ArrayList<>(proofFrames);
    frames.add(
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            50_000L,
            0L,
            Wei.ZERO,
            Bytes.EMPTY));
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(nonce)
        .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
        .frames(frames)
        .proofs(proofs)
        .maxPriorityFeePerGas(Wei.ZERO)
        .maxFee(Wei.ZERO)
        .build();
  }

  private static Frame proofFrame(final Address target, final Bytes data) {
    return new Frame(Frame.MODE_PROOF, 0, Optional.of(target), 3_100L, 0L, Wei.ZERO, data);
  }

  private static class TestBlockProcessor extends AbstractBlockProcessor {

    protected TestBlockProcessor(
        final MainnetTransactionProcessor transactionProcessor,
        final TransactionReceiptFactory transactionReceiptFactory,
        final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
        final ProtocolSchedule protocolSchedule,
        final BalConfiguration balConfiguration) {
      super(
          transactionProcessor,
          transactionReceiptFactory,
          miningBeneficiaryCalculator,
          protocolSchedule,
          balConfiguration);
    }
  }

  Block testBlockBuilder(final List<Withdrawal> withdrawals) {
    return new Block(
        new BlockHeaderTestFixture()
            .transactionsRoot(Hash.EMPTY_LIST_HASH)
            .ommersHash(Hash.EMPTY_LIST_HASH)
            .buildHeader(),
        new BlockBody(emptyList(), emptyList(), Optional.ofNullable(withdrawals)));
  }
}
