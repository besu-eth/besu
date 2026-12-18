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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.AccountChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotRead;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.StorageChange;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.mainnet.systemcall.SystemCallNoCodeAtAddressException;
import org.hyperledger.besu.ethereum.mainnet.systemcall.SystemCallProcessor;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.precompile.MainnetPrecompiledContracts;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.processor.AbstractMessageProcessor;
import org.hyperledger.besu.evm.processor.MessageCallProcessor;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

public class MainnetBlockContextProcessorTest {
  // The EIP-4788 beacon roots address. It is not a precompile, so the tests can call real ones.
  private static final Address CALL_ADDRESS =
      Address.fromHexString("0x000F3df6D732807Ef1319fB7B8bB8522d0Beac02");
  private static final Bytes EXPECTED_OUTPUT = Bytes.fromHexString("0x01");
  private static final Address DELEGATION_TARGET = Address.fromHexString("0x1234");
  private static final Address SYSTEM_ADDRESS =
      Address.fromHexString("0xfffffffffffffffffffffffffffffffffffffffe");
  private static final Address COINBASE = Address.fromHexString("0xc0ffee");
  // On a PoA network the beneficiary can differ from the header coinbase
  private static final Address MINING_BENEFICIARY =
      Address.fromHexString("0x2adc25665018aa1fe0e6bc666dac8fc2697ff9ba");
  // PUSH1 1 PUSH1 0 SSTORE PUSH1 1 PUSH1 0 MSTORE8 PUSH1 1 PUSH1 0 RETURN
  private static final Bytes STORE_AND_RETURN_ONE =
      Bytes.fromHexString("0x6001600055600160005360016000f3");
  private static final long COLD_ACCOUNT_ACCESS_COST = 2600L;
  private static final long WARM_STORAGE_READ_COST = 100L;
  private static final Address CALL_TARGET = Address.fromHexString("0x1234");
  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 PUSH2 0x1234 PUSH2 0x2710 CALL POP STOP
  private static final String ZERO_VALUE_CALL_TO_0X1234 = "0x5f5f5f5f5f611234612710f15000";
  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH2 0x1234 PUSH2 0x2710 STATICCALL POP STOP
  private static final String STATICCALL_TO_0X1234 = "0x5f5f5f5f611234612710fa5000";
  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 PUSH1 0x01 PUSH2 0x2710 CALL POP STOP (ecrecover precompile)
  private static final String ZERO_VALUE_CALL_TO_ECRECOVER = "0x5f5f5f5f5f6001612710f15000";
  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH1 0x01 PUSH2 0x1234 PUSH2 0x2710 CALL POP STOP
  private static final String ONE_WEI_CALL_TO_0X1234 = "0x5f5f5f5f6001611234612710f15000";
  private ProcessableBlockHeader mockBlockHeader;
  private MainnetTransactionProcessor mockTransactionProcessor;
  private BlockHashLookup mockBlockHashLookup;
  private AbstractMessageProcessor mockMessageCallProcessor;
  private GasCalculator mockGasCalculator;

  @BeforeEach
  public void setUp() {
    mockBlockHeader = mock(ProcessableBlockHeader.class);
    when(mockBlockHeader.getCoinbase()).thenReturn(COINBASE);
    mockTransactionProcessor = mock(MainnetTransactionProcessor.class);
    mockMessageCallProcessor = mock(MessageCallProcessor.class);
    mockBlockHashLookup = mock(BlockHashLookup.class);
    when(mockTransactionProcessor.getMessageProcessor(any())).thenReturn(mockMessageCallProcessor);
    when(mockMessageCallProcessor.getOrCreateCachedJumpDest(any(), any()))
        .thenReturn(Code.EMPTY_CODE);
    mockGasCalculator = mock(GasCalculator.class);
    when(mockGasCalculator.stateGasCostCalculator()).thenReturn(StateGasCostCalculator.NONE);
    when(mockTransactionProcessor.getGasCalculator()).thenReturn(mockGasCalculator);
  }

  @Test
  void shouldProcessSuccessfully() {
    doAnswer(
            invocation -> {
              MessageFrame messageFrame = invocation.getArgument(0);
              messageFrame.setOutputData(EXPECTED_OUTPUT);
              messageFrame.getMessageFrameStack().pop();
              messageFrame.setState(MessageFrame.State.COMPLETED_SUCCESS);
              return null;
            })
        .when(mockMessageCallProcessor)
        .process(any());
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS);
    Bytes actualOutput = processSystemCall(worldState);
    assertThat(actualOutput).isEqualTo(EXPECTED_OUTPUT);
  }

  @Test
  void shouldThrowExceptionOnFailedExecution() {
    doAnswer(
            invocation -> {
              MessageFrame messageFrame = invocation.getArgument(0);
              messageFrame.getMessageFrameStack().pop();
              messageFrame.setState(MessageFrame.State.COMPLETED_FAILED);
              return null;
            })
        .when(mockMessageCallProcessor)
        .process(any());
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS);
    var exception = assertThrows(RuntimeException.class, () -> processSystemCall(worldState));
    assertThat(exception.getMessage()).isEqualTo("System call did not execute to completion");
  }

  @Test
  void shouldThrowExceptionOnFailedExecutionWithHaltReason() {
    doAnswer(
            invocation -> {
              MessageFrame messageFrame = invocation.getArgument(0);
              messageFrame.getMessageFrameStack().pop();
              messageFrame.setState(MessageFrame.State.COMPLETED_FAILED);
              messageFrame.setExceptionalHaltReason(
                  Optional.of(ExceptionalHaltReason.INSUFFICIENT_STACK_ITEMS));
              return null;
            })
        .when(mockMessageCallProcessor)
        .process(any());
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS);
    var exception = assertThrows(RuntimeException.class, () -> processSystemCall(worldState));
    assertThat(exception.getMessage()).isEqualTo("System call halted: Stack underflow");
  }

  @Test
  void shouldThrowExceptionIfSystemCallAddressDoesNotExist() {
    final MutableWorldState worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    var exception =
        assertThrows(SystemCallNoCodeAtAddressException.class, () -> processSystemCall(worldState));
    assertThat(exception.getMessage())
        .isEqualTo("Invalid system call, no code at address " + CALL_ADDRESS);
  }

  @Test
  void shouldThrowExceptionIfSystemCallHasNoCode() {
    Bytes code = Bytes.EMPTY;
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS, code);
    var exception =
        assertThrows(SystemCallNoCodeAtAddressException.class, () -> processSystemCall(worldState));
    assertThat(exception.getMessage())
        .isEqualTo("Invalid system call, no code at address " + CALL_ADDRESS);
  }

  @Test
  void systemCallUsesNoTracingWhenBlockAwareTracerDoesNotOptIn() {
    // A tracer that does NOT override isSystemCallTracingEnabled() (defaults to false)
    BlockAwareOperationTracer tracer = mock(BlockAwareOperationTracer.class);
    when(tracer.isSystemCallTracingEnabled()).thenReturn(false);
    successfulProcess();
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS);

    processSystemCallWithTracer(worldState, tracer);

    ArgumentCaptor<MessageFrame> frameCaptor = ArgumentCaptor.forClass(MessageFrame.class);
    verify(mockMessageCallProcessor).process(frameCaptor.capture());
    assertThat(frameCaptor.getValue().getOperationTracer()).isSameAs(OperationTracer.NO_TRACING);
  }

  @Test
  void systemCallUsesContextTracerWhenBlockAwareTracerOptsIn() {
    // A tracer that DOES override isSystemCallTracingEnabled() to return true
    BlockAwareOperationTracer tracer = mock(BlockAwareOperationTracer.class);
    when(tracer.isEnabled()).thenReturn(true);
    when(tracer.isSystemCallTracingEnabled()).thenReturn(true);
    successfulProcess();
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS);

    processSystemCallWithTracer(worldState, tracer);

    ArgumentCaptor<MessageFrame> frameCaptor = ArgumentCaptor.forClass(MessageFrame.class);
    verify(mockMessageCallProcessor).process(frameCaptor.capture());
    assertThat(frameCaptor.getValue().getOperationTracer()).isSameAs(tracer);
  }

  @Test
  void systemCallDoesNotTraceDisabledTracerThatOptsIn() {
    useRealMessageCallProcessor();
    BlockAwareOperationTracer tracer = mock(BlockAwareOperationTracer.class);
    when(tracer.isEnabled()).thenReturn(false);
    when(tracer.isSystemCallTracingEnabled()).thenReturn(true);
    // PUSH1 1 PUSH1 0 SSTORE STOP
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString("0x600160005500"));

    processSystemCallWithTracer(worldState, tracer);

    verify(tracer, never()).traceContextEnter(any());
    verify(tracer, never()).traceContextExit(any());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // PUSH1 1 PUSH1 0 SSTORE INVALID
        "0x6001600055fe",
        // PUSH1 1 PUSH1 0 SSTORE PUSH1 0 PUSH1 0 REVERT
        "0x600160005560006000fd"
      })
  void uncheckedSystemCallFailureDropsWritesButKeepsReads(final String code) {
    useRealMessageCallProcessor();
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS, Bytes.fromHexString(code));
    final BlockAccessListBuilder balBuilder = BlockAccessList.builder();

    processUncheckedSystemCall(worldState, balBuilder);

    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ZERO);
    final AccountChanges accountChanges = accountChanges(balBuilder);
    assertThat(accountChanges.storageChanges()).isEmpty();
    assertThat(accountChanges.storageReads())
        .containsExactly(new SlotRead(new StorageSlotKey(UInt256.ZERO)));
  }

  @Test
  void uncheckedSystemCallSuccessCommitsWrites() {
    useRealMessageCallProcessor();
    // PUSH1 1 PUSH1 0 SSTORE STOP
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString("0x600160005500"));
    final BlockAccessListBuilder balBuilder = BlockAccessList.builder();

    processUncheckedSystemCall(worldState, balBuilder);

    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
    final AccountChanges accountChanges = accountChanges(balBuilder);
    assertThat(accountChanges.storageReads()).isEmpty();
    assertThat(accountChanges.storageChanges())
        .containsExactly(
            new SlotChanges(
                new StorageSlotKey(UInt256.ZERO), List.of(new StorageChange(0, UInt256.ONE))));
  }

  @Test
  void uncheckedSystemCallWithoutCodeStillTouchesAccount() {
    final MutableWorldState worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final BlockAccessListBuilder balBuilder = BlockAccessList.builder();

    processUncheckedSystemCall(worldState, balBuilder);

    final AccountChanges accountChanges = accountChanges(balBuilder);
    assertThat(accountChanges.hasAnyChange()).isFalse();
    assertThat(accountChanges.storageReads()).isEmpty();
  }

  @Test
  void checkedSystemCallFailureStillThrows() {
    useRealMessageCallProcessor();
    // PUSH1 1 PUSH1 0 SSTORE INVALID
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString("0x6001600055fe"));

    assertThrows(RuntimeException.class, () -> processSystemCall(worldState));
    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ZERO);
  }

  @ParameterizedTest
  @CsvSource({
    ZERO_VALUE_CALL_TO_0X1234 + ", 0x1234",
    STATICCALL_TO_0X1234 + ", 0x1234",
    ZERO_VALUE_CALL_TO_ECRECOVER + ", 0x01"
  })
  void systemCallLeavesNoEmptyAccountItCreated(final String code, final String target) {
    useRealMessageCallProcessor();
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS, Bytes.fromHexString(code));

    processSystemCall(worldState);

    assertThat(worldState.get(Address.fromHexString(target))).isNull();
  }

  @Test
  void systemCallKeepsAccountThatReceivedValue() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString(ONE_WEI_CALL_TO_0X1234), Wei.ONE);

    processSystemCall(worldState);

    assertThat(worldState.get(CALL_TARGET).getBalance()).isEqualTo(Wei.ONE);
    assertThat(worldState.get(CALL_ADDRESS).getBalance()).isEqualTo(Wei.ZERO);
  }

  @Test
  void systemCallKeepsEmptyAccountsThatExistedBefore() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString(ZERO_VALUE_CALL_TO_0X1234));
    final WorldUpdater updater = worldState.updater();
    updater.getOrCreate(SYSTEM_ADDRESS);
    updater.getOrCreate(CALL_TARGET);
    updater.commit();
    assertThat(worldState.get(SYSTEM_ADDRESS)).isNotNull();
    assertThat(worldState.get(CALL_TARGET)).isNotNull();

    processSystemCall(worldState);

    assertThat(worldState.get(SYSTEM_ADDRESS)).isNotNull();
    assertThat(worldState.get(CALL_TARGET)).isNotNull();
  }

  @Test
  void uncheckedSystemCallLeavesNoEmptyAccountAfterZeroValueCall() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString(ZERO_VALUE_CALL_TO_0X1234));
    final BlockAccessListBuilder balBuilder = BlockAccessList.builder();

    processUncheckedSystemCall(worldState, balBuilder);

    assertThat(worldState.get(CALL_TARGET)).isNull();
    final List<AccountChanges> accountChanges = balBuilder.build().accountChanges();
    assertThat(accountChanges)
        .extracting(AccountChanges::address)
        .containsExactlyInAnyOrder(CALL_ADDRESS, CALL_TARGET);
    assertThat(accountChanges).noneMatch(AccountChanges::hasAnyChange);
  }

  @Test
  void checkedSystemCallRunsDelegationTargetCode() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, delegationTo(DELEGATION_TARGET));
    setCode(worldState, DELEGATION_TARGET, STORE_AND_RETURN_ONE);

    assertThat(processSystemCall(worldState)).isEqualTo(Bytes.of(1));
    // The target's code runs against the storage of the delegating account.
    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
    assertThat(worldState.get(DELEGATION_TARGET).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void checkedSystemCallToDelegationWithoutTargetCodeReturnsEmptyOutput() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, delegationTo(DELEGATION_TARGET));

    assertThat(processSystemCall(worldState)).isEqualTo(Bytes.EMPTY);
  }

  @Test
  void checkedSystemCallDoesNotFollowDelegationBeforePrague() {
    useRealMessageCallProcessor(MainnetEVMs.cancun(EvmConfiguration.DEFAULT));
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, delegationTo(DELEGATION_TARGET));
    setCode(worldState, DELEGATION_TARGET, STORE_AND_RETURN_ONE);

    var exception = assertThrows(RuntimeException.class, () -> processSystemCall(worldState));
    assertThat(exception.getMessage()).isEqualTo("System call halted: Invalid opcode: 0xef");
  }

  @Test
  void uncheckedSystemCallRecordsDelegationTargetInBlockAccessList() {
    useRealMessageCallProcessor();
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, delegationTo(DELEGATION_TARGET));
    setCode(worldState, DELEGATION_TARGET, STORE_AND_RETURN_ONE);
    final BlockAccessListBuilder balBuilder = BlockAccessList.builder();

    processUncheckedSystemCall(worldState, balBuilder);

    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
    assertThat(balBuilder.build().accountChanges())
        .extracting(AccountChanges::address)
        .containsExactlyInAnyOrder(CALL_ADDRESS, DELEGATION_TARGET);
  }

  static Stream<Arguments> delegationTargetAccessCharges() {
    return Stream.of(
        Arguments.of(false, DELEGATION_TARGET, 0L),
        Arguments.of(false, SYSTEM_ADDRESS, 0L),
        Arguments.of(false, COINBASE, 0L),
        Arguments.of(true, DELEGATION_TARGET, COLD_ACCOUNT_ACCESS_COST),
        // The system frame has its sender warm, and from Amsterdam the block's coinbase too.
        Arguments.of(true, SYSTEM_ADDRESS, WARM_STORAGE_READ_COST),
        Arguments.of(true, COINBASE, WARM_STORAGE_READ_COST));
  }

  @ParameterizedTest
  @MethodSource("delegationTargetAccessCharges")
  void delegationTargetAccessIsChargedOnlyWhenStateGasIsActive(
      final boolean stateGasActive, final Address target, final long expectedCharge) {
    stubStateGas(stateGasActive);
    useRealMessageCallProcessor();
    // GAS PUSH1 0 SSTORE STOP
    final Bytes storeRemainingGas = Bytes.fromHexString("0x5a60005500");

    final MutableWorldState direct = createWorldState(CALL_ADDRESS, storeRemainingGas);
    processUncheckedSystemCall(direct, BlockAccessList.builder());
    final MutableWorldState delegated = createWorldState(CALL_ADDRESS, delegationTo(target));
    setCode(delegated, target, storeRemainingGas);
    processUncheckedSystemCall(delegated, BlockAccessList.builder());

    final long directGas = direct.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO).toLong();
    final long delegatedGas = delegated.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO).toLong();
    assertThat(directGas).isPositive();
    assertThat(directGas - delegatedGas).isEqualTo(expectedCharge);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void coinbaseIsWarmOnlyWhenStateGasIsActive(final boolean stateGasActive) {
    stubStateGas(stateGasActive);
    useRealMessageCallProcessor();
    // GAS PUSH20 <beneficiary> BALANCE POP GAS SWAP1 SUB PUSH1 0 SSTORE STOP
    final Bytes measureBeneficiaryBalance =
        Bytes.concatenate(
            Bytes.fromHexString("0x5a73"),
            MINING_BENEFICIARY.getBytes(),
            Bytes.fromHexString("0x31505a900360005500"));
    final MutableWorldState worldState = createWorldState(CALL_ADDRESS, measureBeneficiaryBalance);

    // The beneficiary differs from the header coinbase, so warming the header coinbase fails here.
    processUncheckedSystemCall(worldState, BlockAccessList.builder(), MINING_BENEFICIARY);

    // PUSH20, POP and GAS cost 7 on top of the BALANCE access.
    final long expectedAccessCost =
        stateGasActive ? WARM_STORAGE_READ_COST : COLD_ACCOUNT_ACCESS_COST;
    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO).toLong())
        .isEqualTo(expectedAccessCost + 7);
  }

  private void stubStateGas(final boolean active) {
    final StateGasCostCalculator stateGasCostCalculator = mock(StateGasCostCalculator.class);
    when(stateGasCostCalculator.isActive()).thenReturn(active);
    when(mockGasCalculator.stateGasCostCalculator()).thenReturn(stateGasCostCalculator);
    when(mockGasCalculator.getColdAccountAccessCost()).thenReturn(COLD_ACCOUNT_ACCESS_COST);
    when(mockGasCalculator.getWarmStorageReadCost()).thenReturn(WARM_STORAGE_READ_COST);
  }

  @Test
  void systemCallSeesTheMiningBeneficiaryAsCoinbase() {
    useRealMessageCallProcessor();
    // COINBASE PUSH1 0 SSTORE STOP
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString("0x4160005500"));

    processSystemCall(
        worldState, BlockAwareOperationTracer.NO_TRACING, MINING_BENEFICIARY, Wei.ZERO);

    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.fromBytes(Bytes32.leftPad(MINING_BENEFICIARY.getBytes())));
  }

  @Test
  void systemCallSeesTheBlockBlobGasPrice() {
    useRealMessageCallProcessor();
    // BLOBBASEFEE PUSH1 0 SSTORE STOP
    final MutableWorldState worldState =
        createWorldState(CALL_ADDRESS, Bytes.fromHexString("0x4a60005500"));

    processSystemCall(worldState, BlockAwareOperationTracer.NO_TRACING, COINBASE, Wei.of(0x18f));

    assertThat(worldState.get(CALL_ADDRESS).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.valueOf(0x18f));
  }

  private void useRealMessageCallProcessor() {
    useRealMessageCallProcessor(MainnetEVMs.prague(EvmConfiguration.DEFAULT));
  }

  private void useRealMessageCallProcessor(final EVM evm) {
    final PrecompileContractRegistry precompiles = new PrecompileContractRegistry();
    MainnetPrecompiledContracts.populateForFrontier(precompiles, evm.getGasCalculator());
    when(mockTransactionProcessor.getMessageProcessor(any()))
        .thenReturn(new MessageCallProcessor(evm, precompiles));
  }

  private static Bytes delegationTo(final Address target) {
    return Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, target.getBytes());
  }

  private static void setCode(
      final MutableWorldState worldState, final Address address, final Bytes code) {
    final WorldUpdater updater = worldState.updater();
    updater.getOrCreate(address).setCode(code);
    updater.commit();
  }

  private void processUncheckedSystemCall(
      final MutableWorldState worldState, final BlockAccessListBuilder balBuilder) {
    processUncheckedSystemCall(worldState, balBuilder, COINBASE);
  }

  private void processUncheckedSystemCall(
      final MutableWorldState worldState,
      final BlockAccessListBuilder balBuilder,
      final Address miningBeneficiary) {
    final BlockProcessingContext blockProcessingContext =
        new BlockProcessingContext(
            mockBlockHeader,
            worldState,
            mock(ProtocolSpec.class),
            mockBlockHashLookup,
            BlockAwareOperationTracer.NO_TRACING,
            Optional.of(balBuilder),
            miningBeneficiary,
            Wei.ZERO);
    new SystemCallProcessor(mockTransactionProcessor)
        .processUnchecked(
            CALL_ADDRESS,
            blockProcessingContext,
            Bytes.EMPTY,
            Optional.of(BlockAccessListBuilder.createPreExecutionAccessLocationTracker()));
  }

  private static AccountChanges accountChanges(final BlockAccessListBuilder balBuilder) {
    final List<AccountChanges> accountChanges = balBuilder.build().accountChanges();
    assertThat(accountChanges).hasSize(1);
    assertThat(accountChanges.getFirst().address()).isEqualTo(CALL_ADDRESS);
    return accountChanges.getFirst();
  }

  private void successfulProcess() {
    doAnswer(
            invocation -> {
              MessageFrame messageFrame = invocation.getArgument(0);
              messageFrame.setOutputData(EXPECTED_OUTPUT);
              messageFrame.getMessageFrameStack().pop();
              messageFrame.setState(MessageFrame.State.COMPLETED_SUCCESS);
              return null;
            })
        .when(mockMessageCallProcessor)
        .process(any());
  }

  Bytes processSystemCall(final MutableWorldState worldState) {
    return processSystemCallWithTracer(worldState, BlockAwareOperationTracer.NO_TRACING);
  }

  Bytes processSystemCallWithTracer(
      final MutableWorldState worldState, final BlockAwareOperationTracer tracer) {
    return processSystemCall(worldState, tracer, COINBASE, Wei.ZERO);
  }

  Bytes processSystemCall(
      final MutableWorldState worldState,
      final BlockAwareOperationTracer tracer,
      final Address miningBeneficiary,
      final Wei blobGasPrice) {
    SystemCallProcessor systemCallProcessor = new SystemCallProcessor(mockTransactionProcessor);

    BlockProcessingContext blockProcessingContext =
        new BlockProcessingContext(
            mockBlockHeader,
            worldState,
            mock(ProtocolSpec.class),
            mockBlockHashLookup,
            tracer,
            Optional.empty(),
            miningBeneficiary,
            blobGasPrice);

    when(mockBlockHashLookup.apply(any(), any())).thenReturn(Hash.EMPTY);
    return systemCallProcessor.process(
        CALL_ADDRESS, blockProcessingContext, Bytes.EMPTY, Optional.empty());
  }

  private MutableWorldState createWorldState(final Address address) {
    return createWorldState(address, Bytes.fromHexString("0x00"));
  }

  private MutableWorldState createWorldState(final Address address, final Bytes code) {
    return createWorldState(address, code, Wei.ZERO);
  }

  private MutableWorldState createWorldState(
      final Address address, final Bytes code, final Wei balance) {
    final MutableWorldState worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater updater = worldState.updater();
    MutableAccount account = updater.getOrCreate(address);
    account.setCode(code);
    account.setBalance(balance);
    updater.commit();
    return worldState;
  }
}
