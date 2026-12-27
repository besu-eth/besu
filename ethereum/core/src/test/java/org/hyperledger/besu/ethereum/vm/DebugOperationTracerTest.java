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
package org.hyperledger.besu.ethereum.vm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.evm.frame.SoftFailureReason.LEGACY_INSUFFICIENT_BALANCE;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.MessageFrameTestFixture;
import org.hyperledger.besu.ethereum.referencetests.ReferenceTestBlockchain;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.CancunGasCalculator;
import org.hyperledger.besu.evm.operation.AbstractOperation;
import org.hyperledger.besu.evm.operation.CallCodeOperation;
import org.hyperledger.besu.evm.operation.CallOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.Operation.OperationResult;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder.OpCodeTracerConfig;
import org.hyperledger.besu.evm.tracing.TraceFrame;
import org.hyperledger.besu.evm.v2.operation.CallOperationV2;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class DebugOperationTracerTest {

  private static final int DEPTH = 4;
  private static final long INITIAL_GAS = 1000L;
  private static final Bytes32 WORD_1 = Bytes32.fromHexString("0x" + "aa".repeat(32));
  private static final Bytes32 WORD_2 = Bytes32.fromHexString("0x" + "bb".repeat(32));

  @Mock private WorldUpdater worldUpdater;

  // @Mock private OperationTracer.ExecuteOperation executeOperationAction;

  private final Operation anOperation =
      new AbstractOperation(0x02, "MUL", 2, 1, null) {
        @Override
        public OperationResult execute(final MessageFrame frame, final EVM evm) {
          return new OperationResult(20L, null);
        }
      };
  private final Operation MSTORE_OPERATION =
      new AbstractOperation(0x52, "MSTORE", 2, 0, null) {
        @Override
        public OperationResult execute(final MessageFrame frame, final EVM evm) {
          // explicitMemoryUpdate=true simulates what MSTORE does in the real EVM
          frame.writeMemory(0L, 32, WORD_2, true);
          return new OperationResult(3L, null);
        }
      };

  private final Operation MLOAD_OPERATION =
      new AbstractOperation(0x51, "MLOAD", 1, 1, null) {
        @Override
        public OperationResult execute(final MessageFrame frame, final EVM evm) {
          frame.readMutableMemory(0L, 32, true);
          return new OperationResult(3L, null);
        }
      };

  private final CallOperation callOperation = new CallOperation(new CancunGasCalculator());

  static final List<Operation> CALL_OPERATIONS =
      List.of(
          new CallOperation(new CancunGasCalculator()),
          new CallOperationV2(new CancunGasCalculator()));

  private static final UInt256 SLOAD_RETURNED_VALUE =
      UInt256.fromHexString("0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc");

  private final Operation SSTORE_OPERATION =
      new AbstractOperation(0x55, "SSTORE", 2, 0, null) {
        @Override
        public OperationResult execute(final MessageFrame frame, final EVM evm) {
          final UInt256 key = UInt256.fromBytes(frame.popStackItem());
          final UInt256 value = UInt256.fromBytes(frame.popStackItem());
          frame.storageWasUpdated(key, value);
          return new OperationResult(5000L, null);
        }
      };

  private final Operation SLOAD_OPERATION =
      new AbstractOperation(0x54, "SLOAD", 1, 1, null) {
        @Override
        public OperationResult execute(final MessageFrame frame, final EVM evm) {
          frame.popStackItem(); // consume the key
          frame.pushStackItem(SLOAD_RETURNED_VALUE); // push the loaded value
          return new OperationResult(2100L, null);
        }
      };

  @Test
  void shouldRecordProgramCounter() {
    final MessageFrame frame = validMessageFrame();
    frame.setPC(10);
    final TraceFrame traceFrame = traceFrame(frame);

    assertThat(traceFrame.getPc()).isEqualTo(10);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldPreserveRootPrecompileHaltReason(final boolean failed) {
    final MessageFrame frame = validMessageFrame();
    final Optional<ExceptionalHaltReason> haltReason =
        failed ? Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR) : Optional.empty();
    frame.setExceptionalHaltReason(haltReason);
    final DebugOperationTracer tracer = new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, false);

    tracer.tracePrecompileCall(frame, 150L, Bytes.EMPTY);

    final TraceFrame traceFrame = getOnlyTraceFrame(tracer);
    assertThat(traceFrame.isPrecompile()).isTrue();
    assertThat(traceFrame.getExceptionalHaltReason()).isEqualTo(haltReason);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldReportAFailedPrecompileOnTheCallingStepOnlyForParityStyle(final boolean gethStyle) {
    final DebugOperationTracer tracer =
        new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, gethStyle);
    traceFrame(validMessageFrame(), tracer, anOperation);

    final MessageFrame precompile = validMessageFrame();
    precompile.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR));
    precompile.setRevertReason(Bytes.fromHexString("0x6572726f72"));
    tracer.tracePrecompileCall(precompile, 150L, Bytes.EMPTY);

    final TraceFrame callingStep = getOnlyTraceFrame(tracer);
    assertThat(callingStep.getExceptionalHaltReason())
        .isEqualTo(
            gethStyle ? Optional.empty() : Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR));
    assertThat(callingStep.getRevertReason().isPresent()).isEqualTo(!gethStyle);
    assertThat(callingStep.isPrecompile()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldReportAFailedCreationOnTheLastStepOnlyForParityStyle(final boolean gethStyle) {
    final DebugOperationTracer tracer =
        new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, gethStyle);
    final MessageFrame creation = validMessageFrame();
    traceFrame(creation, tracer, anOperation);

    tracer.traceAccountCreationResult(creation, Optional.of(ExceptionalHaltReason.CODE_TOO_LARGE));

    assertThat(getOnlyTraceFrame(tracer).getExceptionalHaltReason())
        .isEqualTo(
            gethStyle ? Optional.empty() : Optional.of(ExceptionalHaltReason.CODE_TOO_LARGE));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldAddAnEntryForACreationThatFailsBeforeItsFirstOpcodeOnlyForParityStyle(
      final boolean gethStyle) {
    final DebugOperationTracer tracer =
        new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, gethStyle);

    tracer.traceAccountCreationResult(
        validMessageFrame(), Optional.of(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));

    assertThat(tracer.getTraceFrames()).hasSize(gethStyle ? 0 : 1);
  }

  @Test
  void shouldRecordOpcode() {
    final MessageFrame frame = validMessageFrame();
    final TraceFrame traceFrame = traceFrame(frame);
    assertThat(traceFrame.getOpcode()).isEqualTo("MUL");
  }

  @Test
  void shouldRecordDepth() {
    final MessageFrame frame = validMessageFrame();
    // simulate 4 calls
    frame.getMessageFrameStack().add(frame);
    frame.getMessageFrameStack().add(frame);
    frame.getMessageFrameStack().add(frame);
    frame.getMessageFrameStack().add(frame);
    final TraceFrame traceFrame = traceFrame(frame);
    assertThat(traceFrame.getDepth()).isEqualTo(DEPTH);
  }

  @Test
  void shouldRecordRemainingGas() {
    final MessageFrame frame = validMessageFrame();
    //    final Gas currentGasCost = Gas.of(50);
    final TraceFrame traceFrame = traceFrame(frame);
    assertThat(traceFrame.getGasRemaining()).isEqualTo(INITIAL_GAS);
  }

  @Test
  void shouldRecordStackWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    final UInt256 stackItem1 = UInt256.fromHexString("0x01");
    final UInt256 stackItem2 = UInt256.fromHexString("0x02");
    final UInt256 stackItem3 = UInt256.fromHexString("0x03");
    frame.pushStackItem(stackItem1);
    frame.pushStackItem(stackItem2);
    frame.pushStackItem(stackItem3);
    final TraceFrame traceFrame =
        traceFrame(
            frame,
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(true)
                .build(),
            false);
    assertThat(traceFrame.getStack()).isPresent();
    assertThat(traceFrame.getStack().get()).containsExactly(stackItem1, stackItem2, stackItem3);
  }

  @Test
  void shouldNotRecordStackWhenDisabled() {
    final TraceFrame traceFrame =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getStack()).isEmpty();
  }

  @Test
  void shouldRecordMemoryWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    final Bytes32 word1 = Bytes32.fromHexString("0x01");
    final Bytes32 word2 = Bytes32.fromHexString("0x02");
    final Bytes32 word3 = Bytes32.fromHexString("0x03");
    frame.writeMemory(0, 32, word1);
    frame.writeMemory(32, 32, word2);
    frame.writeMemory(64, 32, word3);
    final TraceFrame traceFrame =
        traceFrame(
            frame,
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(true)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getMemory()).isPresent();
    assertThat(traceFrame.getMemory().get()).containsExactly(word1, word2, word3);
  }

  @Test
  void shouldNotRecordMemoryWhenDisabled() {
    final TraceFrame traceFrame =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getMemory()).isEmpty();
  }

  @Test
  void shouldRecordStorageForSstoreWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    final UInt256 storageKey = UInt256.fromHexString("0x01");
    final UInt256 storageValue = UInt256.fromHexString("0xdeadbeef");
    frame.pushStackItem(storageValue); // value (popped second by SSTORE)
    frame.pushStackItem(storageKey); // key   (popped first  by SSTORE)
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    traceFrame(frame, tracer, SSTORE_OPERATION);
    final TraceFrame traceFrame = getOnlyTraceFrame(tracer);
    assertThat(traceFrame.getStorage()).isPresent();
    assertThat(traceFrame.getStorage().get()).hasSize(1);
    assertThat(traceFrame.getStorage().get()).containsEntry(storageKey, storageValue);
  }

  @Test
  void shouldRecordStorageForSloadWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    final UInt256 storageKey = UInt256.fromHexString("0x02");
    frame.pushStackItem(storageKey); // key (popped by SLOAD)
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    traceFrame(frame, tracer, SLOAD_OPERATION);
    final TraceFrame traceFrame = getOnlyTraceFrame(tracer);
    assertThat(traceFrame.getStorage()).isPresent();
    assertThat(traceFrame.getStorage().get()).hasSize(1);
    assertThat(traceFrame.getStorage().get()).containsEntry(storageKey, SLOAD_RETURNED_VALUE);
  }

  @Test
  void shouldRecordCumulativeStorageOnlyForSloadAndSstore() {
    final MessageFrame frame = validMessageFrame();
    final UInt256 sstoreKey = UInt256.fromHexString("0x01");
    final UInt256 sstoreValue = UInt256.fromHexString("0xdeadbeef");
    final UInt256 sloadKey = UInt256.fromHexString("0x02");
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);

    frame.pushStackItem(sstoreValue);
    frame.pushStackItem(sstoreKey);
    traceFrame(frame, tracer, SSTORE_OPERATION);
    traceFrame(frame, tracer, anOperation);
    frame.pushStackItem(sloadKey);
    traceFrame(frame, tracer, SLOAD_OPERATION);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(3);
    assertThat(frames.get(0).getStorage()).contains(Map.of(sstoreKey, sstoreValue));
    assertThat(frames.get(1).getStorage()).isEmpty();
    assertThat(frames.get(2).getStorage())
        .contains(Map.of(sstoreKey, sstoreValue, sloadKey, SLOAD_RETURNED_VALUE));
  }

  @Test
  void shouldIncludeSlotsOfFilteredOutOpcodesInStorageSnapshot() {
    final MessageFrame frame = validMessageFrame();
    final UInt256 sstoreKey = UInt256.fromHexString("0x01");
    final UInt256 sstoreValue = UInt256.fromHexString("0xdeadbeef");
    final UInt256 sloadKey = UInt256.fromHexString("0x02");
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(false)
                .traceStack(false)
                .traceOpcodes(Set.of("SLOAD"))
                .build(),
            false);

    frame.pushStackItem(sstoreValue);
    frame.pushStackItem(sstoreKey);
    traceFrame(frame, tracer, SSTORE_OPERATION);
    frame.pushStackItem(sloadKey);
    traceFrame(frame, tracer, SLOAD_OPERATION);

    final TraceFrame traceFrame = getOnlyTraceFrame(tracer);
    assertThat(traceFrame.getOpcode()).isEqualTo("SLOAD");
    assertThat(traceFrame.getStorage())
        .contains(Map.of(sstoreKey, sstoreValue, sloadKey, SLOAD_RETURNED_VALUE));
  }

  @Test
  void shouldNotRecordStorageForNonStorageOpcodeWhenEnabled() {
    // storage is only emitted for SLOAD/SSTORE; non-storage opcodes produce empty storage
    final TraceFrame traceFrame =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getStorage()).isEmpty();
  }

  @Test
  void shouldNotRecordStorageWhenDisabled() {
    final TraceFrame traceFrame =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getStorage()).isEmpty();
  }

  @Test
  void shouldRecordReturnDataWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    setupStorageForCapture(frame);
    frame.setReturnData(Bytes.fromHexString("0xdeadbeef"));
    final TraceFrame traceFrame =
        traceFrame(
            frame,
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceReturnData(true)
                .build(),
            false);
    assertThat(traceFrame.getReturnData()).isPresent();
    assertThat(traceFrame.getReturnData().get()).isEqualTo(Bytes.fromHexString("0xdeadbeef"));
  }

  @Test
  void shouldRecordEmptyReturnDataWhenEnabled() {
    final MessageFrame frame = validMessageFrame();
    setupStorageForCapture(frame);
    frame.setReturnData(Bytes.EMPTY);
    final TraceFrame traceFrame =
        traceFrame(
            frame,
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceReturnData(true)
                .build(),
            false);
    assertThat(traceFrame.getReturnData()).isEmpty();
  }

  @Test
  void shouldNotRecordReturnDataWhenDisabled() {
    final MessageFrame frame = validMessageFrame();
    setupStorageForCapture(frame);
    frame.setReturnData(Bytes.fromHexString("0xdeadbeef"));
    final TraceFrame traceFrame =
        traceFrame(
            frame,
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceReturnData(false)
                .build(),
            false);
    assertThat(traceFrame.getReturnData()).isEmpty();
  }

  @ParameterizedTest
  @FieldSource("CALL_OPERATIONS")
  void shouldNotAddGasWhenDisabled(final Operation call) {
    final TraceFrame traceFrame =
        traceFrame(
            validCallFrame(call),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    assertThat(traceFrame.getGasCost()).isEqualTo(OptionalLong.of(20));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldAddForwardedGasWithoutStipendWhenCallEntersChild(final boolean callCode) {
    final MessageFrame frame = validCallFrameWithValue(1L);
    final MessageFrame child = validMessageFrameBuilder().initialGas(62_300L).build();
    final Operation enterChild =
        valueCall(
            callCode,
            f -> {
              f.getMessageFrameStack().addFirst(child);
              f.setState(MessageFrame.State.CODE_SUSPENDED);
              return new OperationResult(11_624L, null);
            });

    assertThat(traceCall(frame, enterChild, true).getGasCost()).isEqualTo(OptionalLong.of(71_624L));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldAddForwardedGasWithoutStipendWhenCallDoesNotEnterChild(final boolean callCode) {
    final MessageFrame frame = validCallFrameWithValue(1L);
    final Operation insufficientBalance =
        valueCall(
            callCode, f -> new OperationResult(11_624L, 1, LEGACY_INSUFFICIENT_BALANCE, 62_300L));

    assertThat(traceCall(frame, insufficientBalance, true).getGasCost())
        .isEqualTo(OptionalLong.of(71_624L));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldReportNoCostForExceptionalHaltOnlyWithChildCallGas(final boolean childCallGas) {
    final MessageFrame frame = validCallFrameWithValue(0L);
    final Operation outOfGas =
        new CallOperation(new CancunGasCalculator()) {
          @Override
          public OperationResult execute(final MessageFrame f, final EVM evm) {
            return new OperationResult(2_600L, ExceptionalHaltReason.INSUFFICIENT_GAS);
          }
        };

    assertThat(traceCall(frame, outOfGas, childCallGas).getGasCost())
        .isEqualTo(childCallGas ? OptionalLong.empty() : OptionalLong.of(2_600L));
  }

  @Test
  void shouldReportNoCostWhenTheEvmLoopHaltsTheFrame() {
    final MessageFrame frame = validMessageFrame();
    final Operation costAboveRemainingGas =
        new AbstractOperation(0x02, "MUL", 2, 1, null) {
          @Override
          public OperationResult execute(final MessageFrame f, final EVM evm) {
            f.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
            f.setState(MessageFrame.State.EXCEPTIONAL_HALT);
            return new OperationResult(INITIAL_GAS + 1, null);
          }
        };

    assertThat(traceCall(frame, costAboveRemainingGas, true).getGasCost()).isEmpty();
  }

  @ParameterizedTest
  @FieldSource("CALL_OPERATIONS")
  void shouldAddGasWhenEnabled(final Operation call) {
    final MessageFrame frame = validCallFrameWithValue(1L);
    frame.setCurrentOperation(call);
    final DebugOperationTracer tracer = new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, true);
    tracer.tracePreExecution(frame);
    frame.getMessageFrameStack().addFirst(validMessageFrameBuilder().initialGas(62_300L).build());
    frame.setState(MessageFrame.State.CODE_SUSPENDED);
    tracer.tracePostExecution(frame, new OperationResult(11_624L, null));

    assertThat(getOnlyTraceFrame(tracer).getGasCost()).isEqualTo(OptionalLong.of(71_624L));
  }

  @ParameterizedTest
  @FieldSource("CALL_OPERATIONS")
  void shouldRecordTheGasAvailableForTheChildCall(final Operation call) {
    final MessageFrame frame = validCallFrame(call);
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);

    tracer.tracePreExecution(frame);
    // the call has started the child frame
    frame.setState(MessageFrame.State.CODE_SUSPENDED);
    tracer.tracePostExecution(frame, new OperationResult(20L, null));

    assertThat(getOnlyTraceFrame(tracer).getGasAvailableForChildCall()).hasValue(INITIAL_GAS);
  }

  @Test
  void childGasFlagDoesNotMatterForNonCallOperations() {
    final TraceFrame flagDisabledTracer =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            false);
    final TraceFrame flagEnabledTracer =
        traceFrame(
            validMessageFrame(),
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            true);

    assertThat(flagEnabledTracer.getGasCost()).isEqualTo(flagDisabledTracer.getGasCost());
  }

  @Test
  void shouldCaptureFrameWhenExceptionalHaltOccurs() {
    final MessageFrame frame = validMessageFrame();

    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(true)
                .traceMemory(true)
                .traceStack(true)
                .build(),
            false);
    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(
        frame, new OperationResult(50L, ExceptionalHaltReason.INSUFFICIENT_GAS));

    final TraceFrame traceFrame = getOnlyTraceFrame(tracer);
    assertThat(traceFrame.getExceptionalHaltReason())
        .contains(ExceptionalHaltReason.INSUFFICIENT_GAS);
    assertThat(traceFrame.getStorage()).isEmpty();
  }

  @Test
  void shouldUseLastSnapshotInNonMemoryWriteOperation() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    // Frame 0: non-memory-writing op — captures initial snapshot
    traceFrame(frame, tracer, anOperation);
    // Frame 1: another non-memory-writing op — should reuse last snapshot, not re-capture
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(0).getMemory()).isPresent();
    assertThat(frames.get(1).getMemory()).isPresent();
    final Bytes[] frame0Memory = frames.get(0).getMemory().get();
    final Bytes[] frame1Memory = frames.get(1).getMemory().get();

    assertThat(frame1Memory)
        .as("For a non-memory-writing opcode, the last snapshot must be reused")
        .isSameAs(frame0Memory);
  }

  @Test
  void shouldUseLastSnapshotAfterMload() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    traceFrame(frame, tracer, MLOAD_OPERATION);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(1).getMemory().get()).isSameAs(frames.get(0).getMemory().get());
  }

  @Test
  void shouldTakeNewMemorySnapshotWhenMemorySizeGrowsWithoutExplicitWrite() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    traceFrame(frame, tracer, anOperation);

    frame.writeMemory(32L, 32, WORD_2);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);

    assertThat(frames.get(0).getMemory()).isPresent();
    assertThat(frames.get(1).getMemory()).isPresent();
    final Bytes[] snapshot0 = frames.get(0).getMemory().get();
    final Bytes[] snapshot1 = frames.get(1).getMemory().get();

    assertThat(snapshot1)
        .as("When memory size grows, a fresh snapshot must be taken even without an explicit write")
        .isNotSameAs(snapshot0);
    assertThat(snapshot0).hasSize(1);
    assertThat(snapshot1).hasSize(2);
    assertThat(snapshot1[1]).isEqualTo(WORD_2);
  }

  @Test
  void shouldTakeNewMemorySnapshotAfterExplicitMemoryWrite() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    traceFrame(frame, tracer, MSTORE_OPERATION);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(0).getMemory()).isPresent();
    assertThat(frames.get(1).getMemory()).isPresent();

    final Bytes[] before = frames.get(0).getMemory().get();
    final Bytes[] after = frames.get(1).getMemory().get();

    assertThat(after)
        .as("After a memory-writing opcode, a new memory snapshot must be taken")
        .isNotSameAs(before);
    assertThat(before[0]).isEqualTo(WORD_1);
    assertThat(after[0]).isEqualTo(WORD_2);
  }

  @Test
  void shouldRecordMemoryBeforeOperationExecutes() {
    final MessageFrame frame = validMessageFrame();
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    traceFrame(frame, tracer, MSTORE_OPERATION);
    traceFrame(frame, tracer, MSTORE_OPERATION);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(0).getMemory()).isEmpty();
    assertThat(frames.get(1).getMemory()).isPresent();
    assertThat(frames.get(1).getMemory().get()).containsExactly(WORD_2);
  }

  @Test
  void shouldTakeNewMemorySnapshotAfterExplicitWriteBetweenOperations() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();

    traceFrame(frame, tracer, anOperation);
    // a returning child call writes its output to the parent memory outside any parent opcode
    frame.writeMemory(0L, 32, WORD_2, true);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(0).getMemory().get()).containsExactly(WORD_1);
    assertThat(frames.get(1).getMemory().get()).containsExactly(WORD_2);
  }

  @Test
  void shouldTakeNewMemorySnapshotForSiblingFrameAtSameDepth() {
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();
    final MessageFrame firstCall = validMessageFrameWithInitiatedMemory(WORD_1);
    final MessageFrame secondCall = validMessageFrameWithInitiatedMemory(WORD_2);

    traceFrame(firstCall, tracer, anOperation);
    traceFrame(secondCall, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(2);
    assertThat(frames.get(0).getMemory().get()).containsExactly(WORD_1);
    assertThat(frames.get(1).getMemory().get()).containsExactly(WORD_2);
  }

  @Test
  void shouldRecordGasRefundBeforeOperationExecutes() {
    final Operation refundingSstore =
        new AbstractOperation(0x55, "SSTORE", 0, 0, null) {
          @Override
          public OperationResult execute(final MessageFrame frame, final EVM evm) {
            frame.incrementGasRefund(4800L);
            return new OperationResult(5000L, null);
          }
        };
    final DebugOperationTracer tracer = new DebugOperationTracer(OpCodeTracerConfig.DEFAULT, false);
    final MessageFrame frame = validMessageFrame();

    traceFrame(frame, tracer, refundingSstore);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames.get(0).getGasRefund()).isZero();
    assertThat(frames.get(1).getGasRefund()).isEqualTo(4800L);
  }

  @Test
  void shouldRecordReturnDataBeforeOperationExecutes() {
    final Bytes previousReturnData = Bytes.fromHexString("0xdeadbeef");
    final Bytes callOutput = Bytes.fromHexString("0xcafe");
    final Operation call =
        new AbstractOperation(0xf1, "CALL", 0, 0, null) {
          @Override
          public OperationResult execute(final MessageFrame frame, final EVM evm) {
            frame.setReturnData(callOutput);
            return new OperationResult(100L, null);
          }
        };
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceReturnData(true)
                .build(),
            false);
    final MessageFrame frame = validMessageFrame();
    frame.setReturnData(previousReturnData);

    traceFrame(frame, tracer, call);
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames.get(0).getReturnData()).contains(previousReturnData);
    assertThat(frames.get(1).getReturnData()).contains(callOutput);
  }

  @Test
  void shouldCaptureMemoryDirectlyWhenLastFrameIsNull() {
    final MessageFrame frame = validMessageFrameWithInitiatedMemory(WORD_1);
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();
    traceFrame(frame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(1);
    assertThat(frames.getFirst().getMemory()).isPresent();
    assertThat(frames.getFirst().getMemory().get()).containsExactly(WORD_1);
  }

  @Test
  void shouldHandleCallScenarioAndDepthChange() {
    final DebugOperationTracer tracer = createDebugOperationTracerWithMemory();
    final MessageFrame parentFrame = validMessageFrameWithInitiatedMemory(WORD_1);

    traceFrame(parentFrame, tracer, callOperation);

    // Child frame enters at depth 1
    final MessageFrame childFrame = validMessageFrameWithInitiatedMemory(WORD_2);
    childFrame.getMessageFrameStack().add(childFrame);

    traceFrame(childFrame, tracer, anOperation);
    traceFrame(parentFrame, tracer, anOperation);

    final List<TraceFrame> frames = tracer.getTraceFrames();
    assertThat(frames).hasSize(3);
    assertThat(frames.get(0).getMemory()).isPresent();
    assertThat(frames.get(1).getMemory()).isPresent();
    assertThat(frames.get(2).getMemory()).isPresent();

    final Bytes[] parentSnapshot = frames.get(0).getMemory().get();
    final Bytes[] childSnapshot = frames.get(1).getMemory().get();
    final Bytes[] parentAfterReturn = frames.get(2).getMemory().get();

    assertThat(childSnapshot)
        .as("On CALL entry, child must get a fresh snapshot — not reuse the parent's")
        .isNotSameAs(parentSnapshot);
    assertThat(childSnapshot[0]).isEqualTo(WORD_2);

    assertThat(parentAfterReturn)
        .as("After RETURN, parent memory must be freshly captured — not the child's snapshot")
        .isNotSameAs(childSnapshot);
    assertThat(parentAfterReturn[0])
        .as("After RETURN, parent memory must reflect the parent frame's actual content")
        .isEqualTo(WORD_1);
  }

  @Test
  void shouldCaptureAtMostLimitFrames() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(false)
            .traceStack(false)
            .limit(2)
            .build();
    final DebugOperationTracer tracer = new DebugOperationTracer(config, false);
    final MessageFrame frame = validMessageFrame();

    for (int i = 0; i < 5; i++) {
      traceFrame(frame, tracer, anOperation);
    }

    assertThat(tracer.getTraceFrames()).hasSize(2);
  }

  @Test
  void shouldBackfillGasRemainingPostExecutionOnLastCapturedFrameAtLimit() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(false)
            .traceStack(false)
            .limit(1)
            .build();
    final DebugOperationTracer tracer = new DebugOperationTracer(config, false);
    final MessageFrame frame = validMessageFrame();

    traceFrame(frame, tracer, anOperation);
    traceFrame(frame, tracer, anOperation);

    assertThat(tracer.getTraceFrames()).hasSize(1);
    assertThat(tracer.getTraceFrames().get(0).getGasRemainingPostExecution())
        .isNotEqualTo(OptionalLong.empty());
  }

  @Test
  void shouldKeepTheGasAfterTheLastCapturedFrameWhenOperationsRunPastTheLimit() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(false)
            .traceStack(false)
            .limit(1)
            .build();
    final DebugOperationTracer tracer = new DebugOperationTracer(config, false);
    final MessageFrame frame = validMessageFrame();

    traceFrame(frame, tracer, anOperation);
    frame.decrementRemainingGas(3);
    final long gasAfterCapturedFrame = frame.getRemainingGas();
    traceFrame(frame, tracer, anOperation);
    frame.decrementRemainingGas(3);
    traceFrame(frame, tracer, anOperation);

    assertThat(tracer.getTraceFrames()).hasSize(1);
    assertThat(tracer.getTraceFrames().get(0).getGasRemainingPostExecution())
        .isEqualTo(gasAfterCapturedFrame);
  }

  @Test
  void shouldNotReadTheStackOfOperationsPastTheLimit() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(true)
            .traceStack(true)
            .limit(1)
            .build();
    final DebugOperationTracer tracer = new DebugOperationTracer(config, false);
    final MessageFrame frame = spy(validMessageFrame());
    frame.pushStackItem(UInt256.ONE);
    frame.pushStackItem(UInt256.valueOf(2));
    clearInvocations(frame);

    for (int i = 0; i < 5; i++) {
      traceFrame(frame, tracer, anOperation);
    }

    assertThat(tracer.getTraceFrames()).hasSize(1);
    final TraceFrame recorded = tracer.getTraceFrames().get(0);
    assertThat(recorded.getStack()).hasValueSatisfying(stack -> assertThat(stack).hasSize(2));
    assertThat(recorded.getStackPostExecution())
        .hasValueSatisfying(stack -> assertThat(stack).hasSize(2));
    // only the recorded operation's stack is read: two items before and two after it
    verify(frame, times(4)).getStackItem(anyInt());
  }

  @Test
  void shouldCaptureAllFramesWhenLimitIsZero() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(false)
            .traceStack(false)
            .limit(0)
            .build();
    final DebugOperationTracer tracer = new DebugOperationTracer(config, false);
    final MessageFrame frame = validMessageFrame();

    for (int i = 0; i < 5; i++) {
      traceFrame(frame, tracer, anOperation);
    }

    assertThat(tracer.getTraceFrames()).hasSize(5);
  }

  private TraceFrame traceFrame(final MessageFrame frame) {
    return traceFrame(
        frame,
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceStorage(false)
            .traceMemory(false)
            .traceStack(false)
            .build(),
        false);
  }

  private TraceFrame traceFrame(
      final MessageFrame frame,
      final OpCodeTracerConfig traceOptions,
      final boolean additionalCallGas) {
    final DebugOperationTracer tracer = new DebugOperationTracer(traceOptions, additionalCallGas);
    tracer.tracePreExecution(frame);
    OperationResult operationResult = anOperation.execute(frame, null);
    tracer.tracePostExecution(frame, operationResult);
    return getOnlyTraceFrame(tracer);
  }

  private void traceFrame(
      final MessageFrame frame, final DebugOperationTracer tracer, final Operation operation) {
    frame.setCurrentOperation(operation);
    tracer.tracePreExecution(frame);
    OperationResult operationResult = operation.execute(frame, null);
    tracer.tracePostExecution(frame, operationResult);
  }

  private MessageFrame validMessageFrame() {
    final MessageFrame frame = validMessageFrameBuilder().build();
    frame.setCurrentOperation(anOperation);
    frame.setPC(10);
    return frame;
  }

  private MessageFrame validCallFrame(final Operation call) {
    final MessageFrame frame = validMessageFrameBuilder().build();
    frame.setCurrentOperation(call);
    frame.setPC(10);
    return frame;
  }

  private MessageFrame validCallFrameWithValue(final long value) {
    final MessageFrame frame = validMessageFrameBuilder().build();
    frame.pushStackItem(Bytes.ofUnsignedLong(value));
    frame.pushStackItem(Bytes.fromHexString("0xc2"));
    frame.pushStackItem(Bytes.ofUnsignedLong(60_000L));
    frame.setPC(10);
    return frame;
  }

  private TraceFrame traceCall(
      final MessageFrame frame, final Operation operation, final boolean childCallGas) {
    final DebugOperationTracer tracer =
        new DebugOperationTracer(
            OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                .traceStorage(false)
                .traceMemory(false)
                .traceStack(false)
                .build(),
            childCallGas);
    traceFrame(frame, tracer, operation);
    return getOnlyTraceFrame(tracer);
  }

  private static Operation valueCall(
      final boolean callCode, final Function<MessageFrame, OperationResult> result) {
    final CancunGasCalculator gasCalculator = new CancunGasCalculator();
    return callCode
        ? new CallCodeOperation(gasCalculator) {
          @Override
          public OperationResult execute(final MessageFrame f, final EVM evm) {
            return result.apply(f);
          }
        }
        : new CallOperation(gasCalculator) {
          @Override
          public OperationResult execute(final MessageFrame f, final EVM evm) {
            return result.apply(f);
          }
        };
  }

  private TraceFrame getOnlyTraceFrame(final DebugOperationTracer tracer) {
    Assertions.assertThat(tracer.getTraceFrames()).hasSize(1);
    return tracer.getTraceFrames().get(0);
  }

  private MessageFrameTestFixture validMessageFrameBuilder() {
    final BlockHeader blockHeader = new BlockHeaderTestFixture().number(1).buildHeader();
    final ReferenceTestBlockchain blockchain = new ReferenceTestBlockchain(blockHeader.getNumber());
    return new MessageFrameTestFixture()
        .initialGas(INITIAL_GAS)
        .worldUpdater(worldUpdater)
        .executionContextTestFixture(ExecutionContextTestFixture.create())
        .gasPrice(Wei.of(25))
        .blockHeader(blockHeader)
        .blockchain(blockchain);
  }

  private MessageFrame validMessageFrameWithInitiatedMemory(final Bytes32 initiatedMemory) {
    final MessageFrame frame = validMessageFrameBuilder().build();
    frame.writeMemory(0L, 32, initiatedMemory);

    return frame;
  }

  private static DebugOperationTracer createDebugOperationTracerWithMemory() {
    final OpCodeTracerConfig config =
        OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
            .traceMemory(true)
            .traceStack(false)
            .traceStorage(false)
            .build();
    return new DebugOperationTracer(config, false);
  }

  private void setupStorageForCapture(final MessageFrame frame) {
    final Bytes32 word1 = Bytes32.fromHexString("0x01");
    final Bytes32 word2 = Bytes32.fromHexString("0x02");
    final Bytes32 word3 = Bytes32.fromHexString("0x03");
    frame.writeMemory(0, 32, word1);
    frame.writeMemory(32, 32, word2);
    frame.writeMemory(64, 32, word3);
  }
}
