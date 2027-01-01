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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.debug.TraceDataBudget;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.operation.AbstractCallOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.Operation.OperationResult;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder.OpCodeTracerConfig;
import org.hyperledger.besu.evm.tracing.TraceFrame;
import org.hyperledger.besu.evm.v2.operation.AbstractCallOperationV2;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

public class DebugOperationTracer extends AbstractDebugOperationTracer {

  private final TraceDataBudget dataBudget;
  private List<TraceFrame> traceFrames = new ArrayList<>();
  private TraceFrame lastFrame;

  private Optional<Bytes[]> preExecutionMemory = Optional.empty();
  private Optional<Bytes> preExecutionReturnData = Optional.empty();
  private long preExecutionGasRefund;
  private Bytes inputData;
  private int stepCount;
  private boolean limitReached;
  // set when a frame is added, as the next operation's starting gas is that frame's remaining gas
  private boolean lastFrameNeedsGasPostExecution;

  /**
   * Creates the operation tracer.
   *
   * @param options The options, as passed in through the RPC
   * @param recordChildCallGas If true, the trace follows the execution-apis struct logs ({@code
   *     debug_} RPCs): call gas amounts include the gas forwarded to the child, and an error is
   *     reported only at the step that halts itself, not at a step whose child frame, precompile or
   *     creation fails. If false, it follows the Parity traces ({@code trace_} RPCs).
   */
  public DebugOperationTracer(final OpCodeTracerConfig options, final boolean recordChildCallGas) {
    this(options, recordChildCallGas, new TraceDataBudget());
  }

  /**
   * Creates the operation tracer with a budget for the call data, return data and memory it keeps.
   * Once the budget is exceeded, the tracer stops recording, as past the step limit. {@link
   * #reset()} keeps the budget, so it covers every transaction traced with this instance.
   *
   * @param options The options, as passed in through the RPC
   * @param recordChildCallGas See {@link #DebugOperationTracer(OpCodeTracerConfig, boolean)}
   * @param dataBudget the budget for the data the trace keeps
   */
  public DebugOperationTracer(
      final OpCodeTracerConfig options,
      final boolean recordChildCallGas,
      final TraceDataBudget dataBudget) {
    super(options, recordChildCallGas);
    this.dataBudget = dataBudget;
  }

  public OpCodeTracerConfig getConfig() {
    return options;
  }

  @Override
  protected void capturePreExecutionState(final MessageFrame frame) {
    if (dataBudget.isExceeded() || (options.limit() > 0 && stepCount >= options.limit())) {
      stopRecording();
      return;
    }
    limitReached = false;
    stepCount++;
    if (lastFrame != null && frame.getDepth() > lastFrame.getDepth()) {
      if (!dataBudget.charge(frame.getInputData().size())) {
        stopRecording();
        return;
      }
      inputData = frame.getInputData().copy();
    } else {
      inputData = frame.getInputData();
    }
    preExecutionMemory = captureMemory(frame);
    if (dataBudget.isExceeded()) {
      stopRecording();
      return;
    }
    preExecutionReturnData = captureReturnData(frame);
    preExecutionGasRefund = frame.getGasRefund();
  }

  private void stopRecording() {
    limitReached = true;
    traceOpcode = false;
  }

  @Override
  public void tracePostExecution(final MessageFrame frame, final OperationResult operationResult) {
    final Operation currentOperation = frame.getCurrentOperation();
    markMemoryDirty(frame, currentOperation);
    final String opcode = currentOperation.getName();
    final int opcodeNumber = (opcode != null) ? currentOperation.getOpcode() : Integer.MAX_VALUE;
    final WorldUpdater worldUpdater = frame.getWorldUpdater();
    final Bytes outputData = frame.getOutputData();

    if (lastFrameNeedsGasPostExecution) {
      final TraceFrame lastTraceFrame = traceFrames.removeLast();
      final TraceFrame updatedLast =
          TraceFrame.from(lastTraceFrame).setGasRemainingPostExecution(gasRemaining).build();
      traceFrames.add(updatedLast);
      lastFrameNeedsGasPostExecution = false;
    }
    final Optional<Map<UInt256, UInt256>> accessedStorage =
        recordStorage(frame, currentOperation, operationResult);
    if (!traceOpcode) {
      return;
    }
    // A frame's output is one buffer that every later step of the frame shares; charge it once.
    if (!outputData.isEmpty()
        && (lastFrame == null || outputData != lastFrame.getOutputData())
        && !dataBudget.charge(outputData.size())) {
      limitReached = true;
      return;
    }
    final Optional<Bytes> returnData = preExecutionReturnData;
    final Optional<Bytes[]> stackPostExecution = captureStack(frame);

    final Optional<Map<UInt256, UInt256>> storage =
        accessedStorage.<Map<UInt256, UInt256>>map(TreeMap::new);

    final Optional<Map<Address, Wei>> maybeRefunds =
        frame.getRefunds().isEmpty() ? Optional.empty() : Optional.of(frame.getRefunds());
    final long thisGasCost = computeGasCost(currentOperation, operationResult, frame);

    final Optional<ExceptionalHaltReason> haltReason =
        Optional.ofNullable(operationResult.getHaltReason()).or(frame::getExceptionalHaltReason);

    final Optional<Code> maybeCode =
        Optional.ofNullable(frame.getMessageFrameStack().peek()).map(MessageFrame::getCode);
    // Capture the child's actual gas, including the fork's cap and value stipend, before it runs.
    final OptionalLong gasAvailableForChildCall =
        (currentOperation instanceof AbstractCallOperation
                    || currentOperation instanceof AbstractCallOperationV2)
                && frame.getState() == MessageFrame.State.CODE_SUSPENDED
            ? OptionalLong.of(frame.getMessageFrameStack().getFirst().getRemainingGas())
            : operationResult.getGasAvailableForChildCall();
    lastFrame =
        TraceFrame.builder()
            .setPc(pc)
            .setOpcode(opcode)
            .setOpcodeNumber(opcodeNumber)
            .setGasRemaining(gasRemaining)
            .setGasCost(thisGasCost == 0 ? OptionalLong.empty() : OptionalLong.of(thisGasCost))
            .setGasRefund(preExecutionGasRefund)
            .setDepth(depth)
            .setExceptionalHaltReason(haltReason)
            .setRecipient(frame.getRecipientAddress())
            .setValue(frame.getApparentValue())
            .setInputData(inputData)
            .setOutputData(outputData)
            .setReturnData(returnData)
            .setStack(preExecutionStack)
            .setMemory(preExecutionMemory)
            .setStorage(storage)
            .setWorldUpdater(worldUpdater)
            .setRevertReason(frame.getRevertReason())
            .setMaybeRefunds(maybeRefunds)
            .setMaybeCode(maybeCode)
            .setStackItemsProduced(frame.getCurrentOperation().getStackItemsProduced())
            .setStackPostExecution(stackPostExecution)
            .setVirtualOperation(currentOperation.isVirtualOperation())
            .setMaybeUpdatedMemory(frame.getMaybeUpdatedMemory())
            .setMaybeUpdatedStorage(frame.getMaybeUpdatedStorage())
            .setSoftFailureReason(operationResult.getSoftFailureReason())
            .setGasAvailableForChildCall(gasAvailableForChildCall)
            .build();

    traceFrames.add(lastFrame);
    lastFrameNeedsGasPostExecution = true;
    frame.reset();
  }

  @Override
  public void tracePrecompileCall(
      final MessageFrame frame, final long gasRequirement, final Bytes output) {
    if (!dataBudget.charge(frame.getInputData().size())) {
      limitReached = true;
      return;
    }
    final Address recipient = frame.getRecipientAddress();
    final Bytes inputData = frame.getInputData().copy();

    if (traceFrames.isEmpty()) {
      final TraceFrame traceFrame =
          TraceFrame.builder()
              .setPc(frame.getPC())
              .setOpcodeNumber(Integer.MAX_VALUE)
              .setExceptionalHaltReason(frame.getExceptionalHaltReason())
              .setRevertReason(frame.getRevertReason())
              .setGasRemaining(frame.getRemainingGas())
              .setGasRefund(frame.getGasRefund())
              .setDepth(frame.getDepth())
              .setRecipient(recipient)
              .setValue(frame.getValue())
              .setInputData(inputData)
              .setOutputData(frame.getOutputData())
              .setWorldUpdater(frame.getWorldUpdater())
              .setMaybeRefunds(Optional.ofNullable(frame.getRefunds()))
              .setMaybeCode(Optional.ofNullable(frame.getCode()))
              .setStackItemsProduced(frame.getMaxStackSize())
              .setVirtualOperation(true)
              .setPrecompiledGasCost(gasRequirement)
              .setPrecompileIOData(recipient, inputData, output)
              .build();
      traceFrames.add(traceFrame);
      lastFrameNeedsGasPostExecution = true;
    } else {
      final TraceFrame lastTraceFrame = traceFrames.removeLast();
      final TraceFrame.Builder updatedTraceFrame =
          TraceFrame.from(lastTraceFrame)
              .setPrecompiledGasCost(gasRequirement)
              .setPrecompileIOData(recipient, inputData, output);
      if (!recordChildCallGas) {
        updatedTraceFrame
            .setExceptionalHaltReason(frame.getExceptionalHaltReason())
            .setRevertReason(frame.getRevertReason());
      }
      traceFrames.add(updatedTraceFrame.build());
    }
  }

  @Override
  public void traceAccountCreationResult(
      final MessageFrame frame, final Optional<ExceptionalHaltReason> haltReason) {
    if (recordChildCallGas) {
      return;
    }
    haltReason.ifPresent(
        exceptionalHaltReason -> {
          if (!traceFrames.isEmpty()) {
            // The creation fails after its last traced operation, usually the RETURN of its code.
            final TraceFrame lastTraceFrame = traceFrames.removeLast();
            traceFrames.add(
                TraceFrame.from(lastTraceFrame)
                    .setExceptionalHaltReason(Optional.of(exceptionalHaltReason))
                    .build());
          } else {
            addNewTraceFrame(frame, exceptionalHaltReason);
          }
        });
  }

  private void addNewTraceFrame(
      final MessageFrame frame, final ExceptionalHaltReason exceptionalHaltReason) {
    if (!dataBudget.charge(frame.getInputData().size())) {
      limitReached = true;
      return;
    }
    final TraceFrame traceFrame =
        TraceFrame.builder()
            .setPc(frame.getPC())
            .setOpcodeNumber(Integer.MAX_VALUE)
            .setGasRemaining(frame.getRemainingGas())
            .setGasRefund(frame.getGasRefund())
            .setDepth(frame.getDepth())
            .setExceptionalHaltReason(Optional.of(exceptionalHaltReason))
            .setRecipient(frame.getRecipientAddress())
            .setValue(frame.getValue())
            .setInputData(frame.getInputData().copy())
            .setOutputData(frame.getOutputData())
            .setWorldUpdater(frame.getWorldUpdater())
            .setMaybeRefunds(Optional.ofNullable(frame.getRefunds()))
            .setMaybeCode(Optional.ofNullable(frame.getCode()))
            .setStackItemsProduced(frame.getMaxStackSize())
            .setVirtualOperation(true)
            .build();
    traceFrames.add(traceFrame);
    lastFrameNeedsGasPostExecution = true;
  }

  private Optional<Bytes> captureReturnData(final MessageFrame frame) {
    if (!options.traceReturnData()) {
      return Optional.empty();
    }
    final Bytes returnData = frame.getReturnData();
    return (returnData == null || returnData.isEmpty())
        ? Optional.empty()
        : Optional.of(returnData);
  }

  private Optional<Bytes[]> captureMemory(final MessageFrame frame) {
    if (!options.traceMemory() || frame.memoryWordSize() == 0) {
      return Optional.empty();
    }
    if (memoryUnchangedSinceSnapshot(frame)
        && preExecutionMemory.isPresent()
        && preExecutionMemory.get().length == frame.memoryWordSize()) {
      return preExecutionMemory;
    }
    if (!dataBudget.charge(frame.memoryWordSize() * 32L)) {
      return Optional.empty();
    }
    memorySnapshotFrame = frame;
    memoryDirty = false;
    return forceCaptureMem(frame);
  }

  private Optional<Bytes[]> forceCaptureMem(final MessageFrame frame) {
    if (frame.memoryWordSize() == 0) {
      return Optional.empty();
    }
    final Bytes[] memoryContents = new Bytes[frame.memoryWordSize()];
    for (int i = 0; i < memoryContents.length; i++) {
      memoryContents[i] = frame.readMemory(i * 32L, 32);
    }
    return Optional.of(memoryContents);
  }

  @Override
  public List<TraceFrame> getTraceFrames() {
    return traceFrames;
  }

  public boolean isLimitReached() {
    return limitReached;
  }

  public void reset() {
    traceFrames = new ArrayList<>();
    lastFrame = null;
    stepCount = 0;
    limitReached = false;
    preExecutionMemory = Optional.empty();
    preExecutionReturnData = Optional.empty();
    preExecutionGasRefund = 0;
    memorySnapshotFrame = null;
    memoryDirty = false;
    resetStorage();
    lastFrameNeedsGasPostExecution = false;
  }

  public List<TraceFrame> copyTraceFrames() {
    return new ArrayList<>(traceFrames);
  }
}
