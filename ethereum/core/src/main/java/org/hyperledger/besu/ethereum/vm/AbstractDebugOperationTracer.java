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
package org.hyperledger.besu.ethereum.vm;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.FrontierGasCalculator;
import org.hyperledger.besu.evm.operation.AbstractCallOperation;
import org.hyperledger.besu.evm.operation.CallCodeOperation;
import org.hyperledger.besu.evm.operation.CallOperation;
import org.hyperledger.besu.evm.operation.InvalidOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.Operation.OperationResult;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder.OpCodeTracerConfig;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.tracing.TracedStack;
import org.hyperledger.besu.evm.v2.operation.AbstractCallOperationV2;
import org.hyperledger.besu.evm.v2.operation.CallCodeOperationV2;
import org.hyperledger.besu.evm.v2.operation.CallOperationV2;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * Base class for opcode-level operation tracers. Manages the per-frame state that must be captured
 * in {@link #tracePreExecution} and consumed in {@link #tracePostExecution}, along with the shared
 * opcode-filter and stack-capture logic.
 *
 * <p>Subclasses implement {@link #tracePostExecution} to decide what to do with the captured state
 * (accumulate to a list, or stream directly to a writer). Subclasses that need additional
 * pre-execution state (e.g., input data) can override {@link #capturePreExecutionState}.
 */
public abstract class AbstractDebugOperationTracer implements OperationTracer {

  protected final OpCodeTracerConfig options;

  /**
   * If {@code true}, gas costs follow the execution-apis struct logs ({@code debug_} RPCs): CALL
   * operations include the gas forwarded to the child call, and a step that halts exceptionally
   * costs 0. If {@code false}, only the operation cost is reported ({@code trace_} RPCs).
   */
  protected final boolean recordChildCallGas;

  /** Pre-execution stack snapshot, set in {@link #tracePreExecution}. */
  protected Optional<Bytes[]> preExecutionStack;

  /**
   * Gas remaining before the operation executed, set in {@link #tracePreExecution} for every
   * operation, traced or not.
   */
  protected long gasRemaining;

  /** Program counter before the operation executed, set in {@link #tracePreExecution}. */
  protected int pc;

  /** Call depth before the operation executed, set in {@link #tracePreExecution}. */
  protected int depth;

  /**
   * Whether the current opcode should be traced (respects the {@code traceOpcodes} filter). Set by
   * {@link #tracePreExecution}, cleared by a subclass's {@link #capturePreExecutionState} to skip
   * the operation, and checked by {@link #tracePostExecution} in subclasses.
   */
  protected boolean traceOpcode;

  /** The frame the current memory snapshot was taken on, set by subclasses when they snapshot. */
  protected MessageFrame memorySnapshotFrame;

  /**
   * Whether memory has been written since the current snapshot was taken. Subclasses set it through
   * {@link #markMemoryDirty} at the start of {@link #tracePostExecution} for every operation,
   * traced or not.
   */
  protected boolean memoryDirty;

  private Operation previousOpcode = null;

  private boolean callTransfersValue;

  private Optional<UInt256> preExecutionStorageKey = Optional.empty();
  private final Map<Address, Map<UInt256, UInt256>> accessedStorage = new HashMap<>();

  protected AbstractDebugOperationTracer(
      final OpCodeTracerConfig options, final boolean recordChildCallGas) {
    this.options = options;
    this.recordChildCallGas = recordChildCallGas;
  }

  public static boolean isSyntheticEmptyCodeStop(
      final boolean virtualOperation, final String opcode, final int codeSize) {
    return virtualOperation && "STOP".equals(opcode) && codeSize == 0;
  }

  /**
   * The struct log name of an opcode. A byte that the fork does not define is named {@code opcode
   * 0x<byte> not defined}, as ethereum/execution-apis#986 proposes; 0xfe stays {@code INVALID}
   * (EIP-141).
   *
   * @param name the name of the operation
   * @param opcode the byte of the operation
   * @return the name to report in a struct log
   */
  public static String structLogOpName(final String name, final int opcode) {
    if ("INVALID".equals(name) && opcode != InvalidOperation.OPCODE) {
      return "opcode 0x" + Integer.toHexString(opcode) + " not defined";
    }
    return name;
  }

  @Override
  public void tracePreExecution(final MessageFrame frame) {
    final Operation currentOperation = frame.getCurrentOperation();
    gasRemaining = frame.getRemainingGas();
    if (options.traceStorage()
        && "SLOAD".equals(currentOperation.getName())
        && TracedStack.size(frame) > 0) {
      preExecutionStorageKey = Optional.of(UInt256.fromBytes(TracedStack.item(frame, 0)));
    } else {
      preExecutionStorageKey = Optional.empty();
    }
    traceOpcode = shouldTraceOpcode(currentOperation);
    if (!traceOpcode) {
      return;
    }
    pc = frame.getPC();
    depth = frame.getDepth();
    callTransfersValue = transfersValue(currentOperation, frame);
    capturePreExecutionState(frame);
    preExecutionStack = traceOpcode ? captureStack(frame) : Optional.empty();
  }

  /**
   * Hook for subclasses to capture additional pre-execution state. Called only when {@link
   * #traceOpcode} is {@code true}, after the gas, program counter and depth have been populated and
   * before the stack is captured. Clearing {@link #traceOpcode} here, for example past a step
   * limit, skips the operation without taking its snapshots.
   */
  protected void capturePreExecutionState(final MessageFrame frame) {}

  /**
   * Computes the effective gas cost for the operation, optionally including child-call gas.
   *
   * @param currentOperation the operation that was executed
   * @param operationResult the result including raw gas cost
   * @param frame the message frame after execution
   * @return the effective gas cost to report
   */
  protected long computeGasCost(
      final Operation currentOperation,
      final OperationResult operationResult,
      final MessageFrame frame) {
    if (!recordChildCallGas) {
      return operationResult.getGasCost();
    }
    // execution-apis StructLog.gasCost: 0 on an exceptional halt; a call adds the forwarded gas
    // but not the value transfer stipend.
    if (operationResult.getHaltReason() != null
        || frame.getState() == MessageFrame.State.EXCEPTIONAL_HALT) {
      return 0;
    }
    long gasCost = operationResult.getGasCost();
    if (currentOperation instanceof AbstractCallOperation
        || currentOperation instanceof AbstractCallOperationV2) {
      final long childGas =
          frame.getState() == MessageFrame.State.CODE_SUSPENDED
              ? frame.getMessageFrameStack().getFirst().getRemainingGas()
              : operationResult.getGasAvailableForChildCall().orElse(0L);
      gasCost +=
          childGas - (callTransfersValue ? FrontierGasCalculator.ADDITIONAL_CALL_STIPEND : 0);
    }
    return gasCost;
  }

  // CALL and CALLCODE take the value as the third stack item.
  private static boolean transfersValue(final Operation operation, final MessageFrame frame) {
    return (operation instanceof CallOperation
            || operation instanceof CallCodeOperation
            || operation instanceof CallOperationV2
            || operation instanceof CallCodeOperationV2)
        && TracedStack.size(frame) > 2
        && !TracedStack.item(frame, 2).isZero();
  }

  /**
   * Captures the current operand stack as an array ordered from bottom to top, or {@link
   * Optional#empty()} when stack tracing is disabled.
   */
  protected Optional<Bytes[]> captureStack(final MessageFrame frame) {
    if (!options.traceStack()) {
      return Optional.empty();
    }
    final Bytes[] stackContents = new Bytes[TracedStack.size(frame)];
    for (int i = 0; i < stackContents.length; i++) {
      stackContents[i] = TracedStack.item(frame, stackContents.length - i - 1);
    }
    return Optional.of(stackContents);
  }

  /**
   * Records the slot touched by a successful SLOAD or SSTORE and returns the live map of all slots
   * the current contract accessed so far in the transaction. Returns {@link Optional#empty()} for
   * all other opcodes, per the execution-apis opcode tracer spec. Subclasses call it for every
   * operation, traced or not, so that the map also holds slots of filtered-out opcodes, and copy
   * the map only for a step they emit and keep.
   */
  protected Optional<Map<UInt256, UInt256>> recordStorage(
      final MessageFrame frame,
      final Operation currentOperation,
      final OperationResult operationResult) {
    if (!options.traceStorage() || operationResult.getHaltReason() != null) {
      return Optional.empty();
    }
    final String opName = currentOperation.getName();
    final UInt256 key;
    final UInt256 value;
    if ("SSTORE".equals(opName) && frame.getMaybeUpdatedStorage().isPresent()) {
      key = frame.getMaybeUpdatedStorage().get().getOffset();
      value = UInt256.fromBytes(frame.getMaybeUpdatedStorage().get().getValue());
    } else if ("SLOAD".equals(opName)
        && preExecutionStorageKey.isPresent()
        && TracedStack.size(frame) > 0) {
      // after SLOAD executes the loaded value sits at the top of the stack
      key = preExecutionStorageKey.get();
      value = UInt256.fromBytes(TracedStack.item(frame, 0));
    } else {
      return Optional.empty();
    }
    final Map<UInt256, UInt256> storage =
        accessedStorage.computeIfAbsent(frame.getRecipientAddress(), a -> new TreeMap<>());
    storage.put(key, value);
    return Optional.of(storage);
  }

  protected void markMemoryDirty(final MessageFrame frame, final Operation operation) {
    // MLOAD records the word it reads, which does not change memory
    if (frame.getMaybeUpdatedMemory().isPresent() && !"MLOAD".equals(operation.getName())) {
      memoryDirty = true;
    }
  }

  protected boolean memoryUnchangedSinceSnapshot(final MessageFrame frame) {
    return memorySnapshotFrame == frame && !memoryDirty && frame.getMaybeUpdatedMemory().isEmpty();
  }

  protected void resetStorage() {
    preExecutionStorageKey = Optional.empty();
    accessedStorage.clear();
  }

  private boolean shouldTraceOpcode(final Operation currentOpcode) {
    if (options.traceOpcodes().isEmpty()) {
      return true;
    }
    final boolean traceCurrentOpcode =
        options.traceOpcodes().contains(currentOpcode.getName().toLowerCase(Locale.ROOT));
    final boolean tracePreviousOpcode =
        previousOpcode != null
            && options.traceOpcodes().contains(previousOpcode.getName().toLowerCase(Locale.ROOT));
    if (!traceCurrentOpcode && !tracePreviousOpcode) {
      return false;
    }
    previousOpcode = currentOpcode;
    return true;
  }
}
