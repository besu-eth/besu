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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.vm;

import static org.hyperledger.besu.evm.internal.Words.clampedToLong;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.TransactionTrace;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.Trace;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.tracing.TraceFrame;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

public class VmTraceGenerator {

  private int currentIndex = 0;
  private VmTrace currentTrace;
  private TraceFrame currentTraceFrame;
  private String currentOperation;
  private final TransactionTrace transactionTrace;
  private final VmTrace rootVmTrace = new VmTrace();
  private final Deque<VmTrace> parentTraces = new ArrayDeque<>();
  private int lastDepth = 0;

  public VmTraceGenerator(final TransactionTrace transactionTrace) {
    this.transactionTrace = transactionTrace;
  }

  /**
   * Generate a stream of trace result objects.
   *
   * @return a representation of generated traces.
   */
  public Stream<Trace> generateTraceStream() {
    return Stream.of(generateTrace());
  }

  /**
   * Generate trace representation from the specified transaction trace.
   *
   * @return a representation of the trace.
   */
  private Trace generateTrace() {
    parentTraces.add(rootVmTrace);
    if (transactionTrace != null && !transactionTrace.getTraceFrames().isEmpty()) {
      // The first opcode may be omitted from the operation list, so take the called code from its
      // frame rather than from the first reported operation.
      transactionTrace
          .getTransaction()
          .getInit()
          .or(() -> transactionTrace.getTraceFrames().get(0).getMaybeCode().map(Code::getBytes))
          .map(Bytes::toHexString)
          .ifPresent(rootVmTrace::setCode);
      final Iterator<TraceFrame> iter = transactionTrace.getTraceFrames().iterator();
      Optional<TraceFrame> nextTraceFrame =
          iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
      while (nextTraceFrame.isPresent()) {
        final TraceFrame traceFrame = nextTraceFrame.get();
        nextTraceFrame = iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
        addFrame(traceFrame, nextTraceFrame);
      }
    }
    return rootVmTrace;
  }

  /**
   * Add a trace frame to the VmTrace result object.
   *
   * @param frame the current trace frame
   */
  private void addFrame(final TraceFrame frame, final Optional<TraceFrame> nextTraceFrame) {
    handleDepthDecreased(frame);
    if (!mustIgnore(frame)) {
      initStep(frame);
      final VmOperation op = buildVmOperation();
      final VmOperationExecutionReport report = generateExecutionReport();
      generateTracingMemory(report);
      generateTracingPush(report);
      generateTracingStorage(report);
      handleDepthIncreased(op, report, nextTraceFrame);
      completeStep(frame, nextTraceFrame, op, report);
    }
    // Virtual frames do not open a VM subtrace; omitted real opcodes still change depth.
    if (!frame.isVirtualOperation()) {
      lastDepth = frame.getDepth();
    }
    // Call resumption lookup indexes raw frames, including omitted operations.
    currentIndex++;
  }

  private boolean mustIgnore(final TraceFrame frame) {
    if ("STOP".equals(frame.getOpcode()) && transactionTrace.getTraceFrames().size() == 1) {
      return true;
    } else if (frame.isVirtualOperation()) {
      // synthetic frame, such as a transaction sent directly to a precompile or a root creation
      // that failed before its first opcode: no opcode was executed
      return true;
    } else if (frame.getExceptionalHaltReason().isPresent()) {
      final Optional<ExceptionalHaltReason> haltReason = frame.getExceptionalHaltReason();
      return haltReason.get() != ExceptionalHaltReason.INVALID_JUMP_DESTINATION
          && haltReason.get() != ExceptionalHaltReason.INSUFFICIENT_GAS
          && haltReason.get() != ExceptionalHaltReason.ILLEGAL_STATE_CHANGE;
    } else {
      return false;
    }
  }

  private void completeStep(
      final TraceFrame frame,
      final Optional<TraceFrame> nextTraceFrame,
      final VmOperation op,
      final VmOperationExecutionReport report) {
    // add the operation representation to the list of traces
    if (ranOutOfGas(frame, nextTraceFrame)) {
      op.setVmOperationExecutionReport(null);
      op.setSub(null);
    } else {
      op.setVmOperationExecutionReport(report);
    }
    if (currentTrace != null) {
      currentTrace.add(op);
    }
  }

  private static boolean ranOutOfGas(
      final TraceFrame frame, final Optional<TraceFrame> nextTraceFrame) {
    return frame.getExceptionalHaltReason().orElse(null) == ExceptionalHaltReason.INSUFFICIENT_GAS
        && halted(frame, nextTraceFrame);
  }

  /**
   * Whether the opcode of this frame halted exceptionally, rather than only carrying a halt reason
   * the tracer added after it completed. The tracer gives a precompile's halt reason to the CALL
   * that ran it, the halt reason of a callee that fails before its first opcode to the CALL or
   * CREATE that started it, and a failed code deposit's to the RETURN of the creation. An opcode
   * that halts ends its call frame, and a RETURN that halts does so before it sets the frame's
   * output, while a code deposit fails only for non-empty code.
   */
  private static boolean halted(final TraceFrame frame, final Optional<TraceFrame> nextTraceFrame) {
    return frame.getExceptionalHaltReason().isPresent()
        && frame.getPrecompiledGasCost().isEmpty()
        && nextTraceFrame.map(next -> next.getDepth() < frame.getDepth()).orElse(true)
        && !("RETURN".equals(frame.getOpcode()) && !frame.getOutputData().isEmpty());
  }

  private void handleDepthIncreased(
      final VmOperation op,
      final VmOperationExecutionReport report,
      final Optional<TraceFrame> nextTraceFrame) {
    // check if next frame depth has increased i.e the current operation is a call
    switch (currentOperation) {
      case "STATICCALL":
      case "DELEGATECALL":
      case "CALLCODE":
      case "CALL":
      case "CREATE":
      case "CREATE2":
        findLastFrameIndexInCall(currentTraceFrame, currentIndex)
            .ifPresent(
                lastFrameIndex -> {
                  final TraceFrame lastFrameInCall =
                      transactionTrace.getTraceFrames().get(lastFrameIndex);
                  report.setUsed(lastFrameInCall.getGasRemaining());
                  lastFrameInCall
                      .getStack()
                      .filter(stack -> stack.length > 0)
                      .map(stack -> stack[stack.length - 1])
                      .map(last -> Quantity.create(UInt256.fromHexString(last.toHexString())))
                      .ifPresent(report::singlePush);
                  if (!currentOperation.startsWith("CREATE")) {
                    callOutputMemory(transactionTrace.getTraceFrames().get(lastFrameIndex - 1))
                        .ifPresent(report::setMem);
                  }
                });

        if (currentTraceFrame.getMaybeCode().map(Code::getSize).orElse(0) > 0) {
          if (nextTraceFrame.map(TraceFrame::getDepth).orElse(0) > currentTraceFrame.getDepth()) {
            op.setCost(currentTraceFrame.getGasRemainingPostExecution() + op.getCost());
            final VmTrace newSubTrace = new VmTrace();
            // The child's first opcode may be omitted from the operation list.
            nextTraceFrame
                .flatMap(TraceFrame::getMaybeCode)
                .map(code -> code.getBytes().toHexString())
                .ifPresent(newSubTrace::setCode);
            parentTraces.addLast(newSubTrace);
            op.setSub(newSubTrace);
          } else if (currentTraceFrame.getDepth() == 0) {
            op.setCost(
                currentTraceFrame.getGasRemaining()
                    - currentTraceFrame.getGasRemainingPostExecution());
            currentTraceFrame
                .getMaybeCode()
                .ifPresent(
                    code ->
                        op.setSub(
                            new VmTrace(
                                currentTraceFrame.getMaybeCode().get().getBytes().toHexString())));
          } else {
            op.setCost(op.getCost());
            op.setSub(null);
          }
        } else {
          if (currentTraceFrame.getPrecompiledGasCost().isPresent()) {
            op.setCost(op.getCost() + currentTraceFrame.getPrecompiledGasCost().orElse(0L));
          } else if ((currentOperation.equals("STATICCALL") || currentOperation.equals("CALL"))
              && nextTraceFrame.map(TraceFrame::getDepth).orElse(0)
                  > currentTraceFrame.getDepth()) {
            op.setCost(currentTraceFrame.getGasRemainingPostExecution() + op.getCost());
          }
          op.setSub(new VmTrace());
        }
        break;
      default:
        break;
    }
  }

  private void handleDepthDecreased(final TraceFrame frame) {
    // check if next frame depth has decreased i.e the current operation closes the parent trace
    if (currentTraceFrame != null && frame.getDepth() < lastDepth) {
      currentTrace = parentTraces.removeLast();
    }
  }

  private VmOperation buildVmOperation() {
    final VmOperation op = new VmOperation();
    // set gas cost and program counter
    op.setCost(currentTraceFrame.getGasCost().orElse(0L));
    op.setPc(currentTraceFrame.getPc());
    // op.setOperation(currentOperation);
    return op;
  }

  private VmOperationExecutionReport generateExecutionReport() {
    final VmOperationExecutionReport report = new VmOperationExecutionReport();
    // set gas remaining
    report.setUsed(
        currentTraceFrame.getGasRemaining() - (currentTraceFrame.getGasCost().orElse(0L)));
    return report;
  }

  private void generateTracingMemory(final VmOperationExecutionReport report) {
    switch (currentOperation) {
      case "MLOAD":
      case "MSTORE":
      case "MSTORE8":
        addUpdatedMemory(report);
        break;
      case "CALLDATACOPY":
      case "CODECOPY":
      case "EXTCODECOPY":
      case "RETURNDATACOPY":
      case "MCOPY":
        if (copyWroteMemory()) {
          addUpdatedMemory(report);
        }
        break;
      default:
        break;
    }
  }

  private void addUpdatedMemory(final VmOperationExecutionReport report) {
    currentTraceFrame
        .getMaybeUpdatedMemory()
        .map(
            updatedMemory ->
                new Mem(updatedMemory.getValue().toHexString(), updatedMemory.getOffset()))
        .ifPresent(report::setMem);
  }

  /**
   * A zero-length copy leaves the preceding CALL's return data in the frame's memory update. Check
   * the length on the pre-execution stack before attributing that write to the copy.
   */
  private boolean copyWroteMemory() {
    // The stack holds [..., length, src, dst] with an extra address on top for EXTCODECOPY.
    final int depth = currentOperation.equals("EXTCODECOPY") ? 4 : 3;
    return currentTraceFrame
        .getStack()
        .map(stack -> stack.length >= depth && !stack[stack.length - depth].isZero())
        .orElse(true);
  }

  private void generateTracingPush(final VmOperationExecutionReport report) {
    // set push from stack elements if some elements have been produced
    if (currentTraceFrame.getStackItemsProduced() > 0) {
      currentTraceFrame
          .getStackPostExecution()
          .filter(stack -> stack.length > 0)
          .ifPresent(
              stack ->
                  IntStream.range(0, currentTraceFrame.getStackItemsProduced())
                      .mapToObj(i -> Bytes.wrap(stack[stack.length - i - 1]).trimLeadingZeros())
                      .map(value -> Quantity.create(UInt256.fromHexString(value.toHexString())))
                      .forEach(report::addPush));
    }
  }

  private void generateTracingStorage(final VmOperationExecutionReport report) {
    // set storage if updated
    currentTraceFrame
        .getMaybeUpdatedStorage()
        .ifPresent(
            entry ->
                report.setStore(
                    new Store(
                        entry.getOffset().toQuantityHexString(),
                        entry.getValue().toQuantityHexString())));
  }

  /**
   * Set current trace from parents queue and retrieve next frame.
   *
   * @param frame the trace frame.
   */
  private void initStep(final TraceFrame frame) {
    this.currentTraceFrame = frame;
    this.currentOperation = frame.getOpcode();
    currentTrace = parentTraces.peekLast();
    // set smart contract code
    if (currentTrace != null && "0x".equals(currentTrace.getCode())) {
      currentTrace.setCode(
          currentTraceFrame.getMaybeCode().orElse(Code.EMPTY_CODE).getBytes().toHexString());
    }
  }

  /**
   * The memory a CALL-family operation wrote: its output window, filled with as much of the
   * callee's output as fits. The frame the caller resumes with reports only the last memory write
   * before it, which is its own if that opcode writes memory.
   *
   * @param calleeLastFrame the frame preceding the caller's resumption: the callee's last opcode,
   *     or the CALL itself when no callee opcode ran
   * @return the written memory, empty when nothing was copied
   */
  private Optional<Mem> callOutputMemory(final TraceFrame calleeLastFrame) {
    final Bytes output =
        calleeLastFrame.getDepth() == currentTraceFrame.getDepth() + 1
            ? calleeLastFrame.getOutputData()
            : currentTraceFrame.getPrecompileOutputData().orElse(Bytes.EMPTY);
    // the traced stack is the pre-execution snapshot, bottom to top:
    // [..., outSize, outOffset, inSize, inOffset, (value,) address, gas]
    final int outOffsetDepth =
        currentOperation.equals("CALL") || currentOperation.equals("CALLCODE") ? 6 : 5;
    return currentTraceFrame
        .getStack()
        .filter(stack -> stack.length > outOffsetDepth)
        .flatMap(
            stack -> {
              final long copied =
                  Math.min(clampedToLong(stack[stack.length - outOffsetDepth - 1]), output.size());
              return copied == 0
                  ? Optional.empty()
                  : Optional.of(
                      new Mem(
                          output.slice(0, (int) copied).toHexString(),
                          clampedToLong(stack[stack.length - outOffsetDepth])));
            });
  }

  /**
   * Find the index of the last frame in the call.
   *
   * @param callFrame the CALL frame
   * @param callIndex the CALL frame index
   * @return the index of the frame the caller resumes with, if any.
   */
  private OptionalInt findLastFrameIndexInCall(final TraceFrame callFrame, final int callIndex) {
    for (int i = callIndex; i < transactionTrace.getTraceFrames().size(); i++) {
      if (i + 1 < transactionTrace.getTraceFrames().size()) {
        final TraceFrame next = transactionTrace.getTraceFrames().get(i + 1);
        if (next.getPc() == (callFrame.getPc() + 1) && next.getDepth() == callFrame.getDepth()) {
          return OptionalInt.of(i + 1);
        }
      }
    }
    return OptionalInt.empty();
  }
}
