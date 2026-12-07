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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.TransactionTrace;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.vm.AbstractDebugOperationTracer;
import org.hyperledger.besu.evm.tracing.TraceFrame;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.apache.tuweni.bytes.Bytes;

@JsonPropertyOrder({
  "gas",
  "failed",
  "returnValue",
  "structLogs",
  "regularGasUsed",
  "stateGasUsed",
  "gasRefund",
  "truncated"
})
public class OpCodeLoggerTracerResult {

  private final List<StructLog> structLogs;
  private final String returnValue;
  private final long gas;
  private final boolean failed;
  private final boolean truncated;
  private final Long regularGasUsed;
  private final Long stateGasUsed;
  private final Long gasRefund;

  public OpCodeLoggerTracerResult(final TransactionTrace transactionTrace) {
    this(transactionTrace, false, false);
  }

  public OpCodeLoggerTracerResult(
      final TransactionTrace transactionTrace,
      final boolean truncated,
      final boolean stateGasActive) {
    gas = transactionTrace.getGas();
    final Bytes output = transactionTrace.getResult().getOutput();
    returnValue = output.toHexString();
    structLogs = new ArrayList<>(transactionTrace.getTraceFrames().size());
    transactionTrace.getTraceFrames().parallelStream()
        .filter(frame -> !isSyntheticEndOfCodeStop(frame) && !isRootPrecompileCall(frame))
        .map(OpCodeLoggerTracerResult::createStructLog)
        .forEachOrdered(structLogs::add);
    failed = !transactionTrace.getResult().isSuccessful();
    this.truncated = truncated;
    final TransactionProcessingResult result = transactionTrace.getResult();
    regularGasUsed = stateGasActive ? result.getExecutionGasUsedForBlock() : null;
    stateGasUsed = stateGasActive ? result.getStateGasUsed() : null;
    gasRefund = stateGasActive ? result.getGasRefund() : null;
  }

  public static Collection<DebugTraceTransactionResult> of(
      final Collection<TransactionTrace> traces) {
    return DebugTraceTransactionResult.of(traces, OpCodeLoggerTracerResult::new);
  }

  private static StructLog createStructLog(final TraceFrame frame) {
    return frame
        .getExceptionalHaltReason()
        .map(__ -> (StructLog) new StructLogWithError(frame))
        .orElse(new StructLog(frame));
  }

  private static boolean isSyntheticEndOfCodeStop(final TraceFrame frame) {
    return AbstractDebugOperationTracer.isSyntheticEmptyCodeStop(
        frame.isVirtualOperation(),
        frame.getOpcode(),
        frame.getMaybeCode().map(code -> code.getSize()).orElse(-1));
  }

  // Matches by the missing opcode rather than isVirtualOperation(): past the step limit, a later
  // precompile call writes its data into the last traced frame, which can be a virtual STOP.
  private static boolean isRootPrecompileCall(final TraceFrame frame) {
    return frame.isPrecompile() && frame.getOpcode().isEmpty();
  }

  @JsonGetter(value = "structLogs")
  public List<StructLog> getStructLogs() {
    return structLogs;
  }

  @JsonGetter(value = "returnValue")
  public String getReturnValue() {
    return returnValue;
  }

  @JsonGetter(value = "gas")
  public long getGas() {
    return gas;
  }

  @JsonGetter(value = "failed")
  public boolean failed() {
    return failed;
  }

  @JsonGetter(value = "regularGasUsed")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public Long getRegularGasUsed() {
    return regularGasUsed;
  }

  @JsonGetter(value = "stateGasUsed")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public Long getStateGasUsed() {
    return stateGasUsed;
  }

  @JsonGetter(value = "gasRefund")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public Long getGasRefund() {
    return gasRefund;
  }

  @JsonGetter(value = "truncated")
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public boolean truncated() {
    return truncated;
  }
}
