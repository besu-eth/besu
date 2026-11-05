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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.flat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.TransactionTrace;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.Trace;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.tracing.TraceFrame;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class FlatTraceGeneratorTest {
  @Mock private Transaction transaction;
  @Mock private TransactionProcessingResult transactionProcessingResult;

  private static Stream<Arguments> rootCallsWithoutReturnFrame() {
    final TraceFrame directPrecompile =
        TraceFrame.builder()
            .setOpcodeNumber(Integer.MAX_VALUE)
            .setDepth(0)
            .setGasRemaining(1000)
            .setValue(Wei.ZERO)
            .setInputData(Bytes.EMPTY)
            .setOutputData(Bytes.EMPTY)
            .setVirtualOperation(true)
            .setPrecompiledGasCost(15)
            .build();
    // A trace step limit can end the frames before the root call's RETURN.
    final TraceFrame firstStepOnly = frame("PUSH1", 0x60, 0);
    return Stream.of("0x", "0x123456")
        .flatMap(
            output ->
                Stream.of(
                    Arguments.of(output, directPrecompile), Arguments.of(output, firstStepOnly)));
  }

  @ParameterizedTest
  @MethodSource("rootCallsWithoutReturnFrame")
  public void setsRootOutputWithoutReturnFrame(final String outputHex, final TraceFrame frame) {
    final Bytes output = Bytes.fromHexString(outputHex);
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getTo()).thenReturn(Optional.of(Address.fromHexString("0x04")));
    Mockito.when(transaction.getPayload()).thenReturn(output);
    Mockito.when(transactionProcessingResult.getOutput()).thenReturn(output);
    Mockito.when(transactionProcessingResult.isSuccessful()).thenReturn(true);

    final TransactionTrace transactionTrace =
        new TransactionTrace(transaction, transactionProcessingResult, List.of(frame));

    final List<Trace> traces =
        FlatTraceGenerator.generateFromTransactionTrace(
                null, transactionTrace, null, new AtomicInteger())
            .toList();

    Assertions.assertThat(traces).hasSize(1);
    final FlatTrace trace = (FlatTrace) traces.getFirst();
    Assertions.assertThat(trace.getResult().get().getOutput()).isEqualTo(outputHex);
    Assertions.assertThat(trace.getAction().getInput()).isEqualTo(outputHex);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void keepsSiblingFailureLocal(final boolean firstReverts) {
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getTo()).thenReturn(Optional.of(Address.fromHexString("0x1234")));
    final TraceFrame firstTerminal =
        frame(firstReverts ? "REVERT" : "RETURN", firstReverts ? 0xfd : 0xf3, 1);
    final TraceFrame secondTerminal =
        frame(firstReverts ? "RETURN" : "REVERT", firstReverts ? 0xf3 : 0xfd, 1);
    final TransactionTrace transactionTrace =
        new TransactionTrace(
            transaction,
            transactionProcessingResult,
            List.of(
                frame("CALL", 0xf1, 0),
                firstTerminal,
                frame("CALL", 0xf1, 0),
                secondTerminal,
                frame("RETURN", 0xf3, 0)));

    final List<Trace> traces =
        FlatTraceGenerator.generateFromTransactionTrace(
                null, transactionTrace, null, new AtomicInteger())
            .toList();

    Assertions.assertThat(traces).hasSize(3);
    Assertions.assertThat(((FlatTrace) traces.get(0)).getError()).isNull();
    Assertions.assertThat(((FlatTrace) traces.get(firstReverts ? 1 : 2)).getError())
        .isEqualTo("Reverted");
    Assertions.assertThat(((FlatTrace) traces.get(firstReverts ? 2 : 1)).getError()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"CALL", "CALLCODE", "DELEGATECALL", "STATICCALL"})
  public void keepsHandledPrecompileFailureOffCaller(final String opcode) {
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getTo()).thenReturn(Optional.of(Address.fromHexString("0x1234")));
    final TraceFrame failedPrecompile =
        TraceFrame.from(frame(opcode, 0xf1, 0))
            .setIsPrecompile(true)
            .setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR))
            // The call's arguments, top last: no value is transferred to precompile 0x04.
            .setStack(
                Optional.of(
                    new Bytes[] {
                      Bytes.of(0),
                      Bytes.of(0),
                      Bytes.of(0),
                      Bytes.of(0),
                      Bytes.of(0),
                      Bytes.of(4),
                      Bytes.of(0xff)
                    }))
            .build();
    final TransactionTrace transactionTrace =
        new TransactionTrace(
            transaction,
            transactionProcessingResult,
            List.of(failedPrecompile, frame("RETURN", 0xf3, 0)));

    final List<Trace> traces =
        FlatTraceGenerator.generateFromTransactionTrace(
                null, transactionTrace, null, new AtomicInteger())
            .toList();

    Assertions.assertThat(traces).hasSize(1);
    Assertions.assertThat(((FlatTrace) traces.get(0)).getError()).isNull();
    Assertions.assertThat(((FlatTrace) traces.get(0)).getResult().get()).isNotNull();
  }

  private static TraceFrame frame(final String opcode, final int number, final int depth) {
    return TraceFrame.builder()
        .setOpcode(opcode)
        .setOpcodeNumber(number)
        .setDepth(depth)
        .setGasRemaining(1000)
        .setValue(Wei.ZERO)
        .setInputData(Bytes.EMPTY)
        .setOutputData(Bytes.EMPTY)
        .setStack(Optional.of(new Bytes[] {Bytes.of(0x42), Bytes.of(0xff)}))
        .build();
  }

  @Test
  public void testGenerateFromTransactionTraceWithRevertReason() {
    final Bytes revertReason = Bytes.random(32);
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transactionProcessingResult.getRevertReason())
        .thenReturn(Optional.of(revertReason));

    final TransactionTrace transactionTrace =
        new TransactionTrace(transaction, transactionProcessingResult, Collections.emptyList());
    final Stream<Trace> traceStream =
        FlatTraceGenerator.generateFromTransactionTrace(
            null, transactionTrace, null, new AtomicInteger());
    final List<Trace> traces = traceStream.collect(Collectors.toList());

    Assertions.assertThat(traces.isEmpty()).isFalse();
    Assertions.assertThat(traces.get(0)).isNotNull();
    Assertions.assertThat(traces.get(0) instanceof FlatTrace).isTrue();
    Assertions.assertThat(((FlatTrace) traces.get(0)).getRevertReason())
        .isEqualTo(revertReason.toHexString());
  }

  @Test
  public void truncatedOutOfGasCreateUsesTransactionResultNotOpenContext() {
    // --rpc-max-trace-steps can end the frame list mid-initcode (e.g. an infinite JUMP loop).
    // The open create context must not be reported as a successful deploy with gasUsed 0.
    final Bytes initCode = Bytes.fromHexString("0x5b600056");
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getNonce()).thenReturn(0L);
    Mockito.when(transaction.getTo()).thenReturn(Optional.empty());
    Mockito.when(transaction.getInit()).thenReturn(Optional.of(initCode));
    Mockito.when(transactionProcessingResult.isSuccessful()).thenReturn(false);
    Mockito.when(transactionProcessingResult.getExceptionalHaltReason())
        .thenReturn(Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
    Mockito.when(transactionProcessingResult.getRevertReason()).thenReturn(Optional.empty());
    Mockito.when(transactionProcessingResult.getGasRemaining()).thenReturn(0L);
    Mockito.when(transactionProcessingResult.getOutput()).thenReturn(Bytes.EMPTY);

    final TraceFrame firstStep =
        TraceFrame.builder()
            .setOpcode("JUMPDEST")
            .setOpcodeNumber(0x5b)
            .setDepth(0)
            .setGasRemaining(4_000_000L)
            .setGasCost(OptionalLong.of(1L))
            .setValue(Wei.ZERO)
            .setInputData(initCode)
            .setOutputData(Bytes.EMPTY)
            .build();

    final TransactionTrace transactionTrace =
        new TransactionTrace(transaction, transactionProcessingResult, List.of(firstStep));

    final FlatTrace trace =
        (FlatTrace)
            FlatTraceGenerator.generateFromTransactionTrace(
                    null, transactionTrace, null, new AtomicInteger())
                .toList()
                .getFirst();

    Assertions.assertThat(trace.getType()).isEqualTo("create");
    Assertions.assertThat(trace.getError()).isEqualTo("Out of gas");
    Assertions.assertThat(trace.getResult()).isNull();
  }

  @Test
  public void nestedCreateEndingInSelfDestructReportsEmptyCode() {
    final Address created = Address.fromHexString("0x0000000000000000000000000000000000001234");
    final Bytes initCode = Bytes.fromHexString("0x6000ff");
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getValue()).thenReturn(Wei.ZERO);
    Mockito.when(transaction.getTo()).thenReturn(Optional.of(Address.ZERO));
    Mockito.when(transaction.getPayload()).thenReturn(Bytes.EMPTY);
    Mockito.when(transactionProcessingResult.getRevertReason()).thenReturn(Optional.empty());

    final TraceFrame create =
        TraceFrame.builder()
            .setOpcode("CREATE")
            .setGasRemaining(100_000L)
            .setGasCost(OptionalLong.of(32_000L))
            .setDepth(0)
            .setRecipient(Address.ZERO)
            .setValue(Wei.ZERO)
            .setMaybeCode(Optional.of(new Code(initCode)))
            .build();
    final TraceFrame selfDestruct =
        TraceFrame.builder()
            .setOpcode("SELFDESTRUCT")
            .setGasRemaining(60_000L)
            .setGasCost(OptionalLong.of(5_000L))
            .setDepth(1)
            .setRecipient(created)
            .setValue(Wei.ZERO)
            .setOutputData(Bytes.EMPTY)
            .setStack(Optional.of(new Bytes[] {Bytes32.ZERO}))
            .build();

    final TransactionTrace trace =
        new TransactionTrace(
            transaction, transactionProcessingResult, List.of(create, selfDestruct));
    final FlatTrace creation =
        FlatTraceGenerator.generateFromTransactionTrace(null, trace, null, new AtomicInteger())
            .map(FlatTrace.class::cast)
            .filter(flatTrace -> flatTrace.getType().equals("create"))
            .findFirst()
            .orElseThrow();

    Assertions.assertThat(creation.getAction().getInit()).isEqualTo(initCode.toHexString());
    Assertions.assertThat(creation.getResult().get().getCode()).isEqualTo("0x");
    Assertions.assertThat(creation.getResult().get().getOutput()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"SELFDESTRUCT", "SENDALL"})
  public void sweepIsTracedAsSuicide(final String opcodeName) {
    final Address contract = Address.fromHexString("0x01");
    final Address beneficiary = Address.fromHexString("0x0b");
    Mockito.when(transaction.getSender()).thenReturn(Address.ZERO);
    Mockito.when(transaction.getValue()).thenReturn(Wei.ZERO);
    Mockito.when(transaction.getTo()).thenReturn(Optional.of(contract));
    Mockito.when(transaction.getPayload()).thenReturn(Bytes.EMPTY);
    final TraceFrame sweep = Mockito.mock(TraceFrame.class);
    Mockito.when(sweep.getOpcode()).thenReturn(opcodeName);
    Mockito.when(sweep.getGasRemaining()).thenReturn(10_000L);
    Mockito.when(sweep.getRecipient()).thenReturn(contract);
    Mockito.when(sweep.getStack())
        .thenReturn(Optional.of(new Bytes[] {Bytes32.leftPad(beneficiary.getBytes())}));
    Mockito.when(sweep.getMaybeRefunds()).thenReturn(Optional.of(Map.of(beneficiary, Wei.of(100))));

    final TransactionTrace transactionTrace =
        new TransactionTrace(transaction, transactionProcessingResult, List.of(sweep));
    final List<Trace> traces =
        FlatTraceGenerator.generateFromTransactionTrace(
                null, transactionTrace, null, new AtomicInteger())
            .collect(Collectors.toList());

    Assertions.assertThat(traces).hasSize(2);
    final FlatTrace suicide = (FlatTrace) traces.get(1);
    Assertions.assertThat(suicide.getType()).isEqualTo("suicide");
    Assertions.assertThat(suicide.getAction().getAddress())
        .isEqualTo(contract.getBytes().toHexString());
    Assertions.assertThat(suicide.getAction().getRefundAddress()).isEqualTo(beneficiary.toString());
    Assertions.assertThat(suicide.getAction().getBalance()).isEqualTo("0x64");
  }
}
