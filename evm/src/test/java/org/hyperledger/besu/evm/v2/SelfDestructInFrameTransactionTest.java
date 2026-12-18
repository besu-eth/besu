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
package org.hyperledger.besu.evm.v2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.evm.v2.ProgramRun.CALLEE;
import static org.hyperledger.besu.evm.v2.ProgramRun.CONTRACT;
import static org.hyperledger.besu.evm.v2.ProgramRun.SECOND_CALLEE;
import static org.hyperledger.besu.evm.v2.ProgramRun.SENDER;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.FrameTransactionContext.FrameInfo;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.v2.ProgramRun.Execution;

import java.math.BigInteger;
import java.util.List;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * EIP-8141: in a frame transaction, SELFDESTRUCT reverts the current call with empty return data,
 * before it reads the stack or charges gas. Each case runs on EVM v1 and v2, which must agree.
 */
class SelfDestructInFrameTransactionTest {

  private static final long GAS = 1_000_000L;
  private static final Wei CONTRACT_BALANCE = Wei.of(1_000_000);
  private static final List<Bytes32> SLOTS =
      IntStream.rangeClosed(0, 1).mapToObj(i -> Bytes32.leftPad(Bytes.of(i))).toList();
  private static final String ZERO_WORD = Bytes32.ZERO.toUnprefixedHexString();

  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 PUSH20 CALLEE GAS CALL RETURNDATASIZE STOP
  private static final String CALL_CALLEE = "5f5f5f5f5f73" + hex(CALLEE) + "5af13d00";
  // PUSH0 PUSH0 PUSH0 PUSH0 PUSH20 CALLEE GAS STATICCALL RETURNDATASIZE STOP
  private static final String STATICCALL_CALLEE = "5f5f5f5f73" + hex(CALLEE) + "5afa3d00";

  /** The contract runs SELFDESTRUCT itself: its call reverts, spending only what ran before. */
  @ParameterizedTest(name = "{0}, static {2}, EVM {3}")
  @CsvSource({
    "to another account, 73%sff, false, v1, 3",
    "to another account, 73%sff, false, v2, 3",
    "to itself, 30ff, false, v1, 2",
    "to itself, 30ff, false, v2, 2",
    "on an empty stack, ff, false, v1, 0",
    "on an empty stack, ff, false, v2, 0",
    "in a static call, 30ff, true, v1, 2",
    "in a static call, 30ff, true, v2, 2"
  })
  void revertsTheCallBeforeReadingTheStackOrChargingGas(
      final String name,
      final String code,
      final boolean isStatic,
      final String evmName,
      final long gasUsed) {
    final Bytes program = Bytes.fromHexString(code.formatted(hex(SECOND_CALLEE)));

    final Execution execution = inFrameTransaction(evm(evmName), program, Bytes.EMPTY, isStatic);

    // The call processor completes a reverted frame as failed; it did not halt.
    assertThat(execution.outcome().state()).isEqualTo(MessageFrame.State.COMPLETED_FAILED);
    assertThat(execution.outcome().haltReason()).isEmpty();
    assertThat(execution.outcome().revertReason()).isEmpty();
    assertThat(execution.outcome().remainingGas()).isEqualTo(GAS - gasUsed);
    assertThat(execution.frame().getOutputData()).isEqualTo(Bytes.EMPTY);
    assertThat(execution.outcome().selfDestructs()).isEmpty();
    assertThat(execution.worldUpdater().get(CONTRACT).getBalance()).isEqualTo(CONTRACT_BALANCE);
    assertThat(execution.worldUpdater().get(SECOND_CALLEE).getBalance()).isEqualTo(Wei.of(3));
    assertBothEvmsAgree(program, Bytes.EMPTY, isStatic);
  }

  /**
   * A callee that runs SELFDESTRUCT fails its call as REVERT would: the caller gets 0, no return
   * data, and the gas the callee did not spend.
   */
  @ParameterizedTest(name = "{0}, EVM {1}")
  @CsvSource({"CALL, v1", "CALL, v2", "STATICCALL, v1", "STATICCALL, v2"})
  void aCalleeThatSelfDestructsFailsItsCallAsARevertWould(final String call, final String evmName) {
    final Bytes program =
        Bytes.fromHexString(call.equals("STATICCALL") ? STATICCALL_CALLEE : CALL_CALLEE);
    // ADDRESS SELFDESTRUCT, and PUSH0 PUSH0 REVERT, which costs 2 more gas.
    final Bytes selfDestructs = Bytes.fromHexString("30ff");
    final Bytes reverts = Bytes.fromHexString("5f5ffd");
    final EVM evm = evm(evmName);

    final Execution execution = inFrameTransaction(evm, program, selfDestructs, false);
    final Execution reference = inFrameTransaction(evm, program, reverts, false);

    assertThat(execution.outcome().state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    // RETURNDATASIZE on top, then the result of the call.
    assertThat(execution.outcome().stack()).containsExactly(ZERO_WORD, ZERO_WORD);
    assertThat(execution.outcome().remainingGas())
        .isEqualTo(reference.outcome().remainingGas() + 2);
    assertThat(execution.worldUpdater().get(SECOND_CALLEE).getBalance()).isEqualTo(Wei.of(3));
    assertBothEvmsAgree(program, selfDestructs, false);
  }

  /** Outside a frame transaction SELFDESTRUCT runs as before. */
  @ParameterizedTest(name = "EVM {0}")
  @CsvSource({"v1", "v2"})
  void otherTransactionsAreUnaffected(final String evmName) {
    final Bytes program = Bytes.fromHexString("0x73" + hex(SECOND_CALLEE) + "ff");

    final Execution execution =
        ProgramRun.execute(evm(evmName), program, Bytes.EMPTY, Bytes.EMPTY, GAS, false, SLOTS);

    assertThat(execution.outcome().state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    assertThat(execution.worldUpdater().get(SECOND_CALLEE).getBalance())
        .isEqualTo(CONTRACT_BALANCE.add(ProgramRun.CALL_VALUE).add(Wei.of(3)));
  }

  private static void assertBothEvmsAgree(
      final Bytes program, final Bytes calleeCode, final boolean isStatic) {
    assertThat(inFrameTransaction(evm("v2"), program, calleeCode, isStatic).outcome())
        .isEqualTo(inFrameTransaction(evm("v1"), program, calleeCode, isStatic).outcome());
  }

  private static Execution inFrameTransaction(
      final EVM evm, final Bytes program, final Bytes calleeCode, final boolean isStatic) {
    return ProgramRun.executeTracedInFrameTransaction(
        evm, program, calleeCode, GAS, isStatic, SLOTS, context());
  }

  /** A frame transaction whose only frame, a DEFAULT one, is running. */
  private static FrameTransactionContext context() {
    final FrameTransactionContext context =
        new FrameTransactionContext(
            List.of(
                new FrameInfo(
                    FrameTransactionContext.MODE_DEFAULT,
                    0,
                    CONTRACT,
                    GAS,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)),
            SENDER,
            Bytes32.ZERO,
            0L,
            Wei.ONE,
            Wei.ONE,
            Wei.ONE);
    context.setCurrentFrameIndex(0);
    return context;
  }

  private static EVM evm(final String name) {
    final EvmConfiguration configuration = name.equals("v1") ? ProgramRun.V1 : ProgramRun.V2;
    return MainnetEVMs.bogota(new BogotaGasCalculator(), BigInteger.ONE, configuration);
  }

  private static String hex(final Address address) {
    return address.getBytes().toUnprefixedHexString();
  }
}
