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

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.FrameTransactionContext.FrameInfo;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.v2.ProgramRun.Execution;

import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8141 APPROVE in a static context: it halts exceptionally unless the frame is a VERIFY frame,
 * on the v1 interpreter and on EVM v2.
 */
class ApproveStaticContextTest {

  private static final long GAS = 100_000L;

  static Stream<Arguments> evms() {
    return Stream.of(Arguments.of("v1", ProgramRun.V1), Arguments.of("v2", ProgramRun.V2));
  }

  // STATICCALL(50000, CALLEE, 0, 0, 0, 0), then return its success flag as a word
  private static final Bytes STATIC_CALL_CALLEE =
      Bytes.fromHexString("0x6000600060006000" + "62ca11ee" + "61c350fa" + "60005260206000f3");

  /** APPROVE(0, 0, scope), as the callee's code. */
  private static Bytes approve(final int scope) {
    return Bytes.of(0x60, scope, 0x60, 0x00, 0x60, 0x00, 0xaa);
  }

  private static Execution run(
      final EvmConfiguration configuration,
      final int scope,
      final boolean isStatic,
      final FrameTransactionContext context) {
    final EVM evm = MainnetEVMs.bogota(new AmsterdamGasCalculator(), BigInteger.ONE, configuration);
    return ProgramRun.executeTracedInFrameTransaction(
        evm, STATIC_CALL_CALLEE, approve(scope), GAS, isStatic, List.of(), context);
  }

  // The callee is the sender, and every frame targets it.
  private static FrameTransactionContext context(final List<FrameInfo> frames, final int current) {
    final FrameTransactionContext context =
        new FrameTransactionContext(
            frames, CALLEE, Bytes.wrap(new byte[40]), 0L, Wei.ONE, Wei.ONE, Wei.ZERO);
    context.setCurrentFrameIndex(current);
    return context;
  }

  private static FrameInfo frame(final int mode, final int flags) {
    return new FrameInfo(mode, flags, CALLEE, GAS, 0L, Wei.ZERO, Bytes.EMPTY);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void approveInStaticCallOfSenderFrameHalts(
      final String name, final EvmConfiguration configuration) {
    // A VERIFY frame has approved execution; the SENDER frame may approve payment.
    final FrameTransactionContext context =
        context(
            List.of(
                frame(
                    FrameTransactionContext.MODE_VERIFY, FrameTransactionContext.APPROVE_EXECUTION),
                frame(
                    FrameTransactionContext.MODE_SENDER, FrameTransactionContext.APPROVE_PAYMENT)),
            1);
    context.approveSender();

    final Execution execution =
        run(configuration, FrameTransactionContext.APPROVE_PAYMENT, false, context);

    assertThat(execution.outcome().steps())
        .anySatisfy(
            step ->
                assertThat(step)
                    .contains("APPROVE")
                    .contains("halt " + ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
    // The STATICCALL failed, and no payer was approved.
    assertThat(execution.outcome().output()).isEqualTo(Bytes32.ZERO.toHexString());
    assertThat(context.payer()).isNull();
    assertThat(execution.worldUpdater().get(CALLEE).getNonce()).isZero();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void approveInStaticCallOfVerifyFrameApproves(
      final String name, final EvmConfiguration configuration) {
    final FrameTransactionContext context =
        context(
            List.of(
                frame(
                    FrameTransactionContext.MODE_VERIFY,
                    FrameTransactionContext.APPROVE_SCOPE_MASK)),
            0);

    // A VERIFY frame runs statically.
    final Execution execution =
        run(configuration, FrameTransactionContext.APPROVE_SCOPE_MASK, true, context);

    assertThat(execution.outcome().output()).isEqualTo(Bytes32.leftPad(Bytes.of(1)).toHexString());
    assertThat(context.senderApproved()).isTrue();
    assertThat(context.payer()).isEqualTo(CALLEE);
    assertThat(execution.worldUpdater().get(CALLEE).getNonce()).isEqualTo(1L);
  }
}
