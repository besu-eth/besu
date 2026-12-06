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
import static org.hyperledger.besu.evm.v2.ProgramRun.CONTRACT;
import static org.hyperledger.besu.evm.v2.ProgramRun.SENDER;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.FrameTransactionContext.FrameInfo;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The EIP-8141 TXPARAM nonce parameter on the v1 interpreter and on EVM v2: 0x01 is the transaction
 * nonce, and 0x0D to 0x10 are undefined.
 */
class TxParamNonceParametersTest {

  private static final long GAS = 100_000L;
  private static final BigInteger MAX_U64 = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

  static Stream<Arguments> evmsAndNonces() {
    // 2^64-2, the largest nonce EIP-8141 admits, checks that the nonce reads as unsigned.
    return Stream.of(Arguments.of("v1", ProgramRun.V1), Arguments.of("v2", ProgramRun.V2))
        .flatMap(
            evm ->
                Stream.of(0L, 3L, -2L)
                    .map(nonce -> Arguments.of(evm.get()[0], evm.get()[1], nonce)));
  }

  @ParameterizedTest(name = "{0}, nonce {2}")
  @MethodSource("evmsAndNonces")
  void readsTheTransactionNonce(
      final String evmName, final EvmConfiguration configuration, final long nonce) {
    final ProgramRun.Outcome outcome = txparam(configuration, nonce, 0x01);
    assertThat(outcome.haltReason()).isEmpty();
    assertThat(outcome.stack())
        .containsExactly(
            Bytes32.leftPad(Bytes.wrap(BigInteger.valueOf(nonce).and(MAX_U64).toByteArray()))
                .toUnprefixedHexString());
  }

  static Stream<Arguments> evmsAndUndefinedParameters() {
    return Stream.of(Arguments.of("v1", ProgramRun.V1), Arguments.of("v2", ProgramRun.V2))
        .flatMap(
            evm ->
                Stream.of(0x0D, 0x0E, 0x0F, 0x10)
                    .map(param -> Arguments.of(evm.get()[0], evm.get()[1], param)));
  }

  @ParameterizedTest(name = "{0}, TXPARAM({2})")
  @MethodSource("evmsAndUndefinedParameters")
  void haltsOnParametersBeyondTheStateGasLeft(
      final String evmName, final EvmConfiguration configuration, final int param) {
    final ProgramRun.Outcome outcome = txparam(configuration, 3L, param);
    assertThat(outcome.haltReason()).isEqualTo("INVALID_OPERATION");
    assertThat(outcome.remainingGas()).isZero();
  }

  /** PUSH1 param, TXPARAM, STOP. */
  private static ProgramRun.Outcome txparam(
      final EvmConfiguration configuration, final long nonce, final int param) {
    return ProgramRun.executeTracedInFrameTransaction(
            MainnetEVMs.bogota(new AmsterdamGasCalculator(), BigInteger.ONE, configuration),
            Bytes.of(0x60, param, 0xb0, 0x00),
            Bytes.EMPTY,
            GAS,
            false,
            List.of(Bytes32.ZERO),
            context(nonce))
        .outcome();
  }

  /** A single SENDER frame targeting the contract, which is executing. */
  private static FrameTransactionContext context(final long nonce) {
    return new FrameTransactionContext(
        List.of(
            new FrameInfo(
                FrameTransactionContext.MODE_SENDER,
                0,
                CONTRACT,
                50_000L,
                0L,
                Wei.ZERO,
                Bytes.EMPTY)),
        List.of(),
        SENDER,
        Bytes32.ZERO,
        nonce,
        Wei.ONE,
        Wei.of(1_000),
        Wei.of(1_000));
  }
}
