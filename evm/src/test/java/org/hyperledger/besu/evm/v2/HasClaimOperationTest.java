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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.FrameTransactionContext.FrameInfo;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8141 HASCLAIM over a claim in memory, on the v1 interpreter and on EVM v2, and TXPARAM, which
 * no longer reads the signature hash.
 */
class HasClaimOperationTest {

  private static final long GAS = 100_000L;
  private static final Address VERIFIER = Address.fromHexString("0x81a3");
  private static final Bytes32 VERIFIER_WORD = Bytes32.leftPad(VERIFIER.getBytes());
  private static final Bytes KEY = Bytes.repeat((byte) 0x0b, 40);
  private static final Bytes SIGNATURE_HASH =
      Bytes.fromHexString("0x" + "51".repeat(32) + "77".repeat(8));

  // The proof frame's claim has a 40-byte zero message: it stands for the 40-byte signature hash.
  private static final Bytes RESOLVED_CLAIM = ProofClaim.encode(KEY, SIGNATURE_HASH);

  static Stream<Arguments> evms() {
    return Stream.of(Arguments.of("v1", ProgramRun.V1), Arguments.of("v2", ProgramRun.V2));
  }

  /** A context with a proof frame and the VERIFY frame that executes. */
  private static FrameTransactionContext context() {
    final FrameTransactionContext context =
        new FrameTransactionContext(
            List.of(
                new FrameInfo(
                    FrameTransactionContext.MODE_PROOF,
                    0,
                    VERIFIER,
                    GAS,
                    0L,
                    Wei.ZERO,
                    Bytes.concatenate(
                        ProofClaim.encode(KEY, Bytes.wrap(new byte[40])), Bytes.of(1, 2, 3))),
                new FrameInfo(
                    FrameTransactionContext.MODE_VERIFY,
                    FrameTransactionContext.APPROVE_SCOPE_MASK,
                    ProgramRun.CONTRACT,
                    GAS,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)),
            ProgramRun.SENDER,
            SIGNATURE_HASH,
            0L,
            Wei.ZERO,
            Wei.ZERO,
            Wei.ZERO);
    context.setCurrentFrameIndex(1);
    return context;
  }

  private static ProgramRun.Outcome run(final EvmConfiguration configuration, final Bytes code) {
    return ProgramRun.executeTracedInFrameTransaction(
            MainnetEVMs.bogota(new AmsterdamGasCalculator(), BigInteger.ONE, configuration),
            code,
            Bytes.EMPTY,
            GAS,
            false,
            List.of(Bytes32.ZERO),
            context())
        .outcome();
  }

  /** Stores the bytes at memory offset 0, one MSTORE per word, the last one zero-padded. */
  private static Bytes store(final Bytes bytes) {
    final List<Bytes> code = new ArrayList<>();
    for (int offset = 0; offset < bytes.size(); offset += Bytes32.SIZE) {
      final Bytes word = bytes.slice(offset, Math.min(Bytes32.SIZE, bytes.size() - offset));
      code.add(Bytes.of(0x7f));
      code.add(Bytes32.rightPad(word));
      code.add(Bytes.of(0x61, offset >> 8, offset & 0xff, 0x52));
    }
    return Bytes.concatenate(code);
  }

  /** PUSH2 length, PUSH2 offset, PUSH32 verifier. */
  private static Bytes operands(final Bytes32 verifier, final int offset, final int length) {
    return Bytes.concatenate(
        Bytes.of(0x61, length >> 8, length & 0xff, 0x61, offset >> 8, offset & 0xff, 0x7f),
        verifier);
  }

  private record Result(List<String> stack, long gas) {}

  /** Runs HASCLAIM after the setup, and reports its result and the gas it alone used. */
  private static Result hasClaim(final EvmConfiguration configuration, final Bytes setup) {
    final ProgramRun.Outcome before = run(configuration, Bytes.concatenate(setup, Bytes.of(0x00)));
    final ProgramRun.Outcome after =
        run(configuration, Bytes.concatenate(setup, Bytes.of(0xb4, 0x00)));
    return new Result(after.stack(), before.remainingGas() - after.remainingGas());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void provenClaimCostsACopyOfItsWords(final String evmName, final EvmConfiguration evm) {
    final Result result =
        hasClaim(
            evm,
            Bytes.concatenate(
                store(RESOLVED_CLAIM), operands(VERIFIER_WORD, 0, RESOLVED_CLAIM.size())));

    assertThat(RESOLVED_CLAIM.size()).isEqualTo(82);
    assertThat(result.stack()).containsExactly(word(1));
    // 3 + 3 per word, as CALLDATACOPY; the memory is already expanded.
    assertThat(result.gas()).isEqualTo(3L + 3L * 3);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void aZeroMessageInMemoryStandsForTheSignatureHash(
      final String evmName, final EvmConfiguration evm) {
    final Bytes zeroMessage = ProofClaim.encode(KEY, Bytes.wrap(new byte[40]));
    final Result result =
        hasClaim(
            evm,
            Bytes.concatenate(store(zeroMessage), operands(VERIFIER_WORD, 0, zeroMessage.size())));

    assertThat(result.stack()).containsExactly(word(1));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void aSliceLongerThanItsClaimDoesNotProveIt(final String evmName, final EvmConfiguration evm) {
    // The claim's lengths say 82 bytes, and the slice has 83.
    final Result result =
        hasClaim(
            evm,
            Bytes.concatenate(
                store(RESOLVED_CLAIM), operands(VERIFIER_WORD, 0, RESOLVED_CLAIM.size() + 1)));

    assertThat(result.stack()).containsExactly(word(0));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void anotherVerifierDoesNotProveTheClaim(final String evmName, final EvmConfiguration evm) {
    final Result result =
        hasClaim(
            evm,
            Bytes.concatenate(
                store(RESOLVED_CLAIM),
                operands(
                    Bytes32.leftPad(Address.fromHexString("0x81a1").getBytes()),
                    0,
                    RESOLVED_CLAIM.size())));

    assertThat(result.stack()).containsExactly(word(0));
  }

  static Stream<Arguments> evmsAndLengthsOutsideTheClaimSizes() {
    return evms()
        .flatMap(
            evm ->
                Stream.of(0, 65, 131, 0xffff)
                    .map(length -> Arguments.of(evm.get()[0], evm.get()[1], length)));
  }

  @ParameterizedTest(name = "{0}, length {2}")
  @MethodSource("evmsAndLengthsOutsideTheClaimSizes")
  void lengthOutsideTheClaimSizesCostsThreeAndLeavesMemoryAlone(
      final String evmName, final EvmConfiguration evm, final int length) {
    final Bytes setup = operands(VERIFIER_WORD, 0x1000, length);
    final Result result = hasClaim(evm, setup);

    assertThat(result.stack()).containsExactly(word(0));
    assertThat(result.gas()).isEqualTo(3L);
    assertThat(run(evm, Bytes.concatenate(setup, Bytes.of(0xb4, 0x00))).memory()).isEqualTo("0x");
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void missOutsideMemoryStillPaysForTheExpansion(final String evmName, final EvmConfiguration evm) {
    // 66 bytes at 0x20 expand memory from zero to four words: 3 * 4 + 4 * 4 / 512 = 12 gas.
    final Result result = hasClaim(evm, operands(VERIFIER_WORD, 0x20, 66));

    assertThat(result.stack()).containsExactly(word(0));
    assertThat(result.gas()).isEqualTo(3L + 3L * 3 + 12L);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void txParamHaltsOnTheRemovedSignatureHashParameters(
      final String evmName, final EvmConfiguration evm) {
    assertThat(run(evm, Bytes.of(0x60, 0x08, 0xb0, 0x00)).haltReason())
        .isEqualTo("INVALID_OPERATION");
    assertThat(run(evm, Bytes.of(0x60, 0x10, 0xb0, 0x00)).haltReason())
        .isEqualTo("INVALID_OPERATION");
  }

  private static String word(final int value) {
    return Bytes32.leftPad(Bytes.of(value)).toUnprefixedHexString();
  }
}
