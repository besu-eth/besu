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
package org.hyperledger.besu.ethereum.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.evm.internal.Words.clampedAdd;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class FrameTransactionGasTest {

  private static final BigInteger CHAIN_ID = BigInteger.valueOf(7_038_851_975L);

  /**
   * A transfer behind an expiry verifier frame, shaped like a bogota-devnet-1 spamoor transaction:
   * the expiry frame, a VERIFY frame approving both scopes and a SENDER frame, with one SECP256K1
   * entry.
   */
  private static Transaction expiryTransferTransaction() {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonce(666)
        .sender(Address.fromHexString("0x16f7d57da54f962220a557858b134a14fdae43ab"))
        .frames(
            List.of(
                new Frame(
                    Frame.MODE_VERIFY,
                    0,
                    Optional.of(
                        Address.fromHexString("0x81413f0cf12e9b6a49b1d0439e081c577d57ffff")),
                    5_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.fromHexString("0x000000006ad1479e")),
                new Frame(
                    Frame.MODE_VERIFY,
                    Frame.APPROVE_SCOPE_MASK,
                    Optional.empty(),
                    5_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY),
                new Frame(
                    Frame.MODE_SENDER,
                    0,
                    Optional.of(
                        Address.fromHexString("0xf49995b30fab79d05f1c1b54e9f9d2e1fcc812ad")),
                    30_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)))
        .frameSignatures(
            List.of(
                new FrameSignature(
                    FrameSignature.SCHEME_SECP256K1,
                    Bytes.EMPTY,
                    Bytes.EMPTY,
                    Bytes.fromHexString(
                        "0x01177d11083ec49b2d969a9f20b7cca634c1a204c2fba9e5d82ca262976b56093d3ce316"
                            + "721346ce060595b081d944226f997ec30b81dad6faa405d1609b3e0a62"))))
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.of(2_000_000_000L))
        .build();
  }

  private static final Address SENDER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");
  private static final Address OTHER =
      Address.fromHexString("0x2222222222222222222222222222222222222222");

  private static Frame frame(
      final Optional<Address> target,
      final long executionGas,
      final long stateGas,
      final Wei value,
      final Bytes data) {
    return new Frame(Frame.MODE_SENDER, 0, target, executionGas, stateGas, value, data);
  }

  private static Frame emptyFrame() {
    return frame(Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
  }

  @Test
  void signatureGasPerScheme() {
    assertThat(FrameTransactionGas.signatureGas(FrameSignature.SCHEME_ARBITRARY)).isEqualTo(100L);
    assertThat(FrameTransactionGas.signatureGas(FrameSignature.SCHEME_SECP256K1)).isEqualTo(2_800L);
    assertThat(FrameTransactionGas.signatureGas(FrameSignature.SCHEME_P256)).isEqualTo(6_700L);
    assertThat(FrameTransactionGas.signatureGas(3)).isEqualTo(-1L);
    assertThat(FrameTransactionGas.signatureGas(-1)).isEqualTo(-1L);
  }

  @Test
  void intrinsicGasOfASingleEmptyFrame() {
    assertThat(FrameTransactionGas.intrinsicGas(List.of(emptyFrame()), List.of(), SENDER))
        .isEqualTo(12_000L + 475L);
  }

  @Test
  void intrinsicGasChargesEachFrame() {
    assertThat(
            FrameTransactionGas.intrinsicGas(
                List.of(emptyFrame(), emptyFrame(), emptyFrame()), List.of(), SENDER))
        .isEqualTo(12_000L + 3 * 475L);
  }

  @Test
  void intrinsicGasChargesFrameDataAsTokens() {
    // One zero byte (1 token) and one non-zero byte (4 tokens), at 4 gas per token.
    final Frame withData = frame(Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.fromHexString("0x00ff"));
    assertThat(FrameTransactionGas.intrinsicGas(List.of(withData), List.of(), SENDER))
        .isEqualTo(12_000L + 475L + 20L);
  }

  @Test
  void valueCostAppliesOnlyToAnotherTarget() {
    final long base = 12_000L + 475L;
    final Frame toOther = frame(Optional.of(OTHER), 0L, 0L, Wei.ONE, Bytes.EMPTY);
    final Frame toSender = frame(Optional.of(SENDER), 0L, 0L, Wei.ONE, Bytes.EMPTY);
    final Frame noTarget = frame(Optional.empty(), 0L, 0L, Wei.ONE, Bytes.EMPTY);
    final Frame zeroValue = frame(Optional.of(OTHER), 0L, 0L, Wei.ZERO, Bytes.EMPTY);

    assertThat(FrameTransactionGas.intrinsicGas(List.of(toOther), List.of(), SENDER))
        .isEqualTo(base + 6_000L);
    assertThat(FrameTransactionGas.intrinsicGas(List.of(toSender), List.of(), SENDER))
        .isEqualTo(base);
    assertThat(FrameTransactionGas.intrinsicGas(List.of(noTarget), List.of(), SENDER))
        .isEqualTo(base);
    assertThat(FrameTransactionGas.intrinsicGas(List.of(zeroValue), List.of(), SENDER))
        .isEqualTo(base);
  }

  @Test
  void intrinsicGasChargesSignatureBytesAndVerification() {
    // 65 non-zero signature bytes at 16 gas each, plus the secp256k1 verification cost.
    final FrameSignature secp256k1 =
        new FrameSignature(
            FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, Bytes.repeat((byte) 7, 65));
    assertThat(FrameTransactionGas.intrinsicGas(List.of(emptyFrame()), List.of(secp256k1), SENDER))
        .isEqualTo(12_000L + 475L + 65 * 16L + 2_800L);

    // The signer and msg fields are charged as calldata too.
    final FrameSignature arbitrary =
        new FrameSignature(
            FrameSignature.SCHEME_ARBITRARY,
            OTHER.getBytes(),
            Bytes.repeat((byte) 0, 32),
            Bytes.of(1));
    assertThat(FrameTransactionGas.intrinsicGas(List.of(emptyFrame()), List.of(arbitrary), SENDER))
        .isEqualTo(12_000L + 475L + 20 * 16L + 32 * 4L + 16L + 100L);
  }

  @Test
  void anUnknownSignatureSchemeSaturatesTheIntrinsicGas() {
    final FrameSignature unknown = new FrameSignature(7, Bytes.EMPTY, Bytes.EMPTY, Bytes.EMPTY);
    assertThat(FrameTransactionGas.intrinsicGas(List.of(emptyFrame()), List.of(unknown), SENDER))
        .isEqualTo(Long.MAX_VALUE);
    assertThat(
            FrameTransactionGas.calldataFloorGas(List.of(emptyFrame()), List.of(unknown), SENDER))
        .isEqualTo(Long.MAX_VALUE);
    assertThat(FrameTransactionGas.maxGas(List.of(emptyFrame()), List.of(unknown), SENDER))
        .isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void calldataFloorPricesEveryByteAtTheFloorRate() {
    // Floor: 4 tokens per byte, zero or not, at 16 gas per token, on top of the fixed costs.
    final Frame withData = frame(Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.fromHexString("0x00ff"));
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withData), List.of(), SENDER))
        .isEqualTo(12_000L + 475L + 16L * (2 * 4L));

    final FrameSignature secp256k1 =
        new FrameSignature(
            FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, Bytes.repeat((byte) 7, 65));
    final Frame toOther = frame(Optional.of(OTHER), 0L, 0L, Wei.ONE, Bytes.EMPTY);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(toOther), List.of(secp256k1), SENDER))
        .isEqualTo(12_000L + 475L + 6_000L + 2_800L + 16L * (65 * 4L));
  }

  @Test
  void totalGasLimitsSumTheFrames() {
    final List<Frame> frames =
        List.of(
            frame(Optional.empty(), 100L, 7L, Wei.ZERO, Bytes.EMPTY),
            frame(Optional.empty(), 250L, 11L, Wei.ZERO, Bytes.EMPTY));
    assertThat(FrameTransactionGas.totalExecutionGasLimit(frames)).isEqualTo(350L);
    assertThat(FrameTransactionGas.totalStateGasLimit(frames)).isEqualTo(18L);
    assertThat(FrameTransactionGas.totalExecutionGasLimit(List.of())).isZero();
  }

  @Test
  void totalGasLimitsSaturate() {
    final List<Frame> frames =
        List.of(
            frame(Optional.empty(), Long.MAX_VALUE, Long.MAX_VALUE, Wei.ZERO, Bytes.EMPTY),
            frame(Optional.empty(), 1L, 1L, Wei.ZERO, Bytes.EMPTY));
    assertThat(FrameTransactionGas.totalExecutionGasLimit(frames)).isEqualTo(Long.MAX_VALUE);
    assertThat(FrameTransactionGas.totalStateGasLimit(frames)).isEqualTo(Long.MAX_VALUE);
    assertThat(FrameTransactionGas.maxGas(frames, List.of(), SENDER)).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void maxGasIsTheStandardLimitWhenExecutionDominates() {
    final List<Frame> frames =
        List.of(frame(Optional.empty(), 50_000L, 10_000L, Wei.ZERO, Bytes.EMPTY));
    final long intrinsic = FrameTransactionGas.intrinsicGas(frames, List.of(), SENDER);
    assertThat(FrameTransactionGas.maxGas(frames, List.of(), SENDER))
        .isEqualTo(intrinsic + 50_000L + 10_000L);
  }

  @Test
  void maxGasIsTheFloorPlusStateGasWhenCalldataDominates() {
    // 1,000 zero bytes cost 4,000 gas of intrinsic calldata but 64,000 on the floor.
    final List<Frame> frames =
        List.of(frame(Optional.empty(), 0L, 10_000L, Wei.ZERO, Bytes.repeat((byte) 0, 1_000)));
    final long floor = FrameTransactionGas.calldataFloorGas(frames, List.of(), SENDER);
    assertThat(floor).isGreaterThan(FrameTransactionGas.intrinsicGas(frames, List.of(), SENDER));
    assertThat(FrameTransactionGas.maxGas(frames, List.of(), SENDER)).isEqualTo(floor + 10_000L);
  }

  @Test
  void gasOfATransactionUsesItsFramesAndSignatures() {
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(5)
            .sender(SENDER)
            .frames(List.of(emptyFrame()))
            .maxPriorityFeePerGas(Wei.ONE)
            .maxFee(Wei.ONE)
            .build();
    // EIP-8141 prices no nonce field: an empty frame pays only the base and per-frame costs.
    assertThat(FrameTransactionGas.intrinsicGas(transaction))
        .isEqualTo(FrameTransactionGas.intrinsicGas(List.of(emptyFrame()), List.of(), SENDER))
        .isEqualTo(12_000L + 475L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction))
        .isEqualTo(FrameTransactionGas.calldataFloorGas(List.of(emptyFrame()), List.of(), SENDER))
        .isEqualTo(12_000L + 475L);
  }

  /**
   * Worked out by hand from the EIP-8141 formulas, since no fixture exists for an EIP-8141-only
   * fork. Intrinsic: 12,000 + 3 x 475 = 13,425; the expiry data 0x000000006ad1479e is four zero and
   * four non-zero bytes, (4 + 4 x 4) x 4 = 80; the empty-msg secp256k1 entry prices its 65
   * signature bytes by length, 65 x 4 x 4 = 1,040, and verifies for 2,800: 17,345 in all. Floor:
   * 13,425 + 2,800 + 16 x (8 + 65) x 4 = 20,897. max_gas adds the 40,000 frame execution gas to the
   * intrinsic gas.
   */
  @Test
  void expiryTransferTransactionGas() {
    final Transaction transaction = expiryTransferTransaction();

    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(17_345L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(20_897L);
    assertThat(transaction.getGasLimit()).isEqualTo(57_345L);
  }

  /**
   * The cost of a 32-byte ARBITRARY signature over an empty one, after test_elided_signatures.py::
   * test_elided_signature_priced_by_length: an empty-msg entry pays 16 gas per byte, zero or not,
   * while an explicit-msg entry keeps the 4 gas price of a zero byte. The floor prices every byte
   * at 64 gas either way.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "empty_msg-zero_bytes, 0x, 0x00, 512",
    "empty_msg-nonzero_bytes, 0x, 0xab, 512",
    "explicit_msg-zero_bytes, 0x5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a, 0x00, 128",
    "explicit_msg-nonzero_bytes, 0x5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a, 0xab, 512"
  })
  void elidedSignatureBytesArePricedByLength(
      final String name, final String msg, final String fill, final long expectedIntrinsicCost) {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final List<Frame> frames =
        List.of(
            new Frame(
                Frame.MODE_VERIFY,
                Frame.APPROVE_SCOPE_MASK,
                Optional.empty(),
                50_000L,
                0L,
                Wei.ZERO,
                Bytes.EMPTY));
    final Bytes witness = Bytes.repeat(Bytes.fromHexString(fill).get(0), 32);
    final List<FrameSignature> withWitness =
        List.of(
            new FrameSignature(
                FrameSignature.SCHEME_ARBITRARY, Bytes.EMPTY, Bytes.fromHexString(msg), witness));
    final List<FrameSignature> withoutWitness =
        List.of(
            new FrameSignature(
                FrameSignature.SCHEME_ARBITRARY,
                Bytes.EMPTY,
                Bytes.fromHexString(msg),
                Bytes.EMPTY));
    assertThat(
            FrameTransactionGas.intrinsicGas(frames, withWitness, sender)
                - FrameTransactionGas.intrinsicGas(frames, withoutWitness, sender))
        .isEqualTo(expectedIntrinsicCost);
    assertThat(
            FrameTransactionGas.calldataFloorGas(frames, withWitness, sender)
                - FrameTransactionGas.calldataFloorGas(frames, withoutWitness, sender))
        .isEqualTo(2_048L);
  }

  static Stream<Arguments> capVectors() {
    return Stream.of(
        Arguments.of("at_cap-standard", FrameGasCapVectors.atCapStandard(), 16_777_216L, false),
        Arguments.of(
            "above_cap-standard", FrameGasCapVectors.aboveCapStandard(), 16_777_217L, false),
        Arguments.of("at_cap-floor", FrameGasCapVectors.atCapFloor(), 16_777_174L, true),
        Arguments.of("above_cap-floor", FrameGasCapVectors.aboveCapFloor(), 16_777_238L, true));
  }

  /**
   * The bound the EIP-7825 cap applies to, max(intrinsic + execution gas, calldata floor), of the
   * {@link FrameGasCapVectors}, and the derived gas limit, which adds the declared state gas.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("capVectors")
  void capBoundIsTheLargerOfStandardGasAndFloor(
      final String name,
      final Transaction transaction,
      final long expectedBound,
      final boolean floorBinds) {
    final List<Frame> frames = transaction.getFrames().orElseThrow();
    final long standard =
        clampedAdd(
            FrameTransactionGas.intrinsicGas(transaction),
            FrameTransactionGas.totalExecutionGasLimit(frames));
    final long floor = FrameTransactionGas.calldataFloorGas(transaction);

    assertThat(Math.max(standard, floor)).isEqualTo(expectedBound);
    assertThat(floor > standard).isEqualTo(floorBinds);
    assertThat(transaction.getGasLimit())
        .isEqualTo(expectedBound + FrameTransactionGas.totalStateGasLimit(frames));
  }
}
