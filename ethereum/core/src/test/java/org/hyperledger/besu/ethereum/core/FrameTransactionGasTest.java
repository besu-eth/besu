/*
 * Copyright contributors to Hyperledger Besu.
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
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionEncoder;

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
   * a proof frame with the sender's secp256k1 signature, the expiry frame, a VERIFY frame approving
   * both scopes and a SENDER frame.
   */
  private static Transaction expiryTransferTransaction() {
    final Address sender = Address.fromHexString("0x16f7d57da54f962220a557858b134a14fdae43ab");
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonce(666)
        .sender(sender)
        .frames(
            List.of(
                ProofFrames.secp256k1(sender),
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
                    Bytes.of(0)),
                new Frame(
                    Frame.MODE_SENDER,
                    0,
                    Optional.of(
                        Address.fromHexString("0xf49995b30fab79d05f1c1b54e9f9d2e1fcc812ad")),
                    30_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)))
        .proofs(
            List.of(
                Bytes.fromHexString(
                    "0x01177d11083ec49b2d969a9f20b7cca634c1a204c2fba9e5d82ca262976b56093d3ce316"
                        + "721346ce060595b081d944226f997ec30b81dad6faa405d1609b3e0a62")))
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.of(2_000_000_000L))
        .build();
  }

  /**
   * Worked out by hand from the EIP-8141 formulas, since no fixture exists for an EIP-8141-only
   * fork. Intrinsic: 12,000 + 4 x 475 = 13,900; the proof frame's claim is 44 zero and 20 non-zero
   * bytes, 124 tokens, and its 65-byte proof is priced by length, 260 tokens; the expiry data
   * 0x000000006ad1479e is 20 tokens and the VERIFY data 0x00 one: 13,900 + 405 x 4 = 15,520. Floor:
   * 12,000 + 64 x 462 = 41,568, where each frame serializes to 79 bytes plus its data, 147 + 87 +
   * 80 + 79, and the proof to its 4-byte offset plus its 65 bytes, 69. max_gas adds the 43,100
   * frame execution gas to the intrinsic gas.
   */
  @Test
  void expiryTransferTransactionGas() {
    final Transaction transaction = expiryTransferTransaction();

    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(15_520L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(41_568L);
    assertThat(transaction.getGasLimit()).isEqualTo(58_620L);
  }

  /**
   * Two empty frames serialize to 79 bytes each: the floor is 12,000 + 64 x 158, with no frame
   * cost.
   */
  @Test
  void floorHasNoPerFrameCost() {
    final Frame empty =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(empty, empty))).isEqualTo(22_112L);
  }

  /** A frame's target and limits are fixed-size SSZ fields, so they don't change the floor. */
  @Test
  void floorIgnoresTheTargetAndLimits() {
    final Address target = Address.fromHexString("0x2222222222222222222222222222222222222222");
    final Frame noTarget =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final Frame withTarget =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(target), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final Frame withLimits =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 1_000L, 1_000L, Wei.ZERO, Bytes.EMPTY);

    final long base = FrameTransactionGas.calldataFloorGas(List.of(noTarget));
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withTarget))).isEqualTo(base);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withLimits))).isEqualTo(base);
  }

  /** The value transfer cost is charged on the intrinsic side only. */
  @Test
  void floorHasNoValueTransferCost() {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Address target = Address.fromHexString("0x2222222222222222222222222222222222222222");
    final Frame noValue =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(target), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final Frame withValue =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(target), 0L, 0L, Wei.ONE, Bytes.EMPTY);

    assertThat(
            FrameTransactionGas.intrinsicGas(List.of(withValue), sender)
                - FrameTransactionGas.intrinsicGas(List.of(noValue), sender))
        .isEqualTo(6_000L);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withValue)))
        .isEqualTo(FrameTransactionGas.calldataFloorGas(List.of(noValue)));
  }

  /**
   * A proof is priced by the length its frame declares, whatever its bytes: 16 gas per byte, and 64
   * gas per byte on the floor.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"zero_bytes, 0x00", "nonzero_bytes, 0xab"})
  void proofBytesArePricedByLength(final String name, final String fill) {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Transaction withProof =
        proofTransaction(sender, Bytes.repeat(Bytes.fromHexString(fill).get(0), 32));
    final Transaction emptyProof = proofTransaction(sender, Bytes.EMPTY);
    assertThat(
            FrameTransactionGas.intrinsicGas(withProof)
                - FrameTransactionGas.intrinsicGas(emptyProof))
        .isEqualTo(512L);
    assertThat(
            FrameTransactionGas.calldataFloorGas(withProof)
                - FrameTransactionGas.calldataFloorGas(emptyProof))
        .isEqualTo(2_048L);
  }

  /** A transaction whose only frame is a proof frame declaring the length of its proof. */
  private static Transaction proofTransaction(final Address sender, final Bytes proof) {
    final Frame frame = ProofFrames.secp256k1(sender);
    return frameTransaction(
        sender,
        List.of(
            withData(frame, Bytes.concatenate(frame.claim(), Bytes.ofUnsignedInt(proof.size())))),
        List.of(proof));
  }

  /**
   * The floor charges 64 gas for every byte that a frame or a proof adds to the serialized
   * transaction.
   */
  @Test
  void floorChargesEachSerializedByteOfTheFramesAndProofs() {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Frame verify =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            50_000L,
            0L,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction oneFrame = frameTransaction(sender, List.of(verify), List.of());
    final Transaction threeFrames =
        frameTransaction(
            sender,
            List.of(
                ProofFrames.secp256k1(sender),
                verify,
                withData(verify, Bytes.fromHexString("0x0102"))),
            List.of(Bytes.wrap(new byte[ProofFrames.SECP256K1_PROOF_SIZE])));

    final int addedBytes =
        FrameTransactionEncoder.encode(threeFrames).size()
            - FrameTransactionEncoder.encode(oneFrame).size();
    assertThat(
            FrameTransactionGas.calldataFloorGas(threeFrames)
                - FrameTransactionGas.calldataFloorGas(oneFrame))
        .isEqualTo(64L * addedBytes);
  }

  private static Transaction frameTransaction(
      final Address sender, final List<Frame> frames, final List<Bytes> proofs) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonce(0)
        .sender(sender)
        .frames(frames)
        .proofs(proofs)
        .maxFee(Wei.ONE)
        .maxPriorityFeePerGas(Wei.ZERO)
        .build();
  }

  /** Outside a proof frame, frame data is priced by value: a zero byte costs 4 gas. */
  @Test
  void otherFrameDataIsPricedByValue() {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Frame empty =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(sender), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    assertThat(
            FrameTransactionGas.intrinsicGas(
                    List.of(withData(empty, Bytes.wrap(new byte[32]))), sender)
                - FrameTransactionGas.intrinsicGas(List.of(empty), sender))
        .isEqualTo(128L);
  }

  private static Frame withData(final Frame frame, final Bytes data) {
    return new Frame(
        frame.mode(),
        frame.flags(),
        frame.target(),
        frame.executionGasLimit(),
        frame.stateGasLimit(),
        frame.value(),
        data);
  }

  static Stream<Arguments> capVectors() {
    return Stream.of(
        Arguments.of("at_cap-standard", FrameGasCapVectors.atCapStandard(), 16_777_216L, false),
        Arguments.of(
            "above_cap-standard", FrameGasCapVectors.aboveCapStandard(), 16_777_217L, false),
        Arguments.of("at_cap-floor", FrameGasCapVectors.atCapFloor(), 16_777_184L, true),
        Arguments.of("above_cap-floor", FrameGasCapVectors.aboveCapFloor(), 16_777_248L, true));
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
