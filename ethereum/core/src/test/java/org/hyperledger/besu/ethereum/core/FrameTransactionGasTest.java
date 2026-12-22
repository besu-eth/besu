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
                secp256k1Proof(
                    sender,
                    "0x01177d11083ec49b2d969a9f20b7cca634c1a204c2fba9e5d82ca262976b56093d3ce316"
                        + "721346ce060595b081d944226f997ec30b81dad6faa405d1609b3e0a62"),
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
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.of(2_000_000_000L))
        .build();
  }

  private static Frame secp256k1Proof(final Address sender, final String signature) {
    return ProofFrames.withProof(
            Transaction.builder()
                .type(TransactionType.FRAME)
                .chainId(CHAIN_ID)
                .nonce(0)
                .sender(sender)
                .frames(List.of(ProofFrames.secp256k1(sender)))
                .maxFee(Wei.ONE)
                .maxPriorityFeePerGas(Wei.ZERO)
                .build(),
            0,
            Bytes.fromHexString(signature))
        .getFrames()
        .orElseThrow()
        .getFirst();
  }

  /**
   * Worked out by hand from the EIP-8141 formulas, since no fixture exists for an EIP-8141-only
   * fork. Intrinsic: 12,000 + 4 x 475 = 13,900; the proof frame's claim is 44 zero and 22 non-zero
   * bytes, 132 tokens, and its 65-byte proof is priced by length, 260 tokens; the expiry data
   * 0x000000006ad1479e is 20 tokens and the VERIFY data 0x00 one: 13,900 + 413 x 4 = 15,552. Floor:
   * the frames encode to 164, 39, 11 and 31 bytes, of which the secp256k1 proof's 65 are priced at
   * PROOF_FLOOR_GAS_PER_BYTE, so 12,000 + 64 x 180 + 48 x 65 = 26,640. max_gas adds the 43,100
   * frame execution gas to the intrinsic gas.
   */
  @Test
  void expiryTransferTransactionGas() {
    final Transaction transaction = expiryTransferTransaction();

    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(15_552L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(26_640L);
    assertThat(transaction.getGasLimit()).isEqualTo(58_652L);
  }

  /** Two empty frames encode to 9 bytes each: the floor is 12,000 + 64 x 18, with no frame cost. */
  @Test
  void floorHasNoPerFrameCost() {
    final Frame empty =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(empty, empty))).isEqualTo(13_152L);
  }

  /** The floor prices the target, limits and value bytes too, at 64 gas per byte. */
  @Test
  void floorPricesEveryEncodedFrameByte() {
    final Address target = Address.fromHexString("0x2222222222222222222222222222222222222222");
    final Frame noTarget =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final Frame withTarget =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(target), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final Frame withLimits =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.empty(), 1_000L, 1_000L, Wei.ZERO, Bytes.EMPTY);

    final long base = FrameTransactionGas.calldataFloorGas(List.of(noTarget));
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withTarget)) - base)
        .isEqualTo(20L * 64L);
    assertThat(FrameTransactionGas.calldataFloorGas(List.of(withLimits)) - base)
        .isEqualTo(4L * 64L);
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
   * A proof costs 16 gas per byte, zero or not. The floor prices a protocol verifier's proof at
   * PROOF_FLOOR_GAS_PER_BYTE, 48 gas per byte.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"zero_bytes, 0x00", "nonzero_bytes, 0xab"})
  void proofBytesArePricedByLength(final String name, final String fill) {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Frame withoutProof = ProofFrames.secp256k1(sender);
    final Bytes claim = withoutProof.claim();
    final Bytes proof = Bytes.repeat(Bytes.fromHexString(fill).get(0), 32);
    final List<Frame> withProof = List.of(withData(withoutProof, Bytes.concatenate(claim, proof)));
    final List<Frame> claimOnly = List.of(withData(withoutProof, claim));
    assertThat(
            FrameTransactionGas.intrinsicGas(withProof, sender)
                - FrameTransactionGas.intrinsicGas(claimOnly, sender))
        .isEqualTo(512L);
    assertThat(
            FrameTransactionGas.calldataFloorGas(withProof)
                - FrameTransactionGas.calldataFloorGas(claimOnly))
        .isEqualTo(1_536L);
  }

  /**
   * Only the proof of a protocol verifier takes PROOF_FLOOR_GAS_PER_BYTE: a contract verifier's
   * proof, and the claim of every proof frame, stay at 64 gas per byte.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "secp256k1_verifier, 0x00000000000000000000000000000000000081a1, 48",
    "leansphincs_verifier, 0x00000000000000000000000000000000000081a3, 48",
    "contract_verifier, 0x2222222222222222222222222222222222222222, 64"
  })
  void onlyProtocolVerifierProofsTakeTheProofFloor(
      final String name, final String verifier, final long proofGasPerByte) {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Frame template = ProofFrames.secp256k1(sender);
    final Frame claimOnly =
        new Frame(
            template.mode(),
            template.flags(),
            Optional.of(Address.fromHexString(verifier)),
            template.executionGasLimit(),
            template.stateGasLimit(),
            template.value(),
            template.claim());
    final Frame withProof =
        withData(claimOnly, Bytes.concatenate(template.claim(), Bytes.repeat((byte) 0xab, 32)));
    final Frame withLongerClaim =
        withData(
            claimOnly,
            Bytes.concatenate(
                Bytes.of(0x21, 0x20),
                template.claim().slice(2, 32),
                Bytes.of(0),
                template.claim().slice(34)));

    assertThat(
            FrameTransactionGas.calldataFloorGas(List.of(withProof))
                - FrameTransactionGas.calldataFloorGas(List.of(claimOnly)))
        .isEqualTo(32L * proofGasPerByte);
    assertThat(
            FrameTransactionGas.calldataFloorGas(List.of(withLongerClaim))
                - FrameTransactionGas.calldataFloorGas(List.of(claimOnly)))
        .isEqualTo(64L);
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
