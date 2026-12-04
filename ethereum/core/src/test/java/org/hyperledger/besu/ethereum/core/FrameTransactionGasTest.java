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
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.evm.frame.KeyedNonces;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class FrameTransactionGasTest {

  private static final BigInteger CHAIN_ID = BigInteger.valueOf(7_038_851_975L);

  /**
   * A self-verified transfer with the nonce keys [0xbeef], shaped like a bogota-devnet-1 spamoor
   * transaction: a proof frame with the sender's secp256k1 signature, a VERIFY frame approving both
   * scopes and a 1 wei SENDER frame.
   */
  private static Transaction keyedTransaction() {
    final Address sender = Address.fromHexString("0xbe59fef26b0b6cee61e6125b265130b8fa50d597");
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonceKeys(List.of(UInt256.valueOf(0xbeef)))
        .nonce(0)
        .sender(sender)
        .frames(
            List.of(
                secp256k1Proof(
                    sender,
                    "0x01e9347ef4d93ed05357f580423f6b4f467e076b14a53ed2660887cfaf37893fda15a862"
                        + "61e0927c6a2eb4c7cbb475a14c3ca7cfab4f5e2a33aeee7b85825650d8"),
                new Frame(
                    Frame.MODE_VERIFY,
                    Frame.APPROVE_SCOPE_MASK,
                    Optional.empty(),
                    50_000L,
                    97_920L,
                    Wei.ZERO,
                    Bytes.of(0)),
                new Frame(
                    Frame.MODE_SENDER,
                    0,
                    Optional.of(Address.fromHexString("0xdead")),
                    50_000L,
                    183_600L,
                    Wei.ONE,
                    Bytes.EMPTY)))
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.of(1_000_000_000L))
        .build();
  }

  /**
   * A transfer behind an expiry verifier frame with the empty (legacy) key set, shaped like a
   * bogota-devnet-1 spamoor transaction: a proof frame with the sender's secp256k1 signature, the
   * expiry frame, a VERIFY frame approving both scopes and a SENDER frame.
   */
  private static Transaction legacyTransaction() {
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

  @Test
  void keyedNonceAccessCostIsColdStorageAccessPlusStorageWrite() {
    assertThat(FrameTransactionGas.KEYED_NONCE_ACCESS_COST).isEqualTo(12_100L);
  }

  @Test
  void legacyKeySetPaysNoKeyedNonceAccess() {
    assertThat(FrameTransactionGas.keyedNonceAccessGas(KeyedNonces.LEGACY_NONCE_KEYS)).isZero();
  }

  @Test
  void eachKeyOfANonLegacySetPaysTheAccessCost() {
    assertThat(FrameTransactionGas.keyedNonceAccessGas(List.of(UInt256.valueOf(0xbeef))))
        .isEqualTo(12_100L);
    assertThat(
            FrameTransactionGas.keyedNonceAccessGas(
                List.of(UInt256.valueOf(1), UInt256.valueOf(2), UInt256.valueOf(3))))
        .isEqualTo(36_300L);
    // EIP-8250: the zero key is an ordinary keyed nonce and pays like any other.
    assertThat(FrameTransactionGas.keyedNonceAccessGas(List.of(UInt256.ZERO))).isEqualTo(12_100L);
    assertThat(FrameTransactionGas.keyedNonceAccessGas(List.of(UInt256.ZERO, UInt256.valueOf(1))))
        .isEqualTo(24_200L);
  }

  /**
   * Without the keyed nonce access cost, the intrinsic gas and max_gas come out 12,100 short.
   *
   * <p>The spec fixture of the signature-list encoding gave 35,290 intrinsic and 39,610 floor. The
   * signature entry cost 2,800 + 320 (signer) + 1,040 (65 bytes at 16) = 4,160, and 8,240 under the
   * floor. The proof frame costs 475 (frame) + 1,536 (124 claim tokens and 260 proof tokens at 4),
   * and the VERIFY frame's index byte 4: 2,015, so 33,145. Under the floor it costs 475 + 520
   * tokens at 16 = 8,795, so 40,165. max_gas adds the 103,100 execution and 281,520 state gas.
   */
  @Test
  void keyedTransactionPaysTheKeyedNonceAccessCost() {
    final Transaction transaction = keyedTransaction();

    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(33_145L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(40_165L);
    assertThat(transaction.getGasLimit()).isEqualTo(417_765L);
  }

  /**
   * The spec fixture of the signature-list encoding gave 17,409 intrinsic and 21,153 floor. Its
   * signature entry, without a signer, cost 3,840 and 6,960 under the floor; the proof frame and
   * the index byte cost 2,015 and 8,795, as in {@link
   * #keyedTransactionPaysTheKeyedNonceAccessCost}.
   */
  @Test
  void legacyTransactionPaysNoKeyedNonceAccessCost() {
    final Transaction transaction = legacyTransaction();

    // The nonce calldata is rlp([]) ++ rlp(666): 0xc0 0x82029a, four non-zero bytes.
    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(15_584L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(22_988L);
    assertThat(transaction.getGasLimit()).isEqualTo(58_684L);
  }

  /**
   * EIP-8250: a keyed single-use sequence is exempt from data pricing, so only the keys are priced.
   * The empty key set at MAX_NONCE_SEQ, and any keyed set below it, still price the sequence.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("nonceCalldataCases")
  void nonceCalldataExemptsOnlyTheKeyedSingleUseSequence(
      final String name,
      final List<UInt256> nonceKeys,
      final long nonceSeq,
      final String expected) {
    assertThat(FrameTransactionGas.nonceCalldata(nonceKeys, nonceSeq))
        .isEqualTo(Bytes.fromHexString(expected));
  }

  private static Stream<Arguments> nonceCalldataCases() {
    return Stream.of(
        Arguments.of("single-use key", List.of(UInt256.ONE), KeyedNonces.MAX_NONCE_SEQ, "0xc101"),
        Arguments.of(
            "single-use zero key", List.of(UInt256.ZERO), KeyedNonces.MAX_NONCE_SEQ, "0xc180"),
        Arguments.of(
            "single-use two keys",
            List.of(UInt256.ONE, UInt256.valueOf(2)),
            KeyedNonces.MAX_NONCE_SEQ,
            "0xc20102"),
        Arguments.of(
            "empty set at max",
            KeyedNonces.LEGACY_NONCE_KEYS,
            KeyedNonces.MAX_NONCE_SEQ,
            "0xc088ffffffffffffffff"),
        Arguments.of("keyed at five", List.of(UInt256.ONE), 5L, "0xc10105"),
        Arguments.of("keyed below max", List.of(UInt256.ONE), -2L, "0xc10188fffffffffffffffe"));
  }

  /** The single-use exemption flows into the intrinsic gas, the calldata floor and max_gas. */
  @Test
  void singleUseSequenceIsNotPricedInIntrinsicGasFloorOrMaxGas() {
    final Transaction sequential = keyedTransaction();
    // Rebuilt with the gas limit unset, so the builder derives max_gas for the new sequence.
    final Transaction singleUse =
        Transaction.builder()
            .copiedFrom(sequential)
            .nonce(KeyedNonces.MAX_NONCE_SEQ)
            .gasLimit(-1L)
            .build();

    // The sequential nonce 0 encodes as the single non-zero byte 0x80: 16 gas, 64 under the floor.
    assertThat(FrameTransactionGas.intrinsicGas(singleUse))
        .isEqualTo(FrameTransactionGas.intrinsicGas(sequential) - 16L);
    assertThat(FrameTransactionGas.calldataFloorGas(singleUse))
        .isEqualTo(FrameTransactionGas.calldataFloorGas(sequential) - 64L);
    assertThat(singleUse.getGasLimit()).isEqualTo(sequential.getGasLimit() - 16L);
  }

  @Test
  void sixteenKeyTransactionPaysTheAccessCostOfEveryKey() {
    final Transaction transaction = KeyedNonceGasCapVectors.atCapStandard();

    // Base 12,000 + one frame 475 + 16 keys x 12,100 = 206,075, plus the 18 non-zero bytes of the
    // nonce calldata: 18 x 16 = 288 as intrinsic calldata, 18 x 64 = 1,152 under the floor.
    assertThat(FrameTransactionGas.intrinsicGas(transaction)).isEqualTo(206_363L);
    assertThat(FrameTransactionGas.calldataFloorGas(transaction)).isEqualTo(207_227L);
  }

  /**
   * A proof is elided from the signature hash, which commits only to its length, so its bytes cost
   * 16 gas each, zero or not. The floor prices every byte at 64 gas either way.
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
    final List<UInt256> keys = KeyedNonces.LEGACY_NONCE_KEYS;

    assertThat(
            FrameTransactionGas.intrinsicGas(withProof, sender, keys, 1L)
                - FrameTransactionGas.intrinsicGas(claimOnly, sender, keys, 1L))
        .isEqualTo(512L);
    assertThat(
            FrameTransactionGas.calldataFloorGas(withProof, sender, keys, 1L)
                - FrameTransactionGas.calldataFloorGas(claimOnly, sender, keys, 1L))
        .isEqualTo(2_048L);
  }

  /** Outside a proof frame, frame data is priced by value: a zero byte costs 4 gas. */
  @Test
  void otherFrameDataIsPricedByValue() {
    final Address sender = Address.fromHexString("0x1111111111111111111111111111111111111111");
    final Frame empty =
        new Frame(Frame.MODE_DEFAULT, 0, Optional.of(sender), 0L, 0L, Wei.ZERO, Bytes.EMPTY);
    final List<UInt256> keys = KeyedNonces.LEGACY_NONCE_KEYS;

    assertThat(
            FrameTransactionGas.intrinsicGas(
                    List.of(withData(empty, Bytes.wrap(new byte[32]))), sender, keys, 1L)
                - FrameTransactionGas.intrinsicGas(List.of(empty), sender, keys, 1L))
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

  @Test
  void floorCapVectorReencodesToItsBytes() {
    assertThat(
            TransactionEncoder.encodeOpaqueBytes(
                KeyedNonceGasCapVectors.atCapFloor(), EncodingContext.BLOCK_BODY))
        .isEqualTo(KeyedNonceGasCapVectors.atCapFloorBytes());
  }

  static Stream<Arguments> capVectors() {
    return Stream.of(
        Arguments.of(
            "at_cap-standard", KeyedNonceGasCapVectors.atCapStandard(), 16_777_216L, false),
        Arguments.of(
            "above_cap-standard", KeyedNonceGasCapVectors.aboveCapStandard(), 16_777_217L, false),
        Arguments.of("at_cap-floor", KeyedNonceGasCapVectors.atCapFloor(), 16_777_174L, true),
        Arguments.of(
            "above_cap-floor", KeyedNonceGasCapVectors.aboveCapFloor(), 16_777_238L, true));
  }

  /**
   * The bound the EIP-7825 cap applies to, max(intrinsic + execution gas, calldata floor), of the
   * spec's 16-key cap vectors, and the derived gas limit, which adds the declared state gas.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("capVectors")
  void capBoundIncludesTheKeyedNonceAccessCost(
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
