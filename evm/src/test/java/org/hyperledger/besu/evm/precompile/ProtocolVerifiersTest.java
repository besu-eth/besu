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
package org.hyperledger.besu.evm.precompile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.crypto.SECP256R1;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

/** The EIP-8141 protocol verifiers, on fixed keys and the deterministic signatures they make. */
class ProtocolVerifiersTest {

  private static final GasCalculator GAS_CALCULATOR = new AmsterdamGasCalculator();
  private static final Bytes32 MSG = Bytes32.fromHexString("0x" + "5e".repeat(32));
  private static final Bytes32 OTHER_MSG = Bytes32.fromHexString("0x" + "a1".repeat(32));

  private final MessageFrame messageFrame = mock(MessageFrame.class);

  private static Bytes input(final Bytes key, final Bytes32 msg, final Bytes proof) {
    return Bytes.concatenate(Bytes32.leftPad(key), msg, proof);
  }

  // secp256k1

  private static final SignatureAlgorithm SECP256K1 = SignatureAlgorithmFactory.getInstance();
  private static final BigInteger SECP256K1N = SECP256K1.getCurve().getN();
  private final KeyPair secp256k1Keys =
      SECP256K1.createKeyPair(SECP256K1.createPrivateKey(BigInteger.valueOf(0x8141)));
  private final Address signer = Address.extract(secp256k1Keys.getPublicKey());
  private final Secp256k1ProtocolVerifier secp256k1Verifier =
      new Secp256k1ProtocolVerifier(GAS_CALCULATOR);

  private static Bytes secp256k1Proof(final int v, final BigInteger r, final BigInteger s) {
    return Bytes.concatenate(Bytes.of(v), UInt256.valueOf(r), UInt256.valueOf(s));
  }

  private Bytes secp256k1Proof() {
    final SECPSignature signature = SECP256K1.sign(MSG, secp256k1Keys);
    return secp256k1Proof(signature.getRecId(), signature.getR(), signature.getS());
  }

  @Test
  void secp256k1SignatureOfTheSignerHolds() {
    assertThat(secp256k1Verifier.verify(input(signer.getBytes(), MSG, secp256k1Proof()))).isTrue();
    assertThat(secp256k1Verifier.gasCost()).isEqualTo(3_000L);
  }

  @Test
  void aMessageCallHaltsEvenWithAValidSignature() {
    final Bytes input = input(signer.getBytes(), MSG, secp256k1Proof());

    assertThat(secp256k1Verifier.gasRequirement(input)).isZero();
    final PrecompiledContract.PrecompileContractResult result =
        secp256k1Verifier.computePrecompile(input, messageFrame);
    assertThat(result.state()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
  }

  @Test
  void secp256k1ClaimFailsForAnotherKeyMessageOrLength() {
    final Bytes proof = secp256k1Proof();
    final Address other =
        Address.extract(
            SECP256K1
                .createKeyPair(SECP256K1.createPrivateKey(BigInteger.valueOf(0x8142)))
                .getPublicKey());

    assertThat(secp256k1Verifier.verify(input(other.getBytes(), MSG, proof))).isFalse();
    assertThat(secp256k1Verifier.verify(input(signer.getBytes(), OTHER_MSG, proof))).isFalse();
    assertThat(
            secp256k1Verifier.verify(
                input(signer.getBytes(), MSG, Bytes.concatenate(proof, Bytes.of(0)))))
        .isFalse();
  }

  @Test
  void secp256k1ClaimFailsForANonCanonicalSignature() {
    final SECPSignature signature = SECP256K1.sign(MSG, secp256k1Keys);
    final BigInteger r = signature.getR();
    final BigInteger s = signature.getS();
    final int v = signature.getRecId();

    // The high-s twin recovers the same signer, with the other recovery id.
    assertThat(
            secp256k1Verifier.verify(
                input(signer.getBytes(), MSG, secp256k1Proof(1 - v, r, SECP256K1N.subtract(s)))))
        .isFalse();
    assertThat(secp256k1Verifier.verify(input(signer.getBytes(), MSG, secp256k1Proof(v + 2, r, s))))
        .isFalse();
  }

  // P-256

  private static final SECP256R1 P256 = new SECP256R1();
  private static final BigInteger P256N = P256.getCurve().getN();
  private final KeyPair p256Keys =
      P256.createKeyPair(P256.createPrivateKey(BigInteger.valueOf(0x8143)));
  private final Bytes p256PublicKey = p256Keys.getPublicKey().getEncodedBytes();
  private final Bytes p256Key = Hash.keccak256(p256PublicKey).slice(12);
  private final P256ProtocolVerifier p256Verifier = new P256ProtocolVerifier(GAS_CALCULATOR);

  private Bytes p256Proof(final boolean lowS) {
    final SECPSignature signature = P256.sign(MSG, p256Keys);
    final BigInteger s = signature.getS();
    final boolean isLow = s.compareTo(P256N.shiftRight(1)) <= 0;
    final BigInteger chosen = isLow == lowS ? s : P256N.subtract(s);
    return Bytes.concatenate(
        UInt256.valueOf(signature.getR()), UInt256.valueOf(chosen), p256PublicKey);
  }

  @Test
  void p256SignatureOfTheKeyAddressHolds() {
    assertThat(p256Verifier.verify(input(p256Key, MSG, p256Proof(true)))).isTrue();
    assertThat(p256Verifier.gasCost()).isEqualTo(6_900L);
  }

  @Test
  void p256ClaimFailsForHighSAnotherKeyOrMessage() {
    assertThat(p256Verifier.verify(input(p256Key, MSG, p256Proof(false)))).isFalse();
    assertThat(p256Verifier.verify(input(signer.getBytes(), MSG, p256Proof(true)))).isFalse();
    assertThat(p256Verifier.verify(input(p256Key, OTHER_MSG, p256Proof(true)))).isFalse();
  }

  private Bytes p256InputFor(final Bytes publicKey) {
    final Bytes signature = p256Proof(true).slice(0, 64);
    return input(Hash.keccak256(publicKey).slice(12), MSG, Bytes.concatenate(signature, publicKey));
  }

  @Test
  void p256ClaimFailsForAPublicKeyOffTheCurveOrAtInfinity() {
    final Bytes offCurve =
        Bytes.concatenate(p256PublicKey.slice(0, 63), Bytes.of((byte) (p256PublicKey.get(63) ^ 1)));

    assertThat(p256Verifier.verify(p256InputFor(p256PublicKey))).isTrue();
    assertThat(p256Verifier.verify(p256InputFor(offCurve))).isFalse();
    assertThat(p256Verifier.verify(p256InputFor(Bytes.wrap(new byte[64])))).isFalse();
  }

  // leanSPHINCS, through a verifier that accepts one public key, message and signature

  private static final Bytes PUBLIC_KEY = Bytes.repeat((byte) 0x0c, 36);
  private static final Bytes PUBLIC_KEY_HASH = Hash.keccak256(PUBLIC_KEY);
  private static final Bytes SIGNATURE = Bytes.repeat((byte) 0x51, 5_646);
  private final LeanSphincsProtocolVerifier leanSphincsVerifier =
      new LeanSphincsProtocolVerifier(
          GAS_CALCULATOR,
          (publicKey, message, signature) ->
              publicKey.equals(PUBLIC_KEY)
                  && message.equals(Bytes.concatenate(MSG, Bytes.wrap(new byte[4])))
                  && signature.equals(SIGNATURE));

  private static Bytes leanSphincsInput(final Bytes key, final Bytes32 msg, final Bytes signature) {
    return input(key, msg, Bytes.concatenate(PUBLIC_KEY, signature));
  }

  @Test
  void leanSphincsVerifierGetsThePublicKeyPaddedMessageAndSignature() {
    final Bytes input = leanSphincsInput(PUBLIC_KEY_HASH, MSG, SIGNATURE);

    assertThat(input.size())
        .isEqualTo(64 + LeanSphincsVerifier.PUBLIC_KEY_SIZE + LeanSphincsVerifier.SIGNATURE_SIZE)
        .isEqualTo(5_746);
    assertThat(leanSphincsVerifier.gasCost()).isEqualTo(21_200L);
    assertThat(leanSphincsVerifier.verify(input)).isTrue();
    assertThat(leanSphincsVerifier.verify(leanSphincsInput(PUBLIC_KEY_HASH, OTHER_MSG, SIGNATURE)))
        .isFalse();
  }

  @Test
  void leanSphincsClaimFailsForAKeyOtherThanThePublicKeyHash() {
    final Bytes flippedHash =
        Bytes.concatenate(
            PUBLIC_KEY_HASH.slice(0, 31), Bytes.of((byte) (PUBLIC_KEY_HASH.get(31) ^ 1)));

    assertThat(leanSphincsVerifier.verify(leanSphincsInput(flippedHash, MSG, SIGNATURE))).isFalse();
    assertThat(
            leanSphincsVerifier.verify(leanSphincsInput(PUBLIC_KEY.slice(0, 32), MSG, SIGNATURE)))
        .isFalse();
  }

  @Test
  void leanSphincsClaimFailsForAnotherInputLength() {
    assertThat(
            leanSphincsVerifier.verify(leanSphincsInput(PUBLIC_KEY_HASH, MSG, SIGNATURE.slice(1))))
        .isFalse();
    assertThat(
            leanSphincsVerifier.verify(
                leanSphincsInput(
                    PUBLIC_KEY_HASH, MSG, Bytes.concatenate(SIGNATURE, Bytes.of(0x51)))))
        .isFalse();
  }
}
