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

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.frame.ProofClaim;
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

  private static Bytes input(final Bytes key, final Bytes msg, final Bytes proof) {
    return Bytes.concatenate(ProofClaim.encode(key, msg), proof);
  }

  // secp256k1

  private static final SignatureAlgorithm SECP256K1 = SignatureAlgorithmFactory.getInstance();
  private static final BigInteger SECP256K1N = SECP256K1.getCurve().getN();
  private final KeyPair secp256k1Keys =
      SECP256K1.createKeyPair(SECP256K1.createPrivateKey(BigInteger.valueOf(0x8141)));
  private final Bytes32 signer =
      Bytes32.leftPad(Address.extract(secp256k1Keys.getPublicKey()).getBytes());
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
    final Bytes input = input(signer, MSG, secp256k1Proof());

    assertThat(input.size()).isEqualTo(131);
    assertThat(secp256k1Verifier.verify(input)).isTrue();
    assertThat(secp256k1Verifier.gasCost()).isEqualTo(3_000L);
  }

  @Test
  void aMessageCallHaltsEvenWithAValidSignature() {
    final Bytes input = input(signer, MSG, secp256k1Proof());

    assertThat(secp256k1Verifier.gasRequirement(input)).isZero();
    final PrecompiledContract.PrecompileContractResult result =
        secp256k1Verifier.computePrecompile(input, messageFrame);
    assertThat(result.state()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
  }

  @Test
  void secp256k1ClaimFailsForAnotherKeyMessageOrLength() {
    final Bytes proof = secp256k1Proof();
    final Bytes32 other =
        Bytes32.leftPad(
            Address.extract(
                    SECP256K1
                        .createKeyPair(SECP256K1.createPrivateKey(BigInteger.valueOf(0x8142)))
                        .getPublicKey())
                .getBytes());

    assertThat(secp256k1Verifier.verify(input(other, MSG, proof))).isFalse();
    assertThat(secp256k1Verifier.verify(input(signer, OTHER_MSG, proof))).isFalse();
    assertThat(secp256k1Verifier.verify(input(signer, MSG, Bytes.concatenate(proof, Bytes.of(0)))))
        .isFalse();
  }

  // The verifier accepts only a 32-byte key and a 32-byte message, whatever their bytes.
  @Test
  void secp256k1ClaimFailsForOtherClaimLengths() {
    final Bytes proof = secp256k1Proof();
    final Bytes paddedSigner = Bytes.concatenate(Bytes.of(0), signer);

    assertThat(secp256k1Verifier.verify(input(paddedSigner, MSG, proof))).isFalse();
    assertThat(secp256k1Verifier.verify(input(signer, Bytes.concatenate(MSG, Bytes.of(0)), proof)))
        .isFalse();
    // The same bytes with the lengths swapped for a 33-byte key and a 31-byte message.
    final Bytes swapped = Bytes.concatenate(Bytes.of(33, 31), input(signer, MSG, proof).slice(2));
    assertThat(secp256k1Verifier.verify(swapped)).isFalse();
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
                input(signer, MSG, secp256k1Proof(1 - v, r, SECP256K1N.subtract(s)))))
        .isFalse();
    assertThat(secp256k1Verifier.verify(input(signer, MSG, secp256k1Proof(v + 2, r, s)))).isFalse();
  }

  // leanSPHINCS, through a verifier that accepts one public key, message and signature

  private static final Bytes PUBLIC_KEY = Bytes.repeat((byte) 0x0c, 40);
  private static final Bytes WIDE_MSG = Bytes.repeat((byte) 0x5e, 40);
  private static final Bytes SIGNATURE = Bytes.repeat((byte) 0x51, 6_772);
  private final LeanSphincsProtocolVerifier leanSphincsVerifier =
      new LeanSphincsProtocolVerifier(
          GAS_CALCULATOR,
          (publicKey, message, signature) ->
              publicKey.equals(PUBLIC_KEY)
                  && message.equals(WIDE_MSG)
                  && signature.equals(SIGNATURE));

  @Test
  void leanSphincsVerifierGetsThePublicKeyMessageAndSignatureUnchanged() {
    final Bytes input = input(PUBLIC_KEY, WIDE_MSG, SIGNATURE);

    assertThat(input.size())
        .isEqualTo(
            2
                + LeanSphincsVerifier.PUBLIC_KEY_SIZE
                + LeanSphincsVerifier.MESSAGE_SIZE
                + LeanSphincsVerifier.SIGNATURE_SIZE)
        .isEqualTo(6_854);
    assertThat(leanSphincsVerifier.gasCost()).isEqualTo(23_500L);
    assertThat(leanSphincsVerifier.verify(input)).isTrue();
    assertThat(
            leanSphincsVerifier.verify(input(PUBLIC_KEY, Bytes.repeat((byte) 0xa1, 40), SIGNATURE)))
        .isFalse();
  }

  // A 32-byte message, zero-padded, must not prove the 40-byte claim.
  @Test
  void leanSphincsClaimFailsForOtherClaimLengths() {
    assertThat(leanSphincsVerifier.verify(input(PUBLIC_KEY, WIDE_MSG.slice(0, 32), SIGNATURE)))
        .isFalse();
    assertThat(
            leanSphincsVerifier.verify(
                input(Bytes.concatenate(PUBLIC_KEY, Bytes.of(0)), WIDE_MSG, SIGNATURE)))
        .isFalse();
  }

  @Test
  void leanSphincsClaimFailsForAnotherInputLength() {
    assertThat(leanSphincsVerifier.verify(input(PUBLIC_KEY, WIDE_MSG, SIGNATURE.slice(1))))
        .isFalse();
    assertThat(
            leanSphincsVerifier.verify(
                input(PUBLIC_KEY, WIDE_MSG, Bytes.concatenate(SIGNATURE, Bytes.of(0x51)))))
        .isFalse();
  }
}
