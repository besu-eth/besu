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

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.crypto.SECPPublicKey;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The EIP-8141 {@code SECP256K1_VERIFIER} protocol verifier: the key is the signer address,
 * left-padded to 32 bytes, the message has 32 bytes, and the proof is {@code v (1 byte) || r (32
 * bytes) || s (32 bytes)}, with a canonical, low-s signature.
 */
public class Secp256k1ProtocolVerifier extends ProtocolVerifier {

  /** Gas a proof frame must cover. */
  public static final long GAS_COST = 3_000L;

  private static final int MSG_OFFSET = KEY_OFFSET + Bytes32.SIZE;
  private static final int PROOF_OFFSET = MSG_OFFSET + Bytes32.SIZE;
  private static final int INPUT_SIZE = PROOF_OFFSET + 65;
  private static final BigInteger SECP256K1N =
      new BigInteger("fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141", 16);
  private static final BigInteger SECP256K1N_HALF = SECP256K1N.shiftRight(1);
  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();

  /**
   * Creates the verifier.
   *
   * @param gasCalculator the gas calculator
   */
  public Secp256k1ProtocolVerifier(final GasCalculator gasCalculator) {
    super("SECP256K1_VERIFIER", gasCalculator, GAS_COST);
  }

  @Override
  public boolean verify(final Bytes input) {
    if (input.size() != INPUT_SIZE || !hasClaimSizes(input, Bytes32.SIZE, Bytes32.SIZE)) {
      return false;
    }
    final Bytes32 key = Bytes32.wrap(input.slice(KEY_OFFSET, Bytes32.SIZE));
    final Bytes32 msg = Bytes32.wrap(input.slice(MSG_OFFSET, Bytes32.SIZE));
    final int v = Byte.toUnsignedInt(input.get(PROOF_OFFSET));
    final BigInteger r = input.slice(PROOF_OFFSET + 1, 32).toUnsignedBigInteger();
    final BigInteger s = input.slice(PROOF_OFFSET + 33, 32).toUnsignedBigInteger();
    // v is the recovery id; r and s must be canonical, with low-s, so a signature has one encoding.
    if (v > 1
        || r.signum() <= 0
        || r.compareTo(SECP256K1N) >= 0
        || s.signum() <= 0
        || s.compareTo(SECP256K1N_HALF) > 0) {
      return false;
    }
    final SECPSignature signature;
    try {
      signature = SIGNATURE_ALGORITHM.createSignature(r, s, (byte) v);
    } catch (final IllegalArgumentException iae) {
      return false;
    }
    final Optional<SECPPublicKey> publicKey =
        SIGNATURE_ALGORITHM.recoverPublicKeyFromSignature(msg, signature);
    if (publicKey.isEmpty()) {
      return false;
    }
    final Address signer =
        Address.extract(Bytes32.wrap(Hash.keccak256(publicKey.get().getEncodedBytes())));
    return key.equals(Bytes32.leftPad(signer.getBytes()));
  }
}
