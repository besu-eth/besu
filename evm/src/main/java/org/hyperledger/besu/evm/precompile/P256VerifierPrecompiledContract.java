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
import org.hyperledger.besu.crypto.SECP256R1;
import org.hyperledger.besu.crypto.SECPPublicKey;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.bouncycastle.math.ec.ECPoint;

/**
 * The EIP-8141 {@code P256_VERIFIER} precompile: the key is the address of the public key, {@code
 * keccak256(qx || qy)[12:]}, and the proof is {@code r || s || qx || qy}, with a canonical, low-s
 * signature.
 */
public class P256VerifierPrecompiledContract extends AbstractFrameVerifierPrecompiledContract {

  /** Gas a call requires on every input. */
  public static final long GAS_COST = 6_900L;

  private static final int INPUT_SIZE = KEY_SIZE + MSG_SIZE + 128;
  private static final BigInteger SECP256R1N =
      new BigInteger("ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551", 16);
  private static final BigInteger SECP256R1N_HALF = SECP256R1N.shiftRight(1);
  private static final SECP256R1 SECP256R1_ALGORITHM = new SECP256R1();

  /**
   * Creates the precompile.
   *
   * @param gasCalculator the gas calculator
   */
  public P256VerifierPrecompiledContract(final GasCalculator gasCalculator) {
    super("P256_VERIFIER", gasCalculator, GAS_COST);
  }

  @Override
  public boolean verify(final Bytes input) {
    if (input.size() != INPUT_SIZE) {
      return false;
    }
    final Bytes32 key = Bytes32.wrap(input.slice(0, KEY_SIZE));
    final Bytes32 msg = Bytes32.wrap(input.slice(KEY_SIZE, MSG_SIZE));
    final Bytes proof = input.slice(KEY_SIZE + MSG_SIZE);
    final BigInteger r = proof.slice(0, 32).toUnsignedBigInteger();
    final BigInteger s = proof.slice(32, 32).toUnsignedBigInteger();
    // Canonical, low-s encodings only; P256VERIFY itself accepts high-s, so signers normalize.
    if (r.signum() <= 0
        || r.compareTo(SECP256R1N) >= 0
        || s.signum() <= 0
        || s.compareTo(SECP256R1N_HALF) > 0) {
      return false;
    }
    final Bytes publicKey = proof.slice(64, 64);
    if (!key.equals(Bytes32.leftPad(Hash.keccak256(publicKey).slice(12)))) {
      return false;
    }
    // On-curve and infinity checks matching the EIP-7951 precompile.
    final BigInteger qx = publicKey.slice(0, 32).toUnsignedBigInteger();
    final BigInteger qy = publicKey.slice(32, 32).toUnsignedBigInteger();
    if (qx.signum() == 0 && qy.signum() == 0) {
      return false;
    }
    try {
      final ECPoint point = SECP256R1_ALGORITHM.getCurve().getCurve().createPoint(qx, qy);
      SECP256R1_ALGORITHM.getCurve().validatePublicPoint(point);
      final SECPSignature signature = SECP256R1_ALGORITHM.createSignature(r, s, (byte) 0);
      final SECPPublicKey secpPublicKey = SECP256R1_ALGORITHM.createPublicKey(publicKey);
      return SECP256R1_ALGORITHM.verify(msg, signature, secpPublicKey);
    } catch (final IllegalArgumentException iae) {
      return false;
    }
  }
}
