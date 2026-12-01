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

import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-8141 {@code LEANSPHINCS_VERIFIER} precompile: the key is a leanSPHINCS public key, {@code
 * PK.seed || PK.root}, and the proof is a 7740-byte leanSPHINCS signature.
 */
public class LeanSphincsVerifierPrecompiledContract
    extends AbstractFrameVerifierPrecompiledContract {

  /** Gas a call requires on every input. */
  public static final long GAS_COST = 13_200L;

  private static final int INPUT_SIZE = KEY_SIZE + MSG_SIZE + LeanSphincsVerifier.SIGNATURE_SIZE;

  private final LeanSphincsVerifier verifier;

  /**
   * Creates the precompile.
   *
   * @param gasCalculator the gas calculator
   * @param verifier the leanSPHINCS signature verifier
   */
  public LeanSphincsVerifierPrecompiledContract(
      final GasCalculator gasCalculator, final LeanSphincsVerifier verifier) {
    super("LEANSPHINCS_VERIFIER", gasCalculator, GAS_COST);
    this.verifier = verifier;
  }

  @Override
  public boolean verify(final Bytes input) {
    if (input.size() != INPUT_SIZE) {
      return false;
    }
    return verifier.verify(
        input.slice(0, KEY_SIZE),
        input.slice(KEY_SIZE, MSG_SIZE),
        input.slice(KEY_SIZE + MSG_SIZE));
  }
}
