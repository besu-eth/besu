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
 * The EIP-8141 {@code LEANSPHINCS_VERIFIER} protocol verifier: the key is the 40-byte leanSPHINCS
 * public key {@code PK.seed || PK.root}, the message has 40 bytes and is signed as it is, and the
 * proof is the 6772-byte signature.
 */
public class LeanSphincsProtocolVerifier extends ProtocolVerifier {

  /** Gas a proof frame must cover. */
  public static final long GAS_COST = 23_500L;

  private static final int MSG_OFFSET = KEY_OFFSET + LeanSphincsVerifier.PUBLIC_KEY_SIZE;
  private static final int SIGNATURE_OFFSET = MSG_OFFSET + LeanSphincsVerifier.MESSAGE_SIZE;
  private static final int INPUT_SIZE = SIGNATURE_OFFSET + LeanSphincsVerifier.SIGNATURE_SIZE;

  private final LeanSphincsVerifier verifier;

  /**
   * Creates the verifier.
   *
   * @param gasCalculator the gas calculator
   * @param verifier the leanSPHINCS signature verifier
   */
  public LeanSphincsProtocolVerifier(
      final GasCalculator gasCalculator, final LeanSphincsVerifier verifier) {
    super("LEANSPHINCS_VERIFIER", gasCalculator, GAS_COST);
    this.verifier = verifier;
  }

  @Override
  public boolean verify(final Bytes input) {
    if (input.size() != INPUT_SIZE
        || !hasClaimSizes(
            input, LeanSphincsVerifier.PUBLIC_KEY_SIZE, LeanSphincsVerifier.MESSAGE_SIZE)) {
      return false;
    }
    return verifier.verify(
        input.slice(KEY_OFFSET, LeanSphincsVerifier.PUBLIC_KEY_SIZE),
        input.slice(MSG_OFFSET, LeanSphincsVerifier.MESSAGE_SIZE),
        input.slice(SIGNATURE_OFFSET));
  }
}
