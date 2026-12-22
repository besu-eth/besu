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

import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.util.Optional;

import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;

/**
 * An EIP-8141 protocol verifier: a claim-only address that only a proof frame evaluates, on the
 * frame's resolved claim {@code k || m || key || msg} followed by its proof. Any other call to it
 * halts.
 */
public abstract class ProtocolVerifier extends AbstractPrecompiledContract {

  /** Offset of the key, after the two length bytes {@code k || m}. */
  protected static final int KEY_OFFSET = 2;

  private final long gasCost;

  /**
   * Creates the protocol verifier.
   *
   * @param name the verifier name
   * @param gasCalculator the gas calculator
   * @param gasCost the gas a proof frame's remaining execution gas must cover
   */
  protected ProtocolVerifier(
      final String name, final GasCalculator gasCalculator, final long gasCost) {
    super(name, gasCalculator);
    this.gasCost = gasCost;
  }

  /**
   * The gas a proof frame's remaining execution gas must cover for its claim to hold.
   *
   * @return the gas cost
   */
  public long gasCost() {
    return gasCost;
  }

  @Override
  public long gasRequirement(final Bytes input) {
    return 0L;
  }

  @NotNull
  @Override
  public PrecompileContractResult computePrecompile(
      final Bytes input, @NotNull final MessageFrame messageFrame) {
    // Claim-only: a message call halts, consuming the gas it was given.
    return PrecompileContractResult.halt(
        Bytes.EMPTY, Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR));
  }

  /**
   * Whether the input is a resolved claim and a valid proof of its message under its key.
   *
   * @param input the verifier input, {@code k || m || key || msg || proof}
   * @return true when the proof is valid
   */
  public abstract boolean verify(Bytes input);

  /**
   * Whether the input starts with the two length bytes of a claim of the given key and message
   * sizes.
   *
   * @param input the verifier input
   * @param keySize the key size the verifier accepts
   * @param msgSize the message size the verifier accepts
   * @return true when the length bytes match
   */
  protected static boolean hasClaimSizes(final Bytes input, final int keySize, final int msgSize) {
    return Byte.toUnsignedInt(input.get(0)) == keySize
        && Byte.toUnsignedInt(input.get(1)) == msgSize;
  }
}
