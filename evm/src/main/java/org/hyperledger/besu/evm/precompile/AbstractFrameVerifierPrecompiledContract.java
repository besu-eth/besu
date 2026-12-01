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
import org.apache.tuweni.bytes.Bytes32;

/**
 * An EIP-8141 verifier precompile. It takes {@code key (32 bytes) || msg (32 bytes) || proof},
 * costs a fixed gas on every input, and returns the word 1 when the proof is a valid signature of
 * msg under key. Any other input halts, which consumes all the gas given to the call.
 */
public abstract class AbstractFrameVerifierPrecompiledContract extends AbstractPrecompiledContract {

  /** Size of the key at the start of the input. */
  protected static final int KEY_SIZE = Bytes32.SIZE;

  /** Size of the message after the key. */
  protected static final int MSG_SIZE = Bytes32.SIZE;

  private static final Bytes VALID = Bytes32.leftPad(Bytes.of(1));

  private final long gasCost;

  /**
   * Creates the verifier precompile.
   *
   * @param name the precompile name
   * @param gasCalculator the gas calculator
   * @param gasCost the gas a call requires on every input
   */
  protected AbstractFrameVerifierPrecompiledContract(
      final String name, final GasCalculator gasCalculator, final long gasCost) {
    super(name, gasCalculator);
    this.gasCost = gasCost;
  }

  @Override
  public long gasRequirement(final Bytes input) {
    return gasCost;
  }

  @NotNull
  @Override
  public PrecompileContractResult computePrecompile(
      final Bytes input, @NotNull final MessageFrame messageFrame) {
    if (verify(input)) {
      return PrecompileContractResult.success(VALID);
    }
    return PrecompileContractResult.halt(
        Bytes.EMPTY, Optional.of(ExceptionalHaltReason.PRECOMPILE_ERROR));
  }

  /**
   * Whether the input is a key, a message and a valid proof of the message under the key.
   *
   * @param input the precompile input
   * @return true when the claim holds
   */
  public abstract boolean verify(Bytes input);
}
