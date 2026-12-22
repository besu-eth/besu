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
package org.hyperledger.besu.evm.operation;

import static org.hyperledger.besu.evm.internal.Words.clampedToLong;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

/**
 * The EIP-8563 KECCAKF1600 operation: applies the Keccak-f[1600] permutation in place to the 200
 * bytes of memory at the offset on top of the stack.
 */
public class KeccakF1600Operation extends AbstractOperation {

  /** The KECCAKF1600 opcode. */
  public static final int OPCODE = 0x21;

  /**
   * Instantiates a new KECCAKF1600 operation.
   *
   * @param gasCalculator the gas calculator
   */
  public KeccakF1600Operation(final GasCalculator gasCalculator) {
    super(OPCODE, "KECCAKF1600", 1, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final long offset = clampedToLong(frame.popStackItem());

    // An offset too large for the memory clamps, and its expansion cost saturates beyond any gas.
    final long cost = gasCalculator().keccakF1600OperationGasCost(frame, offset);
    if (frame.getRemainingGas() < cost) {
      return new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }

    frame.permuteMemoryKeccakF1600(offset, true);
    return new OperationResult(cost, null);
  }
}
