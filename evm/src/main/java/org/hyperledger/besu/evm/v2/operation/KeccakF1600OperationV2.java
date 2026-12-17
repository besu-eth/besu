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
package org.hyperledger.besu.evm.v2.operation;

import static org.hyperledger.besu.evm.v2.operation.StackUtil.readClampedLongAt;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.KeccakF1600Operation;

/**
 * The EIP-8563 KECCAKF1600 operation: applies the Keccak-f[1600] permutation in place to the 200
 * bytes of memory at the offset on top of the stack.
 */
public class KeccakF1600OperationV2 extends AbstractOperationV2 {

  /**
   * Instantiates a new KECCAKF1600 operation.
   *
   * @param gasCalculator the gas calculator
   */
  public KeccakF1600OperationV2(final GasCalculator gasCalculator) {
    super(KeccakF1600Operation.OPCODE, "KECCAKF1600", 1, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    if (!frame.stackHasItemsV2(1)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final int top = frame.stackTopV2();
    final long offset = readClampedLongAt(frame.stackDataV2(), top, 0);

    final long cost = gasCalculator().keccakF1600OperationGasCost(frame, offset);
    if (frame.getRemainingGas() < cost) {
      return haltPopping(
          frame, 1, new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }

    frame.permuteMemoryKeccakF1600V2(offset);
    frame.setTopV2(top - 1);
    return new OperationResult(cost, null);
  }
}
