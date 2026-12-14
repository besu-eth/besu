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

import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

/**
 * EVM v2 SUB operation using long[] stack representation.
 *
 * <p>Each 256-bit word is stored as four longs: index 0 = most significant 64 bits, index 3 = least
 * significant 64 bits.
 */
public class SubOperationV2 extends AbstractFixedCostOperationV2 {

  private static final OperationResult SUB_SUCCESS = new OperationResult(3, null);

  /**
   * Instantiates a new Sub operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SubOperationV2(final GasCalculator gasCalculator) {
    super(0x03, "SUB", 2, 1, gasCalculator, gasCalculator.getVeryLowTierGasCost());
  }

  @Override
  public OperationResult executeFixedCostOperation(final MessageFrame frame) {
    return staticOperation(frame);
  }

  /**
   * Execute the SUB opcode on the v2 long[] stack.
   *
   * <p>SUB: stack[top-2] = stack[top-1] - stack[top-2], return top-1.
   *
   * @param frame the message frame
   * @return the operation result
   */
  public static OperationResult staticOperation(final MessageFrame frame) {
    if (!frame.stackHasItemsV2(2)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final int aOffset = (top - 1) << 2;
    final int bOffset = (top - 2) << 2;

    final long a0 = stack[aOffset + 3];
    final long b0 = stack[bOffset + 3];
    final long z0 = a0 - b0;
    long borrow = Long.compareUnsigned(a0, b0) < 0 ? 1L : 0L;

    final long a1 = stack[aOffset + 2];
    final long b1 = stack[bOffset + 2];
    final long d1 = a1 - b1;
    final long z1 = d1 - borrow;
    borrow =
        (Long.compareUnsigned(a1, b1) < 0 ? 1L : 0L)
            | (Long.compareUnsigned(d1, borrow) < 0 ? 1L : 0L);

    final long a2 = stack[aOffset + 1];
    final long b2 = stack[bOffset + 1];
    final long d2 = a2 - b2;
    final long z2 = d2 - borrow;
    borrow =
        (Long.compareUnsigned(a2, b2) < 0 ? 1L : 0L)
            | (Long.compareUnsigned(d2, borrow) < 0 ? 1L : 0L);

    stack[bOffset] = stack[aOffset] - stack[bOffset] - borrow;
    stack[bOffset + 1] = z2;
    stack[bOffset + 2] = z1;
    stack[bOffset + 3] = z0;

    frame.setTopV2(top - 1);
    return SUB_SUCCESS;
  }
}
