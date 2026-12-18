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
import org.hyperledger.besu.evm.operation.Operation;

/** The Sar operation. */
public class SarOperationV2 extends AbstractFixedCostOperationV2 {

  /** The Sar operation success result. */
  static final OperationResult sarSuccess = new OperationResult(3, null);

  /**
   * Instantiates a new Sar operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SarOperationV2(final GasCalculator gasCalculator) {
    super(0x1d, "SAR", 2, 1, gasCalculator, gasCalculator.getVeryLowTierGasCost());
  }

  @Override
  public Operation.OperationResult executeFixedCostOperation(final MessageFrame frame) {
    return staticOperation(frame);
  }

  /**
   * Performs sar operation in place on the v2 long[] stack.
   *
   * @param frame the frame
   * @return the operation result
   */
  public static OperationResult staticOperation(final MessageFrame frame) {
    if (!frame.stackHasItemsV2(2)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final int shiftOffset = (top - 1) << 2;
    final int valueOffset = (top - 2) << 2;

    final long s0 = stack[shiftOffset + 3];
    long w3 = stack[valueOffset];
    final long fill = w3 >> 63;
    if ((stack[shiftOffset] | stack[shiftOffset + 1] | stack[shiftOffset + 2]) != 0L
        || Long.compareUnsigned(s0, 256L) >= 0) {
      stack[valueOffset] = fill;
      stack[valueOffset + 1] = fill;
      stack[valueOffset + 2] = fill;
      stack[valueOffset + 3] = fill;
      frame.setTopV2(top - 1);
      return sarSuccess;
    }

    final int shift = (int) s0;
    if (shift != 0) {
      shiftRightInPlace(stack, valueOffset, shift, w3, fill);
    }

    frame.setTopV2(top - 1);
    return sarSuccess;
  }

  private static void shiftRightInPlace(
      final long[] stack,
      final int valueOffset,
      final int shift,
      final long w3In,
      final long fill) {
    long w3 = w3In;
    long w2 = stack[valueOffset + 1];
    long w1 = stack[valueOffset + 2];
    long w0 = stack[valueOffset + 3];
    final int wordShift = shift >>> 6;
    final int bitShift = shift & 63;
    switch (wordShift) {
      case 0 -> {
        w0 = shiftRightWord(w0, w1, bitShift);
        w1 = shiftRightWord(w1, w2, bitShift);
        w2 = shiftRightWord(w2, w3, bitShift);
        w3 = shiftRightWord(w3, fill, bitShift);
      }
      case 1 -> {
        w0 = shiftRightWord(w1, w2, bitShift);
        w1 = shiftRightWord(w2, w3, bitShift);
        w2 = shiftRightWord(w3, fill, bitShift);
        w3 = fill;
      }
      case 2 -> {
        w0 = shiftRightWord(w2, w3, bitShift);
        w1 = shiftRightWord(w3, fill, bitShift);
        w2 = fill;
        w3 = fill;
      }
      default -> {
        w0 = shiftRightWord(w3, fill, bitShift);
        w1 = fill;
        w2 = fill;
        w3 = fill;
      }
    }
    stack[valueOffset] = w3;
    stack[valueOffset + 1] = w2;
    stack[valueOffset + 2] = w1;
    stack[valueOffset + 3] = w0;
  }

  private static long shiftRightWord(final long value, final long prevValue, final int bitShift) {
    if (bitShift == 0) return value;
    return (value >>> bitShift) | (prevValue << (64 - bitShift));
  }
}
