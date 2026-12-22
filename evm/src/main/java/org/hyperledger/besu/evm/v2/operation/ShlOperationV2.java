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

/** The Shl (Shift Left) operation. */
public class ShlOperationV2 extends AbstractFixedCostOperationV2 {

  /** The Shl operation success result. */
  static final OperationResult shlSuccess = new OperationResult(3, null);

  /**
   * Instantiates a new Shl operation.
   *
   * @param gasCalculator the gas calculator
   */
  public ShlOperationV2(final GasCalculator gasCalculator) {
    super(0x1b, "SHL", 2, 1, gasCalculator, gasCalculator.getVeryLowTierGasCost());
  }

  @Override
  public Operation.OperationResult executeFixedCostOperation(final MessageFrame frame) {
    return staticOperation(frame);
  }

  /**
   * Performs Shift Left operation in place on the v2 long[] stack.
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
    if ((stack[shiftOffset] | stack[shiftOffset + 1] | stack[shiftOffset + 2]) != 0L
        || Long.compareUnsigned(s0, 256L) >= 0) {
      stack[valueOffset] = 0L;
      stack[valueOffset + 1] = 0L;
      stack[valueOffset + 2] = 0L;
      stack[valueOffset + 3] = 0L;
      frame.setTopV2(top - 1);
      return shlSuccess;
    }

    final int shift = (int) s0;
    if (shift != 0) {
      shiftLeftInPlace(stack, valueOffset, shift);
    }

    frame.setTopV2(top - 1);
    return shlSuccess;
  }

  private static void shiftLeftInPlace(final long[] stack, final int valueOffset, final int shift) {
    long w3 = stack[valueOffset];
    long w2 = stack[valueOffset + 1];
    long w1 = stack[valueOffset + 2];
    long w0 = stack[valueOffset + 3];
    final int wordShift = shift >>> 6;
    final int bitShift = shift & 63;
    switch (wordShift) {
      case 0 -> {
        w3 = shiftLeftWord(w3, w2, bitShift);
        w2 = shiftLeftWord(w2, w1, bitShift);
        w1 = shiftLeftWord(w1, w0, bitShift);
        w0 = w0 << bitShift;
      }
      case 1 -> {
        w3 = shiftLeftWord(w2, w1, bitShift);
        w2 = shiftLeftWord(w1, w0, bitShift);
        w1 = w0 << bitShift;
        w0 = 0L;
      }
      case 2 -> {
        w3 = shiftLeftWord(w1, w0, bitShift);
        w2 = w0 << bitShift;
        w1 = 0L;
        w0 = 0L;
      }
      default -> {
        w3 = w0 << bitShift;
        w2 = 0L;
        w1 = 0L;
        w0 = 0L;
      }
    }
    stack[valueOffset] = w3;
    stack[valueOffset + 1] = w2;
    stack[valueOffset + 2] = w1;
    stack[valueOffset + 3] = w0;
  }

  private static long shiftLeftWord(final long value, final long nextValue, final int bitShift) {
    if (bitShift == 0) return value;
    return (value << bitShift) | (nextValue >>> (64 - bitShift));
  }
}
