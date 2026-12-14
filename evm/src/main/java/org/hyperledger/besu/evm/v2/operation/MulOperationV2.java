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
 * EVM v2 MUL operation using long[] stack representation.
 *
 * <p>Each 256-bit word is stored as four longs: index 0 = most significant 64 bits, index 3 = least
 * significant 64 bits.
 */
public class MulOperationV2 extends AbstractFixedCostOperationV2 {

  private static final OperationResult MUL_SUCCESS = new OperationResult(5, null);

  /**
   * Instantiates a new Mul operation.
   *
   * @param gasCalculator the gas calculator
   */
  public MulOperationV2(final GasCalculator gasCalculator) {
    super(0x02, "MUL", 2, 1, gasCalculator, gasCalculator.getLowTierGasCost());
  }

  @Override
  public OperationResult executeFixedCostOperation(final MessageFrame frame) {
    return staticOperation(frame);
  }

  /**
   * Execute the MUL opcode on the v2 long[] stack. MUL: stack[top-2] = stack[top-1] * stack[top-2],
   * return top-1. Operates directly on the 4-limb stack representation without allocating {@code
   * UInt256} temporaries, computing only the low 256 bits (mod 2^256).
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

    final long a3 = stack[aOffset];
    final long a2 = stack[aOffset + 1];
    final long a1 = stack[aOffset + 2];
    final long a0 = stack[aOffset + 3];

    final long b3 = stack[bOffset];
    final long b2 = stack[bOffset + 1];
    final long b1 = stack[bOffset + 2];
    final long b0 = stack[bOffset + 3];

    if ((a3 | a2 | a1 | b3 | b2 | b1) == 0L) {
      // Fast path: both operands fit in unsigned 64 bits.
      stack[bOffset] = 0L;
      stack[bOffset + 1] = 0L;
      stack[bOffset + 2] = Math.unsignedMultiplyHigh(a0, b0);
      stack[bOffset + 3] = a0 * b0;
      frame.setTopV2(top - 1);
      return MUL_SUCCESS;
    }

    final long aSign = a0 >> 63;
    final long bSign = b0 >> 63;
    if (((a3 ^ aSign) | (a2 ^ aSign) | (a1 ^ aSign) | (b3 ^ bSign) | (b2 ^ bSign) | (b1 ^ bSign))
        == 0L) {
      // Fast path: both operands are sign-extended 64-bit two's-complement integers.
      final long z0 = a0 * b0;
      final long z1 = Math.multiplyHigh(a0, b0);
      final long zSign = z1 >> 63;
      stack[bOffset] = zSign;
      stack[bOffset + 1] = zSign;
      stack[bOffset + 2] = z1;
      stack[bOffset + 3] = z0;
      frame.setTopV2(top - 1);
      return MUL_SUCCESS;
    }

    mulWide(stack, bOffset, a3, a2, a1, a0, b3, b2, b1, b0);
    frame.setTopV2(top - 1);
    return MUL_SUCCESS;
  }

  /**
   * General 256x256 -> low 256 bits (mod 2^256): 10 limb products, 6 unsignedMultiplyHigh calls.
   */
  private static void mulWide(
      final long[] stack,
      final int bOffset,
      final long a3,
      final long a2,
      final long a1,
      final long a0,
      final long b3,
      final long b2,
      final long b1,
      final long b0) {
    // Row 0: a * b0
    final long z0 = a0 * b0;
    long carry = Math.unsignedMultiplyHigh(a0, b0);

    long p0 = a1 * b0;
    long z1 = p0 + carry;
    carry = Math.unsignedMultiplyHigh(a1, b0) + (Long.compareUnsigned(z1, p0) < 0 ? 1L : 0L);

    p0 = a2 * b0;
    long z2 = p0 + carry;
    carry = Math.unsignedMultiplyHigh(a2, b0) + (Long.compareUnsigned(z2, p0) < 0 ? 1L : 0L);

    long z3 = a3 * b0 + carry;

    // Row 1: a * b1 * 2^64
    p0 = a0 * b1;
    long sum = z1 + p0;
    carry = Math.unsignedMultiplyHigh(a0, b1) + (Long.compareUnsigned(sum, z1) < 0 ? 1L : 0L);
    z1 = sum;

    p0 = a1 * b1;
    final long p1 = Math.unsignedMultiplyHigh(a1, b1);
    final long s1 = z2 + p0;
    final long c1 = Long.compareUnsigned(s1, z2) < 0 ? 1L : 0L;
    final long s2 = s1 + carry;
    final long c2 = Long.compareUnsigned(s2, s1) < 0 ? 1L : 0L;
    z2 = s2;
    carry = p1 + c1 + c2;

    z3 += a2 * b1 + carry;

    // Row 2: a * b2 * 2^128
    p0 = a0 * b2;
    sum = z2 + p0;
    carry = Math.unsignedMultiplyHigh(a0, b2) + (Long.compareUnsigned(sum, z2) < 0 ? 1L : 0L);
    z2 = sum;

    z3 += a1 * b2 + carry;

    // Row 3: a * b3 * 2^192
    z3 += a0 * b3;

    stack[bOffset] = z3;
    stack[bOffset + 1] = z2;
    stack[bOffset + 2] = z1;
    stack[bOffset + 3] = z0;
  }
}
