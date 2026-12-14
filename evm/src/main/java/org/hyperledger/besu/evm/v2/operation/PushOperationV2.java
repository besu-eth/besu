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

import org.hyperledger.besu.evm.UInt256;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

/** The Push operation. */
public abstract class PushOperationV2 extends AbstractFixedCostOperationV2 {
  /** The constant PUSH_BASE. */
  public static final int PUSH_BASE = 0x5F;

  /** Size of the push, e.g. PUSH1, PUSH23, PUSH32 */
  protected final int length;

  /** The Push operation success result. */
  private static final OperationResult push0Success = new OperationResult(2, null);

  private static final OperationResult pushSuccess = new OperationResult(3, null);

  /**
   * Instantiates a new Push operation.
   *
   * @param length the length
   * @param gasCalculator the gas calculator
   */
  public PushOperationV2(final int length, final GasCalculator gasCalculator) {
    super(
        PUSH_BASE + length,
        "PUSH" + length,
        0,
        1,
        gasCalculator,
        length == 0 ? gasCalculator.getBaseTierGasCost() : gasCalculator.getVeryLowTierGasCost());
    this.length = length;
  }

  /** Optimized version of PUSH opcode for PUSH0 and PUSH1 only. */
  public static class SingleByte extends PushOperationV2 {

    /**
     * Instantiates a new Push operation.
     *
     * @param length the length
     * @param gasCalculator the gas calculator
     */
    public SingleByte(final int length, final GasCalculator gasCalculator) {
      super(length, gasCalculator);
    }

    @Override
    public OperationResult executeFixedCostOperation(final MessageFrame frame) {
      final byte[] code = frame.getCode().getBytes().toArrayUnsafe();
      return staticOperation(frame, code, frame.getPC(), length);
    }

    /**
     * Performs Push operation statically.
     *
     * @param frame the frame
     * @param code the code
     * @param pc the pc
     * @param pushSize the push size
     * @return the operation result
     */
    public static OperationResult staticOperation(
        final MessageFrame frame, final byte[] code, final int pc, final int pushSize) {
      if (!frame.stackHasSpaceV2(1)) return OVERFLOW_RESPONSE;
      long u0 = 0;
      final int start = pc + 1;
      if (pushSize != 0 && start < code.length) {
        u0 = code[start] & 0xFFL;
      }

      final int top = frame.stackTopV2();
      StackUtil.setLong(u0, frame.stackDataV2(), top);
      frame.setTopV2(top + 1);
      frame.setPC(pc + pushSize);
      return pushSize == 0 ? push0Success : pushSuccess;
    }
  }

  /** Optimized version for PUSH opcode for PUSH2 to PUSH8. */
  public static class SingleLimb extends PushOperationV2 {

    /**
     * Instantiates a new Push operation.
     *
     * @param length the length
     * @param gasCalculator the gas calculator
     */
    public SingleLimb(final int length, final GasCalculator gasCalculator) {
      super(length, gasCalculator);
    }

    @Override
    public OperationResult executeFixedCostOperation(final MessageFrame frame) {
      final byte[] code = frame.getCode().getBytes().toArrayUnsafe();
      return staticOperation(frame, code, frame.getPC(), length);
    }

    /**
     * Performs Push operation statically.
     *
     * @param frame the frame
     * @param code the code
     * @param pc the pc
     * @param pushSize the push size
     * @return the operation result
     */
    public static OperationResult staticOperation(
        final MessageFrame frame, final byte[] code, final int pc, final int pushSize) {
      if (!frame.stackHasSpaceV2(1)) return OVERFLOW_RESPONSE;
      final int start = pc + 1;
      final int end = start + pushSize;
      long u0 = UInt256.getLongBE(code, start, Math.min(end, code.length));

      // Slow-path - when push is truncated and zeros need to be appended
      if (end > code.length) {
        final int remainingSize = code.length - start;
        final int shift = (pushSize - remainingSize) * 8;
        u0 <<= shift;
      }

      final int top = frame.stackTopV2();
      StackUtil.setLong(u0, frame.stackDataV2(), top);
      frame.setTopV2(top + 1);
      frame.setPC(pc + pushSize);
      return pushSuccess;
    }
  }

  /**
   * Generic multi limb version of PUSH opcode, can execute PUSH1-32, but it should only be used for
   * multiple long limbs because of performance.
   */
  public static class MultiLimb extends PushOperationV2 {

    private static final java.lang.invoke.VarHandle LONG_BE =
        java.lang.invoke.MethodHandles.byteArrayViewVarHandle(
            long[].class, java.nio.ByteOrder.BIG_ENDIAN);

    /**
     * Instantiates a new Push operation.
     *
     * @param length the length
     * @param gasCalculator the gas calculator
     */
    public MultiLimb(final int length, final GasCalculator gasCalculator) {
      super(length, gasCalculator);
    }

    @Override
    public OperationResult executeFixedCostOperation(final MessageFrame frame) {
      final byte[] code = frame.getCode().getBytes().toArrayUnsafe();
      return staticOperation(frame, code, frame.getPC(), length);
    }

    /**
     * Fast path for PUSH32: writes 4 big-endian longs directly to the v2 stack without allocating a
     * {@code UInt256}, falling back to {@link #staticOperation} only when truncated at code end.
     *
     * @param frame the frame
     * @param code the code
     * @param pc the pc
     * @return the operation result
     */
    public static OperationResult staticPush32(
        final MessageFrame frame, final byte[] code, final int pc) {
      if (!frame.stackHasSpaceV2(1)) return OVERFLOW_RESPONSE;
      final int start = pc + 1;
      if (start + 32 <= code.length) {
        final int top = frame.stackTopV2();
        final long[] stack = frame.stackDataV2();
        final int offset = top << 2;
        stack[offset] = (long) LONG_BE.get(code, start);
        stack[offset + 1] = (long) LONG_BE.get(code, start + 8);
        stack[offset + 2] = (long) LONG_BE.get(code, start + 16);
        stack[offset + 3] = (long) LONG_BE.get(code, start + 24);
        frame.setTopV2(top + 1);
        frame.setPC(pc + 32);
        return pushSuccess;
      }
      return staticOperation(frame, code, pc, 32);
    }

    /**
     * Performs Push operation statically.
     *
     * @param frame the frame
     * @param code the code
     * @param pc the pc
     * @param pushSize the push size
     * @return the operation result
     */
    public static OperationResult staticOperation(
        final MessageFrame frame, final byte[] code, final int pc, final int pushSize) {
      if (!frame.stackHasSpaceV2(1)) return OVERFLOW_RESPONSE;
      final int start = pc + 1;
      final int end = start + pushSize;
      final int top = frame.stackTopV2();
      if (pushSize == 32 && end <= code.length) {
        final long[] stack = frame.stackDataV2();
        final int offset = top << 2;
        stack[offset] = (long) LONG_BE.get(code, start);
        stack[offset + 1] = (long) LONG_BE.get(code, start + 8);
        stack[offset + 2] = (long) LONG_BE.get(code, start + 16);
        stack[offset + 3] = (long) LONG_BE.get(code, start + 24);
        frame.setTopV2(top + 1);
        frame.setPC(pc + 32);
        return pushSuccess;
      }
      UInt256 pushValue;
      if (end <= code.length) {
        pushValue =
            pushSize % 8 == 0
                ? UInt256.fromBytesBEWholeLimbs(code, start, pushSize)
                : UInt256.fromBytesBE(code, start, pushSize);
      } else {
        // Slow-path - when push is truncated and zeros need to be appended
        final int remainingSize = code.length - start;
        pushValue = UInt256.fromBytesBE(code, start, remainingSize);
        pushValue = pushValue.shiftLeft((pushSize - remainingSize) * 8);
      }

      StackUtil.setUInt256(pushValue, frame.stackDataV2(), top);
      frame.setTopV2(top + 1);
      frame.setPC(pc + pushSize);
      return pushSuccess;
    }
  }
}
