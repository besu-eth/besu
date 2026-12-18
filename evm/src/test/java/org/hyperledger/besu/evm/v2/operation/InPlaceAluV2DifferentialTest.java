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

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2.getV2StackItem;

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.UInt256;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;

import java.math.BigInteger;
import java.util.Random;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

/**
 * High-coverage differential test verifying in-place V2 ALU and PUSH32 implementations against
 * {@link BigInteger} and {@link UInt256} across boundary values, carry/borrow cascades, signed
 * 64-bit two's-complement edges, and randomized multi-limb inputs.
 */
class InPlaceAluV2DifferentialTest {

  private static final BigInteger TWO_256 = BigInteger.ONE.shiftLeft(256);
  private static final BigInteger MASK_256 = TWO_256.subtract(BigInteger.ONE);

  private static Bytes32 toBytes32(final UInt256 v) {
    return Bytes32.wrap(v.toBytesBE());
  }

  private static UInt256 fromBigIntMod256(final BigInteger x) {
    final BigInteger mod = x.and(MASK_256);
    final byte[] raw = mod.toByteArray();
    final byte[] out = new byte[32];
    if (raw.length <= 32) {
      System.arraycopy(raw, 0, out, 32 - raw.length, raw.length);
    } else {
      System.arraycopy(raw, raw.length - 32, out, 0, 32);
    }
    return UInt256.fromBytesBE(out);
  }

  private static UInt256[] cornerValues() {
    return new UInt256[] {
      UInt256.ZERO,
      UInt256.ONE,
      UInt256.MAX, // -1
      new UInt256(-1L, -1L, -1L, -2L), // -2
      new UInt256(-1L, -1L, -1L, Long.MIN_VALUE), // -2^63
      new UInt256(-1L, -1L, -1L, Long.MIN_VALUE + 1), // -2^63 + 1
      new UInt256(0L, 0L, 0L, Long.MAX_VALUE), // 2^63 - 1
      new UInt256(0L, 0L, 0L, Long.MIN_VALUE), // +2^63 (unsigned!)
      new UInt256(0L, 0L, 0L, -1L), // 2^64 - 1
      new UInt256(0L, 0L, 1L, 0L), // 2^64
      new UInt256(0L, 0L, -1L, -1L), // 2^128 - 1
      new UInt256(0L, -1L, -1L, -1L), // 2^192 - 1
      new UInt256(Long.MIN_VALUE, 0L, 0L, 0L), // 2^255 (-2^255 signed)
      new UInt256(Long.MAX_VALUE, -1L, -1L, -1L), // 2^255 - 1
      new UInt256(-1L, 0L, -1L, 0L),
      new UInt256(0L, -1L, 0L, -1L),
    };
  }

  private static UInt256 randomWord(final Random rng, final int kind) {
    return switch (kind % 6) {
      case 0 -> new UInt256(0L, 0L, 0L, rng.nextLong()); // unsigned 64-bit
      case 1 -> {
        final long v = rng.nextLong();
        final long s = v >> 63;
        yield new UInt256(s, s, s, v); // signed 64-bit two's complement
      }
      case 2 -> new UInt256(0L, 0L, rng.nextLong(), rng.nextLong()); // 128-bit
      case 3 -> new UInt256(0L, rng.nextLong(), rng.nextLong(), rng.nextLong()); // 192-bit
      case 4 -> new UInt256(rng.nextLong(), rng.nextLong(), rng.nextLong(), rng.nextLong()); // 256
      default -> {
        final int bits = 1 + rng.nextInt(256);
        yield fromBigIntMod256(new BigInteger(bits, rng));
      }
    };
  }

  @Test
  void mulAddSubBitwiseMatchBigIntegerAcrossCornersAndRandomInputs() {
    final UInt256[] corners = cornerValues();
    final MessageFrame frame = new TestMessageFrameBuilderV2().build();

    // Exhaustive all-pairs corner matrix (16 x 16 = 256 pairs)
    for (final UInt256 a : corners) {
      for (final UInt256 b : corners) {
        assertBinaryOpsMatch(frame, a, b);
      }
    }

    // 10,000 randomized mixed-width pairs (unsigned64, signed64, 128, 192, 256)
    final Random rng = new Random(0xC4A7E71L);
    for (int i = 0; i < 10_000; i++) {
      final UInt256 a = randomWord(rng, i);
      final UInt256 b = randomWord(rng, i / 6 + rng.nextInt(6));
      assertBinaryOpsMatch(frame, a, b);
    }
  }

  private static void assertBinaryOpsMatch(
      final MessageFrame frame, final UInt256 a, final UInt256 b) {
    final BigInteger ba = a.toBigInteger();
    final BigInteger bb = b.toBigInteger();

    // MUL
    pushPair(frame, a, b);
    MulOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0))
        .as("MUL(%s, %s)", a.toHexString(), b.toHexString())
        .isEqualTo(fromBigIntMod256(ba.multiply(bb)));

    // ADD
    pushPair(frame, a, b);
    AddOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0))
        .as("ADD(%s, %s)", a.toHexString(), b.toHexString())
        .isEqualTo(fromBigIntMod256(ba.add(bb)));

    // SUB
    pushPair(frame, a, b);
    SubOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0))
        .as("SUB(%s, %s)", a.toHexString(), b.toHexString())
        .isEqualTo(fromBigIntMod256(ba.subtract(bb)));

    // AND / OR / XOR
    pushPair(frame, a, b);
    AndOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0)).isEqualTo(a.and(b));

    pushPair(frame, a, b);
    OrOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0)).isEqualTo(a.or(b));

    pushPair(frame, a, b);
    XorOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0)).isEqualTo(a.xor(b));

    // NOT
    frame.setTopV2(0);
    StackUtil.setUInt256(a, frame.stackDataV2(), 0);
    frame.setTopV2(1);
    NotOperationV2.staticOperation(frame);
    assertThat(getV2StackItem(frame, 0)).isEqualTo(a.not());
  }

  private static void pushPair(final MessageFrame frame, final UInt256 a, final UInt256 b) {
    final long[] stack = frame.stackDataV2();
    StackUtil.setUInt256(b, stack, 0); // deepest (top - 2)
    StackUtil.setUInt256(a, stack, 1); // top (top - 1)
    frame.setTopV2(2);
  }

  @Test
  void shiftsMatchUInt256AcrossAllBoundaryShifts() {
    final UInt256[] values = cornerValues();
    final UInt256[] shifts = {
      UInt256.fromLong(0),
      UInt256.fromLong(1),
      UInt256.fromLong(7),
      UInt256.fromLong(8),
      UInt256.fromLong(63),
      UInt256.fromLong(64),
      UInt256.fromLong(65),
      UInt256.fromLong(127),
      UInt256.fromLong(128),
      UInt256.fromLong(129),
      UInt256.fromLong(191),
      UInt256.fromLong(192),
      UInt256.fromLong(193),
      UInt256.fromLong(255),
      UInt256.fromLong(256),
      UInt256.fromLong(257),
      UInt256.fromLong(Long.MAX_VALUE),
      UInt256.fromLong(-1L),
      new UInt256(0L, 0L, 1L, 0L),
      UInt256.MAX
    };

    final MessageFrame frame = new TestMessageFrameBuilderV2().build();
    for (final UInt256 val : values) {
      for (final UInt256 sh : shifts) {
        // SAR: shift is top (a), value is second (b)
        pushPair(frame, sh, val);
        SarOperationV2.staticOperation(frame);
        assertThat(getV2StackItem(frame, 0))
            .as("SAR(shift=%s, val=%s)", sh.toHexString(), val.toHexString())
            .isEqualTo(val.sar(sh));

        // SHR
        pushPair(frame, sh, val);
        ShrOperationV2.staticOperation(frame);
        assertThat(getV2StackItem(frame, 0))
            .as("SHR(shift=%s, val=%s)", sh.toHexString(), val.toHexString())
            .isEqualTo(val.shr(sh));

        // SHL
        pushPair(frame, sh, val);
        ShlOperationV2.staticOperation(frame);
        assertThat(getV2StackItem(frame, 0))
            .as("SHL(shift=%s, val=%s)", sh.toHexString(), val.toHexString())
            .isEqualTo(val.shl(sh));
      }
    }
  }

  @Test
  void staticPush32MatchesMultiLimbForFullAndTruncatedCode() {
    final Random rng = new Random(0x505432L);
    final byte[] code = new byte[64];
    rng.nextBytes(code);
    code[5] = 0x7f; // full PUSH32 at pc=5
    code[50] = 0x7f; // truncated PUSH32 at pc=50 (only 13 bytes remaining)

    final MessageFrame frameFast =
        new TestMessageFrameBuilderV2().code(new Code(Bytes.wrap(code))).build();
    final MessageFrame frameRef =
        new TestMessageFrameBuilderV2().code(new Code(Bytes.wrap(code))).build();

    // Full PUSH32
    frameFast.setPC(5);
    frameRef.setPC(5);
    PushOperationV2.MultiLimb.staticPush32(frameFast, code, 5);
    assertThat(frameFast.getPC()).isEqualTo(37);
    assertThat(toBytes32(getV2StackItem(frameFast, 0))).isEqualTo(Bytes32.wrap(code, 6));

    // Truncated PUSH32
    frameFast.setTopV2(0);
    frameFast.setPC(50);
    frameRef.setPC(50);
    PushOperationV2.MultiLimb.staticPush32(frameFast, code, 50);
    PushOperationV2.MultiLimb.staticOperation(frameRef, code, 50, 32);
    assertThat(frameFast.getPC()).isEqualTo(frameRef.getPC());
    assertThat(getV2StackItem(frameFast, 0)).isEqualTo(getV2StackItem(frameRef, 0));
  }
}
