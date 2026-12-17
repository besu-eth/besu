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
package org.hyperledger.besu.crypto;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * The 24-round Keccak-f[1600] permutation, KECCAK-p[1600, 24] of NIST FIPS 202, applied in place to
 * a 200-byte state.
 *
 * <p>The state is 25 64-bit lanes in the little-endian byte order of FIPS 202 Section 3.1.2: lane
 * {@code A[x][y]} is the eight bytes at {@code 8 * (x + 5 * y)}. This is the raw permutation, with
 * no padding or domain separation, as the EIP-8563 KECCAKF1600 opcode exposes it.
 */
public final class KeccakF1600 {

  /** The size of the state in bytes. */
  public static final int STATE_SIZE = 200;

  private static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private static final long[] ROUND_CONSTANTS = {
    0x0000000000000001L, 0x0000000000008082L, 0x800000000000808AL, 0x8000000080008000L,
    0x000000000000808BL, 0x0000000080000001L, 0x8000000080008081L, 0x8000000000008009L,
    0x000000000000008AL, 0x0000000000000088L, 0x0000000080008009L, 0x000000008000000AL,
    0x000000008000808BL, 0x800000000000008BL, 0x8000000000008089L, 0x8000000000008003L,
    0x8000000000008002L, 0x8000000000000080L, 0x000000000000800AL, 0x800000008000000AL,
    0x8000000080008081L, 0x8000000000008080L, 0x0000000080000001L, 0x8000000080008008L
  };

  private KeccakF1600() {}

  /**
   * Applies the permutation in place to the 200 bytes of {@code state} that start at {@code
   * offset}, leaving every other byte of the array unchanged.
   *
   * <p>The offset need not be aligned.
   *
   * @param state the array holding the state
   * @param offset the index of the first byte of the state
   * @throws IndexOutOfBoundsException if the state does not fit in the array at {@code offset}
   */
  public static void permute(final byte[] state, final int offset) {
    Objects.checkFromIndexSize(offset, STATE_SIZE, state.length);
    long a0 = (long) LONG_LE.get(state, offset + 0);
    long a1 = (long) LONG_LE.get(state, offset + 8);
    long a2 = (long) LONG_LE.get(state, offset + 16);
    long a3 = (long) LONG_LE.get(state, offset + 24);
    long a4 = (long) LONG_LE.get(state, offset + 32);
    long a5 = (long) LONG_LE.get(state, offset + 40);
    long a6 = (long) LONG_LE.get(state, offset + 48);
    long a7 = (long) LONG_LE.get(state, offset + 56);
    long a8 = (long) LONG_LE.get(state, offset + 64);
    long a9 = (long) LONG_LE.get(state, offset + 72);
    long a10 = (long) LONG_LE.get(state, offset + 80);
    long a11 = (long) LONG_LE.get(state, offset + 88);
    long a12 = (long) LONG_LE.get(state, offset + 96);
    long a13 = (long) LONG_LE.get(state, offset + 104);
    long a14 = (long) LONG_LE.get(state, offset + 112);
    long a15 = (long) LONG_LE.get(state, offset + 120);
    long a16 = (long) LONG_LE.get(state, offset + 128);
    long a17 = (long) LONG_LE.get(state, offset + 136);
    long a18 = (long) LONG_LE.get(state, offset + 144);
    long a19 = (long) LONG_LE.get(state, offset + 152);
    long a20 = (long) LONG_LE.get(state, offset + 160);
    long a21 = (long) LONG_LE.get(state, offset + 168);
    long a22 = (long) LONG_LE.get(state, offset + 176);
    long a23 = (long) LONG_LE.get(state, offset + 184);
    long a24 = (long) LONG_LE.get(state, offset + 192);

    // The lanes stay in locals, so the 24 rounds run without touching memory.
    for (int round = 0; round < ROUND_CONSTANTS.length; round++) {
      final long c0 = a0 ^ a5 ^ a10 ^ a15 ^ a20;
      final long c1 = a1 ^ a6 ^ a11 ^ a16 ^ a21;
      final long c2 = a2 ^ a7 ^ a12 ^ a17 ^ a22;
      final long c3 = a3 ^ a8 ^ a13 ^ a18 ^ a23;
      final long c4 = a4 ^ a9 ^ a14 ^ a19 ^ a24;
      final long d0 = c4 ^ Long.rotateLeft(c1, 1);
      final long d1 = c0 ^ Long.rotateLeft(c2, 1);
      final long d2 = c1 ^ Long.rotateLeft(c3, 1);
      final long d3 = c2 ^ Long.rotateLeft(c4, 1);
      final long d4 = c3 ^ Long.rotateLeft(c0, 1);
      final long b0 = a0 ^ d0;
      final long b1 = Long.rotateLeft(a6 ^ d1, 44);
      final long b2 = Long.rotateLeft(a12 ^ d2, 43);
      final long b3 = Long.rotateLeft(a18 ^ d3, 21);
      final long b4 = Long.rotateLeft(a24 ^ d4, 14);
      final long b5 = Long.rotateLeft(a3 ^ d3, 28);
      final long b6 = Long.rotateLeft(a9 ^ d4, 20);
      final long b7 = Long.rotateLeft(a10 ^ d0, 3);
      final long b8 = Long.rotateLeft(a16 ^ d1, 45);
      final long b9 = Long.rotateLeft(a22 ^ d2, 61);
      final long b10 = Long.rotateLeft(a1 ^ d1, 1);
      final long b11 = Long.rotateLeft(a7 ^ d2, 6);
      final long b12 = Long.rotateLeft(a13 ^ d3, 25);
      final long b13 = Long.rotateLeft(a19 ^ d4, 8);
      final long b14 = Long.rotateLeft(a20 ^ d0, 18);
      final long b15 = Long.rotateLeft(a4 ^ d4, 27);
      final long b16 = Long.rotateLeft(a5 ^ d0, 36);
      final long b17 = Long.rotateLeft(a11 ^ d1, 10);
      final long b18 = Long.rotateLeft(a17 ^ d2, 15);
      final long b19 = Long.rotateLeft(a23 ^ d3, 56);
      final long b20 = Long.rotateLeft(a2 ^ d2, 62);
      final long b21 = Long.rotateLeft(a8 ^ d3, 55);
      final long b22 = Long.rotateLeft(a14 ^ d4, 39);
      final long b23 = Long.rotateLeft(a15 ^ d0, 41);
      final long b24 = Long.rotateLeft(a21 ^ d1, 2);
      a0 = b0 ^ (~b1 & b2);
      a1 = b1 ^ (~b2 & b3);
      a2 = b2 ^ (~b3 & b4);
      a3 = b3 ^ (~b4 & b0);
      a4 = b4 ^ (~b0 & b1);
      a5 = b5 ^ (~b6 & b7);
      a6 = b6 ^ (~b7 & b8);
      a7 = b7 ^ (~b8 & b9);
      a8 = b8 ^ (~b9 & b5);
      a9 = b9 ^ (~b5 & b6);
      a10 = b10 ^ (~b11 & b12);
      a11 = b11 ^ (~b12 & b13);
      a12 = b12 ^ (~b13 & b14);
      a13 = b13 ^ (~b14 & b10);
      a14 = b14 ^ (~b10 & b11);
      a15 = b15 ^ (~b16 & b17);
      a16 = b16 ^ (~b17 & b18);
      a17 = b17 ^ (~b18 & b19);
      a18 = b18 ^ (~b19 & b15);
      a19 = b19 ^ (~b15 & b16);
      a20 = b20 ^ (~b21 & b22);
      a21 = b21 ^ (~b22 & b23);
      a22 = b22 ^ (~b23 & b24);
      a23 = b23 ^ (~b24 & b20);
      a24 = b24 ^ (~b20 & b21);
      a0 ^= ROUND_CONSTANTS[round];
    }

    LONG_LE.set(state, offset + 0, a0);
    LONG_LE.set(state, offset + 8, a1);
    LONG_LE.set(state, offset + 16, a2);
    LONG_LE.set(state, offset + 24, a3);
    LONG_LE.set(state, offset + 32, a4);
    LONG_LE.set(state, offset + 40, a5);
    LONG_LE.set(state, offset + 48, a6);
    LONG_LE.set(state, offset + 56, a7);
    LONG_LE.set(state, offset + 64, a8);
    LONG_LE.set(state, offset + 72, a9);
    LONG_LE.set(state, offset + 80, a10);
    LONG_LE.set(state, offset + 88, a11);
    LONG_LE.set(state, offset + 96, a12);
    LONG_LE.set(state, offset + 104, a13);
    LONG_LE.set(state, offset + 112, a14);
    LONG_LE.set(state, offset + 120, a15);
    LONG_LE.set(state, offset + 128, a16);
    LONG_LE.set(state, offset + 136, a17);
    LONG_LE.set(state, offset + 144, a18);
    LONG_LE.set(state, offset + 152, a19);
    LONG_LE.set(state, offset + 160, a20);
    LONG_LE.set(state, offset + 168, a21);
    LONG_LE.set(state, offset + 176, a22);
    LONG_LE.set(state, offset + 184, a23);
    LONG_LE.set(state, offset + 192, a24);
  }
}
