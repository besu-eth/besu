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
package org.hyperledger.besu.ethereum.vm.operations.v2;

import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.UInt256;
import org.hyperledger.besu.evm.frame.BlockValues;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.Random;

import org.apache.tuweni.bytes.Bytes32;

public class BenchmarkHelperV2 {
  /** Number of pre-generated inputs a benchmark cycles through. */
  static final int SAMPLE_SIZE = 30_000;

  /** Runs a frame on EVM v2, whatever the default EVM is. */
  public static final EvmConfiguration EVM_V2 =
      new EvmConfiguration(
          EvmConfiguration.DEFAULT.jumpDestCacheWeightKB(),
          EvmConfiguration.DEFAULT.worldUpdaterMode(),
          EvmConfiguration.DEFAULT.enableOptimizedOpcodes(),
          true);

  /** Seed for input pools, so the V1 and V2 benchmarks of an opcode see the same inputs. */
  static final long SEED = 42L;

  /**
   * Creates a minimal {@link MessageFrame} suitable for opcode benchmarks.
   *
   * <p>The frame is configured with mocked dependencies and deterministic zero/default values.
   *
   * @return a message-call frame ready to use in benchmark setup
   */
  public static MessageFrame createMessageCallFrame() {
    return messageCallFrameBuilder().build();
  }

  /**
   * Returns a {@link MessageFrame.Builder} pre-populated with the defaults of {@link
   * #createMessageCallFrame()}. Benchmarks override only what they need, such as block values, the
   * block hash lookup, versioned hashes or the EVM version, before calling {@code build()}.
   *
   * @return a pre-populated message-call frame builder
   */
  static MessageFrame.Builder messageCallFrameBuilder() {
    return MessageFrame.builder()
        .evmConfiguration(EVM_V2)
        .worldUpdater(mock(WorldUpdater.class))
        .originator(Address.ZERO)
        .gasPrice(Wei.ONE)
        .blobGasPrice(Wei.ONE)
        .blockValues(mock(BlockValues.class))
        .miningBeneficiary(Address.ZERO)
        .blockHashLookup((__, ___) -> Hash.ZERO)
        .type(MessageFrame.Type.MESSAGE_CALL)
        .initialGas(Long.MAX_VALUE)
        .address(Address.ZERO)
        .contract(Address.ZERO)
        .inputData(Bytes32.ZERO)
        .sender(Address.ZERO)
        .value(Wei.ZERO)
        .apparentValue(Wei.ZERO)
        .code(Code.EMPTY_CODE)
        .completer(__ -> {});
  }

  /**
   * Creates a pool of {@link #SAMPLE_SIZE} seeded random longs in {@code [origin, bound)}.
   *
   * @param origin the lowest value (inclusive)
   * @param bound the upper bound (exclusive)
   * @return the pool
   */
  static long[] randomLongPool(final long origin, final long bound) {
    final Random random = new Random(SEED);
    final long[] pool = new long[SAMPLE_SIZE];
    for (int i = 0; i < pool.length; i++) {
      pool[i] = random.nextLong(origin, bound);
    }
    return pool;
  }

  /**
   * Converts a pool of UInt256 values to the {@link Bytes32} form used by the V1 benchmarks.
   *
   * @param pool the UInt256 pool
   * @return the same values as Bytes32
   */
  static Bytes32[] toBytes32Pool(final UInt256[] pool) {
    final Bytes32[] result = new Bytes32[pool.length];
    for (int i = 0; i < pool.length; i++) {
      result[i] = Bytes32.wrap(pool[i].toBytesBE());
    }
    return result;
  }

  /**
   * Fills an array with random UInt256 values.
   *
   * @param pool the destination array
   */
  public static void fillUInt256Pool(final UInt256[] pool) {
    final Random random = new Random();
    for (int i = 0; i < pool.length; i++) {
      final byte[] a = new byte[1 + random.nextInt(32)];
      random.nextBytes(a);
      pool[i] = bytesToUInt256(a);
    }
  }

  /**
   * Converts a byte array to UInt256 (left-pads to 32 bytes).
   *
   * @param bytes the byte array
   * @return the UInt256 value
   */
  static UInt256 bytesToUInt256(final byte[] bytes) {
    final byte[] padded = new byte[32];
    System.arraycopy(bytes, 0, padded, 32 - bytes.length, bytes.length);
    return UInt256.fromBytesBE(padded);
  }

  /**
   * Pushes a UInt256 value onto the frame's stack by writing limbs directly.
   *
   * @param frame the message frame
   * @param value the UInt256 value to push
   */
  static void pushUInt256(final MessageFrame frame, final UInt256 value) {
    final long[] s = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final int dst = top << 2;
    s[dst] = value.u3();
    s[dst + 1] = value.u2();
    s[dst + 2] = value.u1();
    s[dst + 3] = value.u0();
    frame.setTopV2(top + 1);
  }

  /**
   * Generates a random UInt256 value.
   *
   * @param random thread-local random source
   * @return random UInt256 value
   */
  static UInt256 randomUInt256Value(final Random random) {
    final byte[] value = new byte[32];
    random.nextBytes(value);
    return UInt256.fromBytesBE(value);
  }

  /**
   * Generates a random positive signed 256-bit UInt256 value (sign bit cleared).
   *
   * @param random thread-local random source
   * @return random positive UInt256 value
   */
  static UInt256 randomPositiveUInt256Value(final Random random) {
    final byte[] value = new byte[32];
    random.nextBytes(value);
    value[0] = (byte) (value[0] & 0x7F);
    return UInt256.fromBytesBE(value);
  }

  /**
   * Generates a random negative signed 256-bit UInt256 value (sign bit set).
   *
   * @param random thread-local random source
   * @return random negative UInt256 value
   */
  static UInt256 randomNegativeUInt256Value(final Random random) {
    final byte[] value = new byte[32];
    random.nextBytes(value);
    value[0] = (byte) (value[0] | 0x80);
    return UInt256.fromBytesBE(value);
  }

  static UInt256 pow2(final int n) {
    final byte[] bytes = new byte[32];
    int nBytes = Integer.divideUnsigned(n, 8);
    int nBits = Integer.remainderUnsigned(n, 8);
    bytes[31 - nBytes] = (byte) (1 << nBits);
    return bytesToUInt256(bytes);
  }
}
