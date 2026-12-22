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
package org.hyperledger.besu.ethereum.vm;

import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.BlockValues;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * End-to-end EVM v2 interpreter benchmark reproducing pure-compute inner loops dominated by PUSH32,
 * MUL, SAR/SHR/SHL, ADD, and SUB (e.g., on-chain fixed-point neural-network inference).
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
public class ChatEvmComputeLoopBenchmark {

  public enum Workload {
    /**
     * 10,000 fixed-point signed MACs (2,500 iterations x 4 unrolled): PUSH32 weight, DUP2, PUSH32
     * bias, ADD, MUL, PUSH1 8, SAR, ADD. Mixes positive and negative 256-bit two's-complement
     * weights matching on-chain int256 neural-network inference.
     */
    SIGNED_MAC_LOOP(buildSignedMacLoop()),
    /**
     * 10,000 full 256-bit arithmetic units (2,500 iterations x 4 unrolled): PUSH32 c1, DUP2, PUSH32
     * c2, ADD, MUL, PUSH1 7, SHR, PUSH1 3, SHL, PUSH32 c3, SUB, ADD. Exercises full 4-limb 256-bit
     * operands with random high limbs.
     */
    FULL256_ALU_LOOP(buildFull256AluLoop());

    final Bytes code;

    Workload(final Bytes code) {
      this.code = code;
    }

    private static void emitPush32(final ByteArrayOutputStream out, final byte[] word32) {
      out.write(0x7f); // PUSH32
      out.write(word32, 0, 32);
    }

    private static byte[] signedInt64Word(final long v) {
      final byte[] b = new byte[32];
      final byte fill = v < 0 ? (byte) 0xFF : (byte) 0x00;
      for (int i = 0; i < 24; i++) {
        b[i] = fill;
      }
      for (int i = 0; i < 8; i++) {
        b[24 + i] = (byte) (v >>> (56 - 8 * i));
      }
      return b;
    }

    private static byte[] full256Word(final long u3, final long u2, final long u1, final long u0) {
      final byte[] b = new byte[32];
      final long[] limbs = {u3, u2, u1, u0};
      for (int l = 0; l < 4; l++) {
        for (int i = 0; i < 8; i++) {
          b[l * 8 + i] = (byte) (limbs[l] >>> (56 - 8 * i));
        }
      }
      return b;
    }

    private static Bytes buildSignedMacLoop() {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      // Setup: stack = [cnt=2500, acc=1]
      out.write(0x61); // PUSH2 2500 (0x09c4)
      out.write(0x09);
      out.write(0xc4);
      out.write(0x60); // PUSH1 1
      out.write(0x01);
      // pc = 5: JUMPDEST
      out.write(0x5b);

      final long[] weights = {-317L, 521L, -1093L, 877L};
      final long[] biases = {137L, -251L, 619L, -43L};
      for (int i = 0; i < 4; i++) {
        emitPush32(out, signedInt64Word(weights[i])); // [cnt, acc, w]
        out.write(0x81); // DUP2                      -> [cnt, acc, w, acc]
        emitPush32(out, signedInt64Word(biases[i])); //  [cnt, acc, w, acc, bias]
        out.write(0x01); // ADD                       -> [cnt, acc, w, acc+bias]
        out.write(0x02); // MUL                       -> [cnt, acc, w*(acc+bias)]
        out.write(0x60); // PUSH1 8
        out.write(0x08);
        out.write(0x1d); // SAR                       -> [cnt, acc, prod>>8]
        out.write(0x01); // ADD                       -> [cnt, acc']
      }

      // Loop tail: decrement cnt and JUMPI to pc=5
      out.write(0x90); // SWAP1 -> [acc, cnt]
      out.write(0x60); // PUSH1 1
      out.write(0x01);
      out.write(0x90); // SWAP1 -> [acc, 1, cnt]
      out.write(0x03); // SUB   -> [acc, cnt-1]
      out.write(0x90); // SWAP1 -> [cnt-1, acc]
      out.write(0x81); // DUP2  -> [cnt-1, acc, cnt-1]
      out.write(0x60); // PUSH1 5
      out.write(0x05);
      out.write(0x57); // JUMPI -> [cnt-1, acc]
      out.write(0x50); // POP
      out.write(0x50); // POP
      out.write(0x00); // STOP
      return Bytes.wrap(out.toByteArray());
    }

    private static Bytes buildFull256AluLoop() {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      // Setup: stack = [cnt=2500, acc=1]
      out.write(0x61); // PUSH2 2500 (0x09c4)
      out.write(0x09);
      out.write(0xc4);
      out.write(0x60); // PUSH1 1
      out.write(0x01);
      // pc = 5: JUMPDEST
      out.write(0x5b);

      for (int i = 0; i < 4; i++) {
        final long s = i + 1L;
        emitPush32(
            out,
            full256Word(
                0x123456789abcdef0L * s,
                0xfedcba9876543210L * s,
                0x0f1e2d3c4b5a6978L * s,
                0x87654321abcdef01L * s));
        out.write(0x81); // DUP2
        emitPush32(
            out,
            full256Word(
                0x9e3779b97f4a7c15L * s,
                0xbf58476d1ce4e5b9L * s,
                0x94d049bb133111ebL * s,
                0x2545f4914f6cdd1dL * s));
        out.write(0x01); // ADD
        out.write(0x02); // MUL
        out.write(0x60); // PUSH1 7
        out.write(0x07);
        out.write(0x1c); // SHR
        out.write(0x60); // PUSH1 3
        out.write(0x03);
        out.write(0x1b); // SHL
        emitPush32(
            out,
            full256Word(
                0x3c6ef372fe94f82bL * s,
                0xa54ff53a5f1d36f1L * s,
                0x510e527fade682d1L * s,
                0x9b05688c2b3e6c1fL * s));
        out.write(0x03); // SUB
        out.write(0x01); // ADD
      }

      // Loop tail
      out.write(0x90); // SWAP1
      out.write(0x60); // PUSH1 1
      out.write(0x01);
      out.write(0x90); // SWAP1
      out.write(0x03); // SUB
      out.write(0x90); // SWAP1
      out.write(0x81); // DUP2
      out.write(0x60); // PUSH1 5
      out.write(0x05);
      out.write(0x57); // JUMPI
      out.write(0x50); // POP
      out.write(0x50); // POP
      out.write(0x00); // STOP
      return Bytes.wrap(out.toByteArray());
    }
  }

  @Param public Workload workload;

  private EVM evm;
  private MessageFrame frame;

  @Setup
  public void setUp() {
    evm =
        MainnetEVMs.osaka(
            BigInteger.ONE,
            new EvmConfiguration(
                EvmConfiguration.DEFAULT.jumpDestCacheWeightKB(),
                EvmConfiguration.DEFAULT.worldUpdaterMode(),
                EvmConfiguration.DEFAULT.enableOptimizedOpcodes(),
                true));
    frame =
        MessageFrame.builder()
            .enableEvmV2(true)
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
            .code(new Code(workload.code))
            .completer(__ -> {})
            .operationTracer(OperationTracer.NO_TRACING)
            .build();
  }

  @Benchmark
  public MessageFrame runToHaltV2() {
    frame.setPC(0);
    frame.setGasRemaining(Long.MAX_VALUE);
    frame.setState(MessageFrame.State.CODE_EXECUTING);
    evm.runToHalt(frame);
    if (frame.getState() != MessageFrame.State.CODE_SUCCESS) {
      throw new IllegalStateException("Unexpected halt state: " + frame.getState());
    }
    return frame;
  }
}
