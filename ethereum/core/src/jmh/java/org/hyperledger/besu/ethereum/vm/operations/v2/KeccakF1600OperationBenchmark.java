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

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.math.BigInteger;
import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Runs the EIP-8563 KECCAKF1600 operation {@value #REPETITIONS} times through the Bogota EVM loop
 * without a tracer, on EVM v1 and v2, next to KECCAK256 over the 135 bytes that cost the same 60
 * gas and run one permutation.
 */
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class KeccakF1600OperationBenchmark {

  private static final int REPETITIONS = 1_000;

  /** One step per operation: its arguments, the operation, and a POP for what it pushes. */
  public enum Program {
    // PUSH1 0 KECCAKF1600
    KECCAKF1600("6000" + "21"),
    // PUSH1 25 KECCAKF1600, with the state across unaligned words
    KECCAKF1600_UNALIGNED("6019" + "21"),
    // PUSH1 135 PUSH1 0 KECCAK256 POP
    KECCAK256_135("6087" + "6000" + "20" + "50");

    private final Bytes code;

    Program(final String step) {
      final Bytes once = Bytes.fromHexString(step);
      final Bytes[] steps = new Bytes[REPETITIONS + 1];
      for (int i = 0; i < REPETITIONS; i++) {
        steps[i] = once;
      }
      steps[REPETITIONS] = Bytes.of(0x00); // STOP
      this.code = Bytes.concatenate(steps);
    }
  }

  @Param public Program program;

  @Param({"false", "true"})
  public boolean evmV2;

  private EVM evm;
  private MessageFrame frame;

  @Setup
  public void setUp() {
    evm =
        MainnetEVMs.bogota(
            BigInteger.ONE,
            new EvmConfiguration(
                EvmConfiguration.DEFAULT.jumpDestCacheWeightKB(),
                EvmConfiguration.DEFAULT.worldUpdaterMode(),
                EvmConfiguration.DEFAULT.enableOptimizedOpcodes(),
                evmV2));
    frame =
        BenchmarkHelperV2.messageCallFrameBuilder()
            .enableEvmV2(evmV2)
            .code(new Code(program.code))
            .build();
  }

  @Benchmark
  @OperationsPerInvocation(REPETITIONS)
  public MessageFrame runProgram() {
    frame.setPC(0);
    frame.setGasRemaining(Long.MAX_VALUE);
    frame.setState(MessageFrame.State.CODE_EXECUTING);
    evm.runToHalt(frame);
    return frame;
  }
}
