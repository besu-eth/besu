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
package org.hyperledger.besu.ethereum.vm.operations;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.OsakaGasCalculator;
import org.hyperledger.besu.evm.operation.ExtCodeCopyOperation;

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
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.Blackhole;

/**
 * EXTCODECOPY of an account's whole code to memory offset 0, in an in-memory Bonsai world state.
 * The account is warm and the memory expanded after the first invocation, so this measures the warm
 * access and the copy.
 */
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1, timeUnit = TimeUnit.SECONDS)
@OutputTimeUnit(value = TimeUnit.NANOSECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class ExtCodeCopyOperationBenchmark implements GasCostBenchmark {

  static final Address TARGET = Address.fromHexString("0x00000000000000000000000000000000000c0de1");

  // An account with no code, 32 bytes, 1 KiB, and the maximum contract size
  @Param({"0", "32", "1024", "24576"})
  public int codeSize;

  private ExtCodeCopyOperation operation;
  private MessageFrame frame;
  private Bytes32 target;
  private Bytes size;

  @Override
  public long getGasCost(final BenchmarkParams params, final GasCalculator calc) {
    final long size = Long.parseLong(params.getParam("codeSize"));
    final MessageFrame frame = BenchmarkHelper.createMessageCallFrame();
    frame.expandMemory(0, size);
    return calc.extCodeCopyOperationGasCost(frame, 0, size) + calc.getWarmStorageReadCost();
  }

  @Setup
  public void setUp() throws Exception {
    operation = new ExtCodeCopyOperation(new OsakaGasCalculator());
    final var world = CodeAccountWorld.create();
    CodeAccountWorld.putAccount(world, TARGET, CodeAccountWorld.code(codeSize));
    frame = CodeAccountWorld.messageCallFrameBuilder(world).build();
    target = Bytes32.leftPad(TARGET.getBytes());
    size = Bytes.ofUnsignedInt(codeSize);
  }

  @Override
  @Benchmark
  public void executeOperation(final Blackhole blackhole) {
    frame.pushStackItem(size);
    frame.pushStackItem(Bytes.EMPTY); // source offset
    frame.pushStackItem(Bytes.EMPTY); // memory offset
    frame.pushStackItem(target);
    blackhole.consume(operation.execute(frame, null));
  }
}
