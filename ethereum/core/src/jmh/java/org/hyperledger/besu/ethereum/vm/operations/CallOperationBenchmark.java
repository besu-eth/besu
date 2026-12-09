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
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.OsakaGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.operation.CallOperation;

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
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.Blackhole;

/**
 * CALL, without value, to an account whose code is STOP, either directly ({@code contract}) or
 * through an EIP-7702 delegated account ({@code delegated}), in an in-memory Bonsai world state.
 * This covers CALLCODE, DELEGATECALL and STATICCALL, which share {@code AbstractCallOperation}.
 *
 * <p>Each invocation measures the operation up to the child frame it starts: the child frame is
 * then dropped and the arguments popped, so it never runs. The accounts are warm after the first
 * invocation, so this measures the warm access.
 */
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1, timeUnit = TimeUnit.SECONDS)
@OutputTimeUnit(value = TimeUnit.NANOSECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class CallOperationBenchmark implements GasCostBenchmark {

  static final Address CONTRACT =
      Address.fromHexString("0x00000000000000000000000000000000000c0de1");
  static final Address DELEGATED =
      Address.fromHexString("0x00000000000000000000000000000000000c0de2");
  static final Bytes STOP = Bytes.of(0x00);
  static final long CALL_GAS = 100_000L;

  @Param({"contract", "delegated"})
  public String target;

  private CallOperation operation;
  private EVM evm;
  private MessageFrame frame;
  private Bytes32 to;
  private Bytes gas;

  // The call's own charge: a warm access of the callee, and of the delegation target if it has one.
  @Override
  public long getGasCost(final BenchmarkParams params, final GasCalculator calc) {
    final int accesses = "delegated".equals(params.getParam("target")) ? 2 : 1;
    return accesses * calc.getWarmStorageReadCost();
  }

  @Setup
  public void setUp() throws Exception {
    operation = new CallOperation(new OsakaGasCalculator());
    evm = MainnetEVMs.osaka(BigInteger.ONE, EvmConfiguration.DEFAULT);
    final var world = CodeAccountWorld.create();
    CodeAccountWorld.putAccount(world, CONTRACT, STOP);
    CodeAccountWorld.putAccount(world, DELEGATED, CodeAccountWorld.delegationDesignator(CONTRACT));
    frame = CodeAccountWorld.messageCallFrameBuilder(world).build();
    to = Bytes32.leftPad(("delegated".equals(target) ? DELEGATED : CONTRACT).getBytes());
    gas = Bytes.ofUnsignedLong(CALL_GAS);
  }

  @Override
  @Benchmark
  public void executeOperation(final Blackhole blackhole) {
    frame.pushStackItem(Bytes.EMPTY); // out size
    frame.pushStackItem(Bytes.EMPTY); // out offset
    frame.pushStackItem(Bytes.EMPTY); // in size
    frame.pushStackItem(Bytes.EMPTY); // in offset
    frame.pushStackItem(Bytes.EMPTY); // value
    frame.pushStackItem(to);
    frame.pushStackItem(gas);
    blackhole.consume(operation.execute(frame, evm));

    // Drop the child frame the call started, and the arguments it leaves for its completion.
    blackhole.consume(frame.getMessageFrameStack().pop());
    frame.setState(MessageFrame.State.CODE_EXECUTING);
    frame.popStackItems(7);
  }
}
