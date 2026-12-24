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
package org.hyperledger.besu.evm.tracing;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

/** Runs {@link EthTransferLogOperationTracer} inside the EVM loop. */
class EthTransferLogOperationTracerEvmTest {

  // SELFDESTRUCT with nothing on the stack
  private static final Bytes SELFDESTRUCT_ON_EMPTY_STACK = Bytes.fromHexString("0xff");

  // PUSH0 SELFDESTRUCT: one stack item, beneficiary is the zero address
  private static final Bytes SELFDESTRUCT_TO_ZERO_ADDRESS = Bytes.fromHexString("0x5fff");

  private static final Wei BALANCE = Wei.of(1_000);

  @Test
  void selfDestructOnEmptyStackHaltsWithTracerOnEvmV1() {
    final EthTransferLogOperationTracer tracer = new EthTransferLogOperationTracer();
    final MessageFrame frame =
        new TestMessageFrameBuilder()
            .operationTracer(tracer)
            .code(new Code(SELFDESTRUCT_ON_EMPTY_STACK))
            .build();

    assertHaltsWithInsufficientStackItems(TestEvmConfigurations.EVM_V1, frame, tracer);
  }

  @Test
  void selfDestructOnEmptyStackHaltsWithTracerOnEvmV2() {
    final EthTransferLogOperationTracer tracer = new EthTransferLogOperationTracer();
    final MessageFrame frame =
        new TestMessageFrameBuilderV2()
            .operationTracer(tracer)
            .code(new Code(SELFDESTRUCT_ON_EMPTY_STACK))
            .build();

    assertHaltsWithInsufficientStackItems(TestEvmConfigurations.EVM_V2, frame, tracer);
  }

  @Test
  void selfDestructWithBeneficiaryLogsTransferOnEvmV1() {
    final EthTransferLogOperationTracer tracer = new EthTransferLogOperationTracer();
    final MessageFrame frame =
        new TestMessageFrameBuilder()
            .worldUpdater(worldWithBalance(TestMessageFrameBuilder.DEFAULT_ADDRESS))
            .operationTracer(tracer)
            .code(new Code(SELFDESTRUCT_TO_ZERO_ADDRESS))
            .build();

    assertLogsSelfDestructTransfer(
        TestEvmConfigurations.EVM_V1, frame, tracer, TestMessageFrameBuilder.DEFAULT_ADDRESS);
  }

  @Test
  void selfDestructWithBeneficiaryLogsTransferOnEvmV2() {
    final EthTransferLogOperationTracer tracer = new EthTransferLogOperationTracer();
    final MessageFrame frame =
        new TestMessageFrameBuilderV2()
            .worldUpdater(worldWithBalance(TestMessageFrameBuilderV2.DEFAULT_ADDRESS))
            .operationTracer(tracer)
            .code(new Code(SELFDESTRUCT_TO_ZERO_ADDRESS))
            .build();

    assertLogsSelfDestructTransfer(
        TestEvmConfigurations.EVM_V2, frame, tracer, TestMessageFrameBuilderV2.DEFAULT_ADDRESS);
  }

  private static ToyWorld worldWithBalance(final Address address) {
    final ToyWorld world = new ToyWorld();
    world.createAccount(address, 0, BALANCE);
    return world;
  }

  private static void run(final EvmConfiguration config, final MessageFrame frame) {
    final EVM evm = MainnetEVMs.osaka(BigInteger.ONE, config);
    frame.setState(MessageFrame.State.CODE_EXECUTING);
    evm.runToHalt(frame);
  }

  private static void assertHaltsWithInsufficientStackItems(
      final EvmConfiguration config,
      final MessageFrame frame,
      final EthTransferLogOperationTracer tracer) {
    run(config, frame);

    assertThat(frame.getState()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
    assertThat(frame.getExceptionalHaltReason())
        .isEqualTo(Optional.of(ExceptionalHaltReason.INSUFFICIENT_STACK_ITEMS));
    assertThat(tracer.getLogs()).isEmpty();
  }

  private static void assertLogsSelfDestructTransfer(
      final EvmConfiguration config,
      final MessageFrame frame,
      final EthTransferLogOperationTracer tracer,
      final Address originator) {
    run(config, frame);

    assertThat(frame.getExceptionalHaltReason()).isEmpty();
    assertThat(tracer.getLogs()).hasSize(1);
    final var log = tracer.getLogs().getFirst();
    assertThat(log.getLogger())
        .isEqualTo(EthTransferLogOperationTracer.SIMULATION_TRANSFER_ADDRESS);
    assertThat(log.getData()).isEqualTo(BALANCE);
    assertThat(log.getTopics())
        .containsExactlyElementsOf(
            List.of(
                LogTopic.create(EthTransferLogOperationTracer.SIMULATION_TRANSFER_TOPIC),
                LogTopic.create(Bytes32.leftPad(originator.getBytes())),
                LogTopic.create(Bytes32.leftPad(Address.ZERO.getBytes()))));
  }
}
