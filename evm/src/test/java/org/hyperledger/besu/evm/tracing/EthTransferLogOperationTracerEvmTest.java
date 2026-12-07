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

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;

import java.math.BigInteger;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

/** Runs {@link EthTransferLogOperationTracer} inside the EVM loop. */
class EthTransferLogOperationTracerEvmTest {

  // SELFDESTRUCT with nothing on the stack
  private static final Bytes SELFDESTRUCT_ON_EMPTY_STACK = Bytes.fromHexString("0xff");

  @Test
  void selfDestructOnEmptyStackHaltsWithTracerOnEvmV1() {
    final MessageFrame frame =
        new TestMessageFrameBuilder().code(new Code(SELFDESTRUCT_ON_EMPTY_STACK)).build();

    assertHaltsWithInsufficientStackItems(TestEvmConfigurations.EVM_V1, frame);
  }

  @Test
  void selfDestructOnEmptyStackHaltsWithTracerOnEvmV2() {
    final MessageFrame frame =
        new TestMessageFrameBuilderV2().code(new Code(SELFDESTRUCT_ON_EMPTY_STACK)).build();

    assertHaltsWithInsufficientStackItems(TestEvmConfigurations.EVM_V2, frame);
  }

  private static void assertHaltsWithInsufficientStackItems(
      final EvmConfiguration config, final MessageFrame frame) {
    final EVM evm = MainnetEVMs.osaka(BigInteger.ONE, config);
    final EthTransferLogOperationTracer tracer = new EthTransferLogOperationTracer();
    frame.setState(MessageFrame.State.CODE_EXECUTING);

    evm.runToHalt(frame, tracer);

    assertThat(frame.getState()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
    assertThat(frame.getExceptionalHaltReason())
        .isEqualTo(Optional.of(ExceptionalHaltReason.INSUFFICIENT_STACK_ITEMS));
    assertThat(tracer.getLogs()).isEmpty();
  }
}
