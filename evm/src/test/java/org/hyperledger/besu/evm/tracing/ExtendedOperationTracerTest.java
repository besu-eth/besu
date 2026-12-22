/*
 * Copyright contributors to Hyperledger Besu.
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.processor.ContractCreationProcessor;
import org.hyperledger.besu.evm.toy.ToyBlockValues;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.Collections;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ExtendedOperationTracerTest {

  MessageFrame.Builder messageFrameBuilder;
  @Mock WorldUpdater worldUpdater;
  @Mock MutableAccount mutableAccount;

  @BeforeEach
  void setUp() {
    messageFrameBuilder =
        MessageFrame.builder()
            .worldUpdater(worldUpdater)
            .originator(Address.ZERO)
            .gasPrice(Wei.ONE)
            .blobGasPrice(Wei.ONE)
            .blockValues(new ToyBlockValues())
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
            .completer(messageFrame -> {});
    when(worldUpdater.getOrCreate(any())).thenReturn(mutableAccount);
  }

  @Test
  void shouldCallTraceAccountCreationResultIfIsExtendedTracing() {
    EVM evm = MainnetEVMs.futureEips(EvmConfiguration.DEFAULT);
    final ContractCreationProcessor contractCreationProcessor =
        new ContractCreationProcessor(evm, false, Collections.emptyList(), 0);

    DefaultOperationTracer tracer =
        new DefaultOperationTracer() {
          @Override
          public boolean isExtendedTracing() {
            return true;
          }
        };

    MessageFrame frame = messageFrameBuilder.operationTracer(tracer).build();

    contractCreationProcessor.codeSuccess(frame);

    // traceAccountCreationResult has been called and values have been set
    assertThat(tracer.frame).isNotNull();
    assertThat(tracer.haltReason).isEmpty();
  }

  @Test
  void shouldNotCallTraceAccountCreationResultIfIsNotExtendedTracing() {
    EVM evm = MainnetEVMs.futureEips(EvmConfiguration.DEFAULT);
    final ContractCreationProcessor contractCreationProcessor =
        new ContractCreationProcessor(evm, false, Collections.emptyList(), 0);

    DefaultOperationTracer tracer = new DefaultOperationTracer();

    MessageFrame frame = messageFrameBuilder.operationTracer(tracer).build();

    contractCreationProcessor.codeSuccess(frame);

    // traceAccountCreationResult has not been called and values are still null
    assertThat(tracer.frame).isNull();
    assertThat(tracer.haltReason).isNull();
  }

  static class DefaultOperationTracer implements OperationTracer {
    public MessageFrame frame = null;
    public Optional<ExceptionalHaltReason> haltReason = null;

    @Override
    public void traceAccountCreationResult(
        final MessageFrame frame, final Optional<ExceptionalHaltReason> haltReason) {
      this.frame = frame;
      this.haltReason = haltReason;
    }
  }
}
