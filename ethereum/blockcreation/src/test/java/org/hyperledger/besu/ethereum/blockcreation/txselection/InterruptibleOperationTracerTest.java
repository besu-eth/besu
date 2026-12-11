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
package org.hyperledger.besu.ethereum.blockcreation.txselection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.tracing.OperationTracer;

import org.junit.jupiter.api.Test;

class InterruptibleOperationTracerTest {

  @Test
  void allowsTheJournalWhenTheWrappedTracerDoes() {
    assertThat(new InterruptibleOperationTracer(OperationTracer.NO_TRACING).allowsJournal())
        .isTrue();
  }

  @Test
  void keepsTheJournalOffWhenTheWrappedTracerDoes() {
    final OperationTracer worldStateTracer = new OperationTracer() {};
    assertThat(new InterruptibleOperationTracer(worldStateTracer).allowsJournal()).isFalse();
  }

  /** The prestate tracer of a traced block relies on it to record EIP-8151 signer reads. */
  @Test
  void forwardsAPrecompileAccountRead() {
    final OperationTracer delegate = mock(OperationTracer.class);
    final MessageFrame frame = mock(MessageFrame.class);
    final Address signer = Address.fromHexString("0x8151");

    new InterruptibleOperationTracer(delegate).tracePrecompileAccountRead(frame, signer);

    verify(delegate).tracePrecompileAccountRead(frame, signer);
  }
}
