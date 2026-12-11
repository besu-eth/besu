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
package org.hyperledger.besu.ethereum.blockcreation.pluginadapter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.plugin.data.ProcessableBlockHeader;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelectorFactory;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;

import org.junit.jupiter.api.Test;

class TransactionSelectionServiceImplTest {

  /** Every plugin's tracer learns of an account a precompile reads, such as an EIP-8151 signer. */
  @Test
  void theAggregatedTracerForwardsAPrecompileAccountReadToEveryPluginTracer() {
    final TransactionSelectionServiceImpl service = new TransactionSelectionServiceImpl();
    final BlockAwareOperationTracer first = registerSelectorWithTracer(service);
    final BlockAwareOperationTracer second = registerSelectorWithTracer(service);
    final MessageFrame frame = mock(MessageFrame.class);
    final Address signer = Address.fromHexString("0x8151");

    service
        .createPluginTransactionSelector(
            mock(ProcessableBlockHeader.class), mock(SelectorsStateManager.class))
        .getOperationTracer()
        .tracePrecompileAccountRead(frame, signer);

    verify(first).tracePrecompileAccountRead(frame, signer);
    verify(second).tracePrecompileAccountRead(frame, signer);
  }

  private static BlockAwareOperationTracer registerSelectorWithTracer(
      final TransactionSelectionServiceImpl service) {
    final BlockAwareOperationTracer tracer = mock(BlockAwareOperationTracer.class);
    final PluginTransactionSelector selector = mock(PluginTransactionSelector.class);
    when(selector.getOperationTracer()).thenReturn(tracer);
    final PluginTransactionSelectorFactory factory = mock(PluginTransactionSelectorFactory.class);
    when(factory.create(any(ProcessableBlockHeader.class), any(SelectorsStateManager.class)))
        .thenReturn(selector);
    service.registerPluginTransactionSelectorFactory(factory);
    return tracer;
  }
}
