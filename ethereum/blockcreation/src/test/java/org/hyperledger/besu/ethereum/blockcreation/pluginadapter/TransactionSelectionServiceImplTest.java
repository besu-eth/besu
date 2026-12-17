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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.worldstate.WorldView;
import org.hyperledger.besu.plugin.data.ProcessableBlockHeader;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelectorFactory;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class TransactionSelectionServiceImplTest {

  /**
   * A selector plugin that keeps the default {@code NO_TRACING} tracer must not force block
   * building onto the traced interpreter path: the canonical {@code NO_TRACING} is returned, which
   * the block transaction selector recognizes by identity.
   */
  @Test
  void aggregatedTracerOfNonTracingSelectorsIsTheCanonicalNoTracing() {
    final TransactionSelectionServiceImpl service = new TransactionSelectionServiceImpl();
    // a selector that evaluates transactions but keeps the default NO_TRACING tracer
    service.registerPluginTransactionSelectorFactory(factory(selector()));

    final BlockAwareOperationTracer tracer =
        service
            .createPluginTransactionSelector(
                mock(ProcessableBlockHeader.class), mock(SelectorsStateManager.class))
            .getOperationTracer();

    assertThat(tracer).isSameAs(BlockAwareOperationTracer.NO_TRACING);
  }

  /**
   * A plugin tracer that reports itself disabled may still rely on the transaction-level callbacks,
   * which are not gated on its enablement, so it is kept and called.
   */
  @Test
  void aggregatedTracerKeepsADisabledPluginTracer() {
    final AtomicInteger endedTransactions = new AtomicInteger();
    final TransactionSelectionServiceImpl service = new TransactionSelectionServiceImpl();
    service.registerPluginTransactionSelectorFactory(factory(selector()));
    service.registerPluginTransactionSelectorFactory(
        factory(
            selector(
                new BlockAwareOperationTracer() {
                  @Override
                  public boolean isEnabled() {
                    return false;
                  }

                  @Override
                  public void traceEndTransaction(
                      final WorldView worldView,
                      final Transaction tx,
                      final boolean status,
                      final Bytes output,
                      final List<Log> logs,
                      final long gasUsed,
                      final Set<Address> selfDestructs,
                      final long timeNs) {
                    endedTransactions.incrementAndGet();
                  }
                })));

    final BlockAwareOperationTracer tracer =
        service
            .createPluginTransactionSelector(
                mock(ProcessableBlockHeader.class), mock(SelectorsStateManager.class))
            .getOperationTracer();

    assertThat(tracer).isNotSameAs(BlockAwareOperationTracer.NO_TRACING);
    tracer.traceEndTransaction(null, null, true, Bytes.EMPTY, List.of(), 0, Set.of(), 0);
    assertThat(endedTransactions).hasValue(1);
  }

  @Test
  void aggregatedTracerOfATracingSelectorIsEnabled() {
    final TransactionSelectionServiceImpl service = new TransactionSelectionServiceImpl();
    service.registerPluginTransactionSelectorFactory(
        factory(
            selector(
                new BlockAwareOperationTracer() {
                  @Override
                  public boolean isEnabled() {
                    return true;
                  }
                })));

    final BlockAwareOperationTracer tracer =
        service
            .createPluginTransactionSelector(
                mock(ProcessableBlockHeader.class), mock(SelectorsStateManager.class))
            .getOperationTracer();

    assertThat(tracer.isEnabled()).isTrue();
  }

  private static PluginTransactionSelectorFactory factory(
      final PluginTransactionSelector selector) {
    return new PluginTransactionSelectorFactory() {
      @Override
      public PluginTransactionSelector create(
          final ProcessableBlockHeader pendingBlockHeader,
          final SelectorsStateManager selectorsStateManager) {
        return selector;
      }
    };
  }

  private static PluginTransactionSelector selector() {
    return new PluginTransactionSelector() {
      @Override
      public org.hyperledger.besu.plugin.data.TransactionSelectionResult
          evaluateTransactionPreProcessing(
              final org.hyperledger.besu.plugin.services.txselection.TransactionEvaluationContext
                  evaluationContext) {
        return org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
      }

      @Override
      public org.hyperledger.besu.plugin.data.TransactionSelectionResult
          evaluateTransactionPostProcessing(
              final org.hyperledger.besu.plugin.services.txselection.TransactionEvaluationContext
                  evaluationContext,
              final org.hyperledger.besu.plugin.data.TransactionProcessingResult processingResult) {
        return org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
      }
    };
  }

  private static PluginTransactionSelector selector(final BlockAwareOperationTracer tracer) {
    return new PluginTransactionSelector() {
      @Override
      public BlockAwareOperationTracer getOperationTracer() {
        return tracer;
      }

      @Override
      public org.hyperledger.besu.plugin.data.TransactionSelectionResult
          evaluateTransactionPreProcessing(
              final org.hyperledger.besu.plugin.services.txselection.TransactionEvaluationContext
                  evaluationContext) {
        return org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
      }

      @Override
      public org.hyperledger.besu.plugin.data.TransactionSelectionResult
          evaluateTransactionPostProcessing(
              final org.hyperledger.besu.plugin.services.txselection.TransactionEvaluationContext
                  evaluationContext,
              final org.hyperledger.besu.plugin.data.TransactionProcessingResult processingResult) {
        return org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
      }
    };
  }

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
