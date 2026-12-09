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
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.plugin.data.ProcessableBlockHeader;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;

import org.junit.jupiter.api.Test;

class TransactionSelectionServiceImplTest {

  /**
   * The enablement of the aggregated tracer must be that of the plugin tracers it wraps: a selector
   * plugin that keeps the default {@code NO_TRACING} tracer must not force block building onto the
   * traced interpreter path or cost the EVM v2 shared journal.
   */
  @Test
  void aggregatedTracerOfNonTracingSelectorsStaysDisabled() {
    final TransactionSelectionServiceImpl service = new TransactionSelectionServiceImpl();
    // a selector that evaluates transactions but keeps the default NO_TRACING tracer
    service.registerPluginTransactionSelectorFactory(factory(selector()));

    final BlockAwareOperationTracer tracer =
        service
            .createPluginTransactionSelector(
                mock(ProcessableBlockHeader.class), mock(SelectorsStateManager.class))
            .getOperationTracer();

    assertThat(tracer.isEnabled()).isFalse();
    assertThat(tracer.tracesOperations()).isFalse();
    assertThat(tracer.allowsJournal()).isTrue();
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

  private static org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelectorFactory
      factory(final PluginTransactionSelector selector) {
    return new org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelectorFactory() {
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
}
