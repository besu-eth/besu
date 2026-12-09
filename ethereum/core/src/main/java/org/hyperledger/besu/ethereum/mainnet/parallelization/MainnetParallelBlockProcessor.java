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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockExecutionContext;
import org.hyperledger.besu.ethereum.mainnet.BlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.MiningBeneficiaryCalculator;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecBuilder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MainnetParallelBlockProcessor extends MainnetBlockProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(MainnetParallelBlockProcessor.class);

  private static final Executor cpuExecutor = BlockProcessingExecutors.cpuExecutor();

  private final Executor executor;
  private final Optional<Executor> heavyRunExecutor;
  private final Optional<Executor> refreshExecutor;
  private final Optional<Counter> confirmedParallelizedTransactionCounter;
  private final Optional<Counter> conflictingButCachedTransactionCounter;
  private final Optional<Counter> refreshCounter;
  private final Optional<Counter> refreshedTransactionCounter;

  public MainnetParallelBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem) {
    this(
        transactionProcessor,
        transactionReceiptFactory,
        miningBeneficiaryCalculator,
        protocolSchedule,
        balConfiguration,
        metricsSystem,
        cpuExecutor,
        Optional.of(BlockProcessingExecutors.heavyRunExecutor()),
        Optional.of(BlockProcessingExecutors.refreshExecutor()));
  }

  // The runs of heavy transactions go to the given executor too.
  @VisibleForTesting
  public MainnetParallelBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem,
      final Executor executor) {
    this(
        transactionProcessor,
        transactionReceiptFactory,
        miningBeneficiaryCalculator,
        protocolSchedule,
        balConfiguration,
        metricsSystem,
        executor,
        Optional.of(BlockProcessingExecutors.refreshExecutor()));
  }

  // Without a refresh executor, block processing runs the refreshes a block's worker would run
  // itself, before each transaction. The runs of heavy transactions go to the given executor too.
  @VisibleForTesting
  public MainnetParallelBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem,
      final Executor executor,
      final Optional<Executor> refreshExecutor) {
    this(
        transactionProcessor,
        transactionReceiptFactory,
        miningBeneficiaryCalculator,
        protocolSchedule,
        balConfiguration,
        metricsSystem,
        executor,
        Optional.empty(),
        refreshExecutor);
  }

  private MainnetParallelBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem,
      final Executor executor,
      final Optional<Executor> heavyRunExecutor,
      final Optional<Executor> refreshExecutor) {
    super(
        transactionProcessor,
        transactionReceiptFactory,
        miningBeneficiaryCalculator,
        protocolSchedule,
        balConfiguration,
        metricsSystem);
    this.executor = executor;
    this.heavyRunExecutor = heavyRunExecutor;
    this.refreshExecutor = refreshExecutor;
    this.confirmedParallelizedTransactionCounter =
        Optional.of(
            metricsSystem.createCounter(
                BesuMetricCategory.BLOCK_PROCESSING,
                "parallelized_transactions_counter",
                "Counter for the number of parallelized transactions during block processing"));

    this.conflictingButCachedTransactionCounter =
        Optional.of(
            metricsSystem.createCounter(
                BesuMetricCategory.BLOCK_PROCESSING,
                "conflicted_transactions_counter",
                "Counter for the number of conflicted transactions during block processing"));

    this.refreshCounter =
        Optional.of(
            metricsSystem.createCounter(
                BesuMetricCategory.BLOCK_PROCESSING,
                "transaction_refreshes_counter",
                "Counter for the number of speculative transaction runs repeated on the values"
                    + " earlier transactions of the block left"));

    this.refreshedTransactionCounter =
        Optional.of(
            metricsSystem.createCounter(
                BesuMetricCategory.BLOCK_PROCESSING,
                "refreshed_transactions_counter",
                "Counter for the number of transactions whose repeated speculative run was used"
                    + " during block processing"));
  }

  @Override
  public final BlockProcessingResult processBlock(final BlockExecutionContext context) {
    final BlockProcessingResult blockProcessingResult = super.processBlock(context);
    // Return the result as-is if the block succeeded or its failure is not rerun.
    if (!blockProcessingResult.isFailed() || !shouldRerunSequentially(context)) {
      return blockProcessingResult;
    }
    // The block already ran sequentially, so there is no parallel attempt to fall back from.
    if (context.isSequentialExecutionRequested()) {
      return blockProcessingResult;
    }
    final Block block = context.getBlock();
    LOG.info(
        "Parallel transaction processing failure. Falling back to non-parallel processing for block #{} ({})",
        block.getHeader().getNumber(),
        block.getHash());
    final MutableWorldState worldState = context.getWorldState();
    if (worldState instanceof BonsaiWorldState) {
      ((BonsaiWorldStateUpdateAccumulator) worldState.updater()).reset();
    }
    return processBlockSequentially(context);
  }

  /** Whether parallel execution runs on {@link BalConcurrentTransactionProcessor}. */
  private boolean isBalPerfectParallelization(final Optional<BlockAccessList> blockAccessList) {
    return balConfiguration.isPerfectParallelizationEnabled() && blockAccessList.isPresent();
  }

  /**
   * Returns whether a block whose parallel processing failed is rerun sequentially. A block run on
   * its block access list is not: each transaction ran on its exact pre-state, so the failure is
   * the block's own and a rerun would only repeat it.
   */
  protected boolean shouldRerunSequentially(final BlockExecutionContext context) {
    return !isBalPerfectParallelization(context.getBlockAccessList());
  }

  /**
   * Reruns the block on this processor with sequential execution requested, after the parallel
   * attempt failed and the world state was reset.
   */
  protected BlockProcessingResult processBlockSequentially(final BlockExecutionContext context) {
    return super.processBlock(context.toBuilder().sequentialExecutionRequested(true).build());
  }

  @Override
  protected Optional<ParallelBlockTransactionProcessor> startParallelExecution(
      final ProtocolContext protocolContext,
      final BlockHeader blockHeader,
      final List<Transaction> transactions,
      final Address miningBeneficiary,
      final BlockHashLookup blockHashLookup,
      final Wei blobGasPrice,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final Optional<BlockAccessList> blockAccessList,
      final Optional<BlockHeader> maybeParentHeader) {
    if (!(protocolContext.getWorldStateArchive() instanceof PathBasedWorldStateProvider)) {
      return Optional.empty();
    }

    final ParallelBlockTransactionProcessor parallelProcessor;

    if (isBalPerfectParallelization(blockAccessList)) {
      parallelProcessor =
          new BalConcurrentTransactionProcessor(
              transactionProcessor, blockAccessList.get(), balConfiguration);
    } else {
      parallelProcessor =
          new HandoffTransactionProcessor(
              transactionProcessor,
              heavyRunExecutor,
              refreshExecutor,
              refreshCounter,
              refreshedTransactionCounter);
    }

    parallelProcessor.runAsyncBlock(
        protocolContext,
        blockHeader,
        transactions,
        miningBeneficiary,
        blockHashLookup,
        blobGasPrice,
        executor,
        blockAccessListBuilder,
        maybeParentHeader);

    return Optional.of(parallelProcessor);
  }

  @Override
  protected final TransactionProcessingResult processTransaction(
      final Optional<ParallelBlockTransactionProcessor> parallelProcessor,
      final BlockProcessingContext blockProcessingContext,
      final WorldUpdater transactionUpdater,
      final Wei blobGasPrice,
      final Address miningBeneficiary,
      final Transaction transaction,
      final int location,
      final BlockHashLookup blockHashLookup,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    final Optional<TransactionProcessingResult> parallelResult =
        parallelProcessor.flatMap(
            processor ->
                processor.getProcessingResult(
                    blockProcessingContext.getWorldState(),
                    miningBeneficiary,
                    transaction,
                    location,
                    confirmedParallelizedTransactionCounter,
                    conflictingButCachedTransactionCounter));
    if (parallelResult.isPresent()) {
      return parallelResult.get();
    }

    // No usable parallel result (a conflict, or nothing ran in parallel): process it
    // sequentially.
    final TransactionProcessingResult result =
        processTransactionSequentially(
            blockProcessingContext,
            transactionUpdater,
            blobGasPrice,
            miningBeneficiary,
            transaction,
            blockHashLookup,
            accessLocationTracker);
    parallelProcessor.ifPresent(
        processor -> processor.onExecutedSequentially(location, transactionUpdater));
    return result;
  }

  public static class ParallelBlockProcessorBuilder
      implements ProtocolSpecBuilder.BlockProcessorBuilder {

    final MetricsSystem metricsSystem;

    public ParallelBlockProcessorBuilder(final MetricsSystem metricsSystem) {
      this.metricsSystem = metricsSystem;
    }

    @Override
    public BlockProcessor apply(
        final MainnetTransactionProcessor transactionProcessor,
        final TransactionReceiptFactory transactionReceiptFactory,
        final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
        final ProtocolSchedule protocolSchedule,
        final BalConfiguration balConfiguration) {
      return new MainnetParallelBlockProcessor(
          transactionProcessor,
          transactionReceiptFactory,
          miningBeneficiaryCalculator,
          protocolSchedule,
          balConfiguration,
          metricsSystem);
    }
  }
}
