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
package org.hyperledger.besu.ethereum.blockcreation.txselection;

import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.BLOCK_SELECTION_TIMEOUT;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.BLOCK_SELECTION_TIMEOUT_INVALID_TX;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.INTERNAL_ERROR;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.INVALID_TX_EVALUATION_TOO_LONG;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.PLUGIN_SELECTION_TIMEOUT;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.PLUGIN_SELECTION_TIMEOUT_INVALID_TX;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED_ROLLBACK;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTION_CANCELLED;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SENDER_WITH_PREVIOUS_TX_NOT_SELECTED;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.TX_EVALUATION_TOO_LONG;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.AbstractTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.BlobPriceTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.BlobSizeTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.BlockAccessListItemBudgetTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.BlockRlpSizeTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.BlockSizeTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.MinPriorityFeePerGasTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.PriceTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.ProcessingResultTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.selectors.SkipSenderTransactionSelector;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.AbstractBlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.BlockGasAccountingStrategy;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.internal.EvmInterruptedException;
import org.hyperledger.besu.evm.internal.InterruptibleExecution;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;
import org.hyperledger.besu.plugin.services.TransactionSelectionService;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.txselection.BlockTransactionSelectionService;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.google.common.base.Stopwatch;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Responsible for extracting transactions from PendingTransactions and determining if the
 * transaction is suitable for inclusion in the block defined by the provided
 * ProcessableBlockHeader.
 *
 * <p>If a transaction is suitable for inclusion, the world state must be updated, and a receipt
 * generated.
 *
 * <p>The output from this class's execution will be:
 *
 * <ul>
 *   <li>A list of transactions to include in the block being constructed.
 *   <li>A list of receipts for inclusion in the block.
 *   <li>The root hash of the world state at the completion of transaction execution.
 *   <li>The amount of gas consumed when executing all transactions.
 *   <li>A list of transactions evaluated but not included in the block being constructed.
 * </ul>
 *
 * Once "used" this class must be discarded and another created. This class contains state which is
 * not cleared between executions of buildTransactionListForBlock().
 */
@SuppressWarnings("unchecked")
public class BlockTransactionSelector implements BlockTransactionSelectionService {
  private static final Logger LOG = LoggerFactory.getLogger(BlockTransactionSelector.class);
  private static final long CANCELLATION_GRACE_TIME_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
  private static final TransactionSelectionResult EXECUTION_INTERRUPTED_RESULT =
      TransactionSelectionResult.invalidPenalized(
          TransactionInvalidReason.EXECUTION_INTERRUPTED.name());
  private final AtomicBoolean isCancelled = new AtomicBoolean(false);
  private final MainnetTransactionProcessor transactionProcessor;
  private final Blockchain blockchain;
  private final MutableWorldState worldState;
  private final AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory;
  private final BlockSelectionContext blockSelectionContext;
  private final TransactionSelectionResults transactionSelectionResults =
      new TransactionSelectionResults();
  private final List<AbstractTransactionSelector> transactionSelectors;
  // only without plugin selector, since the fast path skips the not selected notifications
  private final Optional<SkipSenderTransactionSelector> fastSkipSenderSelector;
  private final SelectorsStateManager selectorsStateManager;
  private final TransactionSelectionService transactionSelectionService;
  private final PluginTransactionSelector pluginTransactionSelector;
  private final OperationTracer operationTracer;
  private final EthScheduler ethScheduler;
  private final AtomicBoolean isTimeout = new AtomicBoolean(false);
  // Set once the selection results are handed to the block creator, see stopAcceptingCommits.
  // Guarded by isTimeout, as commit is.
  private boolean commitsStopped = false;
  private final long blockTxsSelectionMaxTimeNanos;
  private final long pluginTxsSelectionMaxTimeNanos;
  private final Optional<BlockAccessList.BlockAccessListBuilder> maybeBlockAccessListBuilder;

  private WorldUpdater blockWorldStateUpdater;
  private WorldUpdater txWorldStateUpdater;
  private volatile @Nullable TransactionEvaluationContext currTxEvaluationContext;
  private final List<PendingAction> selectionPendingActions = new ArrayList<>(1);
  private final AtomicInteger currentTxnLocation = new AtomicInteger(0);
  private volatile @Nullable TransactionSelectionResult validTxSelectionTimeoutResult;
  private volatile @Nullable TransactionSelectionResult invalidTxSelectionTimeoutResult;
  private volatile @Nullable FutureTask<Void> currTxSelectionTask;
  // The current task with the execution wrapping its body, published as one so that cancel()
  // always interrupts the execution of the very task it cancels, even when it races a phase
  // change. Interrupting through the execution keeps the kill switch armed only until the
  // interrupted task exits, instead of for a fixed armed period.
  private volatile @Nullable CurrentSelection currTxSelection;
  private final List<CompletableFuture<Void>> scheduledSelectionTasks = new ArrayList<>(2);
  private final List<Transaction> inclusionListTransactions;

  public BlockTransactionSelector(
      final MiningConfiguration miningConfiguration,
      final MainnetTransactionProcessor transactionProcessor,
      final Blockchain blockchain,
      final MutableWorldState worldState,
      final TransactionPool transactionPool,
      final ProcessableBlockHeader processableBlockHeader,
      final AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory,
      final Address miningBeneficiary,
      final Wei blobGasPrice,
      final ProtocolSpec protocolSpec,
      final PluginTransactionSelector pluginTransactionSelector,
      final EthScheduler ethScheduler,
      final SelectorsStateManager selectorsStateManager,
      final Optional<BlockAccessList.BlockAccessListBuilder> maybeBlockAccessListBuilder,
      final Set<Transaction> inclusionListTransactions) {
    this.transactionProcessor = transactionProcessor;
    this.blockchain = blockchain;
    this.worldState = worldState;
    this.transactionReceiptFactory = transactionReceiptFactory;
    this.ethScheduler = ethScheduler;
    this.blockSelectionContext =
        new BlockSelectionContext(
            miningConfiguration,
            processableBlockHeader,
            protocolSpec,
            blobGasPrice,
            miningBeneficiary,
            transactionPool);
    this.selectorsStateManager = selectorsStateManager;
    this.transactionSelectionService = miningConfiguration.getTransactionSelectionService();
    this.transactionSelectors =
        createTransactionSelectors(
            blockSelectionContext, selectorsStateManager, maybeBlockAccessListBuilder);
    this.fastSkipSenderSelector =
        pluginTransactionSelector == PluginTransactionSelector.ACCEPT_ALL
            ? transactionSelectors.stream()
                .filter(SkipSenderTransactionSelector.class::isInstance)
                .map(SkipSenderTransactionSelector.class::cast)
                .findFirst()
            : Optional.empty();
    this.pluginTransactionSelector = pluginTransactionSelector;
    // Interruption is handled by the EvmKillSwitch polls inside the EVM loops, so no tracer is
    // needed for it: with no plugin tracer the selection runs the fast untraced loop. The
    // canonical NO_TRACING is what the interpreter loops test for to take their untraced paths.
    // Only the default no-op tracer is replaced, by identity: a plugin tracer may report itself
    // disabled and still rely on the transaction-level callbacks, which are not gated on it.
    final var pluginOperationTracer = pluginTransactionSelector.getOperationTracer();
    this.operationTracer =
        pluginOperationTracer == BlockAwareOperationTracer.NO_TRACING
            ? OperationTracer.NO_TRACING
            : pluginOperationTracer;
    this.blockWorldStateUpdater = worldState.updater();
    this.txWorldStateUpdater = blockWorldStateUpdater.updater();
    final var blockTxsSelectionMaxTime =
        miningConfiguration.getBlockTxsSelectionMaxTime(protocolSpec.isPoS());
    this.blockTxsSelectionMaxTimeNanos = blockTxsSelectionMaxTime.toNanos();
    this.pluginTxsSelectionMaxTimeNanos =
        miningConfiguration.getPluginTxsSelectionMaxTime(blockTxsSelectionMaxTime).toNanos();
    this.maybeBlockAccessListBuilder = maybeBlockAccessListBuilder;
    this.inclusionListTransactions = List.copyOf(inclusionListTransactions);
  }

  private List<AbstractTransactionSelector> createTransactionSelectors(
      final BlockSelectionContext context,
      final SelectorsStateManager selectorsStateManager,
      final Optional<BlockAccessList.BlockAccessListBuilder> maybeBlockAccessListBuilder) {
    return List.of(
        new SkipSenderTransactionSelector(context),
        new BlockSizeTransactionSelector(context, selectorsStateManager),
        new BlobSizeTransactionSelector(context, selectorsStateManager),
        new PriceTransactionSelector(context),
        new BlobPriceTransactionSelector(context),
        new MinPriorityFeePerGasTransactionSelector(context),
        new BlockRlpSizeTransactionSelector(context, selectorsStateManager),
        new ProcessingResultTransactionSelector(context),
        new BlockAccessListItemBudgetTransactionSelector(context, maybeBlockAccessListBuilder));
  }

  /**
   * Builds a list of transactions for a block by iterating over all transactions in the
   * PendingTransactions pool. This operation can be long-running and, if executed in a separate
   * thread, can be cancelled via the isCancelled supplier, which would result in a
   * CancellationException.
   *
   * @return The {@code TransactionSelectionResults} containing the results of transaction
   *     evaluation.
   */
  public TransactionSelectionResults buildTransactionListForBlock() {
    try {
      blockSelectionContext.transactionPool().selectTransactions(this::timeLimitedSelection);

      selectInclusionListTransactions();
    } finally {
      // the block creator assembles the block from the results once this method returns
      stopAcceptingCommits();
    }

    LOG.atTrace()
        .setMessage("Transaction selection result {}")
        .addArgument(transactionSelectionResults::toTraceLog)
        .log();
    return transactionSelectionResults;
  }

  /**
   * Stops any further transaction from being committed, when the selection results are handed to
   * the block creator. A selection task that was cancelled or timed out can still be executing a
   * transaction at that point, as the selection only waits for it for the rest of its time budget.
   * Once this returns, no commit is in progress and none can start, so the selection results and
   * the world state the block is assembled from no longer change. A commit that happens before,
   * while the selection still waits for the task, includes the transaction as usual.
   */
  private void stopAcceptingCommits() {
    synchronized (isTimeout) {
      commitsStopped = true;
    }
  }

  /**
   * Returns a future that completes once no selection task is running anymore. A task that timed
   * out or was cancelled can keep executing its current transaction after the selection returned,
   * so the world state must stay open until then.
   *
   * @return a future that completes when every scheduled selection task has stopped
   */
  public CompletableFuture<Void> selectionTasksDone() {
    return CompletableFuture.allOf(scheduledSelectionTasks.toArray(CompletableFuture[]::new));
  }

  /**
   * Evaluates the inclusion list transactions (EIP-7805) that are not already part of the block,
   * after the other transactions have been evaluated. This is not time-limited: a block that leaves
   * out an inclusion list transaction that could have been included does not satisfy the inclusion
   * list.
   */
  private void selectInclusionListTransactions() {
    if (inclusionListTransactions.isEmpty() || isCancelled.get()) {
      return;
    }

    if (isTimeout.get() && !resetTimeoutAfterSelectionTasksStopped()) {
      LOG.warn(
          "Skipping the selection of {} inclusion list transactions, since the timed out"
              + " transaction selection is still running",
          inclusionListTransactions.size());
      return;
    }

    final Set<Hash> alreadySelected =
        transactionSelectionResults.getSelectedTransactions().stream()
            .map(Transaction::getHash)
            .collect(Collectors.toSet());

    final List<Transaction> candidates =
        sortTransactionList(
            inclusionListTransactions.stream()
                .filter(tx -> !alreadySelected.contains(tx.getHash()))
                .toList());

    LOG.debug(
        "Inclusion list transactions selection will evaluate {} of {} transactions",
        candidates.size(),
        inclusionListTransactions.size());

    for (final Transaction ilTx : candidates) {
      final TransactionSelectionResult ilResult =
          evaluateTransaction(new PendingTransaction.Local.Priority(ilTx));
      LOG.atDebug()
          .setMessage("Inclusion list tx {} selection result: {}")
          .addArgument(ilTx::toTraceLog)
          .addArgument(ilResult)
          .log();
    }
  }

  /**
   * When the time-limited selection timed out, its task could still be running, and while the
   * timeout flag is set nothing more can be committed to the block. Wait for the selection tasks to
   * stop, and only then reset the flag, so the inclusion list transactions can be committed without
   * any concurrent access to the world state.
   *
   * @return true if the selection tasks stopped and the timeout flag was reset
   */
  private boolean resetTimeoutAfterSelectionTasksStopped() {
    try {
      selectionTasksDone().get(blockTxsSelectionMaxTimeNanos, TimeUnit.NANOSECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (final ExecutionException | CancellationException e) {
      // the task has stopped anyway
    } catch (final TimeoutException e) {
      return false;
    }
    synchronized (isTimeout) {
      isTimeout.set(false);
    }
    return true;
  }

  private List<Transaction> sortTransactionList(
      final Collection<Transaction> inclusionListTransactions) {
    // for the moment we just make sure txs are sorted by nonce for each sender (note that there
    // could be multiple txs for the same nonce)
    // more sophisticated sorting based on effective priority fee can be implemented later
    final Map<Address, NavigableSet<Transaction>> txsBySender = new HashMap<>();

    for (final Transaction tx : inclusionListTransactions) {
      final Address sender;
      try {
        sender = tx.getSender();
      } catch (final IllegalArgumentException | IllegalStateException e) {
        // a tx whose signature does not recover a sender can never be included
        LOG.atDebug()
            .setMessage("Skipping inclusion list tx {}, its sender cannot be recovered")
            .addArgument(tx::getHash)
            .log();
        continue;
      }
      txsBySender
          .computeIfAbsent(
              // compare first by nonce then by hash, in case there is more than one tx with the
              // same nonce
              sender,
              k ->
                  new TreeSet<>(
                      Comparator.comparingLong(Transaction::getNonce)
                          .thenComparing(t -> t.getHash().getBytes())))
          .add(tx);
    }

    return txsBySender.values().stream().flatMap(NavigableSet::stream).toList();
  }

  public void cancel() {
    isCancelled.set(true);
    final var selection = currTxSelection;
    if (selection != null) {
      // cancel first: an interrupt landing before the task registers vetoes it, and a vetoed task
      // that completed before the cancel would surface as a selection error, not a cancellation
      selection.task().cancel(true);
      selection.execution().interrupt();
      LOG.debug("Cancelled transaction selection task");
    }
  }

  /**
   * Cancels the selection because the thread building the block was interrupted, as on shutdown by
   * the block creation executor's {@code shutdownNow()}. That also interrupts the thread running
   * the selection task, but the EVM ignores an interrupt the kill switch was not armed for, so
   * without this the task would keep executing until it ran out of gas or candidates, with no
   * scheduler left to deliver a timeout cancellation.
   */
  private void cancelOnInterrupt() {
    cancel();
  }

  private Map<PendingTransaction, CompletableFuture<TransactionSelectionResult>>
      timeLimitedSelection(final List<PendingTransaction> candidatePendingTransactions) {
    final long startTime = System.nanoTime();

    selectorsStateManager.blockSelectionStarted();

    pluginTimeLimitedSelection(candidatePendingTransactions, startTime);

    final long elapsedPluginTxsSelectionTime = System.nanoTime() - startTime;
    final long remainingSelectionTime =
        blockTxsSelectionMaxTimeNanos - elapsedPluginTxsSelectionTime;
    LOG.atTrace()
        .setMessage(
            "Plugin transaction selection took: {}ms of max {}ms, remaining block selection time {}ms of max {}ms")
        .addArgument(() -> nanosToMillis(elapsedPluginTxsSelectionTime))
        .addArgument(() -> nanosToMillis(pluginTxsSelectionMaxTimeNanos))
        .addArgument(() -> nanosToMillis(remainingSelectionTime))
        .addArgument(() -> nanosToMillis(blockTxsSelectionMaxTimeNanos))
        .log();

    // reset timeout status for next selection run
    isTimeout.set(false);

    return internalTimeLimitedSelection(candidatePendingTransactions, remainingSelectionTime);
  }

  private Map<PendingTransaction, CompletableFuture<TransactionSelectionResult>>
      internalTimeLimitedSelection(
          final List<PendingTransaction> candidateTransactions, final long remainingSelectionTime) {
    final long startTimeNanos = System.nanoTime();

    validTxSelectionTimeoutResult = BLOCK_SELECTION_TIMEOUT;
    invalidTxSelectionTimeoutResult = BLOCK_SELECTION_TIMEOUT_INVALID_TX;

    final CountDownLatch internalSelectionDone = new CountDownLatch(1);

    final var selectionResults =
        new ConcurrentHashMap<PendingTransaction, CompletableFuture<TransactionSelectionResult>>(
            candidateTransactions.size());
    // guarded by selectionResults
    final var selectionReturned = new AtomicBoolean(false);

    final var selectionExecution = new InterruptibleExecution();
    currTxSelectionTask =
        new FutureTask<>(
            () -> {
              // counted down out here, so that it fires even when run() vetoes an already
              // interrupted task and the selection body never executes
              try {
                selectionExecution.run(
                    () -> {
                      LOG.atDebug()
                          .setMessage(
                              "Starting internal pool transaction selection, run time capped at {}ms, stats {}")
                          .addArgument(() -> nanosToMillis(remainingSelectionTime))
                          .addArgument(blockSelectionContext.transactionPool()::logStats)
                          .log();

                      for (PendingTransaction candidateTx : candidateTransactions) {
                        if (fastSkipSenderSelector.isPresent()
                            && fastSkipSenderSelector
                                .get()
                                .isSkipped(candidateTx.getTransaction())) {
                          // sender already skipped: record it without a full evaluation
                          if (selectionReturned.get() || isCancelled.get() || isTimeout.get()) {
                            break;
                          }
                          transactionSelectionResults.updateNotSelected(
                              candidateTx.getTransaction(), SENDER_WITH_PREVIOUS_TX_NOT_SELECTED);
                          continue;
                        }
                        // the result is returned before the evaluation starts, since in case of a
                        // timeout or a cancellation the evaluation could still be running when
                        // the
                        // selection returns, and the txpool needs to process the result when it
                        // is ready
                        final var futureResult =
                            new CompletableFuture<TransactionSelectionResult>();
                        synchronized (selectionResults) {
                          // the txpool reads the results once the selection returns, so it would
                          // never
                          // see the result of an evaluation started after that
                          if (selectionReturned.get()) {
                            break;
                          }
                          selectionResults.put(candidateTx, futureResult);
                        }
                        final TransactionSelectionResult selectionResult;
                        try {
                          selectionResult = evaluateTransaction(candidateTx);
                        } catch (final RuntimeException e) {
                          // the commit or rollback of this tx failed, for example a selector
                          // threw when notified: report it like a failed evaluation, so the txpool
                          // drops the tx instead of stopping the selection on it in every block
                          futureResult.complete(selectionFailureResult());
                          throw e;
                        } catch (final Throwable t) {
                          futureResult.completeExceptionally(t);
                          throw t;
                        }
                        futureResult.complete(selectionResult);
                        if (selectionResult.stop()) {
                          break;
                        }
                      }
                    });
              } finally {
                internalSelectionDone.countDown();
              }
            },
            null);

    currTxSelection = new CurrentSelection(currTxSelectionTask, selectionExecution);

    scheduledSelectionTasks.add(
        ethScheduler.scheduleBlockCreationTask(
            blockSelectionContext.pendingBlockHeader().getNumber(), currTxSelectionTask));

    try {
      currTxSelectionTask.get(remainingSelectionTime, TimeUnit.NANOSECONDS);
    } catch (ExecutionException e) {
      LOG.warn("Error during block transaction selection", e);
      rollbackAfterSelectionError();
    } catch (CancellationException e) {
      LOG.debug(
          "Transaction selection cancelled during execution, finalizing with current progress", e);
    } catch (InterruptedException e) {
      LOG.debug(
          "Transaction selection interrupted during execution, finalizing with current progress",
          e);
      cancelOnInterrupt();
    } catch (TimeoutException e) {
      // synchronize since we want to be sure that there is no concurrent state update
      synchronized (isTimeout) {
        isTimeout.set(true);
      }

      cancelEvaluatingTxWithGraceTime(currTxSelectionTask, selectionExecution);

      LOG.warn(
          "Interrupting the internal selection of transactions for block inclusion as it exceeds"
              + " the allowed max duration of {}ms",
          nanosToMillis(remainingSelectionTime));
    }

    // in case of a cancellation or a timeout, it is possible that the thread that is processing the
    // tx is still running, so to avoid concurrency issues accessing the world state during the
    // following steps (e.g. withdrawals, EL request or rewards processing) we try to wait,
    // for a max amount of time, for the cancellation to complete, before proceeding in
    // a best effort mode that could potentially fail.
    if (internalSelectionDone.getCount() != 0) {
      final long elapsedSelectionTime = System.nanoTime() - startTimeNanos;
      final long maxWaitTime = remainingSelectionTime - elapsedSelectionTime;
      waitForCancellationToBeProcessed("Internal", internalSelectionDone, maxWaitTime);
    }

    synchronized (selectionResults) {
      selectionReturned.set(true);
    }
    return selectionResults;
  }

  private void pluginTimeLimitedSelection(
      final List<PendingTransaction> candidatePendingTransactions, final long startTime) {
    validTxSelectionTimeoutResult = PLUGIN_SELECTION_TIMEOUT;
    invalidTxSelectionTimeoutResult = PLUGIN_SELECTION_TIMEOUT_INVALID_TX;

    final CountDownLatch pluginSelectionDone = new CountDownLatch(1);

    final var selectionExecution = new InterruptibleExecution();
    currTxSelectionTask =
        new FutureTask<>(
            () -> {
              // counted down out here, so that it fires even when run() vetoes an already
              // interrupted task and the selection body never executes
              try {
                selectionExecution.run(
                    () -> {
                      LOG.atDebug()
                          .setMessage(
                              "Starting plugin transaction selection, run time capped at {}ms")
                          .addArgument(() -> nanosToMillis(pluginTxsSelectionMaxTimeNanos))
                          .log();
                      transactionSelectionService.selectPendingTransactions(
                          this,
                          blockSelectionContext.pendingBlockHeader(),
                          candidatePendingTransactions);
                    });
              } finally {
                pluginSelectionDone.countDown();
              }
            },
            null);

    currTxSelection = new CurrentSelection(currTxSelectionTask, selectionExecution);

    scheduledSelectionTasks.add(
        ethScheduler.scheduleBlockCreationTask(
            blockSelectionContext.pendingBlockHeader().getNumber(), currTxSelectionTask));

    try {
      currTxSelectionTask.get(pluginTxsSelectionMaxTimeNanos, TimeUnit.NANOSECONDS);
    } catch (ExecutionException e) {
      LOG.error("Unhandled exception during plugin transaction selection", e);
      rollbackAfterSelectionError();
    } catch (CancellationException e) {
      LOG.debug("Cancelled during plugin transaction selection", e);
    } catch (InterruptedException e) {
      LOG.debug("Interrupted during plugin transaction selection", e);
      cancelOnInterrupt();
    } catch (TimeoutException e) {
      // synchronize since we want to be sure that there is no concurrent state update
      synchronized (isTimeout) {
        isTimeout.set(true);
      }

      // cancelling the task and interrupting the thread running it
      currTxSelectionTask.cancel(true);
      selectionExecution.interrupt();
      LOG.warn(
          "Interrupting the plugin selection of transactions for block inclusion after {}ms,"
              + " as it exceeds the maximum configured duration of {}ms",
          nanosToMillis(System.nanoTime() - startTime),
          nanosToMillis(pluginTxsSelectionMaxTimeNanos));
    }

    // in case of a cancellation or a timeout, it is possible that the thread that is processing the
    // tx is still running, so to avoid concurrency issues accessing the world state during the
    // following steps (e.g. withdrawals, EL request or rewards processing) we try to wait,
    // for a max amount of time, for the cancellation to complete, before proceeding in
    // a best effort mode that could potentially fail.
    if (pluginSelectionDone.getCount() != 0) {
      final long elapsedSelectionTime = System.nanoTime() - startTime;
      final long maxWaitTime = blockTxsSelectionMaxTimeNanos - elapsedSelectionTime;
      waitForCancellationToBeProcessed("Plugin", pluginSelectionDone, maxWaitTime);
    }
  }

  private void waitForCancellationToBeProcessed(
      final String context, final CountDownLatch selectionDone, final long maxWaitTimeNanos) {
    if (maxWaitTimeNanos <= 0) {
      LOG.info(
          "No time remains to wait for the cancellation of the {} selection to complete normally, "
              + "the completion of the block creation continues in a best effort mode, and could fail due to concurrency issues",
          context);
      return;
    }

    final long waitStartTime = System.nanoTime();
    try {
      // wait at max the specified time, for the thread to fully process the interrupt,
      // before proceeding, to avoid overlapping executions.
      LOG.atTrace()
          .setMessage(
              "{} transaction selection state {}, waiting at max {}ms for the thread to process the interrupt")
          .addArgument(context)
          .addArgument(Objects.requireNonNull(currTxSelectionTask)::state)
          .addArgument(() -> nanosToMillis(maxWaitTimeNanos))
          .log();

      if (selectionDone.await(maxWaitTimeNanos, TimeUnit.NANOSECONDS)) {
        LOG.atTrace()
            .setMessage("{} selection cancellation processed in {}ms, task status {}")
            .addArgument(context)
            .addArgument(() -> nanosToMillis(System.nanoTime() - waitStartTime))
            .addArgument(Objects.requireNonNull(currTxSelectionTask).state())
            .log();
      } else {
        LOG.info(
            "Cancellation of {} selection not completed after waiting for {}ms, the completion of the block creation"
                + " continues in a best effort mode, and could fail due to concurrency issues",
            context,
            nanosToMillis(maxWaitTimeNanos));
      }

    } catch (InterruptedException ex) {
      LOG.warn(
          "{} interrupted after waiting {}ms for the cancellation of transaction selection task",
          context,
          nanosToMillis(maxWaitTimeNanos),
          ex);
      cancelOnInterrupt();
      throw new RuntimeException(ex);
    }
  }

  /**
   * The result reported to the txpool for a tx whose commit or rollback failed. It is an internal
   * error, which removes the tx from the pool, as when its evaluation fails, unless the selection
   * was cancelled or timed out, since then the failure could be caused by that, and the tx must not
   * be penalized for it.
   *
   * @return the result to report for the tx
   */
  private TransactionSelectionResult selectionFailureResult() {
    if (isCancelled.get()) {
      return SELECTION_CANCELLED;
    }
    if (isTimeout.get()) {
      return BLOCK_SELECTION_TIMEOUT;
    }
    return INTERNAL_ERROR;
  }

  /**
   * Rolls back the changes of the txs that were being selected when the selection failed. The
   * failure could come from a selector that throws when notified, and that throws again here: the
   * rollback discards the changes anyway, so the error is only logged, and the results of the txs
   * already selected are still returned to the block creator and to the txpool.
   */
  private void rollbackAfterSelectionError() {
    try {
      rollback();
    } catch (final RuntimeException e) {
      LOG.warn("Error notifying the selectors while rolling back after a selection error", e);
    }
  }

  private void cancelEvaluatingTxWithGraceTime(
      final FutureTask<Void> txSelectionTask, final InterruptibleExecution selectionExecution) {
    final long txRemainingTime;
    final var evaluationContext = currTxEvaluationContext;
    if (evaluationContext != null) {
      final long txElapsedTime =
          evaluationContext.getEvaluationTimer().elapsed(TimeUnit.NANOSECONDS);
      // adding a grace time so we are sure it take strictly more than the block selection max time
      txRemainingTime =
          (blockTxsSelectionMaxTimeNanos - txElapsedTime) + CANCELLATION_GRACE_TIME_NANOS;

      LOG.atDebug()
          .setMessage(
              "Transaction {} is processing for {}ms, giving it {}ms grace time, before considering it taking too much time to execute")
          .addArgument(evaluationContext.getPendingTransaction()::toTraceLog)
          .addArgument(() -> nanosToMillis(txElapsedTime))
          .addArgument(() -> nanosToMillis(txRemainingTime))
          .log();
    } else {
      LOG.atWarn()
          .setMessage("Cancelling transaction selection before starting any evaluation")
          .log();
      txRemainingTime = blockTxsSelectionMaxTimeNanos + CANCELLATION_GRACE_TIME_NANOS;
    }
    ethScheduler.scheduleFutureTask(
        () -> {
          final var scheduledEvaluationContext = currTxEvaluationContext;
          if (txSelectionTask.isDone()) {
            if (scheduledEvaluationContext != null) {
              LOG.atDebug()
                  .setMessage(
                      "Transaction {} processed within the grace time, total processing time {}ms,"
                          + " nothing to do and no penalization applied")
                  .addArgument(scheduledEvaluationContext.getPendingTransaction()::toTraceLog)
                  .addArgument(
                      () ->
                          scheduledEvaluationContext
                              .getEvaluationTimer()
                              .elapsed(TimeUnit.MILLISECONDS))
                  .log();
            }
          } else {
            if (scheduledEvaluationContext != null) {
              LOG.atDebug()
                  .setMessage(
                      "Transaction {} is still processing after the grace time, total processing time {}ms,"
                          + " greater than max block selection time of {}ms, forcing an interrupt")
                  .addArgument(scheduledEvaluationContext.getPendingTransaction()::toTraceLog)
                  .addArgument(
                      () ->
                          scheduledEvaluationContext
                              .getEvaluationTimer()
                              .elapsed(TimeUnit.MILLISECONDS))
                  .addArgument(() -> nanosToMillis(blockTxsSelectionMaxTimeNanos))
                  .log();
            } else {
              LOG.atDebug()
                  .setMessage(
                      "No transaction context when grace time expired, cancelling task anyway")
                  .log();
            }
            txSelectionTask.cancel(true);
            selectionExecution.interrupt();
          }
        },
        Duration.ofNanos(txRemainingTime));
  }

  /**
   * Evaluates a list of transactions and updates the selection results accordingly. If a
   * transaction is not selected during the evaluation, it is updated as not selected in the
   * transaction selection results.
   *
   * @param transactions The list of transactions to be evaluated.
   * @return The {@code TransactionSelectionResults} containing the results of the transaction
   *     evaluations.
   */
  public TransactionSelectionResults evaluateTransactions(final List<Transaction> transactions) {
    selectorsStateManager.blockSelectionStarted();

    LOG.debug("Considering only passed {} transactions for block creation", transactions.size());

    try {
      transactions.forEach(
          transaction -> evaluateTransaction(new PendingTransaction.Local.Priority(transaction)));

      selectInclusionListTransactions();
    } finally {
      // the block creator assembles the block from the results once this method returns
      stopAcceptingCommits();
    }

    return transactionSelectionResults;
  }

  private TransactionSelectionResult evaluateTransaction(
      final PendingTransaction pendingTransaction) {

    TransactionSelectionResult evaluationResult;
    try {
      evaluationResult = evaluatePendingTransaction(pendingTransaction);
    } catch (final EvmInterruptedException e) {
      LOG.atDebug()
          .setMessage("Transaction {} evaluation interrupted by a cancellation")
          .addArgument(pendingTransaction::toTraceLog)
          .log();
      evaluationResult = SELECTION_CANCELLED;
    } catch (Throwable t) {
      LOG.error("Unhandled exception evaluating transaction {}", pendingTransaction, t);
      evaluationResult = INTERNAL_ERROR;
    }

    if (evaluationResult.selected()) {
      if (commit()) {
        return evaluationResult;
      }
      return isCancelled.get() ? SELECTION_CANCELLED : BLOCK_SELECTION_TIMEOUT;
    } else {
      rollback();
      return evaluationResult;
    }
  }

  /**
   * Passed into the PendingTransactions, and is called on each transaction until sufficient
   * transactions are found which fill a block worth of gas. This function will continue to be
   * called until the block under construction is suitably full (in terms of gasLimit) and the
   * provided transaction's gasLimit does not fit within the space remaining in the block.
   *
   * @param pendingTransaction The transaction to be evaluated.
   * @return The result of the transaction evaluation process.
   */
  @Override
  public TransactionSelectionResult evaluatePendingTransaction(
      final org.hyperledger.besu.datatypes.PendingTransaction pendingTransaction) {

    LOG.atTrace().setMessage("Starting evaluation of {}").addArgument(pendingTransaction).log();

    final TransactionEvaluationContext evaluationContext =
        createTransactionEvaluationContext(pendingTransaction);
    currTxEvaluationContext = evaluationContext;

    if (isCancelled.get()) {
      return handleTransactionNotSelected(evaluationContext, SELECTION_CANCELLED);
    }

    TransactionSelectionResult selectionResult = evaluatePreProcessing(evaluationContext);
    if (!selectionResult.selected()) {
      return handleTransactionNotSelected(evaluationContext, selectionResult);
    }

    final TransactionProcessingResult processingResult =
        processTransaction(evaluationContext.getTransaction());

    txWorldStateUpdater.markTransactionBoundary();

    var postProcessingSelectionResult = evaluatePostProcessing(evaluationContext, processingResult);

    return postProcessingSelectionResult.selected()
        ? handleTransactionSelected(evaluationContext, processingResult)
        : handleTransactionNotSelected(evaluationContext, postProcessingSelectionResult);
  }

  @Override
  public boolean commit() {
    // only add this tx to the selected set if it is not too late,
    // this needs to be done synchronously to avoid that a concurrent timeout, or the end of the
    // selection, could start packing a block while we are updating the state here
    final boolean isTooLate;
    synchronized (isTimeout) {
      isTooLate = isTimeout.get() || commitsStopped;
      if (!isTooLate) {
        // commit the state manager before notifying the selectors, so their
        // onTransactionSelected method has access to the committed state.
        // Notify first: a selector that throws leaves the results untouched for rollback(),
        // and the state manager undoes the commit, so the rolled back txs do not keep using
        // the block resources (gas, size...) tracked by the selectors
        selectorsStateManager.commit(
            () -> selectionPendingActions.forEach(PendingAction::notifyOnCommit));
        for (final var pendingAction : selectionPendingActions) {
          pendingAction.runOnCommit();
        }
        txWorldStateUpdater.commit();
        blockWorldStateUpdater.commit();
        blockWorldStateUpdater.markTransactionBoundary();
      }
    }

    selectionPendingActions.clear();

    if (isTooLate) {
      // The block could be being assembled from the world state by now, so do not touch it. Still
      // discard the refused changes: a timeout is reset before the next selection phase, which
      // would otherwise commit them along with its own transaction.
      txWorldStateUpdater = blockWorldStateUpdater.updater();
      return false;
    }

    blockWorldStateUpdater = worldState.updater();
    txWorldStateUpdater = blockWorldStateUpdater.updater();

    return true;
  }

  @Override
  public void rollback() {
    try {
      for (final var pendingAction : selectionPendingActions) {
        pendingAction.runOnRollback();
      }
    } finally {
      // even if a selector throws when notified, discard the changes of the rolled back txs, so
      // they cannot be committed with the next selected tx
      selectionPendingActions.clear();
      selectorsStateManager.rollback();
      txWorldStateUpdater = blockWorldStateUpdater.updater();
    }
  }

  private TransactionEvaluationContext createTransactionEvaluationContext(
      final org.hyperledger.besu.datatypes.PendingTransaction pendingTransaction) {
    final Wei transactionGasPriceInBlock =
        blockSelectionContext
            .feeMarket()
            .getTransactionPriceCalculator()
            .price(
                (Transaction) pendingTransaction.getTransaction(),
                blockSelectionContext.pendingBlockHeader().getBaseFee());

    return new TransactionEvaluationContext(
        blockSelectionContext.pendingBlockHeader(),
        pendingTransaction,
        Stopwatch.createStarted(),
        transactionGasPriceInBlock,
        blockSelectionContext.miningConfiguration().getMinTransactionGasPrice(),
        () -> isTimeout.get() || isCancelled.get());
  }

  /**
   * This method evaluates a transaction by pre-processing it through a series of selectors. It
   * first processes the transaction through internal selectors, and if the transaction is selected,
   * it then processes it through external selectors. If the transaction is selected by all
   * selectors, it returns SELECTED.
   *
   * @param evaluationContext The current selection session data.
   * @return The result of the transaction selection process.
   */
  private TransactionSelectionResult evaluatePreProcessing(
      final TransactionEvaluationContext evaluationContext) {

    for (var selector : transactionSelectors) {
      TransactionSelectionResult result =
          selector.evaluateTransactionPreProcessing(evaluationContext);
      if (!result.equals(SELECTED)) {
        return result;
      }
    }
    return pluginTransactionSelector.evaluateTransactionPreProcessing(evaluationContext);
  }

  /**
   * This method evaluates a transaction by processing it through a series of selectors. Each
   * selector may use the transaction and/or the result of the transaction processing to decide
   * whether the transaction should be included in a block. If the transaction is selected by all
   * selectors, it returns SELECTED.
   *
   * @param evaluationContext The current selection session data.
   * @param processingResult The result of the transaction processing.
   * @return The result of the transaction selection process.
   */
  private TransactionSelectionResult evaluatePostProcessing(
      final TransactionEvaluationContext evaluationContext,
      final TransactionProcessingResult processingResult) {

    for (var selector : transactionSelectors) {
      TransactionSelectionResult result =
          selector.evaluateTransactionPostProcessing(evaluationContext, processingResult);
      if (!result.equals(SELECTED)) {
        return result;
      }
    }
    return pluginTransactionSelector.evaluateTransactionPostProcessing(
        evaluationContext, processingResult);
  }

  /**
   * Processes a transaction
   *
   * @param transaction The transaction to be processed.
   * @return The result of the transaction processing.
   */
  private TransactionProcessingResult processTransaction(final Transaction transaction) {
    final BlockHashLookup blockHashLookup =
        blockSelectionContext
            .preExecutionProcessor()
            .createBlockHashLookup(blockchain, blockSelectionContext.pendingBlockHeader());
    final Optional<AccessLocationTracker> transactionLocationTracker =
        maybeBlockAccessListBuilder.map(
            b ->
                BlockAccessListBuilder.createTransactionAccessLocationTracker(
                    currentTxnLocation.get()));
    final TransactionProcessingResult result =
        transactionProcessor.processTransaction(
            txWorldStateUpdater,
            blockSelectionContext.pendingBlockHeader(),
            transaction,
            blockSelectionContext.miningBeneficiary(),
            operationTracer,
            blockHashLookup,
            TransactionValidationParams.mining(),
            blockSelectionContext.blobGasPrice(),
            transactionLocationTracker);
    return result;
  }

  /**
   * Handles a selected transaction by committing the world state updates, creating a transaction
   * receipt, updating the TransactionSelectionResults with the selected transaction, and notifying
   * the external transaction selector.
   *
   * @param evaluationContext The current selection session data.
   * @param processingResult The result of the transaction processing.
   * @return The result of the transaction selection process.
   */
  private TransactionSelectionResult handleTransactionSelected(
      final TransactionEvaluationContext evaluationContext,
      final TransactionProcessingResult processingResult) {
    final Transaction transaction = evaluationContext.getTransaction();

    // EIP-7778: Calculate both block gas and receipt gas separately
    // Block gas: Uses protocol-specific strategy (pre-refund for Amsterdam+)
    // This is used for block gas limit enforcement
    final long blockGasUsed =
        blockSelectionContext
            .protocolSpec()
            .getBlockGasAccountingStrategy()
            .calculateTransactionExecutionGas(transaction, processingResult);

    // Receipt gas: Standard post-refund calculation (gasLimit - gasRemaining)
    // This is used for receipt cumulativeGasUsed field
    final long receiptGasUsed =
        BlockGasAccountingStrategy.calculateReceiptGas(transaction, processingResult);

    // capture the per-tx evaluation time once, so the same value is logged below
    // and accumulated by updateSelected on commit
    final long evaluationTimeNanos =
        evaluationContext.getEvaluationTimer().elapsed(TimeUnit.NANOSECONDS);

    // queue the creation of the receipt and the update of the final results
    // these actions will be performed on commit if the pending tx is definitely selected
    selectionPendingActions.add(
        new SelectedPendingAction(
            evaluationContext,
            processingResult,
            blockGasUsed,
            receiptGasUsed,
            evaluationTimeNanos));

    if (isTimeout.get()) {
      // even if this tx passed all the checks, it is too late to include it in this block,
      // so we need to treat it as not selected

      // do not rely on the presence of this result, since by the time it is added, the code
      // reading it could have been already executed by another thread
      return handleTransactionNotSelected(evaluationContext, BLOCK_SELECTION_TIMEOUT);
    }

    LOG.atTrace()
        .setMessage(
            "Potentially selected {} with location {} for block creation, evaluated in {}, waiting for commit")
        .addArgument(transaction::toTraceLog)
        .addArgument(currentTxnLocation.get())
        .addArgument(evaluationContext.getEvaluationTimer())
        .log();
    return SELECTED;
  }

  /**
   * Handles the scenario when a transaction is not selected. It updates the
   * TransactionSelectionResults with the unselected transaction, and notifies the external
   * transaction selector.
   *
   * @param evaluationContext The current selection session data.
   * @param selectionResult The result of the transaction selection process.
   * @return The result of the transaction selection process.
   */
  private TransactionSelectionResult handleTransactionNotSelected(
      final TransactionEvaluationContext evaluationContext,
      final TransactionSelectionResult selectionResult) {

    final var pendingTransaction = evaluationContext.getPendingTransaction();

    // check if this tx took too much to evaluate, and in case it was invalid remove it from the
    // pool, otherwise penalize it. Not synchronized since there is no state change here.
    final TransactionSelectionResult actualResult =
        isTimeout.get()
            ? rewriteSelectionResultForTimeout(evaluationContext, selectionResult)
            : rewriteSelectionResultForCancellation(selectionResult);

    selectionPendingActions.add(new NotSelectedPendingAction(evaluationContext, actualResult));

    LOG.atTrace()
        .setMessage("Not selected {} for block creation with result {}{}, evaluated in {}")
        .addArgument(pendingTransaction::toTraceLog)
        .addArgument(actualResult)
        .addArgument(
            () ->
                selectionResult.equals(actualResult)
                    ? ""
                    : " (original result " + selectionResult + ")")
        .addArgument(evaluationContext.getEvaluationTimer())
        .log();

    return actualResult;
  }

  /**
   * In case of a block creation timeout, we rewrite the selection result, so we can easily spot
   * what happened looking at the transaction selection results.
   *
   * @param evaluationContext The current selection session data.
   * @param selectionResult The result of the transaction selection process.
   * @return the rewritten selection result
   */
  private TransactionSelectionResult rewriteSelectionResultForTimeout(
      final TransactionEvaluationContext evaluationContext,
      final TransactionSelectionResult selectionResult) {

    if (transactionTookTooLong(evaluationContext, selectionResult)) {
      return selectionResult.discard() ? INVALID_TX_EVALUATION_TOO_LONG : TX_EVALUATION_TOO_LONG;
    }

    return Objects.requireNonNull(
        selectionResult.discard()
            ? invalidTxSelectionTimeoutResult
            : validTxSelectionTimeoutResult);
  }

  /**
   * When the block creation is cancelled the tx that is executing is interrupted. It shouldn't be
   * penalised so we rewrite the result to avoid it being penalised.
   *
   * @param selectionResult The result of the transaction selection process.
   * @return the rewritten selection result
   */
  private TransactionSelectionResult rewriteSelectionResultForCancellation(
      final TransactionSelectionResult selectionResult) {
    return isCancelled.get() && EXECUTION_INTERRUPTED_RESULT.equals(selectionResult)
        ? SELECTION_CANCELLED
        : selectionResult;
  }

  /**
   * Check if the evaluation of this tx took more than the block creation max time, because if true
   * we want to penalize it. We penalize it, instead of directly removing, because it could happen
   * that the tx will evaluate in time next time. Invalid txs are always removed.
   *
   * @param evaluationContext The current selection session data.
   * @param selectionResult The result of the transaction selection process.
   * @return true if the evaluation of this tx took more than the block creation max time
   */
  private boolean transactionTookTooLong(
      final TransactionEvaluationContext evaluationContext,
      final TransactionSelectionResult selectionResult) {
    final var evaluationTimer = evaluationContext.getEvaluationTimer();
    if (evaluationTimer.elapsed(TimeUnit.NANOSECONDS) > blockTxsSelectionMaxTimeNanos) {
      LOG.atWarn()
          .setMessage(
              "Transaction {} is too late for inclusion, with result {}, evaluated in {} that is over the max limit of {}ms"
                  + ", {}")
          .addArgument(evaluationContext.getTransaction()::getHash)
          .addArgument(selectionResult)
          .addArgument(evaluationTimer)
          .addArgument(() -> nanosToMillis(blockTxsSelectionMaxTimeNanos))
          .addArgument(
              selectionResult.discard() ? "removing it from the pool" : "penalizing it in the pool")
          .log();
      return true;
    }
    LOG.atTrace()
        .setMessage("Transaction {} is too late for inclusion")
        .addArgument(evaluationContext.getPendingTransaction()::toTraceLog)
        .log();

    return false;
  }

  private void notifySelected(
      final TransactionEvaluationContext evaluationContext,
      final TransactionProcessingResult processingResult) {

    for (var selector : transactionSelectors) {
      selector.onTransactionSelected(evaluationContext, processingResult);
    }
    pluginTransactionSelector.onTransactionSelected(evaluationContext, processingResult);
  }

  private void notifyNotSelected(
      final TransactionEvaluationContext evaluationContext,
      final TransactionSelectionResult selectionResult) {

    for (var selector : transactionSelectors) {
      selector.onTransactionNotSelected(evaluationContext, selectionResult);
    }
    pluginTransactionSelector.onTransactionNotSelected(evaluationContext, selectionResult);
  }

  private long nanosToMillis(final long nanos) {
    return TimeUnit.NANOSECONDS.toMillis(nanos);
  }

  private abstract static class PendingAction {
    final TransactionEvaluationContext evaluationContext;

    PendingAction(final TransactionEvaluationContext evaluationContext) {
      this.evaluationContext = evaluationContext;
    }

    abstract void notifyOnCommit();

    abstract void runOnCommit();

    abstract void runOnRollback();
  }

  private class SelectedPendingAction extends PendingAction {
    final Transaction transaction;
    final TransactionProcessingResult processingResult;
    // EIP-7778: Track both block gas (for block limit) and receipt gas (for receipts)
    final long blockGasUsed; // From strategy, used for block gas limit enforcement
    final long receiptGasUsed; // Standard post-refund, used for receipt cumulativeGasUsed
    final long evaluationTimeNanos;

    public SelectedPendingAction(
        final TransactionEvaluationContext evaluationContext,
        final TransactionProcessingResult processingResult,
        final long blockGasUsed,
        final long receiptGasUsed,
        final long evaluationTimeNanos) {
      super(evaluationContext);
      this.processingResult = processingResult;
      this.blockGasUsed = blockGasUsed;
      this.receiptGasUsed = receiptGasUsed;
      this.evaluationTimeNanos = evaluationTimeNanos;
      this.transaction = evaluationContext.getTransaction();
    }

    @Override
    void notifyOnCommit() {
      notifySelected(evaluationContext, processingResult);
    }

    @Override
    void runOnCommit() {
      // EIP-7778: Use receipt gas (always post-refund) for receipt cumulativeGasUsed
      final long cumulativeReceiptGasUsed =
          transactionSelectionResults.getCumulativeReceiptGasUsed() + receiptGasUsed;

      final TransactionReceipt receipt =
          transactionReceiptFactory.create(
              transaction.getType(), processingResult, cumulativeReceiptGasUsed);

      maybeBlockAccessListBuilder.ifPresent(
          blockAccessListBuilder ->
              processingResult
                  .getPartialBlockAccessView()
                  .ifPresent(blockAccessListBuilder::apply));

      transactionSelectionResults.updateSelected(
          transaction,
          receipt,
          blockGasUsed,
          receiptGasUsed,
          processingResult.getStateGasUsed(),
          evaluationTimeNanos);

      LOG.atTrace()
          .setMessage("Selected and committed {} with location {} for block creation")
          .addArgument(transaction::toTraceLog)
          .addArgument(currentTxnLocation.get())
          .log();
      currentTxnLocation.incrementAndGet();
    }

    @Override
    void runOnRollback() {
      final var selectionResult = SELECTED_ROLLBACK;
      transactionSelectionResults.updateNotSelected(
          evaluationContext.getTransaction(), selectionResult);
      notifyNotSelected(evaluationContext, selectionResult);
      LOG.atTrace()
          .setMessage("Transaction {} removed from selection due to rollback")
          .addArgument(transaction::toTraceLog)
          .log();
    }
  }

  private class NotSelectedPendingAction extends PendingAction {
    final TransactionSelectionResult selectionResult;

    NotSelectedPendingAction(
        final TransactionEvaluationContext evaluationContext,
        final TransactionSelectionResult selectionResult) {
      super(evaluationContext);
      this.selectionResult = selectionResult;
    }

    @Override
    void notifyOnCommit() {
      // no-op
    }

    @Override
    void runOnCommit() {
      // no-op
    }

    @Override
    void runOnRollback() {
      transactionSelectionResults.updateNotSelected(
          evaluationContext.getTransaction(), selectionResult);
      notifyNotSelected(evaluationContext, selectionResult);
    }
  }

  private record CurrentSelection(FutureTask<Void> task, InterruptibleExecution execution) {}
}
