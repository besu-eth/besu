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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.RawWrite;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.ReadWriteSet;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Refresh;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReferenceArray;

import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Processes the blocks the BAL processor does not, like {@link
 * OptimisticConcurrentTransactionProcessor}, and runs a transaction again before block processing
 * reaches it once the values its run read have changed.
 *
 * <p>Each finished run leaves a read/write set, which {@link BlockReadWriteSets} indexes by slot.
 * Refresh workers run the transactions whose read/write sets the writes before them invalidate
 * again, nearest to block processing first, with the slots they read seeded with the values the
 * transactions before them leave. Block processing takes a refreshed result when the block holds
 * every value the refresh read, and otherwise checks the transaction's run as the optimistic
 * processor does. It never waits for a refresh. It reports the writes of the transactions it
 * executes itself, which invalidates the read/write sets that read those slots at other values.
 */
public class HandoffTransactionProcessor extends OptimisticConcurrentTransactionProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(HandoffTransactionProcessor.class);

  // refresh workers per block; each takes only settled positions, so one rarely refreshes on a
  // value another is about to replace
  private static final int REFRESH_WORKERS = 3;

  private record BlockRun(
      ProtocolContext protocolContext,
      BlockHeader blockHeader,
      List<Transaction> transactions,
      Address miningBeneficiary,
      BlockHashLookup blockHashLookup,
      Wei blobGasPrice,
      Optional<BlockAccessListBuilder> blockAccessListBuilder,
      Optional<BlockHeader> maybeParentHeader) {}

  private final Optional<Executor> refreshExecutor;
  private final Optional<Counter> refreshCounter;
  private final Optional<Counter> refreshedTransactionCounter;

  private volatile @Nullable BlockReadWriteSets readWriteSets;
  // the read/write set each run stored, which a refresh replaces among the latest ones
  @VisibleForTesting volatile @Nullable AtomicReferenceArray<ReadWriteSet> runReadWriteSets;
  private volatile @Nullable BlockRun blockRun;

  /**
   * Creates the processor of one block.
   *
   * @param transactionProcessor the processor of single transactions
   * @param refreshExecutor runs the block's refresh workers, or empty for block processing to run
   *     the refreshes the workers would before each transaction, so that tests know when they
   *     happen
   * @param refreshCounter counts the refreshes the block runs
   * @param refreshedTransactionCounter counts the transactions whose refreshed result is taken
   */
  public HandoffTransactionProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final Optional<Executor> refreshExecutor,
      final Optional<Counter> refreshCounter,
      final Optional<Counter> refreshedTransactionCounter) {
    super(transactionProcessor);
    this.refreshExecutor = refreshExecutor;
    this.refreshCounter = refreshCounter;
    this.refreshedTransactionCounter = refreshedTransactionCounter;
  }

  @Override
  public void runAsyncBlock(
      final ProtocolContext protocolContext,
      final BlockHeader blockHeader,
      final List<Transaction> transactions,
      final Address miningBeneficiary,
      final BlockHashLookup blockHashLookup,
      final Wei blobGasPrice,
      final Executor executor,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final Optional<BlockHeader> maybeParentHeader) {
    final BlockReadWriteSets sets = new BlockReadWriteSets(transactions.size());
    final BlockRun run =
        new BlockRun(
            protocolContext,
            blockHeader,
            transactions,
            miningBeneficiary,
            blockHashLookup,
            blobGasPrice,
            blockAccessListBuilder,
            maybeParentHeader);
    // set before the runs start, as each stores its read/write set when it ends
    runReadWriteSets = new AtomicReferenceArray<>(transactions.size());
    readWriteSets = sets;
    blockRun = run;

    super.runAsyncBlock(
        protocolContext,
        blockHeader,
        transactions,
        miningBeneficiary,
        blockHashLookup,
        blobGasPrice,
        executor,
        blockAccessListBuilder,
        maybeParentHeader);

    // block processing reaches the first two transactions before a worker could refresh them
    if (refreshExecutor.isPresent() && maybeParentHeader.isPresent() && transactions.size() > 2) {
      try {
        for (int i = 0; i < REFRESH_WORKERS; i++) {
          refreshExecutor.get().execute(() -> refreshInvalidated(sets, run));
        }
      } catch (final RejectedExecutionException e) {
        LOG.debug("Could not start refreshing the block's runs", e);
      }
    }
  }

  @Override
  protected void onRunFinished(
      final int transactionLocation, final ParallelizedTransactionContext context) {
    final BlockReadWriteSets sets = readWriteSets;
    final AtomicReferenceArray<ReadWriteSet> runs = runReadWriteSets;
    // a refresh stores its read/write set itself
    if (sets == null
        || runs == null
        || context.seeds() != null
        || context.transactionProcessingResult().isInvalid()) {
      return;
    }

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context, null);
    runs.set(transactionLocation, readWriteSet);
    // block processing passed the transaction while it ran, and took its entry out before
    if (sets.blockProcessingAt() >= transactionLocation) {
      runs.compareAndSet(transactionLocation, readWriteSet, null);
    }

    sets.store(transactionLocation, readWriteSet, true);
  }

  @Override
  protected RefreshAccumulator.Seeds moreSeeds(final int transactionLocation) {
    final BlockReadWriteSets sets = readWriteSets;
    return sets == null
        ? RefreshAccumulator.Seeds.NONE
        : (address, slotKey) -> sets.seedFor(transactionLocation, address, slotKey);
  }

  @Override
  public Optional<TransactionProcessingResult> getProcessingResult(
      final MutableWorldState worldState,
      final Address miningBeneficiary,
      final Transaction transaction,
      final int transactionLocation,
      final Optional<Counter> confirmedParallelizedTransactionCounter,
      final Optional<Counter> conflictingButCachedTransactionCounter) {
    final BlockReadWriteSets sets = readWriteSets;
    if (sets == null) {
      return super.getProcessingResult(
          worldState,
          miningBeneficiary,
          transaction,
          transactionLocation,
          confirmedParallelizedTransactionCounter,
          conflictingButCachedTransactionCounter);
    }

    final BlockRun run = blockRun;
    if (refreshExecutor.isEmpty() && run != null) {
      // the refreshes the workers run before block processing gets here
      for (Refresh refresh = nextInvalidated(sets);
          refresh != null;
          refresh = nextInvalidated(sets)) {
        refresh(sets, run, refresh);
      }
    }

    sets.blockProcessingReached(transactionLocation);
    final ReadWriteSet latest = sets.latest(transactionLocation);
    final CompletableFuture<ParallelizedTransactionContext> takenRun =
        takeOverRuns(transactionLocation);
    final CompletableFuture<ParallelizedTransactionContext> independent =
        takeOverIndependentRun(transactionLocation);
    final IndependentTake before =
        takeIndependentBeforeRun(
            worldState,
            miningBeneficiary,
            transaction,
            transactionLocation,
            takenRun,
            independent,
            confirmedParallelizedTransactionCounter);
    final ParallelizedTransactionContext runResult =
        before.result().isPresent()
            ? null
            : finishedRun(transaction, transactionLocation, takenRun);
    // Taken out so that the block doesn't hold every run's accumulators until it ends. A run
    // stores its set before its future completes, so the set of a finished run is there.
    final AtomicReferenceArray<ReadWriteSet> runs = runReadWriteSets;
    final ReadWriteSet storedRun = runs == null ? null : runs.getAndSet(transactionLocation, null);
    if (before.result().isPresent()) {
      sets.reportTaken(transactionLocation, ReadWriteSet.of(independent.resultNow(), null));
      return before.result();
    }
    if (latest != null && latest.refreshed) {
      final Optional<TransactionProcessingResult> refreshed =
          takeOrRejectRefresh(
              worldState,
              miningBeneficiary,
              transaction,
              latest,
              confirmedParallelizedTransactionCounter,
              // the transaction conflicts only if its run doesn't hold either
              runResult == null ? conflictingButCachedTransactionCounter : Optional.empty());
      if (refreshed.isPresent()) {
        refreshedTransactionCounter.ifPresent(Counter::inc);
        sets.reportTaken(transactionLocation, latest);
        return refreshed;
      }

      // The run can still hold: a transaction before it that block processing executed may not
      // have made the write the refresh started from, which leaves the value the run read.
    }

    if (runResult != null) {
      final Optional<TransactionProcessingResult> result =
          takeOrReject(
              worldState,
              miningBeneficiary,
              transaction,
              runResult,
              confirmedParallelizedTransactionCounter,
              conflictingButCachedTransactionCounter);
      if (result.isPresent()) {
        sets.reportTaken(transactionLocation, runReadWriteSet(storedRun, runResult));
        return result;
      }
    }

    if (independent == null || before.tried()) {
      return Optional.empty();
    }

    final Optional<TransactionProcessingResult> independentResult =
        takeIndependentAfterRun(
            worldState,
            miningBeneficiary,
            transaction,
            transactionLocation,
            independent,
            confirmedParallelizedTransactionCounter);
    if (independentResult.isPresent()) {
      sets.reportTaken(transactionLocation, ReadWriteSet.of(independent.resultNow(), null));
    }

    return independentResult;
  }

  // the read/write set the run stored, which a refresh may have replaced among the latest ones
  private static ReadWriteSet runReadWriteSet(
      final @Nullable ReadWriteSet stored, final ParallelizedTransactionContext runResult) {
    return stored != null && stored.context.equals(runResult)
        ? stored
        : ReadWriteSet.of(runResult, null);
  }

  @Override
  public void onExecutedSequentially(final int location, final WorldUpdater transactionUpdater) {
    final BlockReadWriteSets sets = readWriteSets;
    if (sets == null) {
      return;
    }

    // read from the updater on this thread before the commit, hashed on a refresh worker
    final List<RawWrite> writes = new ArrayList<>();
    for (final Account account : transactionUpdater.getTouchedAccounts()) {
      if (account instanceof MutableAccount mutable) {
        for (final Map.Entry<UInt256, UInt256> slot : mutable.getUpdatedStorage().entrySet()) {
          writes.add(new RawWrite(mutable.getAddress(), slot.getKey(), slot.getValue()));
        }
      }
    }

    // Creating a contract clears its storage too, which no run read: before the address has code,
    // nothing reads its slots.
    sets.reportExecuted(
        location, writes, Set.copyOf(transactionUpdater.getDeletedAccountAddresses()));
  }

  @Override
  public void abort() {
    final BlockReadWriteSets sets = readWriteSets;
    if (sets != null) {
      sets.finish();
    }

    readWriteSets = null;
    runReadWriteSets = null;
    blockRun = null;
    super.abort();
  }

  /**
   * Refreshes the read/write sets the block's earlier transactions invalidate, nearest to block
   * processing first, until block processing reaches the block's last transaction.
   */
  private void refreshInvalidated(final BlockReadWriteSets sets, final BlockRun run) {
    try {
      while (!sets.isFinished() && sets.blockProcessingAt() < sets.size() - 1) {
        // read first, so that a change while it looks for work doesn't leave it waiting
        final long seen = sets.changeCount();
        final Refresh refresh = nextInvalidated(sets);
        if (refresh == null) {
          sets.waitForWork(seen);
        } else {
          refresh(sets, run, refresh);
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final RuntimeException e) {
      LOG.debug("Error refreshing the block's runs", e);
    }
  }

  /**
   * Indexes what block processing reported and takes the invalidated position nearest to it. The
   * transaction block processing reaches next is left to it.
   *
   * @return the refresh to run, or null if there is none
   */
  private static @Nullable Refresh nextInvalidated(final BlockReadWriteSets sets) {
    sets.applyReported();
    return sets.takeInvalidated();
  }

  private void refresh(final BlockReadWriteSets sets, final BlockRun run, final Refresh refresh) {
    final int position = refresh.position();
    try {
      final ParallelizedTransactionContext context =
          runSeeded(
              run.protocolContext(),
              run.blockHeader(),
              position,
              run.transactions().get(position),
              run.miningBeneficiary(),
              run.blockHashLookup(),
              run.blobGasPrice(),
              run.blockAccessListBuilder(),
              run.maybeParentHeader(),
              refresh.seeds());

      refreshCounter.ifPresent(Counter::inc);
      if (context != null
          && context.transactionProcessingResult().isInvalid()
          && context.transactionProcessingResult().getValidationResult().getInvalidReason()
              == TransactionInvalidReason.EXECUTION_INTERRUPTED) {
        // the kill switch cleared this thread's interrupt to stop the refresh, whose result is
        // dropped: hand the interrupt back, as it may be aimed at the block processing that
        // runs refreshes on its own thread
        Thread.currentThread().interrupt();
      }
      if (context != null && !context.transactionProcessingResult().isInvalid()) {
        sets.store(position, ReadWriteSet.of(context, context.seeds()), false);
      }
    } catch (final RuntimeException e) {
      LOG.debug("Error refreshing the run of transaction {}", position, e);
    } finally {
      // after the store, so that the readers of what it writes see them settled
      sets.refreshEnds(position);
    }
  }
}
