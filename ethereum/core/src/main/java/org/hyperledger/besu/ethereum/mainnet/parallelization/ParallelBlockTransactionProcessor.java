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
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult.ExecutionPath;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class ParallelBlockTransactionProcessor {
  private static final Logger LOG =
      LoggerFactory.getLogger(ParallelBlockTransactionProcessor.class);

  protected CompletableFuture<ParallelizedTransactionContext>[] futures;

  /**
   * Returns the execution path this processor runs a block's transactions on.
   *
   * @return the execution path
   */
  public abstract ExecutionPath getExecutionPath();

  protected CompletableFuture<ParallelizedTransactionContext> removeFuture(final int txIndex) {
    final CompletableFuture<ParallelizedTransactionContext> future = futures[txIndex];
    futures[txIndex] = null;
    return future;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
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

    futures = new CompletableFuture[transactions.size()];

    for (int i = 0; i < transactions.size(); i++) {
      final int txIndex = i;
      final Transaction transaction = transactions.get(i);

      futures[i] =
          CompletableFuture.supplyAsync(
              () ->
                  precomputeLogsBloom(
                      runTransaction(
                          protocolContext,
                          blockHeader,
                          txIndex,
                          transaction,
                          miningBeneficiary,
                          blockHashLookup,
                          blobGasPrice,
                          blockAccessListBuilder,
                          maybeParentHeader)),
              executor);
    }
  }

  // the receipt's bloom depends on this transaction alone, so it is hashed on the worker
  protected static ParallelizedTransactionContext precomputeLogsBloom(
      final ParallelizedTransactionContext context) {
    if (context != null && context.transactionProcessingResult() != null) {
      context.transactionProcessingResult().getLogsBloom();
    }
    return context;
  }

  /**
   * Cancels every still-pending speculative future and nulls its slot. Already-consumed slots are
   * null, so on the success path this is a no-op.
   */
  public void abort() {
    if (futures == null) {
      return;
    }
    for (int i = 0; i < futures.length; i++) {
      final CompletableFuture<ParallelizedTransactionContext> future = futures[i];
      if (future != null) {
        future.cancel(true);
        futures[i] = null;
      }
    }
  }

  /** World state at the parent block. Call only when the parent header is known to be present. */
  protected Optional<BonsaiWorldState> getWorldState(
      final ProtocolContext protocolContext, final BlockHeader parentHeader) {
    return protocolContext
        .getWorldStateArchive()
        .getWorldState(WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(parentHeader))
        .map(BonsaiWorldState.class::cast);
  }

  /**
   * Copies the transaction for a worker after recovering its sender and EIP-7702 authorities on the
   * block's own transaction, which newPayload's signature precompute also uses, so each signature
   * is recovered once.
   */
  protected static Transaction detachedCopyWithSigners(final Transaction transaction) {
    recoverSender(transaction);
    transaction.getCodeDelegationList().ifPresent(list -> list.forEach(CodeDelegation::authorizer));
    return transaction.detachedCopy();
  }

  /**
   * Recovers the sender of the block's transaction. A signature that recovers no sender is left to
   * processing the transaction, which reports it.
   */
  protected static void recoverSender(final Transaction transaction) {
    try {
      transaction.getSender();
    } catch (final IllegalStateException e) {
      LOG.atTrace()
          .setMessage("Could not recover the sender of transaction {}")
          .addArgument(transaction::getHash)
          .setCause(e)
          .log();
    }
  }

  protected abstract ParallelizedTransactionContext runTransaction(
      ProtocolContext protocolContext,
      BlockHeader blockHeader,
      int transactionLocation,
      Transaction transaction,
      Address miningBeneficiary,
      BlockHashLookup blockHashLookup,
      Wei blobGasPrice,
      Optional<BlockAccessListBuilder> blockAccessListBuilder,
      Optional<BlockHeader> maybeParentHeader);

  public abstract Optional<TransactionProcessingResult> getProcessingResult(
      MutableWorldState worldState,
      Address miningBeneficiary,
      Transaction transaction,
      int location,
      Optional<Counter> confirmedParallelizedTransactionCounter,
      Optional<Counter> conflictingButCachedTransactionCounter);

  /**
   * Called once block processing executed the transaction at {@code location} itself, because no
   * speculative result of it could be taken, with the updater that holds its changes before they
   * are committed. Does nothing by default.
   *
   * @param location the transaction's index in the block
   * @param transactionUpdater the updater holding the transaction's changes
   */
  public void onExecutedSequentially(final int location, final WorldUpdater transactionUpdater) {}
}
