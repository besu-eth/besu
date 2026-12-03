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
package org.hyperledger.besu.ethereum.eth.transactions.layered;

import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.reducing;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.ALREADY_KNOWN;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.INTERNAL_ERROR;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolStructuredLogUtils.logConfirmed;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.AddReason.NEW;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.AddReason.NEW_RECONCILED;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredRemovalReason.PoolRemovalReason.INVALIDATED;
import static org.hyperledger.besu.ethereum.eth.transactions.layered.LayeredRemovalReason.PoolRemovalReason.RECONCILED;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactions;
import org.hyperledger.besu.ethereum.eth.transactions.SenderPendingTransactionsData;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.AccountState;
import org.hyperledger.besu.evm.worldstate.WorldState;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

public class LayeredPendingTransactions implements PendingTransactions {
  private static final Logger LOG = LoggerFactory.getLogger(LayeredPendingTransactions.class);
  private static final Marker INVALID_TX_REMOVED = MarkerFactory.getMarker("INVALID_TX_REMOVED");
  private final WorldStateArchive worldStateArchive;
  private final TransactionPoolConfiguration poolConfig;
  private final AbstractPrioritizedTransactions prioritizedTransactions;
  private final EthScheduler ethScheduler;

  public LayeredPendingTransactions(
      final ProtocolContext protocolContext,
      final TransactionPoolConfiguration poolConfig,
      final AbstractPrioritizedTransactions prioritizedTransactions,
      final EthScheduler ethScheduler) {
    this.worldStateArchive = protocolContext.getWorldStateArchive();
    this.poolConfig = poolConfig;
    this.prioritizedTransactions = prioritizedTransactions;
    this.ethScheduler = ethScheduler;
  }

  @Override
  public boolean requiresDelegationLimits() {
    return true;
  }

  @Override
  public synchronized void removeInvalidated(
      final Collection<PendingTransaction> invalidatedTransactions) {
    invalidatedTransactions.forEach(ptx -> prioritizedTransactions.remove(ptx, INVALIDATED));
  }

  @Override
  public synchronized void reset() {
    prioritizedTransactions.reset();
  }

  @Override
  public synchronized TransactionAddedResult addTransaction(
      final PendingTransaction pendingTransaction, final Optional<Account> maybeSenderAccount) {

    final long stateSenderNonce = maybeSenderAccount.map(AccountState::getNonce).orElse(0L);

    if (hasAccountNonceDisparity(pendingTransaction, stateSenderNonce)) {
      reconcileSender(pendingTransaction.getSender(), stateSenderNonce);
    }

    final long nonceDistance = pendingTransaction.getNonce() - stateSenderNonce;

    final TransactionAddedResult nonceChecksResult =
        nonceChecks(pendingTransaction, stateSenderNonce, nonceDistance);
    if (nonceChecksResult != null) {
      return nonceChecksResult;
    }

    try {
      return prioritizedTransactions.add(pendingTransaction, (int) nonceDistance, NEW);
    } catch (final Throwable throwable) {
      return reconcileAndRetryAdd(
          pendingTransaction, stateSenderNonce, (int) nonceDistance, throwable);
    }
  }

  private TransactionAddedResult reconcileAndRetryAdd(
      final PendingTransaction pendingTransaction,
      final long stateSenderNonce,
      final int nonceDistance,
      final Throwable throwable) {
    // in case something unexpected happened, log this sender txs, force a reconcile and retry
    // another time
    LOG.atDebug()
        .setMessage(
            "Unexpected error when adding transaction {}, current sender status {}, force a reconcile and retry")
        .setCause(throwable)
        .addArgument(pendingTransaction::toTraceLog)
        .addArgument(() -> prioritizedTransactions.logSender(pendingTransaction.getSender()))
        .log();
    reconcileSender(pendingTransaction.getSender(), stateSenderNonce);
    try {
      return prioritizedTransactions.add(pendingTransaction, nonceDistance, NEW);
    } catch (final Throwable throwable2) {
      // the error should have been solved by the reconcile, logging at higher level now
      LOG.atWarn()
          .setCause(throwable2)
          .setMessage(
              "Unexpected error when adding transaction {} after reconciliation, current sender status {}")
          .addArgument(pendingTransaction.toTraceLog())
          .addArgument(prioritizedTransactions.logSender(pendingTransaction.getSender()))
          .log();
      return INTERNAL_ERROR;
    }
  }

  /**
   * Detect a disparity between account nonce has seen by the world state and the txpool, that could
   * happen during the small amount of time during block import when the world state is updated
   * while the txpool still does not process the confirmed txs, or when there is a reorg and the
   * sender nonce goes back.
   *
   * @param pendingTransaction the incoming transaction to check
   * @param stateSenderNonce account nonce from the world state
   * @return false if the nonce for the sender has seen by the txpool matches the value of the
   *     account nonce in the world state, true if they differ
   */
  private boolean hasAccountNonceDisparity(
      final PendingTransaction pendingTransaction, final long stateSenderNonce) {
    final OptionalLong maybeTxPoolSenderNonce =
        prioritizedTransactions.getCurrentNonceFor(pendingTransaction.getSender());
    if (maybeTxPoolSenderNonce.isPresent()) {
      final long txPoolSenderNonce = maybeTxPoolSenderNonce.getAsLong();
      if (stateSenderNonce != txPoolSenderNonce) {
        LOG.atDebug()
            .setMessage(
                "Nonce disparity detected when adding pending transaction {}. "
                    + "Account nonce from world state is {} while current txpool nonce is {}")
            .addArgument(pendingTransaction::toTraceLog)
            .addArgument(stateSenderNonce)
            .addArgument(txPoolSenderNonce)
            .log();
        return true;
      }
    }
    return false;
  }

  /**
   * Rebuild the txpool for a sender according to the specified nonce. This is used in case the
   * account nonce has seen by the txpool is not the correct one (see {@link
   * LayeredPendingTransactions#hasAccountNonceDisparity(PendingTransaction, long)} for when this
   * could happen). It works by removing all the txs for the sender and re-adding them using the
   * passed nonce.
   *
   * @param sender the sender for which rebuild the txpool
   * @param stateSenderNonce the world state account nonce to use in the txpool for the sender
   */
  private void reconcileSender(final Address sender, final long stateSenderNonce) {
    final var existingSenderTxs = prioritizedTransactions.getAllFor(sender);
    if (existingSenderTxs.isEmpty()) {
      LOG.debug("Sender {} has no transactions to reconcile", sender);
      return;
    }

    LOG.atDebug()
        .setMessage("Sender {} with nonce {} has {} transaction(s) to reconcile {}")
        .addArgument(sender)
        .addArgument(stateSenderNonce)
        .addArgument(existingSenderTxs::size)
        .addArgument(() -> prioritizedTransactions.logSender(sender))
        .log();

    final var reAddTxs = new ArrayDeque<PendingTransaction>(existingSenderTxs.size());

    // it is more performant to invalidate backward
    for (int i = existingSenderTxs.size() - 1; i >= 0; --i) {
      final var ptx = existingSenderTxs.get(i);
      prioritizedTransactions.remove(ptx, RECONCILED);
      if (ptx.getNonce() >= stateSenderNonce) {
        reAddTxs.addFirst(ptx);
      }
    }

    if (!reAddTxs.isEmpty()) {
      // re-add all the previous txs
      final long lowestNonce = reAddTxs.getFirst().getNonce();
      final int newNonceDistance = (int) Math.max(0, lowestNonce - stateSenderNonce);

      if (newNonceDistance >= poolConfig.getMaxFutureBySender()) {
        // re-added txs skip the nonce checks done for new ones, so drop them here
        LOG.atTrace()
            .setMessage(
                "Drop {} reconciled transaction(s) of sender {}, too much in the future since current sender nonce is {}")
            .addArgument(reAddTxs::size)
            .addArgument(sender)
            .addArgument(stateSenderNonce)
            .log();
      } else {
        reAddTxs.forEach(ptx -> prioritizedTransactions.add(ptx, newNonceDistance, NEW_RECONCILED));
      }
    }

    LOG.atDebug()
        .setMessage("Sender {} with nonce {} status after reconciliation {}")
        .addArgument(sender)
        .addArgument(stateSenderNonce)
        .addArgument(() -> prioritizedTransactions.logSender(sender))
        .log();
  }

  private void logInvalidTransaction(
      final PendingTransaction pendingTransaction, final TransactionSelectionResult result) {
    LOG.atInfo()
        .addMarker(INVALID_TX_REMOVED)
        .addKeyValue("txhash", pendingTransaction::getHash)
        .addKeyValue("txlog", pendingTransaction::toTraceLog)
        .addKeyValue("reason", result)
        .addKeyValue(
            "txrlp",
            () -> {
              final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
              pendingTransaction.getTransaction().writeTo(rlp);
              return rlp.encoded().toHexString();
            })
        .log();
  }

  private TransactionAddedResult nonceChecks(
      final PendingTransaction pendingTransaction,
      final long senderNonce,
      final long nonceDistance) {
    if (nonceDistance < 0) {
      LOG.atTrace()
          .setMessage("Drop already confirmed transaction {}, since current sender nonce is {}")
          .addArgument(pendingTransaction::toTraceLog)
          .addArgument(senderNonce)
          .log();
      return ALREADY_KNOWN;
    } else if (nonceDistance >= poolConfig.getMaxFutureBySender()) {
      LOG.atTrace()
          .setMessage(
              "Drop too much in the future transaction {}, since current sender nonce is {}")
          .addArgument(pendingTransaction::toTraceLog)
          .addArgument(senderNonce)
          .log();
      return NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
    }
    return null;
  }

  @Override
  public void evictOldTransactions() {}

  @Override
  public synchronized List<Transaction> getLocalTransactions() {
    return prioritizedTransactions.getAllLocal();
  }

  @Override
  public synchronized List<Transaction> getPriorityTransactions() {
    return prioritizedTransactions.getAllPriority();
  }

  @Override
  public void selectTransactions(final PendingTransactionsSelector selector) {
    final List<PendingTransaction> candidateTxsByScore;
    synchronized (this) {
      // since selecting transactions for block creation is a potential long operation
      // we want to avoid to keep the lock for all the process, but we just lock to get
      // the candidate transactions
      candidateTxsByScore = prioritizedTransactions.getByScore();
    }

    // The promotion filter keeps a blob transaction whose blobs are still being sampled out of
    // the prioritized layer on the direct path, but gap filling and same-nonce replacement admit
    // transactions without consulting it, so selection is the last line: a block cannot be built
    // from a transaction whose blobs are not held. Its same-sender successors are withheld with
    // it — were they offered, each round would fail them on the nonce gap this node itself
    // created, and that penalization would eventually drop perfectly valid transactions.
    final var evaluationResults =
        selector.evaluatePendingTransactions(withheldMissingBlobs(candidateTxsByScore));

    // results are processed asynchronously, and the result of a tx whose evaluation is still
    // running after a timeout or a cancellation, only once it completes
    evaluationResults.forEach(
        (evaluatedPendingTx, futureResult) ->
            futureResult
                .thenAcceptAsync(
                    result -> processSelectionResult(evaluatedPendingTx, result),
                    ethScheduler::executeServiceTask)
                .exceptionally(
                    throwable -> {
                      LOG.warn(
                          "Selection result of transaction {} not processed",
                          evaluatedPendingTx.getHash(),
                          throwable);
                      return null;
                    }));
  }

  /**
   * The candidates a block can actually be built from: a blob transaction whose blobs are still
   * being sampled is withheld, and with it every later-nonce transaction of its sender, which
   * {@link AbstractPrioritizedTransactions#getByScore()} yields right after it.
   */
  private static List<PendingTransaction> withheldMissingBlobs(
      final List<PendingTransaction> candidateTxsByScore) {
    if (candidateTxsByScore.stream()
        .noneMatch(candidate -> candidate.getTransaction().isBlobDataMissing())) {
      return candidateTxsByScore;
    }

    final Set<Address> sendersMissingBlobs = new HashSet<>();
    final List<PendingTransaction> buildableCandidates =
        new ArrayList<>(candidateTxsByScore.size());
    for (final PendingTransaction candidate : candidateTxsByScore) {
      if (sendersMissingBlobs.contains(candidate.getSender())) {
        continue;
      }
      if (candidate.getTransaction().isBlobDataMissing()) {
        sendersMissingBlobs.add(candidate.getSender());
        continue;
      }
      buildableCandidates.add(candidate);
    }
    return Collections.unmodifiableList(buildableCandidates);
  }

  private void processSelectionResult(
      final PendingTransaction evaluatedPendingTx, final TransactionSelectionResult result) {
    LOG.atTrace()
        .setMessage("Selection result {} for transaction {}")
        .addArgument(result)
        .addArgument(evaluatedPendingTx::toTraceLog)
        .log();

    if (result.discard()) {
      synchronized (this) {
        getPooledInstance(evaluatedPendingTx)
            .ifPresent(
                pooledTx -> {
                  prioritizedTransactions.remove(pooledTx, INVALIDATED);
                  logInvalidTransaction(pooledTx, result);
                  LOG.atTrace()
                      .setMessage("Transaction {} removed by block selection")
                      .addArgument(pooledTx::toTraceLog)
                      .log();
                });
      }
    } else if (result.penalize()) {
      synchronized (this) {
        getPooledInstance(evaluatedPendingTx)
            .ifPresent(
                pooledTx -> {
                  prioritizedTransactions.penalize(pooledTx, result);
                  LOG.atTrace()
                      .setMessage("Transaction {} penalized by block selection")
                      .addArgument(pooledTx::toTraceLog)
                      .log();
                });
      }
    }
  }

  // selection runs without the lock, so the evaluated instance could have been replaced, removed
  // or re-added since, while the layers must only be updated with the instances they index
  private Optional<PendingTransaction> getPooledInstance(
      final PendingTransaction evaluatedPendingTx) {
    return prioritizedTransactions.getByHash(evaluatedPendingTx.getHash());
  }

  @Override
  public long maxSize() {
    return -1;
  }

  @Override
  public synchronized int size() {
    return prioritizedTransactions.count();
  }

  @Override
  public synchronized boolean containsTransaction(final Transaction transaction) {
    return prioritizedTransactions.contains(transaction);
  }

  @Override
  public synchronized Optional<Transaction> getTransactionByHash(final Hash transactionHash) {
    return prioritizedTransactions
        .getByHash(transactionHash)
        .map(PendingTransaction::getTransaction);
  }

  @Override
  public synchronized List<PendingTransaction> getPendingTransactions() {
    return prioritizedTransactions.getAll();
  }

  @Override
  public synchronized SenderPendingTransactionsData getPendingTransactionsFor(
      final Address sender) {
    return new SenderPendingTransactionsData(
        sender,
        prioritizedTransactions.getCurrentNonceFor(sender).orElse(0),
        prioritizedTransactions.getAllFor(sender));
  }

  @Override
  public synchronized Map<Address, SenderPendingTransactionsData> getPendingTransactionsBySender() {
    return prioritizedTransactions.getAllBySender().entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                e ->
                    new SenderPendingTransactionsData(
                        e.getKey(),
                        prioritizedTransactions.getCurrentNonceFor(e.getKey()).orElse(0),
                        e.getValue())));
  }

  @Override
  public synchronized OptionalLong getNextNonceForSender(final Address sender) {
    return prioritizedTransactions.getNextNonceFor(sender);
  }

  @Override
  public void manageBlockAdded(
      final BlockHeader blockHeader,
      final List<Transaction> confirmedTransactions,
      final List<Transaction> reorgTransactions,
      final FeeMarket feeMarket) {
    LOG.atTrace()
        .setMessage("Managing new added block {}")
        .addArgument(blockHeader::toLogString)
        .log();

    final var maxConfirmedNonceBySender = maxNonceBySender(blockHeader, confirmedTransactions);

    synchronized (this) {
      try {
        prioritizedTransactions.blockAdded(feeMarket, blockHeader, maxConfirmedNonceBySender);
      } catch (final Throwable throwable) {
        LOG.warn(
            "Unexpected error {} when managing added block {}, maxNonceBySender {}, reorgNonceRangeBySender {}",
            throwable,
            blockHeader.toLogString(),
            maxConfirmedNonceBySender,
            reorgTransactions);
        LOG.warn("Stack trace", throwable);
      }

      logConfirmed(blockHeader, maxConfirmedNonceBySender, reorgTransactions);
    }
  }

  private Map<Address, Long> maxNonceBySender(
      final BlockHeader blockHeader, final List<Transaction> confirmedTransactions) {

    final Map<Address, Long> maxConfirmedNonceBySender =
        new HashMap<>(maxNonceBySenderOnly(confirmedTransactions));

    final List<Transaction> codeDelegationTxs =
        confirmedTransactions.stream().filter(tx -> tx.getType().supportsDelegateCode()).toList();

    if (!codeDelegationTxs.isEmpty()) {
      // CodeDelegation txs are present. Execution can skip individual authorization tuples while
      // the outer transaction stays valid; a skipped tuple does NOT increment the authority nonce.
      // Read the actual post-block authority nonce from the world state as of the just-added block.
      try {
        final var maybeWorldState =
            worldStateArchive.getWorldState(
                WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead(blockHeader));
        if (maybeWorldState.isPresent()) {
          try (final WorldState worldState = maybeWorldState.get()) {
            codeDelegationTxs.forEach(
                transaction ->
                    transaction
                        .getCodeDelegationList()
                        .get()
                        .forEach(
                            cd ->
                                cd.authorizer()
                                    .ifPresent(
                                        address -> {
                                          final Account account = worldState.get(address);
                                          // An applied tuple increments the authority nonce by one,
                                          // so the tuple is confirmed only when the post-block
                                          // nonce is exactly one past its declared nonce.
                                          if (account != null
                                              && account.getNonce() - 1 == cd.nonce()) {
                                            maxConfirmedNonceBySender.merge(
                                                address, cd.nonce(), Math::max);
                                          }
                                        })));
          }
        } else {
          // The world state as of the confirmed block may not be reconstructable (eg, it is
          // already several blocks behind head). Reconcile with the confirmed sender nonce only,
          // rather than reading authority nonce from a different block; this can under-purge but
          // never over-purges a still-valid pending transaction.
          LOG.atDebug()
              .setMessage(
                  "World state at {} unavailable, reconciling with confirmed sender nonce only")
              .addArgument(blockHeader::toLogString)
              .log();
        }
      } catch (final Exception e) {
        LOG.error(
            "Error reading world state at {} to reconcile code-delegation authority nonces,"
                + " falling back to sender-only nonce reconciliation.",
            blockHeader.toLogString(),
            e);
      }
    }
    return maxConfirmedNonceBySender;
  }

  private static Map<Address, Long> maxNonceBySenderOnly(
      final List<Transaction> confirmedTransactions) {
    return confirmedTransactions.stream()
        .collect(
            groupingBy(
                Transaction::getSender, mapping(Transaction::getNonce, reducing(0L, Math::max))));
  }

  @Override
  public synchronized String toTraceLog() {
    return "";
  }

  @Override
  public synchronized String logStats() {
    return prioritizedTransactions.logStats();
  }

  @Override
  public synchronized Status getStatus() {
    return prioritizedTransactions.getStatus();
  }

  @Override
  public Optional<Transaction> restoreBlob(final Transaction transaction) {
    return prioritizedTransactions.getBlobCache().restoreBlob(transaction);
  }
}
