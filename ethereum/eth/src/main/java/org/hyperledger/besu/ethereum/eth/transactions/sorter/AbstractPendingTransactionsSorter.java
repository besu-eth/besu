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
package org.hyperledger.besu.ethereum.eth.transactions.sorter;

import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.ADDED;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.ALREADY_KNOWN;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult.REJECTED_UNDERPRICED_REPLACEMENT;
import static org.hyperledger.besu.ethereum.eth.transactions.sorter.SequencedRemovalReason.EVICTED;
import static org.hyperledger.besu.ethereum.eth.transactions.sorter.SequencedRemovalReason.INVALID;
import static org.hyperledger.besu.ethereum.eth.transactions.sorter.SequencedRemovalReason.REPLACED;
import static org.hyperledger.besu.ethereum.eth.transactions.sorter.SequencedRemovalReason.TIMED_EVICTION;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.transactions.BlobCache;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactions;
import org.hyperledger.besu.ethereum.eth.transactions.SenderPendingTransactionsData;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAddedResult;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionEventNotifier;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolReplacementHandler;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.AccountState;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

/**
 * Holds the current set of pending transactions with the ability to iterate them based on priority
 * for mining or look-up by hash.
 *
 * <p>This class is safe for use across multiple threads.
 */
public abstract class AbstractPendingTransactionsSorter implements PendingTransactions {
  private static final Logger LOG =
      LoggerFactory.getLogger(AbstractPendingTransactionsSorter.class);
  private static final Marker INVALID_TX_REMOVED = MarkerFactory.getMarker("INVALID_TX_REMOVED");

  protected final Clock clock;
  protected final TransactionPoolConfiguration poolConfig;

  protected final Object lock = new Object();
  protected final Map<Hash, PendingTransaction> pendingTransactions;

  // Frame transactions only: any other transaction's payload hash is its transaction hash.
  private final Map<Hash, PendingTransaction> frameTransactionsByPayloadHash =
      new ConcurrentHashMap<>();

  protected final Map<Address, PendingTransactionsForSender> transactionsBySender =
      new ConcurrentHashMap<>();

  protected final LabelledMetric<Counter> transactionRemovedCounter;
  protected final Counter localTransactionAddedCounter;
  protected final Counter remoteTransactionAddedCounter;

  protected final TransactionPoolReplacementHandler transactionReplacementHandler;
  protected final Supplier<BlockHeader> chainHeadHeaderSupplier;
  private final TransactionEventNotifier.Emitter eventEmitter;
  private final BlobCache blobCache;
  private final EthScheduler ethScheduler;

  public AbstractPendingTransactionsSorter(
      final TransactionPoolConfiguration poolConfig,
      final Clock clock,
      final MetricsSystem metricsSystem,
      final Supplier<BlockHeader> chainHeadHeaderSupplier,
      final TransactionEventNotifier.Emitter eventEmitter,
      final EthScheduler ethScheduler) {
    this.poolConfig = poolConfig;
    this.pendingTransactions = new ConcurrentHashMap<>(poolConfig.getTxPoolMaxSize());
    this.clock = clock;
    this.chainHeadHeaderSupplier = chainHeadHeaderSupplier;
    this.eventEmitter = eventEmitter;
    this.ethScheduler = ethScheduler;
    this.transactionReplacementHandler =
        new TransactionPoolReplacementHandler(
            poolConfig.getPriceBump(), poolConfig.getBlobPriceBump());
    final LabelledMetric<Counter> transactionAddedCounter =
        metricsSystem.createLabelledCounter(
            BesuMetricCategory.TRANSACTION_POOL,
            "transactions_added_total",
            "Count of transactions added to the transaction pool",
            "source");
    localTransactionAddedCounter = transactionAddedCounter.labels("local");
    remoteTransactionAddedCounter = transactionAddedCounter.labels("remote");

    transactionRemovedCounter =
        metricsSystem.createLabelledCounter(
            BesuMetricCategory.TRANSACTION_POOL,
            "transactions_removed_total",
            "Count of transactions removed from the transaction pool",
            "source",
            "operation");

    metricsSystem.createIntegerGauge(
        BesuMetricCategory.TRANSACTION_POOL,
        "transactions",
        "Current size of the transaction pool",
        pendingTransactions::size);

    this.blobCache = new BlobCache();
  }

  @Override
  public void reset() {
    pendingTransactions.clear();
    frameTransactionsByPayloadHash.clear();
    transactionsBySender.clear();
  }

  @Override
  public void evictOldTransactions() {
    final Duration retention = poolConfig.getPendingTxRetentionDuration();
    final long removeTransactionsBefore = clock.instant().minus(retention).toEpochMilli();

    final long evictedCount =
        pendingTransactions.values().stream()
            .filter(transaction -> transaction.getAddedAt() < removeTransactionsBefore)
            .filter(
                transactionInfo -> {
                  LOG.atTrace()
                      .setMessage("Evicted {} due to age")
                      .addArgument(transactionInfo::toTraceLog)
                      .log();
                  return removeTransaction(transactionInfo, TIMED_EVICTION);
                })
            .count();

    // logged at INFO, since silently evicting txs that can never be mined makes problems hard to
    // diagnose
    if (evictedCount > 0) {
      LOG.info(
          "Evicted {} transaction(s) from the pool as they exceeded the configured retention"
              + " period of {} seconds",
          evictedCount,
          retention.toSeconds());
    }
  }

  @Override
  public List<Transaction> getLocalTransactions() {
    return pendingTransactions.values().stream()
        .filter(PendingTransaction::isReceivedFromLocalSource)
        .map(PendingTransaction::getTransaction)
        .collect(Collectors.toList());
  }

  @Override
  public List<Transaction> getPriorityTransactions() {
    return pendingTransactions.values().stream()
        .filter(PendingTransaction::hasPriority)
        .map(PendingTransaction::getTransaction)
        .collect(Collectors.toList());
  }

  @Override
  public TransactionAddedResult addTransaction(
      final PendingTransaction transaction, final Optional<Account> maybeSenderAccount) {

    final TransactionAddedResult transactionAddedStatus =
        internalAddTransaction(transaction, maybeSenderAccount);
    if (transactionAddedStatus.equals(ADDED)) {
      if (!transaction.isReceivedFromLocalSource()) {
        remoteTransactionAddedCounter.inc();
      } else {
        localTransactionAddedCounter.inc();
      }
    }
    return transactionAddedStatus;
  }

  boolean removeTransaction(
      final PendingTransaction pendingTransaction, final SequencedRemovalReason reason) {
    // notify while holding the lock, so that the events are notified in the order they happen, and
    // only if this pending tx is still in the pool, since it could have been removed already, and
    // the same tx added again, like after a timed eviction scan
    synchronized (lock) {
      if (pendingTransaction.equals(pendingTransactions.get(pendingTransaction.getHash()))) {
        removeTransaction(pendingTransaction.getTransaction(), false);
        eventEmitter.notifyPendingTransactionDropped(pendingTransaction, reason);
        return true;
      }
    }
    return false;
  }

  @Override
  public void manageBlockAdded(
      final BlockHeader blockHeader,
      final List<Transaction> confirmedTransactions,
      final List<Transaction> reorgTransactions,
      final FeeMarket feeMarket) {
    synchronized (lock) {
      reorgTransactions.forEach(this::transactionReorged);
      confirmedTransactions.forEach(this::transactionAddedToBlock);
      manageBlockAdded(blockHeader);
    }
  }

  @Override
  public void manageDeepChainReorg(
      final BlockHeader blockHeader,
      final Map<Address, Long> senderNonces,
      final FeeMarket feeMarket) {
    synchronized (lock) {
      senderNonces.forEach(
          (sender, nonce) -> {
            final PendingTransactionsForSender senderTxs = transactionsBySender.get(sender);
            if (senderTxs != null) {
              senderTxs
                  .streamPendingTransactions()
                  .filter(pendingTx -> pendingTx.getNonce() < nonce)
                  .map(PendingTransaction::getTransaction)
                  .toList()
                  .forEach(this::transactionAddedToBlock);
              final PendingTransactionsForSender remaining = transactionsBySender.get(sender);
              if (remaining != null) {
                remaining.updateCurrentNonce(nonce);
              }
            }
          });

      manageBlockAdded(blockHeader);
    }
  }

  protected abstract void manageBlockAdded(final BlockHeader blockHeader);

  public void transactionAddedToBlock(final Transaction transaction) {
    synchronized (lock) {
      removeTransaction(transaction, true);
      final PendingTransactionsForSender senderTxs =
          transactionsBySender.get(transaction.getSender());
      if (senderTxs != null) {
        senderTxs.advanceNoncePast(transaction.getNonce());
      }
    }
  }

  private void transactionReorged(final Transaction transaction) {
    final PendingTransactionsForSender senderTxs =
        transactionsBySender.get(transaction.getSender());
    if (senderTxs != null) {
      senderTxs.rewindNonceTo(transaction.getNonce());
    }
  }

  private void incrementTransactionRemovedCounter(
      final boolean receivedFromLocalSource, final boolean addedToBlock) {
    final String location = receivedFromLocalSource ? "local" : "remote";
    final String operation = addedToBlock ? "addedToBlock" : "dropped";
    transactionRemovedCounter.labels(location, operation).inc();
  }

  // There's a small edge case here we could encounter.
  // When we pass an upgrade block that has a new transaction type, we start allowing transactions
  // of that new type into our pool.
  // If we then reorg to a block lower than the upgrade block height _and_ we create a block, that
  // block could end up with transactions of the new type.
  // This seems like it would be very rare but worth it to document that we don't handle that case
  // right now.
  @Override
  public void selectTransactions(final PendingTransactionsSelector selector) {
    final List<PendingTransaction> candidateTxs = new ArrayList<>();
    synchronized (lock) {
      final Map<Address, AccountTransactionOrder> accountTransactions = new HashMap<>();
      final Iterator<PendingTransaction> prioritizedTransactions = prioritizedTransactions();
      while (prioritizedTransactions.hasNext()) {
        final PendingTransaction highestPriorityPendingTransaction = prioritizedTransactions.next();
        final AccountTransactionOrder accountTransactionOrder =
            accountTransactions.computeIfAbsent(
                highestPriorityPendingTransaction.getSender(), this::createSenderTransactionOrder);

        for (final PendingTransaction transactionToProcess :
            accountTransactionOrder.transactionsToProcess(highestPriorityPendingTransaction)) {

          candidateTxs.add(transactionToProcess);
        }
      }
    }

    final var selectionResults = selector.evaluatePendingTransactions(candidateTxs);

    // results are processed asynchronously, and the result of a tx whose evaluation is still
    // running after a timeout or a cancellation, only once it completes
    selectionResults.forEach(
        (pendingTransaction, futureResult) ->
            futureResult
                .thenAcceptAsync(
                    result -> processSelectionResult(pendingTransaction, result),
                    ethScheduler::executeServiceTask)
                .exceptionally(
                    throwable -> {
                      LOG.warn(
                          "Selection result of transaction {} not processed",
                          pendingTransaction.getHash(),
                          throwable);
                      return null;
                    }));
  }

  private void processSelectionResult(
      final PendingTransaction pendingTransaction, final TransactionSelectionResult result) {
    if (result.discard()) {
      synchronized (lock) {
        removeTransaction(pendingTransaction, INVALID);
      }
      logDiscardedTransaction(pendingTransaction, result);
    } else if (result.penalize()) {
      penalizeTransaction(pendingTransaction, result);
    }
  }

  /**
   * A transaction whose selection result asks for it to be penalized (e.g. because its execution
   * did not complete in the allotted time) is moved to the back of the selection order so it
   * doesn't semi-permanently block newer, smaller transactions from being selected. If it is never
   * successfully selected it is eventually removed when the TX pool retention period expires.
   *
   * @param pendingTransaction the evaluated transaction
   * @param result the reason why it was not selected
   */
  private void penalizeTransaction(
      final PendingTransaction pendingTransaction, final TransactionSelectionResult result) {
    synchronized (lock) {
      // the tx could have been removed or replaced while the selection was running
      if (!pendingTransaction.equals(pendingTransactions.get(pendingTransaction.getHash()))) {
        return;
      }
      // the score is part of the prioritization order, so the tx must be removed from the
      // ordered structures before it is changed, and re-inserted afterwards
      removePrioritizedTransaction(pendingTransaction);
      pendingTransaction.decrementScore();
      prioritizeTransaction(pendingTransaction);
    }
    LOG.atDebug()
        .setMessage("Transaction {} penalized by block selection with result {}, new score {}")
        .addArgument(pendingTransaction::getHash)
        .addArgument(result)
        .addArgument(pendingTransaction::getScore)
        .log();
  }

  private void logDiscardedTransaction(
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

  private AccountTransactionOrder createSenderTransactionOrder(final Address address) {
    return new AccountTransactionOrder(
        transactionsBySender.get(address).streamPendingTransactionsBeforeGap());
  }

  private TransactionAddedResult addTransactionForSenderAndNonce(
      final PendingTransaction pendingTransaction, final Optional<Account> maybeSenderAccount) {

    PendingTransactionsForSender pendingTxsForSender =
        transactionsBySender.computeIfAbsent(
            pendingTransaction.getSender(),
            address -> new PendingTransactionsForSender(maybeSenderAccount));

    PendingTransaction existingPendingTx =
        pendingTxsForSender.getPendingTransactionForNonce(pendingTransaction.getNonce());

    final Optional<PendingTransaction> maybeReplacedPendingTransaction;
    if (existingPendingTx != null) {
      if (!transactionReplacementHandler.shouldReplace(
          existingPendingTx, pendingTransaction, chainHeadHeaderSupplier.get())) {
        LOG.atTrace()
            .setMessage("Reject underpriced transaction replacement {}")
            .addArgument(pendingTransaction::toTraceLog)
            .log();
        return REJECTED_UNDERPRICED_REPLACEMENT;
      }
      LOG.atTrace()
          .setMessage("Replace existing transaction {}, with new transaction {}")
          .addArgument(existingPendingTx::toTraceLog)
          .addArgument(pendingTransaction::toTraceLog)
          .log();
      maybeReplacedPendingTransaction = Optional.of(existingPendingTx);
    } else {
      maybeReplacedPendingTransaction = Optional.empty();
    }

    pendingTxsForSender.updateSenderAccount(maybeSenderAccount);
    pendingTxsForSender.trackPendingTransaction(pendingTransaction);
    LOG.atTrace()
        .setMessage("Tracked transaction by sender {}")
        .addArgument(pendingTxsForSender::toTraceLog)
        .log();
    maybeReplacedPendingTransaction.ifPresent(ptx -> removeTransaction(ptx, REPLACED));
    return ADDED;
  }

  private void removePendingTransactionBySenderAndNonce(
      final PendingTransaction pendingTransaction) {
    final Transaction transaction = pendingTransaction.getTransaction();
    Optional.ofNullable(transactionsBySender.get(transaction.getSender()))
        .ifPresent(
            pendingTxsForSender -> {
              pendingTxsForSender.removeTrackedPendingTransaction(pendingTransaction);
              if (pendingTxsForSender.transactionCount() == 0) {
                LOG.trace(
                    "Removing sender {} from transactionBySender since no more tracked transactions",
                    transaction.getSender());
                transactionsBySender.remove(transaction.getSender());
              } else {
                LOG.atTrace()
                    .setMessage("Tracked transaction by sender {} after the removal of {}")
                    .addArgument(pendingTxsForSender::toTraceLog)
                    .addArgument(transaction::toTraceLog)
                    .log();
              }
            });
  }

  @Override
  public long maxSize() {
    return poolConfig.getTxPoolMaxSize();
  }

  @Override
  public int size() {
    return pendingTransactions.size();
  }

  @Override
  public boolean containsTransaction(final Transaction transaction) {
    return pendingTransactions.containsKey(transaction.getHash());
  }

  @Override
  public Optional<Transaction> getTransactionByHash(final Hash transactionHash) {
    return Optional.ofNullable(pendingTransactions.get(transactionHash))
        .map(PendingTransaction::getTransaction);
  }

  @Override
  public Optional<Transaction> getTransactionByPayloadHash(final Hash payloadHash) {
    final PendingTransaction frameTx = frameTransactionsByPayloadHash.get(payloadHash);
    if (frameTx != null) {
      return Optional.of(frameTx.getTransaction());
    }
    return getTransactionByHash(payloadHash)
        .filter(transaction -> !transaction.getType().supportsFrames());
  }

  private void indexByPayloadHash(final PendingTransaction addedTx) {
    if (addedTx.getTransaction().getType().supportsFrames()) {
      frameTransactionsByPayloadHash.put(addedTx.getTransaction().getPayloadHash(), addedTx);
    }
  }

  private void unindexByPayloadHash(final PendingTransaction removedTx) {
    if (removedTx.getTransaction().getType().supportsFrames()) {
      frameTransactionsByPayloadHash.remove(removedTx.getTransaction().getPayloadHash());
    }
  }

  @Override
  public List<PendingTransaction> getPendingTransactions() {
    return new ArrayList<>(pendingTransactions.values());
  }

  @Override
  public SenderPendingTransactionsData getPendingTransactionsFor(final Address sender) {
    final PendingTransactionsForSender pendingTransactionsForSender =
        transactionsBySender.get(sender);
    if (pendingTransactionsForSender == null) {
      return SenderPendingTransactionsData.empty(sender);
    }

    return new SenderPendingTransactionsData(
        sender,
        pendingTransactionsForSender.maybeCurrentNonce().orElse(0),
        pendingTransactionsForSender.getPendingTransactions());
  }

  @Override
  public Map<Address, SenderPendingTransactionsData> getPendingTransactionsBySender() {
    return transactionsBySender.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                entry ->
                    new SenderPendingTransactionsData(
                        entry.getKey(),
                        entry.getValue().maybeCurrentNonce().orElse(0),
                        entry.getValue().getPendingTransactions())));
  }

  @Override
  public OptionalLong getNextNonceForSender(final Address sender) {
    final PendingTransactionsForSender pendingTransactionsForSender =
        transactionsBySender.get(sender);
    return pendingTransactionsForSender == null
        ? OptionalLong.empty()
        : pendingTransactionsForSender.maybeNextNonce();
  }

  private void removeTransaction(final Transaction transaction, final boolean addedToBlock) {
    synchronized (lock) {
      final PendingTransaction removedPendingTx = pendingTransactions.remove(transaction.getHash());
      if (removedPendingTx != null) {
        unindexByPayloadHash(removedPendingTx);
        removePrioritizedTransaction(removedPendingTx);
        removePendingTransactionBySenderAndNonce(removedPendingTx);
        incrementTransactionRemovedCounter(
            removedPendingTx.isReceivedFromLocalSource(), addedToBlock);
        if (removedPendingTx.getTransaction().getBlobsWithCommitments().isPresent()
            && addedToBlock) {
          this.blobCache.cacheBlobs(removedPendingTx.getTransaction());
        }
      }
    }
  }

  protected abstract void removePrioritizedTransaction(PendingTransaction removedPendingTx);

  protected abstract Iterator<PendingTransaction> prioritizedTransactions();

  protected abstract void prioritizeTransaction(final PendingTransaction pendingTransaction);

  private TransactionAddedResult internalAddTransaction(
      final PendingTransaction pendingTransaction, final Optional<Account> maybeSenderAccount) {
    final Transaction transaction = pendingTransaction.getTransaction();
    synchronized (lock) {
      if (pendingTransactions.containsKey(pendingTransaction.getHash())) {
        LOG.atTrace()
            .setMessage("Already known transaction {}")
            .addArgument(pendingTransaction::toTraceLog)
            .log();
        return ALREADY_KNOWN;
      }

      if (transaction.getNonce() - maybeSenderAccount.map(AccountState::getNonce).orElse(0L)
          >= poolConfig.getTxPoolMaxFutureTransactionByAccount()) {
        LOG.atTrace()
            .setMessage(
                "Transaction {} not added because nonce too far in the future for sender {}")
            .addArgument(transaction::toTraceLog)
            .addArgument(
                () ->
                    maybeSenderAccount
                        .map(Account::getAddress)
                        .map(Address::toString)
                        .orElse("unknown"))
            .log();
        return NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
      }

      final TransactionAddedResult transactionAddedStatus =
          addTransactionForSenderAndNonce(pendingTransaction, maybeSenderAccount);

      if (!transactionAddedStatus.equals(ADDED)) {
        return transactionAddedStatus;
      }

      pendingTransactions.put(pendingTransaction.getHash(), pendingTransaction);
      indexByPayloadHash(pendingTransaction);
      prioritizeTransaction(pendingTransaction);
      // notify while holding the lock and before evicting, since the eviction could drop the added
      // tx itself, so that the events are notified in the order they happen
      eventEmitter.notifyPendingTransactionAdded(pendingTransaction);

      if (pendingTransactions.size() > poolConfig.getTxPoolMaxSize()) {
        evictLessPriorityTransactions();
      }
    }
    return ADDED;
  }

  protected abstract PendingTransaction getLeastPriorityTransaction();

  private void evictLessPriorityTransactions() {
    final PendingTransaction leastPriorityTx = getLeastPriorityTransaction();
    // evict all txs for the sender with nonce >= the least priority one to avoid gaps
    final var pendingTxsForSender = transactionsBySender.get(leastPriorityTx.getSender());
    final var txsToEvict = pendingTxsForSender.getPendingTransactions(leastPriorityTx.getNonce());

    // remove backward to avoid gaps
    for (int i = txsToEvict.size() - 1; i >= 0; i--) {
      removeTransaction(txsToEvict.get(i), EVICTED);
    }
  }

  @Override
  public String logStats() {
    return "Pending " + pendingTransactions.size();
  }

  @Override
  public Status getStatus() {
    long pendingCount = 0;
    long queuedCount = 0;
    synchronized (lock) {
      for (final PendingTransactionsForSender pendingTxsForSender : transactionsBySender.values()) {
        final Status accountStatus = pendingTxsForSender.getStatus();
        pendingCount += accountStatus.pendingCount();
        queuedCount += accountStatus.queuedCount();
      }
    }
    return new Status(pendingCount, queuedCount);
  }

  @Override
  public String toTraceLog() {
    synchronized (lock) {
      StringBuilder sb =
          new StringBuilder(
              "Prioritized transactions { "
                  + StreamSupport.stream(
                          Spliterators.spliteratorUnknownSize(
                              prioritizedTransactions(), Spliterator.ORDERED),
                          false)
                      .map(PendingTransaction::toTraceLog)
                      .collect(Collectors.joining("; "))
                  + " }");

      return sb.toString();
    }
  }

  /**
   * @param transaction to restore blobs onto
   * @return an optional copy of the supplied transaction, but with the BlobsWithCommitments
   *     restored. If none could be restored, empty.
   */
  @Override
  public Optional<Transaction> restoreBlob(final Transaction transaction) {
    return blobCache.restoreBlob(transaction);
  }
}
