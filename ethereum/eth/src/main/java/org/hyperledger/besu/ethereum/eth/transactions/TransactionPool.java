/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction.MAX_SCORE;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolStructuredLogUtils.logInvalid;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolStructuredLogUtils.logStart;
import static org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolStructuredLogUtils.logStop;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.CHAIN_HEAD_NOT_AVAILABLE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.CHAIN_HEAD_WORLD_STATE_NOT_AVAILABLE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.EXCEEDS_MAX_TX_BYTES;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.INTERNAL_ERROR;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TRANSACTION_ALREADY_KNOWN;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.chain.BlockAddedObserver;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.CodeDelegationListLimit;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.kzg.BlobProofBundle;
import org.hyperledger.besu.ethereum.core.kzg.CKZG4844Helper;
import org.hyperledger.besu.ethereum.core.kzg.CellsWithMask;
import org.hyperledger.besu.ethereum.core.kzg.KZGProof;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.transactionpool.TransactionPoolPreProcessor;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.plugin.data.AddedBlockContext.EventType;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multimaps;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Maintains the set of pending transactions received from JSON-RPC or other nodes. Transactions are
 * removed automatically when they are included in a block on the canonical chain and re-added if a
 * re-org removes them from the canonical chain again.
 *
 * <p>This class is safe for use across multiple threads.
 */
public class TransactionPool implements BlockAddedObserver {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionPool.class);
  private final Supplier<PendingTransactions> pendingTransactionsSupplier;
  private final BlobCache cacheForBlobsOfTransactionsAddedToABlock;
  private volatile PendingTransactions pendingTransactions = new DisabledPendingTransactions();
  // only for the pools that require it, it is an attack mitigation for the pools that are exposed
  // to untrusted senders, and it is not applied to the ones that are not, as the gas-free ones
  private volatile Optional<DelegationLimits> delegationLimits = Optional.empty();
  private final ProtocolSchedule protocolSchedule;
  private final ProtocolContext protocolContext;
  private final EthContext ethContext;
  private final TransactionBroadcaster transactionBroadcaster;
  private final TransactionPoolMetrics metrics;
  private final TransactionPoolConfiguration configuration;
  private final AtomicBoolean isPoolEnabled = new AtomicBoolean(false);
  private final Object enableDisableLock = new Object();
  private final TransactionEventNotifier eventNotifier;
  private volatile OptionalLong subscribeConnectId = OptionalLong.empty();
  private final SaveRestoreManager saveRestoreManager = new SaveRestoreManager();
  private final Set<Address> localSenders = ConcurrentHashMap.newKeySet();
  private final EthScheduler.OrderedProcessor<Runnable> blockAddedEventOrderedProcessor;
  private final ListMultimap<VersionedHash, BlobProofBundle> mapOfBlobsInTransactionPool =
      Multimaps.synchronizedListMultimap(
          Multimaps.newListMultimap(new HashMap<>(), () -> new ArrayList<>(1)));
  private final AtomicReference<Bytes> blobCustodyColumns = new AtomicReference<>();

  public TransactionPool(
      final Supplier<PendingTransactions> pendingTransactionsSupplier,
      final ProtocolSchedule protocolSchedule,
      final ProtocolContext protocolContext,
      final TransactionBroadcaster transactionBroadcaster,
      final EthContext ethContext,
      final TransactionPoolMetrics metrics,
      final TransactionPoolConfiguration configuration,
      final BlobCache blobCache,
      final TransactionEventNotifier eventNotifier) {
    this.pendingTransactionsSupplier = pendingTransactionsSupplier;
    this.protocolSchedule = protocolSchedule;
    this.protocolContext = protocolContext;
    this.ethContext = ethContext;
    this.transactionBroadcaster = transactionBroadcaster;
    this.metrics = metrics;
    this.configuration = configuration;
    this.blockAddedEventOrderedProcessor =
        ethContext.getScheduler().createOrderedProcessor(Runnable::run);
    this.cacheForBlobsOfTransactionsAddedToABlock = blobCache;
    this.eventNotifier = eventNotifier;
    initializeBlobMetrics();
    eventNotifier.subscribePendingTransactionAdded(this::mapBlobsOnTransactionAdded);
    eventNotifier.subscribePendingTransactionDropped(
        (transaction, _) -> unmapBlobsOnTransactionDropped(transaction));
    eventNotifier.subscribePendingTransactionDropped(transactionBroadcaster);
  }

  @VisibleForTesting
  void handleConnect(final EthPeer peer) {
    transactionBroadcaster.relayTransactionPoolTo(
        peer, pendingTransactions.getPendingTransactions());
  }

  public ValidationResult<TransactionInvalidReason> addTransactionViaApi(
      final Transaction transaction) {

    final boolean hasPriority = isPriorityTransaction(transaction, true);
    final AdditionOutcome outcome;
    try {
      outcome = addTransaction(transaction, true, hasPriority, MAX_SCORE);
    } catch (final RuntimeException e) {
      LOG.warn(
          "Unexpected error validating transaction {}, treating as invalid",
          transaction.getHash(),
          e);
      final ValidationResult<TransactionInvalidReason> result =
          ValidationResult.invalid(
              INTERNAL_ERROR, "unexpected error during validation: " + e.getMessage());
      metrics.incrementRejected(true, hasPriority, result.getInvalidReason(), "txpool");
      logInvalid(transaction, result, true, hasPriority);
      return result;
    }
    final var result = outcome.result();
    if (result.isValid()) {
      localSenders.add(transaction.getSender());
      // broadcast the pooled representation, not the submitted one: they can differ (see
      // AdditionOutcome) and peers must be announced the transaction we will actually serve.
      transactionBroadcaster.onTransactionsAdded(List.of(outcome.pooledTransaction()));
    } else {
      logInvalid(transaction, result, true, hasPriority);
    }
    return result;
  }

  public Map<Hash, ValidationResult<TransactionInvalidReason>> addRemoteTransactions(
      final Collection<Transaction> transactions) {
    final long started = System.nanoTime();
    final int initialCount = transactions.size();
    final List<Transaction> addedTransactions = new ArrayList<>(initialCount);
    LOG.trace("Adding {} remote transactions", initialCount);

    // recover and cache tx sender:
    var txStream = transactions.stream().filter(TransactionPool::hasRecoverableSender);

    final var validationResults =
        sortedBySenderAndNonce(txStream)
            .collect(
                Collectors.toMap(
                    Transaction::getHash,
                    transaction -> {
                      final boolean hasPriority = isPriorityTransaction(transaction, false);
                      ValidationResult<TransactionInvalidReason> result;
                      try {
                        final var outcome =
                            addTransaction(transaction, false, hasPriority, MAX_SCORE);
                        result = outcome.result();
                        if (result.isValid()) {
                          addedTransactions.add(outcome.pooledTransaction());
                          return result;
                        }
                      } catch (final RuntimeException e) {
                        LOG.warn(
                            "Unexpected error validating transaction {}, treating as invalid",
                            transaction.getHash(),
                            e);
                        result =
                            ValidationResult.invalid(
                                INTERNAL_ERROR,
                                "unexpected error during validation: " + e.getMessage());
                        metrics.incrementRejected(
                            false, hasPriority, result.getInvalidReason(), "txpool");
                      }
                      logInvalid(transaction, result, false, hasPriority);
                      return result;
                    },
                    (transaction1, transaction2) -> transaction1));

    if (isEnabled()) {
      TransactionPoolStructuredLogUtils.logStats(pendingTransactions);
    }

    LOG.atTrace()
        .setMessage("Added {} transactions to the pool in {}, {} not added, current pool stats {}")
        .addArgument(addedTransactions::size)
        .addArgument(() -> Duration.ofNanos(System.nanoTime() - started))
        .addArgument(() -> initialCount - addedTransactions.size())
        .addArgument(pendingTransactions::logStats)
        .log();

    if (!addedTransactions.isEmpty()) {
      transactionBroadcaster.onTransactionsAdded(addedTransactions);
    }
    return validationResults;
  }

  /**
   * The outcome of an attempt to add a transaction to the pool: the validation result, plus the
   * transaction as it was actually pooled.
   *
   * <p>The pooled transaction is not always the one that was submitted: fork specific
   * pre-processing may rewrite it. EIP-7594 (Osaka) upgrades a locally submitted blob transaction
   * from the version 0 to the version 1 network wrapper, which changes its pooled encoding, and
   * therefore its size, without changing its hash. Callers must broadcast and announce the pooled
   * transaction, because that is the one {@code GetPooledTransactions} will serve, and the size in
   * a {@code NewPooledTransactionHashes} announcement has to match it.
   *
   * @param result the validation result
   * @param pooledTransaction the transaction as pooled, which is the submitted transaction when no
   *     pre-processing applied, or when the transaction was not added at all
   */
  private record AdditionOutcome(
      ValidationResult<TransactionInvalidReason> result, Transaction pooledTransaction) {}

  private AdditionOutcome addTransaction(
      final Transaction baseTransaction,
      final boolean isLocal,
      final boolean hasPriority,
      final byte score) {

    if (pendingTransactions.containsTransaction(baseTransaction)) {
      LOG.atTrace()
          .setMessage("Discard already present transaction {}")
          .addArgument(baseTransaction::toTraceLog)
          .log();
      // We already have this transaction, don't even validate it.
      metrics.incrementRejected(isLocal, hasPriority, TRANSACTION_ALREADY_KNOWN, "txpool");
      return new AdditionOutcome(
          ValidationResult.invalid(TRANSACTION_ALREADY_KNOWN), baseTransaction);
    }

    // Apply any necessary fork related pre-processing before submitting the transaction to the pool
    Transaction transaction =
        getTransactionPoolPreProcessor()
            .map(preProcessor -> preProcessor.prepareTransaction(baseTransaction, isLocal))
            .orElse(baseTransaction);

    final ValidationResultAndAccount validationResult =
        validateTransaction(transaction, isLocal, hasPriority);

    if (validationResult.result.isValid()) {
      // recovering the authorities of the code delegations is expensive, and the result is cached
      // in
      // the transaction, so do it now, before the pool lock is taken to add the transaction
      transaction
          .getCodeDelegationList()
          .ifPresent(codeDelegations -> codeDelegations.forEach(CodeDelegation::authorizer));

      final PendingTransaction pendingTransaction =
          PendingTransaction.newPendingTransaction(transaction, isLocal, hasPriority, score);
      final Optional<DelegationLimits> limits = delegationLimits;
      final TransactionAddedResult status =
          limits.isPresent()
              ? limits
                  .get()
                  .addTransaction(
                      pendingTransaction,
                      validationResult.maybeAccount,
                      validationResult.chainHeadHash)
              : pendingTransactions.addTransaction(
                  pendingTransaction, validationResult.maybeAccount);
      if (status.isSuccess()) {
        LOG.atTrace()
            .setMessage("Added {} transaction {}")
            .addArgument(() -> isLocal ? "local" : "remote")
            .addArgument(transaction::toTraceLog)
            .log();
      } else {
        final var rejectReason =
            status
                .maybeInvalidReason()
                .orElseGet(
                    () -> {
                      LOG.warn("Missing invalid reason for status {}", status);
                      return INTERNAL_ERROR;
                    });
        LOG.atTrace()
            .setMessage("Transaction {} rejected reason {}")
            .addArgument(transaction::toTraceLog)
            .addArgument(rejectReason)
            .log();
        metrics.incrementRejected(isLocal, hasPriority, rejectReason, "txpool");
        return new AdditionOutcome(ValidationResult.invalid(rejectReason), transaction);
      }
    } else {
      LOG.atTrace()
          .setMessage("Discard invalid transaction {}, reason {}, because {}")
          .addArgument(transaction::toTraceLog)
          .addArgument(validationResult.result::getInvalidReason)
          .addArgument(validationResult.result::getErrorMessage)
          .log();
      metrics.incrementRejected(
          isLocal, hasPriority, validationResult.result.getInvalidReason(), "txpool");
    }

    return new AdditionOutcome(validationResult.result, transaction);
  }

  private boolean isMaxGasPriceBelowConfiguredMinGasPrice(final Transaction transaction) {
    return transaction.getMaxGasPrice().lessThan(configuration.getMinGasPrice());
  }

  private Stream<Transaction> sortedBySenderAndNonce(final Stream<Transaction> transactions) {
    return transactions.sorted(
        Comparator.comparing((Transaction tx) -> tx.getSender().getBytes())
            .thenComparing(Transaction::getNonce));
  }

  private boolean isPriorityTransaction(final Transaction transaction, final boolean isLocal) {
    if (isLocal && !configuration.getNoLocalPriority()) {
      // unless no-local-priority option is specified, senders of local sent txs are prioritized
      return true;
    }
    // otherwise check if the sender belongs to the priority list, an unrecoverable sender is left
    // to the transaction validator to reject
    return hasRecoverableSender(transaction)
        && configuration.getPrioritySenders().contains(transaction.getSender());
  }

  private static boolean hasRecoverableSender(final Transaction transaction) {
    try {
      transaction.getSender();
      return true;
    } catch (final IllegalArgumentException | IllegalStateException e) {
      return false;
    }
  }

  public long subscribePendingTransactions(final PendingTransactionAddedListener listener) {
    return eventNotifier.subscribePendingTransactionAdded(listener);
  }

  public long subscribePendingTransactionsAsync(final PendingTransactionAddedListener listener) {
    return eventNotifier.subscribePendingTransactionAddedAsync(listener);
  }

  public long subscribePendingTransactionsAsync(
      final PendingTransactionAddedListener listener, final String listenerName) {
    return eventNotifier.subscribePendingTransactionAddedAsync(listener, listenerName);
  }

  public void unsubscribePendingTransactions(final long id) {
    eventNotifier.unsubscribePendingTransactionAdded(id);
  }

  public long subscribeDroppedTransactions(final PendingTransactionDroppedListener listener) {
    return eventNotifier.subscribePendingTransactionDropped(listener);
  }

  public long subscribeDroppedTransactionsAsync(final PendingTransactionDroppedListener listener) {
    return eventNotifier.subscribePendingTransactionDroppedAsync(listener);
  }

  public long subscribeDroppedTransactionsAsync(
      final PendingTransactionDroppedListener listener, final String listenerName) {
    return eventNotifier.subscribePendingTransactionDroppedAsync(listener, listenerName);
  }

  public void unsubscribeDroppedTransactions(final long id) {
    eventNotifier.unsubscribePendingTransactionDropped(id);
  }

  @Override
  public void onBlockAdded(final BlockAddedEvent event) {
    if (isPoolEnabled.get()) {
      if (event.getEventType().equals(EventType.HEAD_ADVANCED)
          || event.getEventType().equals(EventType.CHAIN_REORG)) {

        blockAddedEventOrderedProcessor.submit(() -> processBlockAddedEvent(event));
      }
    }
  }

  /**
   * Block added events are applied to the pool asynchronously, so right after a block is imported
   * the pool can still contain the transactions it confirmed. The action runs once every block
   * added event received so far has been applied, so pool reads inside it reflect those blocks.
   *
   * @param action the action to run after the pending block added events
   */
  public void runAfterBlockAddedEventsProcessed(final Runnable action) {
    blockAddedEventOrderedProcessor.submit(
        () -> {
          try {
            action.run();
          } catch (final Throwable t) {
            LOG.warn("Failed to run post-block-added action", t);
          }
        });
  }

  private void processBlockAddedEvent(final BlockAddedEvent e) {
    final long started = System.currentTimeMillis();
    final FeeMarket feeMarket = protocolSchedule.getByBlockHeader(e.getHeader()).getFeeMarket();
    if (e.isDeepChainReorg()) {
      manageDeepChainReorg(e, feeMarket);
    } else {
      pendingTransactions.manageBlockAdded(
          e.getHeader(), e.getAddedTransactions(), e.getRemovedTransactions(), feeMarket);
      delegationLimits.ifPresent(
          limits -> limits.blockAdded(e.getHeader(), e.getAddedTransactions()));
    }

    reAddTransactions(e.getRemovedTransactions());
    LOG.atTrace()
        .setMessage("Block added event {} processed in {}ms")
        .addArgument(e)
        .addArgument(() -> System.currentTimeMillis() - started)
        .log();
  }

  private void manageDeepChainReorg(final BlockAddedEvent e, final FeeMarket feeMarket) {
    final Set<Address> senders = pendingTransactions.getSenders();
    final Optional<Map<Address, Long>> maybeSenderNonces = senderNoncesAt(e.getHeader(), senders);
    if (maybeSenderNonces.isPresent()) {
      pendingTransactions.manageDeepChainReorg(e.getHeader(), maybeSenderNonces.get(), feeMarket);
    } else {
      pendingTransactions.manageBlockAdded(
          e.getHeader(), e.getAddedTransactions(), e.getRemovedTransactions(), feeMarket);
    }

    delegationLimits.ifPresent(limits -> limits.deepChainReorg(e.getHeader(), senders));
  }

  /**
   * Reads the nonces at a block of the senders with pending transactions.
   *
   * @param blockHeader the block to read the nonces at
   * @param senders the senders with pending transactions
   * @return the nonces, or empty if the world state at the block can not be read
   */
  private Optional<Map<Address, Long>> senderNoncesAt(
      final BlockHeader blockHeader, final Set<Address> senders) {
    try {
      final var maybeWorldState =
          protocolContext
              .getWorldStateArchive()
              .getWorldState(withBlockHeaderAndNoUpdateNodeHead(blockHeader));
      if (maybeWorldState.isEmpty()) {
        LOG.atDebug()
            .setMessage(
                "World state at {} unavailable, only the transactions of the new head are confirmed")
            .addArgument(blockHeader::toLogString)
            .log();
        return Optional.empty();
      }

      try (final var worldState = maybeWorldState.get()) {
        final Map<Address, Long> senderNonces = HashMap.newHashMap(senders.size());
        for (final Address sender : senders) {
          final Account account = worldState.get(sender);
          if (account != null) {
            senderNonces.put(sender, account.getNonce());
          }
        }
        return Optional.of(senderNonces);
      }
    } catch (final Exception ex) {
      LOG.error(
          "Error reading the sender nonces at {}, only the transactions of the new head are confirmed",
          blockHeader.toLogString(),
          ex);
      return Optional.empty();
    }
  }

  private void reAddTransactions(final List<Transaction> reAddTransactions) {
    if (!reAddTransactions.isEmpty()) {
      // if adding a blob tx, and it is missing its blob, is a re-org and we should restore the blob
      // from cache.
      var txsByOrigin =
          reAddTransactions.stream()
              .map(t -> pendingTransactions.restoreBlob(t).orElse(t))
              .collect(Collectors.partitioningBy(tx -> isLocalSender(tx.getSender())));
      var reAddLocalTxs = txsByOrigin.get(true);
      var reAddRemoteTxs = txsByOrigin.get(false);
      if (!reAddLocalTxs.isEmpty()) {
        logReAddedTransactions(reAddLocalTxs, "local");
        sortedBySenderAndNonce(reAddLocalTxs.stream()).forEach(this::addTransactionViaApi);
      }
      if (!reAddRemoteTxs.isEmpty()) {
        logReAddedTransactions(reAddRemoteTxs, "remote");
        addRemoteTransactions(reAddRemoteTxs);
      }
    }
  }

  private static void logReAddedTransactions(
      final List<Transaction> reAddedTxs, final String source) {
    LOG.atTrace()
        .setMessage("Re-adding {} {} transactions from a block event: {}")
        .addArgument(reAddedTxs::size)
        .addArgument(source)
        .addArgument(
            () ->
                reAddedTxs.stream().map(Transaction::toTraceLog).collect(Collectors.joining("; ")))
        .log();
  }

  /**
   * The longest EIP-7702 authorization list a transaction received from a peer can carry and still
   * be valid. Peer messages are decoded against this limit, so a list that can never be valid is
   * refused, and the peer disconnected, before any of its entries is decoded.
   *
   * <p>The limit follows the gas rules of the fork at the chain head, the fork this pool validates
   * against, so a repricing of authorizations moves it. The next scheduled fork is allowed too, so
   * that around a fork transition a transaction valid under the new rules is never refused.
   *
   * @return the limit for transactions received now
   */
  public CodeDelegationListLimit codeDelegationListLimit() {
    final BlockHeader chainHead = protocolContext.getBlockchain().getChainHeadHeader();
    final long blockGasLimit = chainHead.getGasLimit();
    final CodeDelegationListLimit current =
        codeDelegationListLimit(protocolSchedule.getByBlockHeader(chainHead), blockGasLimit);
    return protocolSchedule
        .getNextProtocolSpec(chainHead.getTimestamp())
        .map(next -> current.or(codeDelegationListLimit(next.spec(), blockGasLimit)))
        .orElse(current);
  }

  private static CodeDelegationListLimit codeDelegationListLimit(
      final ProtocolSpec protocolSpec, final long blockGasLimit) {
    return CodeDelegationListLimit.forFork(
        protocolSpec.getGasCalculator(), protocolSpec.getGasLimitCalculator(), blockGasLimit);
  }

  private TransactionValidator getTransactionValidator() {
    return protocolSchedule
        .getByBlockHeader(protocolContext.getBlockchain().getChainHeadHeader())
        .getTransactionValidatorFactory()
        .get();
  }

  private Optional<TransactionPoolPreProcessor> getTransactionPoolPreProcessor() {
    return protocolSchedule
        .getByBlockHeader(protocolContext.getBlockchain().getChainHeadHeader())
        .getTransactionPoolPreProcessor();
  }

  /**
   * Whether a remote frame transaction that passes the checks reading no state has a claim that a
   * protocol verifier of the chain head rejects.
   *
   * @param transactions the transactions to check, in order, up to the first such claim
   * @return true if one of them has such a claim
   */
  public boolean hasFalseClaim(final Collection<Transaction> transactions) {
    final BlockHeader chainHeadBlockHeader = getChainHeadBlockHeader().orElse(null);
    if (chainHeadBlockHeader == null) {
      return false;
    }
    final ProtocolSpec chainHeadSpec = protocolSchedule.getByBlockHeader(chainHeadBlockHeader);
    return transactions.stream()
        .filter(transaction -> transaction.getType().supportsFrames())
        .anyMatch(transaction -> hasFalseClaim(transaction, chainHeadBlockHeader, chainHeadSpec));
  }

  private boolean hasFalseClaim(
      final Transaction transaction,
      final BlockHeader chainHeadBlockHeader,
      final ProtocolSpec chainHeadSpec) {
    try {
      final ValidationResult<TransactionInvalidReason> result =
          validateWithoutState(
              transaction,
              false,
              isPriorityTransaction(transaction, false),
              chainHeadBlockHeader,
              chainHeadSpec);
      return !result.isValid()
          && result.getInvalidReason() == TransactionInvalidReason.FRAME_VERIFICATION_FAILED;
    } catch (final RuntimeException e) {
      // The pool reports the error when it adds the transaction.
      return false;
    }
  }

  // The verifier gas of a frame transaction's proofs if this pool verified them to hold, else 0.
  long verifiedProofGas(final Transaction transaction) {
    return getChainHeadBlockHeader()
        .map(protocolSchedule::getByBlockHeader)
        .filter(spec -> transaction.proofsHoldUnder(spec.getPrecompileContractRegistry()))
        .map(unused -> FrameTransactionPoolPolicy.proofGas(transaction))
        .orElse(0L);
  }

  private ValidationResultAndAccount validateTransaction(
      final Transaction transaction, final boolean isLocal, final boolean hasPriority) {

    final BlockHeader chainHeadBlockHeader = getChainHeadBlockHeader().orElse(null);
    if (chainHeadBlockHeader == null) {
      LOG.atWarn()
          .setMessage("rejecting transaction {} due to chain head not available yet")
          .addArgument(transaction::getHash)
          .log();
      return ValidationResultAndAccount.invalid(CHAIN_HEAD_NOT_AVAILABLE);
    }

    final ProtocolSpec chainHeadSpec = protocolSchedule.getByBlockHeader(chainHeadBlockHeader);
    final ValidationResult<TransactionInvalidReason> statelessResult =
        validateWithoutState(
            transaction, isLocal, hasPriority, chainHeadBlockHeader, chainHeadSpec);
    if (!statelessResult.isValid()) {
      return new ValidationResultAndAccount(statelessResult);
    }
    final boolean isFrameTransaction = transaction.getType().supportsFrames();

    // Call the transaction validator plugin
    final Optional<String> maybePluginInvalid =
        configuration
            .getTransactionPoolValidatorService()
            .createTransactionValidator()
            .validateTransaction(transaction, isLocal, hasPriority);
    if (maybePluginInvalid.isPresent()) {
      return ValidationResultAndAccount.invalid(
          TransactionInvalidReason.PLUGIN_TX_POOL_VALIDATOR, maybePluginInvalid.get());
    }

    try (final var worldState =
        protocolContext
            .getWorldStateArchive()
            .getWorldState(withBlockHeaderAndNoUpdateNodeHead(chainHeadBlockHeader))
            .orElseThrow()) {
      if (worldState instanceof BonsaiWorldState bonsaiWorldState) {
        bonsaiWorldState.disableCacheMerkleTrieLoader();
      }
      final Account senderAccount = worldState.get(transaction.getSender());
      final ValidationResult<TransactionInvalidReason> senderResult =
          getTransactionValidator()
              .validateForSender(
                  transaction, senderAccount, TransactionValidationParams.transactionPool());
      if (isFrameTransaction && senderResult.isValid()) {
        return new ValidationResultAndAccount(
            senderAccount,
            chainHeadBlockHeader.getHash(),
            checkFramePolicyAtHead(
                transaction, senderAccount, chainHeadSpec, worldState, chainHeadBlockHeader));
      }
      return new ValidationResultAndAccount(
          senderAccount, chainHeadBlockHeader.getHash(), senderResult);
    } catch (MerkleTrieException ex) {
      LOG.debug(
          "MerkleTrieException while validating transaction for sender {}",
          transaction.getSender());
      return ValidationResultAndAccount.invalid(CHAIN_HEAD_WORLD_STATE_NOT_AVAILABLE);
    } catch (Exception ex) {
      return ValidationResultAndAccount.invalid(CHAIN_HEAD_WORLD_STATE_NOT_AVAILABLE);
    }
  }

  // The checks that read no state; EIP-8141 verifies the claims last, before any state is read.
  private ValidationResult<TransactionInvalidReason> validateWithoutState(
      final Transaction transaction,
      final boolean isLocal,
      final boolean hasPriority,
      final BlockHeader chainHeadBlockHeader,
      final ProtocolSpec chainHeadSpec) {
    final int txSizeForBlockInclusion = transaction.getSizeForBlockInclusion();
    if (txSizeForBlockInclusion > configuration.getTxPoolMaxTxBytes()) {
      LOG.atDebug()
          .setMessage("rejecting transaction {} with {} bytes > max tx bytes of {}")
          .addArgument(transaction::getHash)
          .addArgument(txSizeForBlockInclusion)
          .addArgument(configuration::getTxPoolMaxTxBytes)
          .log();
      return ValidationResult.invalid(EXCEEDS_MAX_TX_BYTES);
    }

    final boolean isFrameTransaction = transaction.getType().supportsFrames();
    if (isFrameTransaction) {
      final ValidationResult<TransactionInvalidReason> policyResult =
          FrameTransactionPoolPolicy.checkStatic(
              transaction,
              configuration.getTxPoolImplementation(),
              chainHeadSpec.getGasCalculator(),
              chainHeadBlockHeader.getTimestamp());
      if (!policyResult.isValid()) {
        return policyResult;
      }
    }

    final FeeMarket feeMarket = chainHeadSpec.getFeeMarket();
    final TransactionInvalidReason priceInvalidReason =
        validatePrice(transaction, isLocal, hasPriority, feeMarket);
    if (priceInvalidReason != null) {
      return ValidationResult.invalid(priceInvalidReason);
    }

    final ValidationResult<TransactionInvalidReason> basicValidationResult =
        getTransactionValidator()
            .validate(
                transaction,
                chainHeadBlockHeader.getBaseFee(),
                Optional.of(
                    Wei.ZERO), // TransactionValidationParams.transactionPool() allows underpriced
                // txs
                TransactionValidationParams.transactionPool());
    if (!basicValidationResult.isValid()) {
      return basicValidationResult;
    }

    final TransactionInvalidReason blobCountInvalidReason =
        validateBlobCountForBlockBuilding(transaction);
    if (blobCountInvalidReason != null) {
      return ValidationResult.invalid(
          blobCountInvalidReason,
          String.format("Blob transaction has too many blobs: %d", transaction.getBlobCount()));
    }

    if (isLocal
        && hasPriority
        && strictReplayProtectionShouldBeEnforcedLocally(chainHeadBlockHeader)
        && transaction.getChainIdentifier().isAbsent()) {
      // Strict replay protection is enabled but the tx is not replay-protected
      return ValidationResult.invalid(TransactionInvalidReason.REPLAY_PROTECTED_SIGNATURE_REQUIRED);
    }
    if (isFrameTransaction) {
      // A frame transaction's gas limit sums its execution and state budgets, which a block
      // bounds separately.
      if (!chainHeadSpec
          .getBlockGasAccountingStrategy()
          .hasBlockCapacity(
              transaction,
              chainHeadSpec
                  .getGasCalculator()
                  .stateGasCostCalculator()
                  .transactionExecutionGasLimit(),
              0L,
              0L,
              chainHeadBlockHeader.getGasLimit())) {
        return ValidationResult.invalid(
            TransactionInvalidReason.EXCEEDS_BLOCK_GAS_LIMIT,
            String.format(
                "Frame transaction execution or state gas reservation exceeds block gas limit of %s",
                chainHeadBlockHeader.getGasLimit()));
      }
    } else if (transaction.getGasLimit() > chainHeadBlockHeader.getGasLimit()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.EXCEEDS_BLOCK_GAS_LIMIT,
          String.format(
              "Transaction gas limit of %s exceeds block gas limit of %s",
              transaction.getGasLimit(), chainHeadBlockHeader.getGasLimit()));
    }
    if (transaction.getType().equals(TransactionType.EIP1559) && !feeMarket.implementsBaseFee()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
          "EIP-1559 transaction are not allowed yet");
    } else if (transaction.getType().equals(TransactionType.BLOB)
        && transaction.getBlobsWithCommitments().isEmpty()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_BLOBS, "Blob transaction must have at least one blob");
    }

    if (isFrameTransaction) {
      return FrameTransactionPoolPolicy.checkClaims(
          transaction, chainHeadSpec.getPrecompileContractRegistry());
    }
    return ValidationResult.valid();
  }

  // --max-blobs-per-transaction limits the pool and block building only, the transaction validator
  // applies the protocol limit
  private TransactionInvalidReason validateBlobCountForBlockBuilding(
      final Transaction transaction) {
    if (!transaction.getType().supportsBlob()) {
      return null;
    }
    final ProtocolSpec protocolSpec =
        protocolSchedule.getByBlockHeader(protocolContext.getBlockchain().getChainHeadHeader());
    final long blobGasCost =
        protocolSpec.getGasCalculator().blobGasCost(transaction.getBlobCount());
    return blobGasCost > protocolSpec.getGasLimitCalculator().blockBuilderTransactionBlobGasLimit()
        ? TransactionInvalidReason.TOTAL_BLOB_GAS_TOO_HIGH
        : null;
  }

  // EIP-8141 mempool checks that read the chain head state.
  private static ValidationResult<TransactionInvalidReason> checkFramePolicyAtHead(
      final Transaction transaction,
      final Account senderAccount,
      final ProtocolSpec chainHeadSpec,
      final MutableWorldState worldState,
      final BlockHeader chainHeadBlockHeader) {
    final ValidationResult<TransactionInvalidReason> senderResult =
        FrameTransactionPoolPolicy.checkSender(
            transaction, senderAccount, chainHeadSpec.getGasCalculator());
    if (!senderResult.isValid()) {
      return senderResult;
    }
    final ValidationResult<TransactionInvalidReason> expiryResult =
        FrameTransactionPoolPolicy.checkExpiryVerifier(transaction, worldState);
    if (!expiryResult.isValid()) {
      return expiryResult;
    }
    return FrameTransactionPoolPolicy.checkValidationPrefix(
        transaction,
        senderAccount,
        chainHeadSpec.getTransactionProcessor(),
        chainHeadSpec.getGasCalculator(),
        worldState.updater(),
        chainHeadBlockHeader);
  }

  private TransactionInvalidReason validatePrice(
      final Transaction transaction,
      final boolean isLocal,
      final boolean hasPriority,
      final FeeMarket feeMarket) {

    if (isLocal) {
      // Local (RPC) fee cap
      if (transaction.getMaxGasPrice().greaterThan(configuration.getTxFeeCap())) {
        return TransactionInvalidReason.TX_FEECAP_EXCEEDED;
      }
    } else {
      // Remote (P2P) fee cap
      if (transaction.getMaxGasPrice().greaterThan(configuration.getP2pTxFeeCap())) {
        return TransactionInvalidReason.TX_FEECAP_EXCEEDED;
      }
    }
    if (hasPriority) {
      // allow priority transactions to be below minGas as long as the gas price is above the
      // configured floor
      if (!feeMarket.satisfiesFloorTxFee(transaction)) {
        return TransactionInvalidReason.GAS_PRICE_TOO_LOW;
      }
    } else {
      if (isMaxGasPriceBelowConfiguredMinGasPrice(transaction)) {
        LOG.atTrace()
            .setMessage("Discard transaction {} below min gas price {}")
            .addArgument(transaction::toTraceLog)
            .addArgument(configuration::getMinGasPrice)
            .log();
        return TransactionInvalidReason.GAS_PRICE_TOO_LOW;
      }
    }
    return null;
  }

  private boolean strictReplayProtectionShouldBeEnforcedLocally(
      final BlockHeader chainHeadBlockHeader) {
    return configuration.getStrictTransactionReplayProtectionEnabled()
        && protocolSchedule.getChainId().isPresent()
        && transactionReplaySupportedAtBlock(chainHeadBlockHeader);
  }

  private boolean transactionReplaySupportedAtBlock(final BlockHeader blockHeader) {
    return protocolSchedule.getByBlockHeader(blockHeader).isReplayProtectionSupported();
  }

  public Optional<Transaction> getTransactionByHash(final Hash hash) {
    return pendingTransactions.getTransactionByHash(hash);
  }

  private Optional<BlockHeader> getChainHeadBlockHeader() {
    final MutableBlockchain blockchain = protocolContext.getBlockchain();

    // Optimistically get the block header for the chain head without taking a lock,
    // but revert to the safe implementation if it returns an empty optional. (It's
    // possible the chain head has been updated but the block is still being persisted
    // to storage/cache under the lock).
    return blockchain
        .getBlockHeader(blockchain.getChainHeadHash())
        .or(() -> blockchain.getBlockHeaderSafe(blockchain.getChainHeadHash()));
  }

  private boolean isLocalSender(final Address sender) {
    return localSenders.contains(sender);
  }

  public int count() {
    return pendingTransactions.size();
  }

  public TransactionPoolConfiguration getConfiguration() {
    return configuration;
  }

  public Collection<PendingTransaction> getPendingTransactions() {
    return pendingTransactions.getPendingTransactions();
  }

  /**
   * Returns all pending transactions for the given sender, sorted by nonce in ascending order.
   *
   * @param sender the sender address
   * @return transactions for the sender sorted by nonce ascending, or an empty list if none exist
   */
  public SenderPendingTransactionsData getPendingTransactionsFor(final Address sender) {
    return pendingTransactions.getPendingTransactionsFor(sender);
  }

  public Map<Address, SenderPendingTransactionsData> getPendingTransactionsBySender() {
    return pendingTransactions.getPendingTransactionsBySender();
  }

  public OptionalLong getNextNonceForSender(final Address address) {
    return pendingTransactions.getNextNonceForSender(address);
  }

  public long maxSize() {
    return pendingTransactions.maxSize();
  }

  public void evictOldTransactions() {
    pendingTransactions.evictOldTransactions();
  }

  public void selectTransactions(
      final PendingTransactions.PendingTransactionsSelector transactionSelector) {
    pendingTransactions.selectTransactions(transactionSelector);
  }

  public String logStats() {
    return pendingTransactions.logStats();
  }

  public PendingTransactions.Status getStatus() {
    return pendingTransactions.getStatus();
  }

  @VisibleForTesting
  public int trackedDelegationTransactionCount() {
    return delegationLimits.map(DelegationLimits::trackedTransactionCount).orElse(0);
  }

  @VisibleForTesting
  Class<? extends PendingTransactions> pendingTransactionsImplementation() {
    return pendingTransactions.getClass();
  }

  public interface TransactionBatchAddedListener {

    void onTransactionsAdded(Collection<Transaction> transactions);
  }

  private static class ValidationResultAndAccount {
    final ValidationResult<TransactionInvalidReason> result;
    final Optional<Account> maybeAccount;
    // the hash of the chain head that the account was read from
    final Hash chainHeadHash;

    ValidationResultAndAccount(
        final Account account,
        final Hash chainHeadHash,
        final ValidationResult<TransactionInvalidReason> result) {
      this.result = result;
      this.maybeAccount = Optional.ofNullable(account).map(DelegationLimits::detach);
      this.chainHeadHash = chainHeadHash;
    }

    ValidationResultAndAccount(final ValidationResult<TransactionInvalidReason> result) {
      this.result = result;
      this.maybeAccount = Optional.empty();
      this.chainHeadHash = null;
    }

    static ValidationResultAndAccount invalid(
        final TransactionInvalidReason reason, final String message) {
      return new ValidationResultAndAccount(ValidationResult.invalid(reason, message));
    }

    static ValidationResultAndAccount invalid(final TransactionInvalidReason reason) {
      return new ValidationResultAndAccount(ValidationResult.invalid(reason));
    }
  }

  public CompletableFuture<Void> setEnabled() {
    synchronized (enableDisableLock) {
      if (!isEnabled()) {
        logStart(configuration, getChainHeadBlockHeader());
        pendingTransactions = pendingTransactionsSupplier.get();
        delegationLimits =
            pendingTransactions.requiresDelegationLimits()
                ? Optional.of(new DelegationLimits(pendingTransactions, protocolContext))
                : Optional.empty();
        isPoolEnabled.set(true);
        subscribeConnectId =
            OptionalLong.of(ethContext.getEthPeers().subscribeConnect(this::handleConnect));
        return saveRestoreManager
            .loadFromDisk()
            .whenComplete(
                (_, t) -> {
                  if (t != null) {
                    LOG.error("Error while restoring transaction pool from disk", t);
                  }
                });
      }
      return CompletableFuture.completedFuture(null);
    }
  }

  /**
   * Disables the transaction pool.
   *
   * <p>When called, this method:
   *
   * <ul>
   *   <li>Marks the pool as disabled and unsubscribes listeners/events.
   *   <li>Clears the blob map to prevent stale or duplicate entries (blobs are restored from disk
   *       when the pool is re-enabled).
   *   <li>Persists current pending transactions to disk asynchronously.
   *   <li>Replaces the pending transactions with a disabled placeholder.
   * </ul>
   *
   * @return a {@link CompletableFuture} that completes once the save-to-disk operation finishes
   */
  public CompletableFuture<Void> setDisabled() {
    synchronized (enableDisableLock) {
      if (isEnabled()) {
        isPoolEnabled.set(false);
        subscribeConnectId.ifPresent(ethContext.getEthPeers()::unsubscribeConnect);
        // ignore any further event from the current pending transactions instance, including the
        // async notifications not yet delivered, so the blob map is not modified after clearing it
        eventNotifier.invalidateEmitters();
        mapOfBlobsInTransactionPool.clear();
        final CompletableFuture<Void> saveOperation =
            saveRestoreManager
                .saveToDisk(pendingTransactions)
                .whenComplete(
                    (_, t) -> {
                      if (t != null) {
                        LOG.error("Error while saving transaction pool to disk", t);
                      }
                    });
        pendingTransactions = new DisabledPendingTransactions();
        delegationLimits = Optional.empty();
        logStop();
        return saveOperation;
      }
      return CompletableFuture.completedFuture(null);
    }
  }

  private void mapBlobsOnTransactionAdded(final Transaction transaction) {
    final var maybeBlobsWithCommitments = transaction.getBlobsWithCommitments();
    if (maybeBlobsWithCommitments.isEmpty()) {
      return;
    }
    final List<BlobProofBundle> blobProofBundles =
        maybeBlobsWithCommitments.get().getBlobProofBundles();

    blobProofBundles.forEach(bq -> mapOfBlobsInTransactionPool.put(bq.getVersionedHash(), bq));
  }

  private void unmapBlobsOnTransactionDropped(final Transaction transaction) {
    final var maybeBlobsWithCommitments = transaction.getBlobsWithCommitments();
    if (maybeBlobsWithCommitments.isEmpty()) {
      return;
    }
    final List<BlobProofBundle> blobProofBundles =
        maybeBlobsWithCommitments.get().getBlobProofBundles();

    blobProofBundles.forEach(bq -> mapOfBlobsInTransactionPool.remove(bq.getVersionedHash(), bq));
  }

  /**
   * Retrieves a {@link BlobProofBundle} associated with the given {@link VersionedHash}. The blob
   * could be part of different transactions, and its presence in each transaction is optional. This
   * method searches the first transaction that contains a blob from the transaction pool. If no
   * such transaction exists, it checks the cache for transactions that have been added to a block.
   *
   * @param vh the {@link VersionedHash} used to locate the associated {@link BlobProofBundle}.
   * @return the {@link BlobProofBundle} if a blob is present in the transaction pool or cache,
   *     otherwise returns null.
   */
  public BlobProofBundle getBlobProofBundle(final VersionedHash vh) {
    // the same blob could be part of different txs, and blob presence is optional for each one,
    // so we try searching for the first one with a blob present
    final Optional<BlobProofBundle> maybeInPool;
    synchronized (mapOfBlobsInTransactionPool) {
      maybeInPool =
          mapOfBlobsInTransactionPool.get(vh).stream()
              .filter(b -> b.getBlob().isPresent())
              .findFirst();
    }
    return maybeInPool.orElseGet(
        () -> {
          final BlobProofBundle maybeCached = cacheForBlobsOfTransactionsAddedToABlock.get(vh);
          if (maybeCached != null && maybeCached.getBlob().isPresent()) {
            return maybeCached;
          }
          return null;
        });
  }

  /**
   * Retrieves a {@link BlobProofBundle} that matches the specified {@link VersionedHash} and holds
   * as many of the requested cells as are available. This method searches for the blob within the
   * transaction pool, and in the cache of blobs for transactions added to a block. The returned
   * bundle need not hold every requested cell: engine_getBlobsV4 answers a cell it cannot serve
   * with a null in place, so the caller has to ask the bundle which cells it holds. Only when none
   * of the requested cells is held does this return null, as for an unknown blob; an empty request
   * for a blob some transaction holds cells of returns a bundle, to answer with no cells.
   *
   * <p>Where no single transaction holds every requested cell, the cells of several are merged into
   * one bundle. That is sound because the versioned hash is the hash of the commitment, so any two
   * transactions carrying it carry the same blob, and the cell at a given index of that blob is the
   * same cell whichever transaction it came with.
   *
   * @param vh the {@link VersionedHash} used to locate the associated {@link BlobProofBundle}.
   * @param cellIndexes the indexes of the cells requested.
   * @return a {@link BlobProofBundle} holding every requested cell that is available, or null if no
   *     transaction holds any cells of the blob or none of the requested ones.
   */
  public BlobProofBundle getBlobProofBundle(
      final VersionedHash vh, final List<Integer> cellIndexes) {
    // the same blob could be part of different txs, and cells presence is optional for each one,
    // so we gather each requested cell from whichever of them holds it
    final List<BlobProofBundle> bundlesWithCells;
    synchronized (mapOfBlobsInTransactionPool) {
      bundlesWithCells =
          mapOfBlobsInTransactionPool.get(vh).stream()
              .filter(b -> b.getCellsWithMask().isPresent())
              .collect(Collectors.toCollection(ArrayList::new));
    }

    final BlobProofBundle maybeCached = cacheForBlobsOfTransactionsAddedToABlock.get(vh);
    if (maybeCached != null && maybeCached.getCellsWithMask().isPresent()) {
      bundlesWithCells.add(maybeCached);
    }

    if (bundlesWithCells.isEmpty()) {
      // nothing holds any cells of this blob
      return null;
    }

    // usually a single transaction carries the blob, so try the first bundle on its own
    final BlobProofBundle firstBundle = bundlesWithCells.getFirst();
    if (cellIndexes.stream().allMatch(firstBundle.getCellsWithMask().orElseThrow()::hasCell)) {
      return firstBundle;
    }

    // Which bundles a requested cell was found in, tracked by position: a set would deduplicate by
    // equality, and a bundle's equality now covers its cells, so every insertion would hash them.
    final boolean[] contributes = new boolean[bundlesWithCells.size()];

    // A cell no bundle holds is left out rather than failing the request: the caller answers it
    // with a null in place.
    for (final Integer cellIndex : cellIndexes) {
      for (int i = 0; i < bundlesWithCells.size(); i++) {
        if (bundlesWithCells.get(i).getCellsWithMask().orElseThrow().hasCell(cellIndex)) {
          contributes[i] = true;
          break;
        }
      }
    }

    final List<BlobProofBundle> matchingBundles =
        IntStream.range(0, bundlesWithCells.size())
            .filter(i -> contributes[i])
            .mapToObj(bundlesWithCells::get)
            .toList();

    if (matchingBundles.isEmpty()) {
      // none of the requested cells is held, which is no different from not knowing the blob
      return null;
    }

    if (matchingBundles.size() == 1) {
      return matchingBundles.getFirst();
    }

    // Merging in order keeps, at each index, the cell of the first bundle that holds it.
    final CellsWithMask mergedCells =
        matchingBundles.stream()
            .map(BlobProofBundle::getCellsWithMask)
            .map(Optional::orElseThrow)
            .reduce(CellsWithMask::merge)
            .orElseThrow();

    // A partial bundle's proofs are verified only where it holds the cell, so each proof has to
    // come from the same bundle as the cell at its index. Where no bundle holds the cell there is
    // nothing for the proof to vouch for, and any bundle's will do.
    final List<KZGProof> proofs = new ArrayList<>(CKZG4844Helper.CELL_PROOFS_PER_BLOB);
    for (int index = 0; index < CKZG4844Helper.CELL_PROOFS_PER_BLOB; index++) {
      final int cellIndex = index;
      final BlobProofBundle supplier =
          matchingBundles.stream()
              .filter(b -> b.getCellsWithMask().orElseThrow().hasCell(cellIndex))
              .findFirst()
              .orElse(firstBundle);
      proofs.add(supplier.getKzgProof().get(index));
    }

    return new BlobProofBundle(
        firstBundle.getBlobType(),
        mergedCells,
        firstBundle.getKzgCommitment(),
        proofs,
        firstBundle.getVersionedHash());
  }

  /**
   * The CL's current blob custody column set, as last reported via {@code
   * engine_forkchoiceUpdatedV4}'s {@code custodyColumns} parameter.
   *
   * @return the 16-byte custody bitarray, or empty if the CL has never reported one.
   */
  public Optional<Bytes> getBlobCustodyColumns() {
    return Optional.ofNullable(blobCustodyColumns.get());
  }

  public void updateBlobCustodyColumns(final Bytes custodyColumns) {
    blobCustodyColumns.set(custodyColumns);
  }

  public boolean isEnabled() {
    return isPoolEnabled.get();
  }

  public int getBlobCacheSize() {
    return (int) cacheForBlobsOfTransactionsAddedToABlock.size();
  }

  public int getBlobMapSize() {
    return mapOfBlobsInTransactionPool.size();
  }

  private void initializeBlobMetrics() {
    metrics.createBlobCacheSizeMetric(this::getBlobCacheSize);
    metrics.createBlobMapSizeMetric(this::getBlobMapSize);
  }

  class SaveRestoreManager {
    private final Semaphore diskAccessLock = new Semaphore(1, true);
    private final AtomicReference<CompletableFuture<Void>> writeInProgress =
        new AtomicReference<>(null);
    private final AtomicReference<CompletableFuture<Void>> readInProgress =
        new AtomicReference<>(null);
    private final AtomicBoolean isCancelled = new AtomicBoolean(false);

    synchronized CompletableFuture<Void> saveToDisk(
        final PendingTransactions pendingTransactionsToSave) {
      return cancelInProgressReadOperation()
          .thenCompose(
              _ ->
                  serializeAndDedupOperation(
                      () -> executeSaveToDisk(pendingTransactionsToSave), writeInProgress));
    }

    synchronized CompletableFuture<Void> loadFromDisk() {
      return serializeAndDedupOperation(this::executeLoadFromDisk, readInProgress);
    }

    private CompletableFuture<Void> cancelInProgressReadOperation() {
      try {
        final CompletableFuture<Void> maybeReadInProgress = readInProgress.get();
        if (maybeReadInProgress != null && !maybeReadInProgress.isDone()) {
          LOG.debug("Cancelling in progress read operation");
          isCancelled.set(true);
          // wait until read operation is canceled
          maybeReadInProgress.get();
          LOG.debug("In progress read operation cancelled");
        }
        return CompletableFuture.completedFuture(null);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return CompletableFuture.failedFuture(
            new RuntimeException("Error during the cancellation of current read operation", e));
      } catch (ExecutionException e) {
        return CompletableFuture.failedFuture(
            new RuntimeException("Error during the cancellation of current read operation", e));
      }
    }

    private CompletableFuture<Void> serializeAndDedupOperation(
        final Runnable operation,
        final AtomicReference<CompletableFuture<Void>> operationInProgress) {
      if (configuration.getEnableSaveRestore()) {
        // only if there is not already an in-progress operation of its kind,
        // create and run the new one. This ensures that there is only one read or write operation
        // at a time.
        CompletableFuture<Void> newOperation = new CompletableFuture<>();
        if (operationInProgress.compareAndSet(null, newOperation)) {
          // acquire the lock asynchronously to not block the caller
          CompletableFuture.runAsync(
              () -> {
                boolean lockAcquired = false;
                Throwable failure = null;
                try {
                  lockAcquired =
                      diskAccessLock.tryAcquire(
                          configuration.getUnstable().getSaveRestoreTimeout().toMillis(),
                          TimeUnit.MILLISECONDS);
                  if (lockAcquired) {
                    isCancelled.set(false);
                    operation.run();
                  } else {
                    failure = new TimeoutException("Timeout waiting for disk access lock");
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  failure = e;
                } catch (Throwable t) {
                  failure = t;
                } finally {
                  if (lockAcquired) {
                    diskAccessLock.release();
                  }
                  if (failure == null) {
                    newOperation.complete(null);
                  } else {
                    newOperation.completeExceptionally(failure);
                  }
                  // remove in progress operation, so that the next one can start
                  operationInProgress.set(null);
                }
              });
          return newOperation;
        }
        return Objects.requireNonNullElseGet(
            operationInProgress.get(),
            () ->
                CompletableFuture.failedFuture(
                    new IllegalStateException(
                        "Save/restore operation completed before it could be reused")));
      }
      return CompletableFuture.completedFuture(null);
    }

    private void executeSaveToDisk(final PendingTransactions pendingTransactionsToSave) {
      final File saveFile = configuration.getSaveFile();
      final boolean appending = saveFile.exists();
      try (final BufferedWriter bw =
          new BufferedWriter(new FileWriter(saveFile, StandardCharsets.US_ASCII, appending))) {
        final var allTxs = pendingTransactionsToSave.getPendingTransactions();
        LOG.info(
            "{} {} transactions to file {}",
            appending ? "Appending" : "Saving",
            allTxs.size(),
            saveFile);

        final long processedTxCount =
            allTxs.parallelStream()
                .takeWhile(unused -> !isCancelled.get())
                .map(
                    ptx -> {
                      final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
                      ptx.getTransaction().writeTo(rlp, EncodingContext.POOLED_TRANSACTION);
                      return ptx.getScore()
                          + (ptx.isReceivedFromLocalSource() ? "l" : "r")
                          + rlp.encoded().toBase64String();
                    })
                .mapToInt(
                    line -> {
                      synchronized (bw) {
                        try {
                          bw.write(line);
                          bw.newLine();
                        } catch (IOException e) {
                          throw new RuntimeException(e);
                        }
                      }
                      return 1;
                    })
                .sum();

        if (isCancelled.get()) {
          LOG.info(
              "{} {} transactions to file {}, before operation was cancelled",
              appending ? "Appended" : "Saved",
              processedTxCount,
              saveFile);
        } else {
          LOG.info(
              "{} {} transactions to file {}",
              appending ? "Appended" : "Saved",
              processedTxCount,
              saveFile);
        }
      } catch (IOException e) {
        LOG.error("Error while saving txpool content to disk", e);
      }
    }

    private void executeLoadFromDisk() {
      if (configuration.getEnableSaveRestore()) {
        final File saveFile = configuration.getSaveFile();
        if (saveFile.exists()) {
          LOG.info("Loading transaction pool content from file {}", saveFile);
          try (final BufferedReader br =
              new BufferedReader(new FileReader(saveFile, StandardCharsets.US_ASCII))) {
            final Map<String, Long> stats =
                br.lines()
                    .takeWhile(unused -> !isCancelled.get())
                    .map(
                        line -> {
                          final var scoreStr = parseScore(line);
                          final byte score =
                              scoreStr.isEmpty() ? MAX_SCORE : Byte.parseByte(scoreStr);
                          final boolean isLocal = line.charAt(scoreStr.length()) == 'l';
                          final Transaction tx =
                              Transaction.readFrom(
                                  RLP.input(
                                      Bytes.fromBase64String(
                                          line.substring(scoreStr.length() + 1))),
                                  EncodingContext.POOLED_TRANSACTION);
                          final boolean hasPriority = isPriorityTransaction(tx, isLocal);
                          final ValidationResult<TransactionInvalidReason> result =
                              addTransaction(tx, isLocal, hasPriority, score).result();
                          return result.isValid() ? "OK" : result.getInvalidReason().name();
                        })
                    .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

            br.close();

            final var added = stats.getOrDefault("OK", 0L);
            final var processedLines = stats.values().stream().mapToLong(Long::longValue).sum();

            LOG.debug("Restored transactions stats {}", stats);

            if (isCancelled.get()) {
              LOG.info(
                  "Added {} transactions of {} loaded from file {}, before operation was cancelled",
                  added,
                  processedLines,
                  saveFile);
              removeProcessedLines(saveFile, processedLines);
            } else {
              LOG.info(
                  "Added {} transactions of {} loaded from file {}, deleting file",
                  added,
                  processedLines,
                  saveFile);
              saveFile.delete();
            }
          } catch (IOException e) {
            LOG.error("Error while loading txpool content from disk", e);
          }
        }
      }
    }

    private String parseScore(final String line) {
      int i = 0;
      final var sbScore = new StringBuilder();
      while ("1234567890-".indexOf(line.charAt(i)) >= 0) {
        sbScore.append(line.charAt(i++));
      }
      return sbScore.toString();
    }

    private void removeProcessedLines(final File saveFile, final long processedLines)
        throws IOException {

      LOG.debug("Removing processed lines from save file");

      // Create temporary file with default secure permissions
      final var tmp =
          Files.createTempFile(saveFile.getParentFile().toPath(), saveFile.getName(), ".tmp");

      try (final BufferedReader reader =
              Files.newBufferedReader(saveFile.toPath(), StandardCharsets.US_ASCII);
          final BufferedWriter writer = Files.newBufferedWriter(tmp, StandardCharsets.US_ASCII)) {
        reader
            .lines()
            .skip(processedLines)
            .forEach(
                line -> {
                  try {
                    writer.write(line);
                    writer.newLine();
                  } catch (IOException e) {
                    throw new RuntimeException(e);
                  }
                });
      }

      saveFile.delete();
      Files.move(tmp, saveFile.toPath());
    }
  }
}
