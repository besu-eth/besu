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
package org.hyperledger.besu.consensus.merge.blockcreation;

import static org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator.ForkchoiceResult.Status.INTERNAL_ERROR;
import static org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator.ForkchoiceResult.Status.INVALID;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead;

import org.hyperledger.besu.config.NetworkDefinition;
import org.hyperledger.besu.consensus.merge.MergeContext;
import org.hyperledger.besu.consensus.merge.PayloadWrapper;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.BlockValidationResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.blockcreation.BlockCreator.BlockCreationResult;
import org.hyperledger.besu.ethereum.blockcreation.MempoolPrewarmer;
import org.hyperledger.besu.ethereum.blockcreation.txselection.TransactionSelectionResults;
import org.hyperledger.besu.ethereum.chain.BadBlockCause;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockWithReceipts;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.sync.backwardsync.BackwardSyncContext;
import org.hyperledger.besu.ethereum.eth.sync.backwardsync.BadChainListener;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.AbstractGasLimitSpecification;
import org.hyperledger.besu.ethereum.mainnet.BlockAccessListValidationError;
import org.hyperledger.besu.ethereum.mainnet.HeaderValidationMode;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListValidationResult;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The Merge coordinator. */
public class MergeCoordinator implements MergeMiningCoordinator, BadChainListener {
  private static final Logger LOG = LoggerFactory.getLogger(MergeCoordinator.class);
  // a fork choice moving the chain head by more blocks than this, counting the blocks taken off
  // and put on the canonical chain, does it in the background
  private static final int DEFAULT_MAX_CHAIN_MOVE_IN_FORK_CHOICE = 512;

  /** The Mining parameters. */
  protected final MiningConfiguration miningConfiguration;

  /** The Merge block creator factory. */
  protected final MergeBlockCreatorFactory mergeBlockCreatorFactory;

  /** The Merge context. */
  protected final MergeContext mergeContext;

  /** The Protocol context. */
  protected final ProtocolContext protocolContext;

  /** The Block builder executor. */
  protected final EthScheduler ethScheduler;

  /** The Backward sync context. */
  protected final BackwardSyncContext backwardSyncContext;

  /** The Protocol schedule. */
  protected final ProtocolSchedule protocolSchedule;

  private final Optional<MempoolPrewarmer> mempoolPrewarmer;

  private final Map<PayloadIdentifier, BlockCreationTask> blockCreationTasks =
      new ConcurrentHashMap<>();

  private final AtomicReference<Hash> finalizedHashAfterBackwardSync = new AtomicReference<>();
  // at most one head move runs in the background
  private final AtomicBoolean headMoveInBackground = new AtomicBoolean(false);
  private final AtomicReference<Hash> failedHeadMoveInBackground = new AtomicReference<>();
  private int maxChainMoveInForkChoice = DEFAULT_MAX_CHAIN_MOVE_IN_FORK_CHOICE;
  private final AtomicReference<CompletableFuture<Void>> backwardSyncWithFinalizedUpdate =
      new AtomicReference<>();

  private final boolean builtBlockCacheEnabled;
  // blocks built by this node, so that engine_newPayload stores them without executing them again
  private final Cache<Hash, BuiltBlock> builtBlockCache;

  /**
   * Instantiates a new Merge coordinator.
   *
   * @param protocolContext the protocol context
   * @param protocolSchedule the protocol schedule
   * @param ethScheduler the block builder executor
   * @param transactionPool the pending transactions
   * @param miningParams the mining params
   * @param backwardSyncContext the backward sync context
   */
  public MergeCoordinator(
      final ProtocolContext protocolContext,
      final ProtocolSchedule protocolSchedule,
      final EthScheduler ethScheduler,
      final TransactionPool transactionPool,
      final MiningConfiguration miningParams,
      final BackwardSyncContext backwardSyncContext) {
    this(
        protocolContext,
        protocolSchedule,
        ethScheduler,
        transactionPool,
        miningParams,
        backwardSyncContext,
        Optional.empty());
  }

  /**
   * Instantiates a new Merge coordinator.
   *
   * @param protocolContext the protocol context
   * @param protocolSchedule the protocol schedule
   * @param ethScheduler the block builder executor
   * @param transactionPool the pending transactions
   * @param miningParams the mining params
   * @param backwardSyncContext the backward sync context
   * @param mempoolPrewarmer prewarms the state for the next block between blocks, if enabled
   */
  public MergeCoordinator(
      final ProtocolContext protocolContext,
      final ProtocolSchedule protocolSchedule,
      final EthScheduler ethScheduler,
      final TransactionPool transactionPool,
      final MiningConfiguration miningParams,
      final BackwardSyncContext backwardSyncContext,
      final Optional<MempoolPrewarmer> mempoolPrewarmer) {
    this(
        protocolContext,
        protocolSchedule,
        ethScheduler,
        miningParams,
        backwardSyncContext,
        (parentHeader, address) -> {
          address.ifPresent(miningParams::setCoinbase);
          // the trie log is what the cache needs to store a block without executing it
          final boolean defersTrieLogOfCreatedBlocks = builtBlockCacheEnabled(miningParams);
          return new MergeBlockCreator(
              miningParams,
              parent -> miningParams.getExtraData(),
              transactionPool,
              protocolContext,
              protocolSchedule,
              parentHeader,
              ethScheduler,
              defersTrieLogOfCreatedBlocks);
        },
        mempoolPrewarmer);
  }

  /**
   * Instantiates a new Merge coordinator.
   *
   * @param protocolContext the protocol context
   * @param protocolSchedule the protocol schedule
   * @param ethScheduler the block builder executor
   * @param miningParams the mining params
   * @param backwardSyncContext the backward sync context
   * @param mergeBlockCreatorFactory the merge block creator factory
   */
  @VisibleForTesting
  public MergeCoordinator(
      final ProtocolContext protocolContext,
      final ProtocolSchedule protocolSchedule,
      final EthScheduler ethScheduler,
      final MiningConfiguration miningParams,
      final BackwardSyncContext backwardSyncContext,
      final MergeBlockCreatorFactory mergeBlockCreatorFactory) {
    this(
        protocolContext,
        protocolSchedule,
        ethScheduler,
        miningParams,
        backwardSyncContext,
        mergeBlockCreatorFactory,
        Optional.empty());
  }

  /**
   * Instantiates a new Merge coordinator.
   *
   * @param protocolContext the protocol context
   * @param protocolSchedule the protocol schedule
   * @param ethScheduler the block builder executor
   * @param miningParams the mining params
   * @param backwardSyncContext the backward sync context
   * @param mergeBlockCreatorFactory the merge block creator factory
   * @param mempoolPrewarmer prewarms the state for the next block between blocks, if enabled
   */
  @VisibleForTesting
  public MergeCoordinator(
      final ProtocolContext protocolContext,
      final ProtocolSchedule protocolSchedule,
      final EthScheduler ethScheduler,
      final MiningConfiguration miningParams,
      final BackwardSyncContext backwardSyncContext,
      final MergeBlockCreatorFactory mergeBlockCreatorFactory,
      final Optional<MempoolPrewarmer> mempoolPrewarmer) {
    this.protocolContext = protocolContext;
    this.protocolSchedule = protocolSchedule;
    this.ethScheduler = ethScheduler;
    this.mergeContext = protocolContext.getConsensusContext(MergeContext.class);
    this.backwardSyncContext = backwardSyncContext;

    if (miningParams.getCoinbase().isEmpty()) {
      miningParams.setCoinbase(Address.ZERO);
    }
    if (miningParams.getTargetGasLimit().isEmpty()) {
      getDefaultGasLimit(protocolSchedule).ifPresent(miningParams::setTargetGasLimit);
    }
    this.miningConfiguration = miningParams;
    this.builtBlockCacheEnabled = builtBlockCacheEnabled(miningParams);
    this.builtBlockCache =
        CacheBuilder.newBuilder()
            .maximumSize(miningParams.getUnstable().getPosValidatedBlockCacheSize())
            .build();

    this.mergeBlockCreatorFactory = mergeBlockCreatorFactory;
    this.mempoolPrewarmer = mempoolPrewarmer;
    // prewarming stops before the payload's checks, which run before its execution
    mempoolPrewarmer.ifPresent(
        prewarmer -> mergeContext.addNewUnverifiedPayloadListener(prewarmer::stopForPayload));

    this.backwardSyncContext.subscribeBadChainListener(this);
  }

  private static boolean builtBlockCacheEnabled(final MiningConfiguration miningParams) {
    return miningParams.getUnstable().getPosValidatedBlockCacheSize() > 0;
  }

  @Override
  public void start() {}

  @Override
  public void stop() {
    // the next forkchoiceUpdated starts prewarming again; only the node's shutdown closes it
    mempoolPrewarmer.ifPresent(prewarmer -> prewarmer.stop(Optional.empty()));
  }

  @Override
  public void awaitStop() throws InterruptedException {
    // only the node's shutdown waits for mining to stop, before it closes the storage
    mempoolPrewarmer.ifPresent(MempoolPrewarmer::close);
  }

  @Override
  public boolean enable() {
    return false;
  }

  @Override
  public boolean disable() {
    return true;
  }

  @Override
  public boolean isMining() {
    return true;
  }

  @Override
  public Wei getMinTransactionGasPrice() {
    return miningConfiguration.getMinTransactionGasPrice();
  }

  @Override
  public Wei getMinPriorityFeePerGas() {
    return miningConfiguration.getMinPriorityFeePerGas();
  }

  @Override
  public Optional<Block> createBlock(
      final BlockHeader parentHeader,
      final List<Transaction> transactions,
      final List<BlockHeader> ommers) {
    throw new UnsupportedOperationException("random is required");
  }

  @Override
  public Optional<Block> createBlock(final BlockHeader parentHeader, final long timestamp) {
    throw new UnsupportedOperationException("random is required");
  }

  @Override
  public void changeTargetGasLimit(final Long newTargetGasLimit) {
    if (AbstractGasLimitSpecification.isValidTargetGasLimit(newTargetGasLimit)) {
      this.miningConfiguration.setTargetGasLimit(newTargetGasLimit);
    } else {
      throw new IllegalArgumentException("Specified target gas limit is invalid");
    }
  }

  @Override
  public PayloadIdentifier preparePayload(final PreparePayloadArgs preparePayloadArgs) {
    // only forkchoiceUpdated calls, which run one at a time, prepare payloads; if that changes, the
    // shared data structures need more synchronization

    mempoolPrewarmer.ifPresent(MempoolPrewarmer::stopForBlockBuilding);

    final PayloadIdentifier payloadIdentifier =
        PayloadIdentifier.forPayloadParams(preparePayloadArgs);

    if (blockCreationTasks.containsKey(payloadIdentifier)) {
      LOG.debug(
          "Block proposal for the same payload id {} already present, nothing to do",
          payloadIdentifier);
      return payloadIdentifier;
    }
    // it's a new payloadId so...
    cancelAnyExistingBlockCreationTasks(payloadIdentifier, preparePayloadArgs);

    final MergeBlockCreator mergeBlockCreator =
        this.mergeBlockCreatorFactory.forParams(
            preparePayloadArgs.parentHeader(),
            Optional.ofNullable(preparePayloadArgs.feeRecipient()));

    final Set<Transaction> inclusionListTransactions =
        preparePayloadArgs
            .inclusionListTransactions()
            .map(InclusionListTransactions::getTransactions)
            .orElse(Set.of());

    // put the empty block in first
    final BlockCreationResult minimalBlockResult =
        mergeBlockCreator.createBlock(
            Optional.of(Collections.emptyList()),
            preparePayloadArgs.prevRandao(),
            preparePayloadArgs.timestamp(),
            preparePayloadArgs.withdrawals(),
            preparePayloadArgs.parentBeaconBlockRoot(),
            preparePayloadArgs.slotNumber(),
            preparePayloadArgs.targetGasLimit(),
            preparePayloadArgs.parentHeader(),
            inclusionListTransactions);
    // the minimal block is the payload until a better one is built; publishProposal logs a
    // rejection
    publishProposal(payloadIdentifier, minimalBlockResult);

    LOG.info(
        "Start building proposals for block {} identified by {}",
        preparePayloadArgs.parentHeader().getNumber() + 1,
        payloadIdentifier);

    // Create the async block building task and store it
    tryToBuildBetterBlock(
        payloadIdentifier, mergeBlockCreator, preparePayloadArgs, inclusionListTransactions);

    return payloadIdentifier;
  }

  private void cancelAnyExistingBlockCreationTasks(
      final PayloadIdentifier payloadIdentifier, final PreparePayloadArgs preparePayloadArgs) {
    // A CL sends new payload attributes whenever its head or the proposal inputs change, and only
    // requests the payload of the latest ones, so this is expected and not worth a warning
    if (LOG.isDebugEnabled()) {
      blockCreationTasks.forEach(
          (existingPayloadIdentifier, existingTask) ->
              LOG.debug(
                  "Replacing block creation for payload id {} with {}, changed: {}",
                  existingPayloadIdentifier,
                  payloadIdentifier,
                  describePayloadArgsChanges(existingTask.preparePayloadArgs, preparePayloadArgs)));
    }

    blockCreationTasks.keySet().forEach(this::cleanupBlockCreationTask);
  }

  @VisibleForTesting
  static String describePayloadArgsChanges(
      final PreparePayloadArgs previous, final PreparePayloadArgs next) {
    final List<String> changes = new ArrayList<>();
    addChange(changes, "parent", previous.parentHeader().getHash(), next.parentHeader().getHash());
    addChange(changes, "timestamp", previous.timestamp(), next.timestamp());
    addChange(changes, "prevRandao", previous.prevRandao(), next.prevRandao());
    addChange(changes, "feeRecipient", previous.feeRecipient(), next.feeRecipient());
    addChange(
        changes,
        "parentBeaconBlockRoot",
        previous.parentBeaconBlockRoot().orElse(null),
        next.parentBeaconBlockRoot().orElse(null));
    addChange(
        changes, "slotNumber", previous.slotNumber().orElse(null), next.slotNumber().orElse(null));
    addChange(
        changes,
        "targetGasLimit",
        previous.targetGasLimit().orElse(null),
        next.targetGasLimit().orElse(null));
    if (!previous.withdrawals().equals(next.withdrawals())) {
      changes.add(
          "withdrawals changed ("
              + countWithdrawals(previous)
              + " -> "
              + countWithdrawals(next)
              + ")");
    }
    return changes.isEmpty() ? "none" : String.join(", ", changes);
  }

  private static String countWithdrawals(final PreparePayloadArgs preparePayloadArgs) {
    return preparePayloadArgs.withdrawals().map(ws -> String.valueOf(ws.size())).orElse("none");
  }

  private static void addChange(
      final List<String> changes,
      final String name,
      final @Nullable Object previous,
      final @Nullable Object next) {
    if (!Objects.equals(previous, next)) {
      changes.add(name + " " + previous + " -> " + next);
    }
  }

  private void cleanupBlockCreationTask(final PayloadIdentifier payloadIdentifier) {
    blockCreationTasks.computeIfPresent(
        payloadIdentifier,
        (pid, blockCreationTask) -> {
          blockCreationTask.cancel();
          return null;
        });
  }

  @Override
  public void finalizeProposalById(final PayloadIdentifier payloadId) {
    LOG.debug("Finalizing block proposal for payload id {}", payloadId);

    // Signal graceful cancellation to the block creator
    blockCreationTasks.computeIfPresent(
        payloadId,
        (pid, task) -> {
          task.cancel();
          LOG.debug("Signaled block creator to cancel gracefully for payload {}", payloadId);
          return task;
        });

    // Schedule cleanup after a short delay to allow graceful completion
    ethScheduler.scheduleFutureTask(
        () -> cleanupBlockCreationTask(payloadId),
        Duration.ofMillis(miningConfiguration.getUnstable().getPosBlockFinalizationTimeoutMs()));
  }

  @Override
  public void awaitCurrentBuildCompletion(final PayloadIdentifier payloadId) {
    final BlockCreationTask task = blockCreationTasks.get(payloadId);
    if (task == null) {
      LOG.debug("No block creation task found for payload {}", payloadId);
      return;
    }

    final CompletableFuture<Void> blockCreationFuture = task.getBlockCreationFuture();
    if (blockCreationFuture == null) {
      LOG.debug("No blockCreationFuture found for payload {}", payloadId);
      return;
    }

    final long timeoutMs = getPosBlockFinalizationTimeoutMs();
    final long startTime = System.currentTimeMillis();
    try {
      LOG.debug(
          "Waiting up to {}ms for block building to complete for payload {}", timeoutMs, payloadId);
      blockCreationFuture.get(timeoutMs, TimeUnit.MILLISECONDS);
      final long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.debug("Block building completed for payload {} in {}ms", payloadId, elapsedTime);
    } catch (java.util.concurrent.TimeoutException e) {
      final long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.debug(
          "Timeout waiting for block building for payload {} after {}ms", payloadId, elapsedTime);
    } catch (java.util.concurrent.ExecutionException e) {
      final long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.debug(
          "Exception while waiting for block building for payload {} after {}ms: {}",
          payloadId,
          elapsedTime,
          e.getMessage());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      final long elapsedTime = System.currentTimeMillis() - startTime;
      LOG.debug(
          "Interrupted while waiting for block building for payload {} after {}ms",
          payloadId,
          elapsedTime);
    }
  }

  private long getPosBlockFinalizationTimeoutMs() {
    return miningConfiguration.getUnstable().getPosBlockFinalizationTimeoutMs();
  }

  private void tryToBuildBetterBlock(
      final PayloadIdentifier payloadIdentifier,
      final MergeBlockCreator mergeBlockCreator,
      final PreparePayloadArgs preparePayloadArgs,
      final Set<Transaction> inclusionListTransactions) {

    final BlockHeader parentHeader = preparePayloadArgs.parentHeader();
    final Supplier<BlockCreationResult> blockCreator =
        () ->
            mergeBlockCreator.createBlock(
                Optional.empty(),
                preparePayloadArgs.prevRandao(),
                preparePayloadArgs.timestamp(),
                preparePayloadArgs.withdrawals(),
                preparePayloadArgs.parentBeaconBlockRoot(),
                preparePayloadArgs.slotNumber(),
                preparePayloadArgs.targetGasLimit(),
                parentHeader,
                inclusionListTransactions);

    LOG.debug(
        "Block creation started for payload id {}, remaining time is {}ms",
        payloadIdentifier,
        miningConfiguration.getUnstable().getPosBlockCreationMaxTime());

    // Create a future that we control
    final CompletableFuture<Void> blockCreationFuture = new CompletableFuture<>();

    // Store the task BEFORE scheduling to avoid race condition where async work
    // starts before task is registered, causing isBlockCreationCancelled to incorrectly
    // return true during the race window
    blockCreationTasks.put(
        payloadIdentifier,
        new BlockCreationTask(mergeBlockCreator, preparePayloadArgs, blockCreationFuture));

    // Schedule the async work and chain it to complete our controlled future
    ethScheduler
        .scheduleBlockCreationTask(
            parentHeader.getNumber() + 1,
            () -> retryBlockCreationUntilUseful(payloadIdentifier, blockCreator))
        .orTimeout(
            miningConfiguration.getUnstable().getPosBlockCreationMaxTime(), TimeUnit.MILLISECONDS)
        .whenComplete(
            (unused, throwable) -> {
              // Complete our controlled future to unblock any waiters
              if (throwable != null) {
                if (throwable instanceof TimeoutException) {
                  LOG.atDebug()
                      .setMessage("Block creation for payload id {} has timed out")
                      .addArgument(payloadIdentifier)
                      .log();
                } else {
                  LOG.atDebug()
                      .setMessage("Exception building block for payload id {}, reason {}")
                      .addArgument(payloadIdentifier)
                      .addArgument(() -> logException(throwable))
                      .log();
                }
                blockCreationFuture.completeExceptionally(throwable);
              } else {
                blockCreationFuture.complete(null);
              }
              cleanupBlockCreationTask(payloadIdentifier);
            });
  }

  private Void retryBlockCreationUntilUseful(
      final PayloadIdentifier payloadIdentifier, final Supplier<BlockCreationResult> blockCreator) {

    long lastStartAt;

    while (!isBlockCreationCancelled(payloadIdentifier)) {
      try {
        lastStartAt = System.currentTimeMillis();
        recoverableBlockCreation(payloadIdentifier, blockCreator, lastStartAt);
        final long lastDuration = System.currentTimeMillis() - lastStartAt;
        final long waitBeforeRepetition =
            Math.max(
                100,
                miningConfiguration.getUnstable().getPosBlockCreationRepetitionMinDuration()
                    - lastDuration);
        LOG.debug("Waiting {}ms before repeating block creation", waitBeforeRepetition);
        pauseUnlessCancelled(payloadIdentifier, waitBeforeRepetition);
      } catch (final CancellationException | InterruptedException ce) {
        LOG.atDebug()
            .setMessage("Block creation for payload id {} has been cancelled, reason {}")
            .addArgument(payloadIdentifier)
            .addArgument(() -> logException(ce))
            .log();
        return null;
      } catch (final Throwable e) {
        if (isBlockCreationCancelled(payloadIdentifier)) {
          // when the block creation is canceled, in some edge cases it is possible to have
          // concurrency issues, so inform the user how to interpret that possibility
          LOG.info(
              "Got an exception after cancellation of block creation for payload id {}. "
                  + "This is expected if you already saw the earlier "
                  + "\"the completion of the block creation continues in a best effort mode, and could fail due to concurrency issues\" log. "
                  + "If you do not see that earlier warning log please report this stack trace.",
              payloadIdentifier,
              e);
        } else {
          LOG.warn(
              "Something went wrong creating block for payload id {}, error {}",
              payloadIdentifier,
              logException(e));
        }
        return null;
      }
    }
    return null;
  }

  private void pauseUnlessCancelled(final PayloadIdentifier payloadIdentifier, final long pauseMs)
      throws InterruptedException {
    final BlockCreationTask task = blockCreationTasks.get(payloadIdentifier);
    if (task != null) {
      // nothing is being built during the pause, so a cancellation must not wait for it to end
      task.awaitCancellation(pauseMs);
    }
  }

  private void recoverableBlockCreation(
      final PayloadIdentifier payloadIdentifier,
      final Supplier<BlockCreationResult> blockCreator,
      final long startedAt) {

    try {
      evaluateNewBlock(blockCreator.get(), payloadIdentifier, startedAt);
    } catch (final Throwable throwable) {
      if (canRetryBlockCreation(throwable) && !isBlockCreationCancelled(payloadIdentifier)) {
        LOG.atDebug()
            .setMessage("Retrying block creation for payload id {} after recoverable error {}")
            .addArgument(payloadIdentifier)
            .addArgument(() -> logException(throwable))
            .log();
        recoverableBlockCreation(payloadIdentifier, blockCreator, startedAt);
      } else {
        throw throwable;
      }
    }
  }

  private void evaluateNewBlock(
      final BlockCreationResult blockCreationResult,
      final PayloadIdentifier payloadIdentifier,
      final long startedAt) {
    final var bestBlock = blockCreationResult.getBlock();
    if (publishProposal(payloadIdentifier, blockCreationResult)) {
      LOG.atDebug()
          .setMessage(
              "Successfully built block {} for proposal identified by {}, with {} transactions, in {}ms")
          .addArgument(bestBlock::toLogString)
          .addArgument(payloadIdentifier)
          .addArgument(bestBlock.getBody().getTransactions()::size)
          .addArgument(() -> System.currentTimeMillis() - startedAt)
          .log();
    }
  }

  /**
   * Publishes a block built for a proposal as a candidate payload. Its receipts, requests, block
   * access list and state root come from the execution that built it. By default it is validated
   * with {@link #validateProposalLight}, which costs no execution: executing it again would delay
   * the candidate by about as long as building it took, and a cancelled build that getPayload is
   * waiting for could not be returned in time. When {@code
   * --Xpos-block-proposal-validate-execution} is set, the block is instead executed again with
   * {@link #validateProposal}, which includes the checks of the light validation. A published block
   * may be cached, see {@link #cacheBuiltBlock}.
   *
   * @param payloadIdentifier the payload the block was built for
   * @param blockCreationResult the built block, with the results of its execution
   * @return whether the block was published
   */
  private boolean publishProposal(
      final PayloadIdentifier payloadIdentifier, final BlockCreationResult blockCreationResult) {
    final Block block = blockCreationResult.getBlock();
    if (miningConfiguration.getUnstable().getPosBlockProposalValidateExecution()) {
      final BlockProcessingResult result =
          validateProposal(block, blockCreationResult.getBlockAccessList());
      if (!result.isSuccessful()) {
        LOG.warn(
            "Block {} built for proposal identified by {} is not published, its execution is not valid, reason {}",
            block.toLogString(),
            payloadIdentifier,
            result.errorMessage);
        result.causedBy().ifPresent(cause -> LOG.warn("caused by", cause));
        return false;
      }
    } else if (!validateProposalLight(payloadIdentifier, blockCreationResult)) {
      return false;
    }

    final PayloadWrapper payload =
        new PayloadWrapper(
            payloadIdentifier,
            new BlockWithReceipts(
                block, blockCreationResult.getTransactionSelectionResults().getReceipts()),
            blockCreationResult.getBlockAccessList(),
            blockCreationResult.getRequests(),
            blockCreationResult.getBlockCreationTimings());
    mergeContext.putPayloadById(payload);
    cacheBuiltBlock(blockCreationResult);
    return true;
  }

  /**
   * Caches the outputs of a block built by this node, a candidate for engine_getPayload, so that
   * engine_newPayload stores it without executing it again. The block is cached if the cache is
   * enabled and block creation kept the block's trie log, which needs a path-based world state that
   * can defer it and a block with transactions.
   *
   * @param blockCreationResult the built block, with the results of its execution
   */
  private void cacheBuiltBlock(final BlockCreationResult blockCreationResult) {
    if (!builtBlockCacheEnabled) {
      return;
    }
    blockCreationResult
        .getTrieLogWrite()
        .ifPresent(
            trieLogWrite -> {
              final Block block = blockCreationResult.getBlock();
              final BlockHeader header = block.getHeader();
              final TransactionSelectionResults transactionResults =
                  blockCreationResult.getTransactionSelectionResults();
              final Map<Long, Hash> accessedAncestors =
                  accessedAncestors(header, transactionResults.getOldestAccessedAncestor());
              final BlockProcessingOutputs outputs =
                  new BlockProcessingOutputs(
                      transactionResults.getReceipts(),
                      blockCreationResult.getRequests(),
                      blockCreationResult.getBlockAccessList(),
                      header.getGasUsed(),
                      accessedAncestors,
                      InclusionListValidationResult.valid(),
                      trieLogWrite);
              builtBlockCache.put(
                  block.getHash(),
                  new BuiltBlock(
                      blockCreationResult.getBlockAccessList(),
                      new BlockProcessingResult(Optional.of(outputs))));
            });
  }

  /**
   * The ancestors that executing the block would record, see {@link
   * BlockHashLookup#getAccessedAncestors()}: every ancestor from its parent back to the oldest one
   * the block accessed.
   *
   * @param header the header of the block
   * @param oldestAccessedAncestor the oldest ancestor the block accessed, empty for the parent
   * @return the hashes of the accessed ancestors by block number
   */
  private Map<Long, Hash> accessedAncestors(
      final BlockHeader header, final OptionalLong oldestAccessedAncestor) {
    final long oldest = oldestAccessedAncestor.orElse(header.getNumber() - 1);
    final Map<Long, Hash> ancestors = new HashMap<>();
    Optional<BlockHeader> maybeChild = Optional.of(header);
    while (maybeChild.isPresent()) {
      final BlockHeader child = maybeChild.get();
      ancestors.put(child.getNumber() - 1, child.getParentHash());
      maybeChild =
          child.getNumber() - 1 > oldest
              ? protocolContext.getBlockchain().getBlockHeader(child.getParentHash())
              : Optional.empty();
    }
    return ancestors;
  }

  /**
   * Validates a block built for a proposal without executing it: its parent is on the chain, its
   * header is valid against that parent, and its block access list is within the item budget of the
   * block. The transaction selection keeps the block access list within the budget, but the
   * accesses of withdrawals and of the request system calls are added after it.
   *
   * @param payloadIdentifier the payload the block was built for
   * @param blockCreationResult the built block, with the results of its execution
   * @return whether the block is valid
   */
  private boolean validateProposalLight(
      final PayloadIdentifier payloadIdentifier, final BlockCreationResult blockCreationResult) {
    final Block block = blockCreationResult.getBlock();
    final BlockHeader header = block.getHeader();
    final Optional<BlockHeader> parentHeader =
        protocolContext.getBlockchain().getBlockHeader(header.getParentHash());
    if (parentHeader.isEmpty()) {
      LOG.warn(
          "Block {} built for proposal identified by {} is not published, its parent {} is not on the chain",
          block.toLogString(),
          payloadIdentifier,
          header.getParentHash());
      return false;
    }
    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(header);
    if (!protocolSpec
        .getBlockHeaderValidator()
        .validateHeader(header, parentHeader.get(), protocolContext, HeaderValidationMode.FULL)) {
      LOG.warn(
          "Block {} built for proposal identified by {} is not published, its header is not valid",
          block.toLogString(),
          payloadIdentifier);
      return false;
    }
    final Optional<BlockAccessListValidationError> blockAccessListOverBudget =
        blockCreationResult
            .getBlockAccessList()
            .flatMap(
                blockAccessList ->
                    protocolSpec
                        .getBlockAccessListValidator()
                        .validateExecutedBlockAccessListItemSize(
                            blockAccessList.eip7928ItemCount(), header, protocolSpec)
                        .overBudgetError());
    if (blockAccessListOverBudget.isPresent()) {
      LOG.warn(
          "Block {} built for proposal identified by {} is not published, {}",
          block.toLogString(),
          payloadIdentifier,
          blockAccessListOverBudget.get().errorMessage());
      return false;
    }
    return true;
  }

  /**
   * Validates a block built for a proposal by executing it again, as importing it would, which also
   * validates its header and its block access list. Nothing is persisted and a failure is not
   * recorded as a bad block.
   *
   * @param block the built block
   * @param blockAccessList the block access list built with it
   * @return the result of processing the block
   */
  private BlockProcessingResult validateProposal(
      final Block block, final Optional<BlockAccessList> blockAccessList) {
    return protocolSchedule
        .getByBlockHeader(block.getHeader())
        .getBlockValidator()
        .validateAndProcessBlock(
            protocolContext,
            block,
            HeaderValidationMode.FULL,
            HeaderValidationMode.NONE,
            blockAccessList,
            // the inclusion list validation result is not used for a proposed block
            InclusionListTransactions.EMPTY,
            false,
            false);
  }

  private boolean canRetryBlockCreation(final Throwable throwable) {
    return BlockValidationResult.isStorageFailure(throwable);
  }

  @Override
  public Optional<BlockHeader> getOrSyncHeadByHash(final Hash headHash, final Hash finalizedHash) {
    final var chain = protocolContext.getBlockchain();
    final var maybeHeadHeader = chain.getBlockHeader(headHash);

    if (maybeHeadHeader.isPresent()) {
      LOG.atDebug()
          .setMessage("BlockHeader {} is already present in blockchain")
          .addArgument(maybeHeadHeader.get()::toLogString)
          .log();
    } else if (mergeContext.isInitialSyncDone()) {
      backwardSyncContext.maybeUpdateTargetHeight(headHash);
      finalizedHashAfterBackwardSync.set(finalizedHash);
      final CompletableFuture<Void> session = backwardSyncContext.syncBackwardsUntil(headHash);
      // all calls during a session share its future, so one callback applies the latest finalized
      if (backwardSyncWithFinalizedUpdate.getAndSet(session) != session) {
        session.thenRun(
            () -> updateFinalized(Objects.requireNonNull(finalizedHashAfterBackwardSync.get())));
      }
    }
    return maybeHeadHeader;
  }

  private void updateFinalized(final Hash finalizedHash) {
    // If finalizedHash is already set, do nothing
    if (mergeContext
        .getFinalized()
        .map(BlockHeader::getHash)
        .map(finalizedHash::equals)
        .orElse(Boolean.FALSE)) {
      LOG.atDebug()
          .setMessage("Finalized block already set to {}, nothing to do")
          .addArgument(finalizedHash)
          .log();
      return;
    }

    if (finalizedHash.equals(Hash.ZERO)) {
      LOG.warn("Received zero hash as finalized block. Ignoring...");
      return;
    }

    protocolContext
        .getBlockchain()
        .getBlockHeader(finalizedHash)
        // Check if the finalized block exists in the blockchain
        .ifPresentOrElse(
            finalizedHeader -> {
              LOG.atDebug()
                  .setMessage("Setting finalized block header to {}")
                  .addArgument(finalizedHeader::toLogString)
                  .log();
              mergeContext.setFinalized(finalizedHeader);
            },
            // a session can end without the head it was started for, e.g. when no peer serves it
            () ->
                LOG.debug(
                    "Finalized block {} is not on the chain after backward sync, a later forkchoice update will set it",
                    finalizedHash));
  }

  @Override
  public BlockProcessingResult validateBlock(final Block block) {
    return validateBlock(block, Optional.empty());
  }

  private BlockProcessingResult validateBlock(
      final Block block, final Optional<BlockAccessList> blockAccessList) {
    mempoolPrewarmer.ifPresent(prewarmer -> prewarmer.stopForExecution(block));
    try {
      return protocolSchedule
          .getByBlockHeader(block.getHeader())
          .getBlockValidator()
          .validateAndProcessBlock(
              protocolContext,
              block,
              HeaderValidationMode.FULL,
              HeaderValidationMode.NONE,
              blockAccessList,
              InclusionListTransactions.EMPTY,
              false);
    } finally {
      mempoolPrewarmer.ifPresent(MempoolPrewarmer::executionEnded);
    }
  }

  @Override
  public BlockProcessingResult rememberBlock(final Block block) {
    return rememberBlock(block, Optional.empty());
  }

  @Override
  public BlockProcessingResult rememberBlock(
      final Block block,
      final Optional<BlockAccessList> blockAccessList,
      final InclusionListTransactions inclusionListTransactions,
      final Executor blockWriter) {
    LOG.atDebug().setMessage("Remember block {}").addArgument(block::toLogString).log();
    if (headMoveInBackground.get()) {
      return BlockProcessingResult.worldStateUnavailable(
          "Head is being moved in the background, block " + block.toLogString() + " not imported");
    }

    mempoolPrewarmer.ifPresent(prewarmer -> prewarmer.stopForExecution(block));
    final var chain = protocolContext.getBlockchain();
    try {
      final var validationResult =
          validateBlockForImport(block, blockAccessList, inclusionListTransactions);
      validationResult
          .getYield()
          .ifPresentOrElse(
              result ->
                  blockWriter.execute(
                      () -> {
                        result.getTrieLogWrite().run();
                        chain.storeBlock(block, result.getReceipts(), result.getBlockAccessList());
                      }),
              () -> LOG.debug("empty yield in blockProcessingResult"));
      return validationResult;
    } finally {
      // prewarming would compete with the writes of the block, so it resumes after them
      mempoolPrewarmer.ifPresent(prewarmer -> blockWriter.execute(prewarmer::executionEnded));
    }
  }

  private BlockProcessingResult validateBlockForImport(
      final Block block,
      final Optional<BlockAccessList> blockAccessList,
      final InclusionListTransactions inclusionListTransactions) {
    final @Nullable BuiltBlock built =
        builtBlockCacheEnabled ? builtBlockCache.getIfPresent(block.getHash()) : null;
    // Omitted inclusion list transactions require validation during execution.
    if (built != null
        && built.blockAccessList().equals(blockAccessList)
        && inclusionListTransactions.notIncludedIn(block.getBody().getTransactions()).isEmpty()) {
      return built.result();
    }

    return protocolSchedule
        .getByBlockHeader(block.getHeader())
        .getBlockValidator()
        .validateAndProcessBlockDeferringTrieLog(
            protocolContext,
            block,
            HeaderValidationMode.FULL,
            HeaderValidationMode.NONE,
            blockAccessList,
            inclusionListTransactions);
  }

  private record BuiltBlock(
      Optional<BlockAccessList> blockAccessList, BlockProcessingResult result) {}

  @Override
  public ForkchoiceResult updateForkChoice(
      final BlockHeader newHead, final Hash finalizedBlockHash, final Hash safeBlockHash) {
    return applyForkChoice(newHead, finalizedBlockHash, safeBlockHash);
  }

  private ForkchoiceResult applyForkChoice(
      final BlockHeader newHead, final Hash finalizedBlockHash, final Hash safeBlockHash) {
    final MutableBlockchain blockchain = protocolContext.getBlockchain();
    final Optional<BlockHeader> newFinalized = blockchain.getBlockHeader(finalizedBlockHash);

    // TODO this check should be implicit and already done when newPayload was processed
    Optional<BlockHeader> parentOfNewHead = blockchain.getBlockHeader(newHead.getParentHash());
    if (parentOfNewHead.isPresent()
        && Long.compareUnsigned(newHead.getTimestamp(), parentOfNewHead.get().getTimestamp())
            <= 0) {
      return ForkchoiceResult.withFailure(
          INVALID,
          "new head timestamp not greater than parent",
          getLatestValidAncestor(newHead.getParentHash()));
    }

    if (headMoveInBackground.get()) {
      return ForkchoiceResult.withSyncing();
    }

    if (protocolContext.getWorldStateArchive().requiresBatchedHeadRoll(newHead)
        || isDeepChainMove(blockchain, newHead)) {
      // a failed move is reported once, the next fork choice starts another one
      final Hash failedHead = failedHeadMoveInBackground.getAndSet(null);
      if (newHead.getHash().equals(failedHead)) {
        return ForkchoiceResult.withFailure(
            INTERNAL_ERROR, "Failed to set new head", Optional.empty());
      }

      moveHeadInBackground(blockchain, newHead);
      return ForkchoiceResult.withSyncing();
    }

    if (!setNewHead(blockchain, newHead)) {
      LOG.warn("Failed to move world state to new head {}", newHead.toLogString());
      // the head was already validated by newPayload, failing to move to it says nothing about its
      // validity
      return ForkchoiceResult.withFailure(
          INTERNAL_ERROR, "Failed to set new head", Optional.empty());
    }

    // set and persist the new finalized block if it is present
    newFinalized.ifPresent(
        blockHeader -> {
          blockchain.setFinalized(blockHeader.getHash());
          mergeContext.setFinalized(blockHeader);
        });

    blockchain
        .getBlockHeader(safeBlockHash)
        .ifPresent(
            newSafeBlock -> {
              blockchain.setSafeBlock(safeBlockHash);
              mergeContext.setSafeBlock(newSafeBlock);
            });

    mempoolPrewarmer.ifPresent(prewarmer -> prewarmer.start(newHead));

    return ForkchoiceResult.withResult(newFinalized, Optional.of(newHead));
  }

  private boolean setNewHead(final MutableBlockchain blockchain, final BlockHeader newHead) {
    // moved even when the chain head is already there: backward sync appends its blocks without
    // the head world state lock, so a fork choice in between can leave the two at different blocks
    if (!moveWorldStateTo(newHead)) {
      LOG.atDebug()
          .setMessage("Failed to move the worldstate forward to hash {}, not moving chain head")
          .addArgument(newHead::toLogString)
          .log();
      return false;
    }

    if (newHead.getHash().equals(blockchain.getChainHeadHash())) {
      LOG.atDebug()
          .setMessage("Nothing to do new head {} is already chain head")
          .addArgument(newHead::toLogString)
          .log();
      return true;
    }

    if (newHead.getParentHash().equals(blockchain.getChainHeadHash())) {
      LOG.atDebug()
          .setMessage(
              "Forwarding chain head to the block {} saved from a previous newPayload invocation")
          .addArgument(newHead::toLogString)
          .log();
      return blockchain.forwardToBlock(newHead);
    } else {
      LOG.atDebug()
          .setMessage("New head {} is a chain reorg, rewind chain head to it")
          .addArgument(newHead::toLogString)
          .log();
      return blockchain.rewindToBlock(newHead.getHash());
    }
  }

  /** Whether the chain head moves by more than {@link #maxChainMoveInForkChoice} blocks. */
  private boolean isDeepChainMove(final Blockchain blockchain, final BlockHeader newHead) {
    BlockHeader ancestor = newHead;
    long blocksToAdd = 0;
    while (!isCanonical(blockchain, ancestor)) {
      blocksToAdd++;
      if (blocksToAdd > maxChainMoveInForkChoice) {
        return true;
      }

      final Optional<BlockHeader> parent = blockchain.getBlockHeader(ancestor.getParentHash());
      if (parent.isEmpty()) {
        // the move fails, and is reported, when it is attempted
        return false;
      }
      ancestor = parent.get();
    }

    final long blocksToRemove = blockchain.getChainHeadBlockNumber() - ancestor.getNumber();
    return blocksToAdd + blocksToRemove > maxChainMoveInForkChoice;
  }

  private static boolean isCanonical(final Blockchain blockchain, final BlockHeader header) {
    return blockchain
        .getBlockHashByNumber(header.getNumber())
        .filter(header.getHash()::equals)
        .isPresent();
  }

  @VisibleForTesting
  void setMaxChainMoveInForkChoice(final int maxChainMoveInForkChoice) {
    this.maxChainMoveInForkChoice = maxChainMoveInForkChoice;
  }

  /** Moves the world state and then the chain head to the new head in the background. */
  private void moveHeadInBackground(final MutableBlockchain blockchain, final BlockHeader newHead) {
    headMoveInBackground.set(true);
    LOG.info(
        "Moving to new head {} in the background, too many blocks away to move within a fork choice",
        newHead.toLogString());
    ethScheduler.scheduleServiceTask(
        () -> {
          try {
            if (!setNewHead(blockchain, newHead)) {
              failedHeadMoveInBackground.set(newHead.getHash());
            }
          } catch (final RuntimeException e) {
            LOG.warn("Failed to move to new head {}", newHead.toLogString(), e);
            failedHeadMoveInBackground.set(newHead.getHash());
          } finally {
            headMoveInBackground.set(false);
          }
        });
  }

  private boolean moveWorldStateTo(final BlockHeader newHead) {
    Optional<MutableWorldState> newWorldState =
        protocolContext
            .getWorldStateArchive()
            .getWorldState(withBlockHeaderAndUpdateNodeHead(newHead));

    newWorldState.ifPresentOrElse(
        mutableWorldState ->
            LOG.atDebug()
                .setMessage(
                    "World state for state root hash {} and block hash {} persisted successfully")
                .addArgument(mutableWorldState::rootHash)
                .addArgument(newHead::getHash)
                .log(),
        () ->
            LOG.error(
                "Could not persist world for root hash {} and block hash {}",
                newHead.getStateRoot(),
                newHead.getHash()));
    return newWorldState.isPresent();
  }

  @Override
  public Optional<Hash> getLatestValidAncestor(final Hash blockHash) {
    final var chain = protocolContext.getBlockchain();
    return findValidAncestor(chain, blockHash);
  }

  @Override
  public Optional<Hash> getLatestValidAncestor(final BlockHeader blockHeader) {
    final var chain = protocolContext.getBlockchain();
    final var self = chain.getBlockHeader(blockHeader.getHash());

    if (self.isEmpty()) {
      return findValidAncestor(chain, blockHeader.getParentHash());
    }
    return self.map(BlockHeader::getHash);
  }

  @Override
  public boolean isBackwardSyncing() {
    return backwardSyncContext.isSyncing();
  }

  @Override
  public CompletableFuture<Void> appendNewPayloadToSync(
      final Block newPayload, final Optional<BlockAccessList> blockAccessList) {
    // the head the prewarmer warms for is behind the blocks backward sync imports
    mempoolPrewarmer.ifPresent(prewarmer -> prewarmer.stop(Optional.empty()));
    return backwardSyncContext.syncBackwardsUntil(newPayload, blockAccessList);
  }

  @Override
  public boolean isMiningBeforeMerge() {
    return miningConfiguration.isMiningEnabled();
  }

  private Optional<Hash> findValidAncestor(final Blockchain chain, final Hash parentHash) {

    // check chain first
    return chain
        .getBlockHeader(parentHash)
        .map(
            header -> {
              // if block is PoW, return ZERO hash
              if (header.getDifficulty().greaterThan(Difficulty.ZERO)) {
                return Hash.ZERO;
              } else {
                return header.getHash();
              }
            })
        .map(Optional::of)
        .orElseGet(
            () ->
                protocolContext
                    .getBadBlockManager()
                    .getBadHeader(parentHash)
                    .flatMap(badParent -> findValidAncestor(chain, badParent.getParentHash())));
  }

  @Override
  public boolean isDescendantOf(final BlockHeader ancestorBlock, final BlockHeader newBlock) {
    LOG.atDebug()
        .setMessage("checking if block {} is ancestor of {}")
        .addArgument(ancestorBlock::toLogString)
        .addArgument(newBlock::toLogString)
        .log();

    // start with self, because descending from yourself is valid
    Optional<BlockHeader> parentOf = Optional.of(newBlock);

    while (parentOf.isPresent()
        && !parentOf.get().getBlockHash().equals(ancestorBlock.getBlockHash())
        && parentOf.get().getNumber()
            >= ancestorBlock.getNumber()) { // if on a fork, don't go further back than ancestor
      parentOf = protocolContext.getBlockchain().getBlockHeader(parentOf.get().getParentHash());
    }

    if (parentOf.isPresent()
        && ancestorBlock.getBlockHash().equals(parentOf.get().getBlockHash())) {
      return true;
    } else {
      LOG.atDebug()
          .setMessage("looped all the way back, did not find ancestor {} of child {}")
          .addArgument(ancestorBlock::toLogString)
          .addArgument(newBlock::toLogString)
          .log();
      return false;
    }
  }

  @Override
  public boolean isAncestorOfFinalized(final BlockHeader candidateHeadBlockHeader) {
    final Blockchain blockchain = protocolContext.getBlockchain();
    final Optional<Hash> maybeFinalizedHash = blockchain.getFinalized();
    if (maybeFinalizedHash.isEmpty()) {
      return false;
    }

    if (candidateHeadBlockHeader.getHash().equals(maybeFinalizedHash.get())) {
      return false;
    }

    final BlockHeader finalizedHeader =
        blockchain
            .getBlockHeader(maybeFinalizedHash.get())
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Finalized block header missing for hash " + maybeFinalizedHash.get()));
    // candidate is a strict ancestor of finalized iff finalized descends from candidate
    return isDescendantOf(candidateHeadBlockHeader, finalizedHeader);
  }

  @Override
  public OptionalLong computeReorgDepth(final BlockHeader newHead) {
    final Blockchain blockchain = protocolContext.getBlockchain();
    final BlockHeader chainHead = blockchain.getChainHeadHeader();

    if (newHead.getBlockHash().equals(chainHead.getBlockHash())) {
      return OptionalLong.of(0L);
    }
    // Fast path: newHead extends canonical, or canonical extends newHead - no reorg.
    // The check looks redundant against the loop below, but is required because the caller
    // applies the no-reorg ancestor-of-finalized skip (paris.md point 2) AFTER this depth
    // check; without short-circuiting here, an extension or no-op FCU would still walk back
    // to find a common ancestor and could trip the MAX_REORG_DEPTH limit.
    if (isDescendantOf(chainHead, newHead) || isDescendantOf(newHead, chainHead)) {
      return OptionalLong.of(0L);
    }

    Optional<BlockHeader> candidateBlockHeader = Optional.of(newHead);
    while (candidateBlockHeader.isPresent()) {
      final BlockHeader h = candidateBlockHeader.get();
      final long candidateDepth = chainHead.getNumber() - h.getNumber();

      // Early-exit beyond the engine-API limit: the exact depth is irrelevant past that point.
      if (candidateDepth > MAX_REORG_DEPTH) {
        return OptionalLong.of(candidateDepth);
      }

      final Optional<Hash> canonicalAtN = blockchain.getBlockHashByNumber(h.getNumber());
      if (canonicalAtN.isPresent() && canonicalAtN.get().equals(h.getBlockHash())) {
        return OptionalLong.of(candidateDepth);
      }

      candidateBlockHeader = blockchain.getBlockHeader(h.getParentHash());
    }
    return OptionalLong.empty();
  }

  @Override
  public void onBadChain(
      final BlockHeader badBlock,
      final List<Block> badBlockDescendants,
      final List<BlockHeader> badBlockHeaderDescendants) {
    LOG.trace("Mark descendents of bad block {} as bad", badBlock.getHash());
    final BadBlockManager badBlockManager = protocolContext.getBadBlockManager();

    final Optional<BlockHeader> parentHeader =
        protocolContext.getBlockchain().getBlockHeader(badBlock.getParentHash());
    final Optional<Hash> maybeLatestValidHash =
        parentHeader.isPresent() && isPoSHeader(parentHeader.get())
            ? Optional.of(parentHeader.get().getHash())
            // the bad block can itself be a marked descendant, whose parent is off the chain
            : badBlockManager.getLatestValidHash(badBlock.getHash());

    badBlockManager.markBadChain(
        badBlock, badBlockDescendants, badBlockHeaderDescendants, maybeLatestValidHash);
  }

  /**
   * returns the instance of ethScheduler
   *
   * @return get the Eth scheduler
   */
  @Override
  public EthScheduler getEthScheduler() {
    return ethScheduler;
  }

  /** The interface Merge block creator factory. */
  @FunctionalInterface
  protected interface MergeBlockCreatorFactory {
    /**
     * Create merge block creator for block header and fee recipient.
     *
     * @param header the header
     * @param feeRecipient the fee recipient
     * @return the merge block creator
     */
    MergeBlockCreator forParams(BlockHeader header, Optional<Address> feeRecipient);
  }

  @Override
  public boolean isBadBlock(final Hash blockHash) {
    final BadBlockManager badBlockManager = protocolContext.getBadBlockManager();
    return badBlockManager.isBadBlock(blockHash);
  }

  @Override
  public Optional<BadBlockCause> checkAndMarkBadDescendant(final BlockHeader header) {
    final BadBlockManager badBlockManager = protocolContext.getBadBlockManager();
    // nothing to descend from, keep the engine hot path free of storage reads
    if (!badBlockManager.isBadBlock(header.getParentHash())) {
      return Optional.empty();
    }
    // a parent that made it onto the chain cannot be bad, a stale entry, e.g. left by a transient
    // local failure, must not condemn its descendants
    if (protocolContext.getBlockchain().contains(header.getParentHash())) {
      return Optional.empty();
    }
    return badBlockManager.checkAndMarkBadDescendant(header);
  }

  @Override
  public boolean checkAndMarkBadDescendant(final Hash blockHash) {
    if (protocolContext.getBadBlockManager().isEmpty()) {
      return false;
    }
    // only a header we already know can be linked to its parent, anything else must be synced
    return backwardSyncContext
        .getBackwardChain()
        .getHeader(blockHash)
        .flatMap(this::checkAndMarkBadDescendant)
        .isPresent();
  }

  @Override
  public Optional<Hash> getLatestValidHashOfBadBlock(final Hash blockHash) {
    final BadBlockManager badBlockManager = protocolContext.getBadBlockManager();
    final Optional<Hash> maybeStored = badBlockManager.getLatestValidHash(blockHash);
    if (maybeStored.isPresent()) {
      return maybeStored;
    }
    // nothing stored, but the recorded bad ancestry can still lead back to the chain; remember
    // the result so engine_newPayload and engine_forkchoiceUpdated answer alike and later
    // descendants inherit it
    final Optional<Hash> maybeAncestor =
        badBlockManager
            .getBadHeader(blockHash)
            .flatMap(
                header ->
                    findValidAncestor(protocolContext.getBlockchain(), header.getParentHash()));
    maybeAncestor.ifPresent(ancestor -> badBlockManager.addLatestValidHash(blockHash, ancestor));
    return maybeAncestor;
  }

  private boolean isPoSHeader(final BlockHeader header) {
    return header.getDifficulty().equals(Difficulty.ZERO);
  }

  private String logException(final Throwable throwable) {
    final StringWriter sw = new StringWriter();
    final PrintWriter pw = new PrintWriter(sw);
    throwable.printStackTrace(pw);
    pw.flush();
    return sw.toString();
  }

  @VisibleForTesting
  boolean isBlockCreationCancelled(final PayloadIdentifier payloadId) {
    final BlockCreationTask job = blockCreationTasks.get(payloadId);
    if (job == null) {
      return true;
    }
    return job.cancelled.get();
  }

  private Optional<Long> getDefaultGasLimit(final ProtocolSchedule protocolSchedule) {
    return protocolSchedule
        .getChainId()
        .toOptionalBigInteger()
        .flatMap(NetworkDefinition::fromChainId)
        .map(NetworkDefinition::getTargetGasLimit);
  }

  /**
   * Gets the default gas limit by chain id.
   *
   * @param chainId the chain id
   * @return default gas limit by chain id
   */
  public static Optional<Long> getDefaultGasLimitByChainId(final Optional<BigInteger> chainId) {
    return chainId
        .flatMap(NetworkDefinition::fromChainId)
        .map(NetworkDefinition::getTargetGasLimit);
  }

  private static class BlockCreationTask {
    /** The Block creator. */
    final MergeBlockCreator blockCreator;

    /** The arguments the block is built from. */
    final PreparePayloadArgs preparePayloadArgs;

    /** The Cancelled. */
    final AtomicBoolean cancelled;

    /** Released on cancellation. */
    final CountDownLatch cancellation;

    /** The Future for the async block creation task. */
    final CompletableFuture<Void> blockCreationFuture;

    /**
     * Instantiates a new Block creation task.
     *
     * @param blockCreator the block creator
     * @param preparePayloadArgs the arguments the block is built from
     * @param blockCreationFuture the completable future for the async task
     */
    public BlockCreationTask(
        final MergeBlockCreator blockCreator,
        final PreparePayloadArgs preparePayloadArgs,
        final CompletableFuture<Void> blockCreationFuture) {
      this.blockCreator = blockCreator;
      this.preparePayloadArgs = preparePayloadArgs;
      this.cancelled = new AtomicBoolean(false);
      this.cancellation = new CountDownLatch(1);
      this.blockCreationFuture = blockCreationFuture;
    }

    /**
     * Gets the blockCreationFuture.
     *
     * @return the blockCreationFuture
     */
    public CompletableFuture<Void> getBlockCreationFuture() {
      return blockCreationFuture;
    }

    /** Cancel. */
    public void cancel() {
      cancelled.set(true);
      cancellation.countDown();
      blockCreator.cancel();
    }

    /**
     * Waits until this task is cancelled or the timeout elapses.
     *
     * @param timeoutMs the maximum time to wait in milliseconds
     * @throws InterruptedException if the waiting thread is interrupted
     */
    void awaitCancellation(final long timeoutMs) throws InterruptedException {
      cancellation.await(timeoutMs, TimeUnit.MILLISECONDS);
    }
  }
}
