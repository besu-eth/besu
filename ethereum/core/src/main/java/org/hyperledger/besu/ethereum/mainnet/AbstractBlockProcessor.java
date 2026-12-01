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
package org.hyperledger.besu.ethereum.mainnet;

import static org.hyperledger.besu.ethereum.mainnet.feemarket.ExcessBlobGasCalculator.calculateExcessBlobGasForParent;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListFactory;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListValidationResult;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListValidator;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.Profile2Candidates;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessingContext;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessorCoordinator;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.common.StateRootMismatchException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.StackedUpdater;
import org.hyperledger.besu.evm.worldstate.WorldState;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.BlockImportTracerProvider;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractBlockProcessor implements BlockProcessor {

  public interface TransactionReceiptFactory {
    TransactionReceipt create(
        TransactionType transactionType,
        TransactionProcessingResult result,
        WorldState worldState,
        long gasUsed);

    TransactionReceipt create(
        TransactionType transactionType, TransactionProcessingResult result, long gasUsed);
  }

  private static final Logger LOG = LoggerFactory.getLogger(AbstractBlockProcessor.class);

  /**
   * Block processing validation of an EIP-8141 frame transaction's static rules. Allowing
   * underpriced gas skips its fee budget, the only rule it relaxes for a frame transaction.
   */
  private static final TransactionValidationParams FRAME_STATIC_VALIDATION_PARAMS =
      ImmutableTransactionValidationParams.builder()
          .from(TransactionValidationParams.processingBlock())
          .allowUnderpricedGas(true)
          .build();

  protected final MainnetTransactionProcessor transactionProcessor;

  protected final AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory;

  private final ProtocolSchedule protocolSchedule;
  protected final BalConfiguration balConfiguration;
  private final BlockProcessingMetrics blockProcessingMetrics;

  protected final MiningBeneficiaryCalculator miningBeneficiaryCalculator;
  private BlockImportTracerProvider blockImportTracerProvider = null;

  protected AbstractBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration) {
    this(
        transactionProcessor,
        transactionReceiptFactory,
        miningBeneficiaryCalculator,
        protocolSchedule,
        balConfiguration,
        new NoOpMetricsSystem());
  }

  /**
   * Creates a processor with its own {@link BlockProcessingMetrics}. Each instance registers the
   * block processing gauges again, and the metrics system keeps only the last registration.
   */
  protected AbstractBlockProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final TransactionReceiptFactory transactionReceiptFactory,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ProtocolSchedule protocolSchedule,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem) {
    this.transactionProcessor = transactionProcessor;
    this.transactionReceiptFactory = transactionReceiptFactory;
    this.miningBeneficiaryCalculator = miningBeneficiaryCalculator;
    this.protocolSchedule = protocolSchedule;
    this.balConfiguration = balConfiguration;
    this.blockProcessingMetrics = new BlockProcessingMetrics(metricsSystem);
  }

  private BlockAwareOperationTracer getBlockImportTracer(
      final ProtocolContext protocolContext, final BlockHeader header) {

    if (blockImportTracerProvider == null) {
      // fetch from context once, and keep.
      blockImportTracerProvider =
          Optional.ofNullable(protocolContext.getPluginServiceManager())
              .flatMap(serviceManager -> serviceManager.getService(BlockImportTracerProvider.class))
              // if block import tracer provider is not specified by plugin, default to no tracing
              .orElse(
                  ignored -> {
                    if (Boolean.getBoolean("besu.debug.traceBlocks")
                        || "true".equalsIgnoreCase(System.getenv("BESU_TRACE_BLOCKS"))) {
                      return new BlockAwareJsonTracer();
                    }
                    LOG.trace("Block Import uses NO_TRACING");
                    return BlockAwareOperationTracer.NO_TRACING;
                  });
    }

    return blockImportTracerProvider.getBlockImportTracer(header);
  }

  @Override
  public BlockProcessingResult processBlock(final BlockExecutionContext context) {
    final ProtocolContext protocolContext = context.getProtocolContext();
    final Blockchain blockchain = protocolContext.getBlockchain();
    final MutableWorldState worldState = context.getWorldState();
    final Block block = context.getBlock();
    final Optional<BlockAccessList> blockAccessList = context.getBlockAccessList();
    final List<TransactionReceipt> receipts = new ArrayList<>();
    // EIP-7778: Track two separate cumulative gas values
    // cumulativeExecutionGasUsed: For block gas limit enforcement (uses protocol-specific strategy)
    //   - Pre-Amsterdam: gasLimit - gasRemaining (post-refund)
    //   - Amsterdam+: pre-refund gas (prevents block gas limit circumvention via refunds)
    // cumulativeReceiptGasUsed: For receipt cumulativeGasUsed field (always post-refund)
    long cumulativeExecutionGasUsed = 0;
    long cumulativeReceiptGasUsed = 0;
    long cumulativeStateGasUsed = 0;
    long currentBlobGasUsed = 0;

    var blockHeader = block.getHeader();
    var blockBody = block.getBody();
    var ommers = blockBody.getOmmers();
    var transactions = blockBody.getTransactions();
    var maybeWithdrawals = blockBody.getWithdrawals();

    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(blockHeader);
    final BlockHashLookup blockHashLookup =
        protocolSpec.getPreExecutionProcessor().createBlockHashLookup(blockchain, blockHeader);

    final BlockAwareOperationTracer blockTracer =
        context
            .getBlockTracer()
            .orElseGet(() -> getBlockImportTracer(protocolContext, blockHeader));

    final Address miningBeneficiary = miningBeneficiaryCalculator.calculateBeneficiary(blockHeader);

    LOG.trace("traceStartBlock for {}", blockHeader.getNumber());
    blockTracer.traceStartBlock(worldState, blockHeader, miningBeneficiary);

    final StateRootCommitter stateRootCommitter =
        protocolSpec
            .getStateRootCommitterFactory()
            .forBlock(protocolContext, blockHeader, blockAccessList, worldState.isStorageFrozen())
            .timed(blockProcessingMetrics.stateRootCalculationTimer());

    final Optional<BlockAccessListBuilder> blockAccessListBuilder =
        context
            .getBlockAccessListFactory(protocolSpec)
            .map(BlockAccessListFactory::newBlockAccessListBuilder);

    Optional<ParallelBlockTransactionProcessor> parallelProcessor = Optional.empty();
    try {
      final Optional<AccessLocationTracker> preExecutionAccessLocationTracker =
          blockAccessListBuilder.map(
              b -> BlockAccessListBuilder.createPreExecutionAccessLocationTracker());
      Optional<BlockHeader> maybeParentHeader =
          blockchain.getBlockHeader(blockHeader.getParentHash());
      final BlockProcessingContext blockProcessingContext =
          new BlockProcessingContext(
              blockHeader,
              worldState,
              protocolSpec,
              blockHashLookup,
              !blockTracer.isEnabled() ? OperationTracer.NO_TRACING : blockTracer,
              blockAccessListBuilder,
              maybeParentHeader.map(BlockHeader::getTimestamp));
      protocolSpec
          .getPreExecutionProcessor()
          .process(blockProcessingContext, preExecutionAccessLocationTracker);

      Wei blobGasPrice =
          maybeParentHeader
              .map(
                  parentHeader ->
                      protocolSpec
                          .getFeeMarket()
                          .blobGasPricePerGas(
                              calculateExcessBlobGasForParent(protocolSpec, parentHeader)))
              .orElse(Wei.ZERO);

      if (!context.isSequentialExecutionRequested()) {
        parallelProcessor =
            startParallelExecution(
                protocolContext,
                blockHeader,
                transactions,
                miningBeneficiary,
                blockHashLookup,
                blobGasPrice,
                blockAccessListBuilder,
                blockAccessList,
                maybeParentHeader);
      }

      boolean parallelizedTxFound = false;
      int nbParallelTx = 0;

      // EIP-7805: the omitted inclusion list transactions, grouped by the index of the payload at
      // which their omission is evaluated. A claim names the index, applies only to a Profile 2
      // candidate, and is bounded by the end of the payload; every other omission is evaluated at
      // the end. The omission of a transaction is valid if it could not have been included at
      // that point of the payload, and the VERIFY budget fill excuses the omission of the
      // candidates no committee position admits.
      final InclusionListTransactions inclusionListTransactions =
          context.getInclusionListTransactions();
      final Collection<Transaction> omittedIlTransactions =
          inclusionListTransactions.notIncludedIn(transactions);
      final Set<Hash> admittedIlCandidates =
          omittedIlTransactions.isEmpty()
              ? Set.of()
              : Profile2Candidates.admittedCandidates(inclusionListTransactions);
      final Map<Long, List<Transaction>> omittedIlTransactionsByIndex =
          omittedIlTransactions.stream()
              .collect(
                  Collectors.groupingBy(
                      tx ->
                          Profile2Candidates.isCandidate(tx)
                              ? inclusionListTransactions.evaluationIndexOf(
                                  tx.getHash(), transactions.size())
                              : (long) transactions.size()));
      final List<Transaction> unjustifiedIlOmissions = new ArrayList<>();

      for (int i = 0; i < transactions.size(); i++) {
        // EIP-7805: evaluate the omissions claimed at this point of the payload, on the state
        // after the previous transactions
        if (omittedIlTransactionsByIndex.containsKey((long) i)) {
          unjustifiedIlOmissions.addAll(
              InclusionListValidator.unjustifiedOmissions(
                  protocolSpec,
                  worldState.updater(),
                  blockHeader,
                  cumulativeExecutionGasUsed,
                  cumulativeStateGasUsed,
                  omittedIlTransactionsByIndex.get((long) i),
                  admittedIlCandidates));
        }

        final WorldUpdater blockUpdater = worldState.updater();
        final Transaction transaction = transactions.get(i);
        WorldUpdater transactionUpdater = blockUpdater.updater();
        if (!(transactionUpdater instanceof StackedUpdater<?, ?>)) {
          transactionUpdater = blockUpdater;
        }
        // EIP-8141: a frame transaction's gas is derived from its frames and signature entries,
        // so it only means anything once those are statically valid -- an undefined signature
        // scheme has no verification cost and saturates the intrinsic gas. Check static validity
        // first, or the budget check below rejects such a transaction as a gas failure and the
        // frame constraint that actually made it invalid is never reported. The fee budget is
        // left to the frame transaction processor, because the reference implementation checks
        // it after the block capacity.
        if (transaction.getType().supportsFrames()) {
          final ValidationResult<TransactionInvalidReason> frameValidity =
              protocolSpec
                  .getTransactionValidatorFactory()
                  .get()
                  .validate(
                      transaction,
                      blockHeader.getBaseFee(),
                      Optional.ofNullable(blobGasPrice),
                      FRAME_STATIC_VALIDATION_PARAMS);
          if (!frameValidity.isValid()) {
            final String errorMessage =
                MessageFormat.format(
                    "Block processing error: transaction invalid {0}. Block {1} Transaction {2}",
                    frameValidity.getErrorMessage(),
                    blockHeader.getHash().getBytes().toHexString(),
                    transaction.getHash().getBytes().toHexString());
            LOG.info(errorMessage);
            if (worldState instanceof BonsaiWorldState) {
              ((BonsaiWorldStateUpdateAccumulator) blockUpdater).reset();
            }
            return new BlockProcessingResult(Optional.empty(), errorMessage);
          }
        }

        // EIP-8037: per-dimension 2D-aware budget check using
        // worst-case execution and state consumption derived from transaction intrinsics.
        if (!hasAvailableBlockBudget(
            blockHeader,
            transaction,
            cumulativeExecutionGasUsed,
            cumulativeStateGasUsed,
            protocolSpec)) {
          resetWorldStateOnFailure(worldState);
          return BlockProcessingResult.INSUFFICIENT_BLOCK_GAS;
        }

        final Optional<AccessLocationTracker> transactionLocationTracker =
            createTransactionAccessLocationTracker(blockAccessListBuilder, i);
        TransactionProcessingResult transactionProcessingResult =
            processTransaction(
                parallelProcessor,
                blockProcessingContext,
                transactionUpdater,
                blobGasPrice,
                miningBeneficiary,
                transaction,
                i,
                blockHashLookup,
                transactionLocationTracker);

        if (transactionProcessingResult.isInvalid()) {
          String errorMessage =
              MessageFormat.format(
                  "Block processing error: transaction invalid {0}. Block {1} Transaction {2}",
                  transactionProcessingResult.getValidationResult().getErrorMessage(),
                  blockHeader.getHash().getBytes().toHexString(),
                  transaction.getHash().getBytes().toHexString());
          LOG.info(errorMessage);
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), errorMessage);
        }

        applyPartialBlockAccessView(
            transactionProcessingResult.getPartialBlockAccessView(), blockAccessListBuilder);

        if (transactionUpdater instanceof StackedUpdater<?, ?>) {
          transactionUpdater.commit();
        }
        blockUpdater.commit();
        blockUpdater.markTransactionBoundary();

        // EIP-7778: Update both cumulative gas values
        // Block gas uses protocol-specific strategy (pre-refund for Amsterdam+)
        cumulativeExecutionGasUsed +=
            protocolSpec
                .getBlockGasAccountingStrategy()
                .calculateTransactionExecutionGas(transaction, transactionProcessingResult);
        // Receipt gas always uses standard post-refund calculation
        cumulativeReceiptGasUsed +=
            BlockGasAccountingStrategy.calculateReceiptGas(
                transaction, transactionProcessingResult);
        cumulativeStateGasUsed += transactionProcessingResult.getStateGasUsed();

        // EIP-8037: Post-processing check — verify gas metered doesn't exceed block gas limit.
        final long gasMeteredSoFar =
            protocolSpec
                .getBlockGasAccountingStrategy()
                .effectiveGasUsed(cumulativeExecutionGasUsed, cumulativeStateGasUsed);
        if (gasMeteredSoFar > blockHeader.getGasLimit()) {
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), "gas metered exceeds block gas limit");
        }

        final var optionalVersionedHashes = transaction.getVersionedHashes();
        if (optionalVersionedHashes.isPresent()) {
          final var versionedHashes = optionalVersionedHashes.get();
          currentBlobGasUsed +=
              (versionedHashes.size() * protocolSpec.getGasCalculator().getBlobGasPerBlob());
        }

        final TransactionReceipt transactionReceipt =
            transactionReceiptFactory.create(
                transaction.getType(),
                transactionProcessingResult,
                worldState,
                cumulativeReceiptGasUsed);
        receipts.add(transactionReceipt);
        if (!parallelizedTxFound
            && transactionProcessingResult.getIsProcessedInParallel().isPresent()) {
          parallelizedTxFound = true;
          nbParallelTx = 1;
        } else if (transactionProcessingResult.getIsProcessedInParallel().isPresent()) {
          nbParallelTx++;
        }
      }

      final var optionalHeaderBlobGasUsed = blockHeader.getBlobGasUsed();
      if (optionalHeaderBlobGasUsed.isPresent()) {
        final long headerBlobGasUsed = optionalHeaderBlobGasUsed.get();
        if (currentBlobGasUsed != headerBlobGasUsed) {
          String errorMessage =
              String.format(
                  "block did not consume expected blob gas: header %d, transactions %d",
                  headerBlobGasUsed, currentBlobGasUsed);
          LOG.error(errorMessage);
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), errorMessage);
        }
      }

      // EIP-7805: the omissions without a claim, and those claimed at the end of the payload, are
      // evaluated against the state after the block txs, before withdrawals
      if (omittedIlTransactionsByIndex.containsKey((long) transactions.size())) {
        unjustifiedIlOmissions.addAll(
            InclusionListValidator.unjustifiedOmissions(
                protocolSpec,
                worldState.updater(),
                blockHeader,
                cumulativeExecutionGasUsed,
                cumulativeStateGasUsed,
                omittedIlTransactionsByIndex.get((long) transactions.size()),
                admittedIlCandidates));
      }

      final Optional<AccessLocationTracker> postExecutionAccessLocationTracker =
          blockAccessListBuilder.map(
              b ->
                  BlockAccessListBuilder.createPostExecutionAccessLocationTracker(
                      transactions.size()));

      final Optional<WithdrawalsProcessor> maybeWithdrawalsProcessor =
          protocolSpec.getWithdrawalsProcessor();
      if (maybeWithdrawalsProcessor.isPresent() && maybeWithdrawals.isPresent()) {
        try {
          maybeWithdrawalsProcessor
              .get()
              .processWithdrawals(
                  maybeWithdrawals.get(),
                  worldState.updater(),
                  postExecutionAccessLocationTracker,
                  blockAccessListBuilder);
        } catch (final Exception e) {
          LOG.error("failed processing withdrawals", e);
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), e);
        }
      }

      Optional<List<Request>> maybeRequests = Optional.empty();
      try {
        // EIP-7685: process EL requests
        final Optional<RequestProcessorCoordinator> requestProcessor =
            protocolSpec.getRequestProcessorCoordinator();
        if (requestProcessor.isPresent()) {
          RequestProcessingContext requestProcessingContext =
              new RequestProcessingContext(blockProcessingContext, receipts);
          maybeRequests =
              Optional.of(
                  requestProcessor
                      .get()
                      .process(requestProcessingContext, postExecutionAccessLocationTracker));
        }
      } catch (final Exception e) {
        LOG.error("failed processing requests", e);
        resetWorldStateOnFailure(worldState);
        return new BlockProcessingResult(Optional.empty(), e);
      }

      applyAccessLocationTracker(
          postExecutionAccessLocationTracker,
          blockAccessListBuilder,
          worldState.updater().updater());

      final var optionalRequestsHash = blockHeader.getRequestsHash();
      if (maybeRequests.isPresent()) {
        if (optionalRequestsHash.isEmpty()) {
          final String errorMessage =
              "Block has execution requests but header is missing the requestsHash field";
          LOG.error(errorMessage);
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), errorMessage);
        }
        final List<Request> requests = maybeRequests.get();
        final Hash headerRequestsHash = optionalRequestsHash.get();
        Hash calculatedRequestHash = BodyValidation.requestsHash(requests);
        if (!calculatedRequestHash.equals(headerRequestsHash)) {
          String errorMessage =
              String.format(
                  "Requests hash mismatch, calculated: %s header: %s",
                  calculatedRequestHash.getBytes().toHexString(),
                  headerRequestsHash.getBytes().toHexString());
          LOG.error(errorMessage);
          resetWorldStateOnFailure(worldState);
          return new BlockProcessingResult(Optional.empty(), errorMessage);
        }
      }

      if (!protocolSpec
          .getBlockRewardProcessor()
          .rewardBeneficiaries(worldState, blockHeader, ommers, miningBeneficiary)) {
        // no need to log, rewardBeneficiaries logs the error.
        resetWorldStateOnFailure(worldState);
        return new BlockProcessingResult(Optional.empty(), "ommer too old");
      }

      final Optional<BlockAccessList> maybeBlockAccessList;
      try {
        if (blockAccessListBuilder.isPresent()) {
          final BlockAccessList bal = blockAccessListBuilder.get().build();
          final Optional<BlockAccessListValidationError> constructedBalError =
              protocolSpec
                  .getBlockAccessListValidator()
                  .validateExecutedBlockAccessListAfterBuild(
                      bal,
                      blockHeader,
                      blockAccessList,
                      balConfiguration.shouldLogBalsOnMismatch());
          if (constructedBalError.isPresent()) {
            resetWorldStateOnFailure(worldState);
            return new BlockProcessingResult(
                Optional.empty(),
                constructedBalError.get().errorMessage(),
                false,
                Optional.of(bal));
          }
          maybeBlockAccessList = Optional.of(bal);
          blockProcessingMetrics.recordBlockAccessListMetrics(bal);
        } else {
          maybeBlockAccessList = Optional.empty();
        }
      } catch (Exception e) {
        LOG.error("Error validating block access list", e);
        resetWorldStateOnFailure(worldState);
        return new BlockProcessingResult(Optional.empty(), e);
      }

      // EIP-7805: with the complete payload known, excuse the omitted inclusion list transactions
      // whose bytes do not fit its remaining size capacity
      final InclusionListValidationResult inclusionListValidationResult =
          InclusionListValidator.toResult(
              InclusionListValidator.withoutPayloadSizeExcuse(
                  unjustifiedIlOmissions, transactions, maybeBlockAccessList, maybeRequests));

      LOG.trace("traceEndBlock for {}", blockHeader.getNumber());
      blockTracer.traceEndBlock(blockHeader, blockBody);

      // EIP-8037: gas_metered = max(cumulative_execution, cumulative_state)
      final long gasMetered = Math.max(cumulativeExecutionGasUsed, cumulativeStateGasUsed);

      // persisting moves a head world state onto the block, so a mismatch must be caught first
      final Optional<BlockExecutionContext.OutputValidator> outputValidator =
          context.getOutputValidator();
      if (outputValidator.isPresent() && !outputValidator.get().validate(receipts, gasMetered)) {
        resetWorldStateOnFailure(worldState);
        return new BlockProcessingResult(
            Optional.empty(), "failed to validate output of imported block");
      }

      try {
        worldState.persist(blockHeader, stateRootCommitter);
      } catch (MerkleTrieException e) {
        // kept out of the catch below, the outer catch resets the accumulator and rethrows it
        throw e;
      } catch (StateRootMismatchException ex) {
        LOG.info(
            "failed persisting block due to stateroot mismatch; expected {}, actual {}",
            ex.getExpectedRoot().getBytes().toHexString(),
            ex.getActualRoot().getBytes().toHexString());
        return new BlockProcessingResult(Optional.empty(), ex.getMessage());
      } catch (Exception e) {
        LOG.error("failed persisting block", e);
        return new BlockProcessingResult(Optional.empty(), e);
      }

      return new BlockProcessingResult(
          Optional.of(
              new BlockProcessingOutputs(
                  worldState,
                  receipts,
                  maybeRequests,
                  maybeBlockAccessList,
                  gasMetered,
                  blockHashLookup.getAccessedAncestors(),
                  inclusionListValidationResult)),
          parallelizedTxFound ? Optional.of(nbParallelTx) : Optional.empty());
    } catch (final MerkleTrieException | StorageException e) {
      // the block may be processed again on this world state, without the transactions before
      resetWorldStateOnFailure(worldState);
      throw e;
    } finally {
      stateRootCommitter.cancel();
      parallelProcessor.ifPresent(
          processor -> {
            try {
              // Cancel any speculative futures not yet consumed by the main loop.
              processor.abort();
            } catch (final Exception e) {
              LOG.debug("Error aborting parallel transaction execution futures", e);
            }
          });
    }
  }

  /**
   * Starts executing the block's transactions speculatively in parallel, before they are executed
   * in order. The returned processor is handed to {@link #processTransaction} for each transaction
   * and aborted once the block is processed. Not called when the {@link BlockExecutionContext}
   * requests sequential execution. Starts nothing by default.
   */
  @SuppressWarnings("unused") // the parameters are used by subclasses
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
    return Optional.empty();
  }

  /**
   * Processes a transaction of the block, by default sequentially. Subclasses may instead return
   * the result {@code parallelProcessor} computed for it.
   */
  @SuppressWarnings("unused") // parallelProcessor and location are used by subclasses
  protected TransactionProcessingResult processTransaction(
      final Optional<ParallelBlockTransactionProcessor> parallelProcessor,
      final BlockProcessingContext blockProcessingContext,
      final WorldUpdater transactionUpdater,
      final Wei blobGasPrice,
      final Address miningBeneficiary,
      final Transaction transaction,
      final int location,
      final BlockHashLookup blockHashLookup,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    return processTransactionSequentially(
        blockProcessingContext,
        transactionUpdater,
        blobGasPrice,
        miningBeneficiary,
        transaction,
        blockHashLookup,
        accessLocationTracker);
  }

  /** Processes a transaction on the state left by the transactions before it. */
  protected final TransactionProcessingResult processTransactionSequentially(
      final BlockProcessingContext blockProcessingContext,
      final WorldUpdater transactionUpdater,
      final Wei blobGasPrice,
      final Address miningBeneficiary,
      final Transaction transaction,
      final BlockHashLookup blockHashLookup,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    return transactionProcessor.processTransaction(
        transactionUpdater,
        blockProcessingContext.getBlockHeader(),
        transaction,
        miningBeneficiary,
        blockProcessingContext.getOperationTracer(),
        blockHashLookup,
        TransactionValidationParams.processingBlock(),
        blobGasPrice,
        accessLocationTracker);
  }

  @VisibleForTesting
  @SuppressWarnings(
      "java:S2629") // INFO level logging rarely disabled in this project per maintainer feedback
  final boolean hasAvailableBlockBudget(
      final BlockHeader blockHeader,
      final Transaction transaction,
      final long cumulativeExecutionGasUsed,
      final long cumulativeStateGasUsed,
      final ProtocolSpec protocolSpec) {
    final BlockGasAccountingStrategy strategy = protocolSpec.getBlockGasAccountingStrategy();
    final var gasCalculator = protocolSpec.getGasCalculator();
    if (!strategy.hasBlockCapacity(
        transaction,
        gasCalculator.stateGasCostCalculator().transactionExecutionGasLimit(),
        cumulativeExecutionGasUsed,
        cumulativeStateGasUsed,
        blockHeader.getGasLimit())) {
      LOG.info(
          "Block processing error: transaction gas limit {} exceeds available block budget"
              + " (execution={}, state={}, limit={}). Block {} Transaction {}",
          transaction.getGasLimit(),
          cumulativeExecutionGasUsed,
          cumulativeStateGasUsed,
          blockHeader.getGasLimit(),
          blockHeader.getHash().getBytes().toHexString(),
          transaction.getHash().getBytes().toHexString());
      return false;
    }

    return true;
  }

  // the world state can be reused for another block on the same parent, which must not see the
  // changes of the failed block
  private static void resetWorldStateOnFailure(final MutableWorldState worldState) {
    if (worldState instanceof BonsaiWorldState) {
      ((BonsaiWorldStateUpdateAccumulator) worldState.updater()).reset();
    }
  }

  private Optional<AccessLocationTracker> createTransactionAccessLocationTracker(
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final int transactionLocation) {
    return blockAccessListBuilder.map(
        b -> BlockAccessListBuilder.createTransactionAccessLocationTracker(transactionLocation));
  }

  private void applyAccessLocationTracker(
      final Optional<AccessLocationTracker> accessLocationTracker,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final WorldUpdater updater) {
    accessLocationTracker.ifPresent(
        tracker ->
            blockAccessListBuilder.ifPresent(
                builder -> builder.apply(tracker.createPartialBlockAccessView(updater))));
  }

  private void applyPartialBlockAccessView(
      final Optional<PartialBlockAccessView> partialBlockAccessView,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder) {
    partialBlockAccessView.ifPresent(
        view -> blockAccessListBuilder.ifPresent(builder -> builder.apply(view)));
  }
}
