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
package org.hyperledger.besu.ethereum.blockcreation;

import static org.hyperledger.besu.ethereum.core.BlockHeaderBuilder.createPending;
import static org.hyperledger.besu.ethereum.mainnet.feemarket.ExcessBlobGasCalculator.calculateExcessBlobGasForParent;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.blockcreation.txselection.BlockTransactionSelector;
import org.hyperledger.besu.ethereum.blockcreation.txselection.TransactionSelectionResults;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.BlockHeaderFunctions;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.core.SealableBlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.AbstractBlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ScheduleBasedBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.WithdrawalsProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListFactory;
import org.hyperledger.besu.ethereum.mainnet.feemarket.ExcessBlobGasCalculator;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessingContext;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessorCoordinator;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.DefaultStateRootCommitter;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.PathBasedWorldState;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.securitymodule.SecurityModuleException;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;
import org.hyperledger.besu.plugin.services.worldstate.StateRootComputation;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractBlockCreator implements AsyncBlockCreator {

  public interface ExtraDataCalculator {

    Bytes get(final BlockHeader parent);
  }

  private static final Logger LOG = LoggerFactory.getLogger(AbstractBlockCreator.class);
  private static final StateRootCommitter STATE_ROOT_COMMITTER = new DefaultStateRootCommitter();

  private final MiningBeneficiaryCalculator miningBeneficiaryCalculator;
  private final ExtraDataCalculator extraDataCalculator;
  private final TransactionPool transactionPool;
  protected final MiningConfiguration miningConfiguration;
  protected final ProtocolContext protocolContext;
  protected final ProtocolSchedule protocolSchedule;
  protected final BlockHeaderFunctions blockHeaderFunctions;
  private final EthScheduler ethScheduler;
  private final AtomicBoolean isCancelled = new AtomicBoolean(false);
  private volatile @Nullable BlockTransactionSelector selector;

  protected AbstractBlockCreator(
      final MiningConfiguration miningConfiguration,
      final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
      final ExtraDataCalculator extraDataCalculator,
      final TransactionPool transactionPool,
      final ProtocolContext protocolContext,
      final ProtocolSchedule protocolSchedule,
      final EthScheduler ethScheduler) {
    this.miningConfiguration = miningConfiguration;
    this.miningBeneficiaryCalculator = miningBeneficiaryCalculator;
    this.extraDataCalculator = extraDataCalculator;
    this.transactionPool = transactionPool;
    this.protocolContext = protocolContext;
    this.protocolSchedule = protocolSchedule;
    this.ethScheduler = ethScheduler;
    blockHeaderFunctions = ScheduleBasedBlockHeaderFunctions.create(protocolSchedule);
  }

  /**
   * Create block will create a new block at the head of the blockchain specified in the
   * protocolContext.
   *
   * <p>It will select transactions from the PendingTransaction list for inclusion in the Block
   * body, and will supply an empty Ommers list.
   *
   * <p>Once transactions have been selected and applied to a disposable/temporary world state, the
   * block reward is paid to the relevant coinbase, and a sealable header is constructed.
   *
   * <p>The sealableHeader is then provided to child instances for sealing (i.e. proof of work or
   * otherwise).
   *
   * <p>The constructed block is then returned.
   *
   * @return a block with appropriately selected transactions, seals and ommers.
   */
  @Override
  public BlockCreationResult createBlock(final long timestamp, final BlockHeader parentHeader) {
    return createBlock(Optional.empty(), Optional.empty(), timestamp, parentHeader);
  }

  @Override
  public BlockCreationResult createBlock(
      final List<Transaction> transactions,
      final List<BlockHeader> ommers,
      final long timestamp,
      final BlockHeader parentHeader) {
    return createBlock(Optional.of(transactions), Optional.of(ommers), timestamp, parentHeader);
  }

  @Override
  public BlockCreationResult createBlock(
      final Optional<List<Transaction>> maybeTransactions,
      final Optional<List<BlockHeader>> maybeOmmers,
      final long timestamp,
      final BlockHeader parentHeader) {
    return createBlock(
        maybeTransactions,
        maybeOmmers,
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        timestamp,
        true,
        parentHeader);
  }

  @Override
  public BlockCreationResult createEmptyWithdrawalsBlock(
      final long timestamp, final BlockHeader parentHeader) {
    throw new UnsupportedOperationException("Only used by BFT block creators");
  }

  public BlockCreationResult createBlock(
      final Optional<List<Transaction>> maybeTransactions,
      final Optional<List<BlockHeader>> maybeOmmers,
      final Optional<List<Withdrawal>> maybeWithdrawals,
      final long timestamp,
      final BlockHeader parentHeader) {
    return createBlock(
        maybeTransactions,
        maybeOmmers,
        maybeWithdrawals,
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        timestamp,
        true,
        parentHeader);
  }

  public BlockCreationResult createBlock(
      final Optional<List<Transaction>> maybeTransactions,
      final Optional<List<BlockHeader>> maybeOmmers,
      final Optional<List<Withdrawal>> maybeWithdrawals,
      final Optional<Bytes32> maybePrevRandao,
      final Optional<Bytes32> maybeParentBeaconBlockRoot,
      final Optional<Long> maybeSlotNumber,
      final Optional<Long> maybeTargetGasLimit,
      final long timestamp,
      final boolean rewardCoinbase,
      final BlockHeader parentHeader) {
    return createBlock(
        maybeTransactions,
        maybeOmmers,
        maybeWithdrawals,
        maybePrevRandao,
        maybeParentBeaconBlockRoot,
        maybeSlotNumber,
        maybeTargetGasLimit,
        timestamp,
        rewardCoinbase,
        parentHeader,
        Set.of());
  }

  public BlockCreationResult createBlock(
      final Optional<List<Transaction>> maybeTransactions,
      final Optional<List<BlockHeader>> maybeOmmers,
      final Optional<List<Withdrawal>> maybeWithdrawals,
      final Optional<Bytes32> maybePrevRandao,
      final Optional<Bytes32> maybeParentBeaconBlockRoot,
      final Optional<Long> maybeSlotNumber,
      final Optional<Long> maybeTargetGasLimit,
      final long timestamp,
      final boolean rewardCoinbase,
      final BlockHeader parentHeader,
      final Set<Transaction> inclusionListTransactions) {

    final var timings = new BlockCreationTiming();

    try (final DisposableWorldState disposable =
        new DisposableWorldState(
            duplicateWorldStateAtParent(parentHeader), parentHeader.getNumber() + 1)) {
      final MutableWorldState disposableWorldState = disposable.worldState;
      timings.register("duplicateWorldState");
      final ProtocolSpec newProtocolSpec =
          protocolSchedule.getForNextBlockHeader(parentHeader, timestamp);

      final ProcessableBlockHeader processableBlockHeader =
          createPending(
                  newProtocolSpec,
                  parentHeader,
                  miningConfiguration,
                  timestamp,
                  maybePrevRandao,
                  maybeParentBeaconBlockRoot,
                  maybeSlotNumber,
                  maybeTargetGasLimit)
              .buildProcessableBlockHeader();

      final Address miningBeneficiary =
          miningBeneficiaryCalculator.getMiningBeneficiary(timestamp, processableBlockHeader);

      final List<BlockHeader> ommers = maybeOmmers.orElse(selectOmmers());

      final var selectorsStateManager = new SelectorsStateManager();
      final var pluginTransactionSelector =
          miningConfiguration
              .getTransactionSelectionService()
              .createPluginTransactionSelector(processableBlockHeader, selectorsStateManager);
      final var operationTracer = pluginTransactionSelector.getOperationTracer();
      operationTracer.traceStartBlock(
          disposableWorldState, processableBlockHeader, miningBeneficiary);

      final Optional<BlockAccessListBuilder> blockAccessListBuilder =
          newProtocolSpec
              .getBlockAccessListFactory()
              .map(BlockAccessListFactory::newBlockAccessListBuilder);
      final Optional<AccessLocationTracker> preExecutionAccessLocationTracker =
          blockAccessListBuilder.map(
              b -> BlockAccessListBuilder.createPreExecutionAccessLocationTracker());

      final Wei blobGasPrice = blobGasPrice(newProtocolSpec, parentHeader);

      BlockProcessingContext blockProcessingContext =
          new BlockProcessingContext(
              processableBlockHeader,
              disposableWorldState,
              newProtocolSpec,
              newProtocolSpec
                  .getPreExecutionProcessor()
                  .createBlockHashLookup(protocolContext.getBlockchain(), processableBlockHeader),
              operationTracer,
              blockAccessListBuilder,
              miningBeneficiary,
              blobGasPrice);
      newProtocolSpec
          .getPreExecutionProcessor()
          .process(blockProcessingContext, preExecutionAccessLocationTracker);

      final TrieLogPersistence trieLogPersistence =
          effectiveTrieLogPersistence(disposableWorldState);
      timings.register("preTxsSelection");
      final TransactionSelectionResults transactionResults =
          selectTransactions(
              processableBlockHeader,
              disposableWorldState,
              maybeTransactions,
              miningBeneficiary,
              newProtocolSpec,
              pluginTransactionSelector,
              selectorsStateManager,
              parentHeader,
              blockAccessListBuilder,
              inclusionListTransactions,
              trieLogPersistence == TrieLogPersistence.DEFERRED);
      transactionResults.logSelectionStats();
      timings.register("txsSelection");
      timings.registerValue(
          "selectedTxsEvaluation",
          Duration.ofNanos(transactionResults.getSelectedTxsEvaluationTimeNanos()));

      final Optional<AccessLocationTracker> postExecutionAccessLocationTracker =
          blockAccessListBuilder.map(
              b ->
                  BlockAccessListBuilder.createPostExecutionAccessLocationTracker(
                      transactionResults.getSelectedTransactions().size()));

      final Optional<WithdrawalsProcessor> maybeWithdrawalsProcessor =
          newProtocolSpec.getWithdrawalsProcessor();

      final boolean withdrawalsCanBeProcessed =
          maybeWithdrawalsProcessor.isPresent() && maybeWithdrawals.isPresent();
      if (withdrawalsCanBeProcessed) {
        maybeWithdrawalsProcessor
            .get()
            .processWithdrawals(
                maybeWithdrawals.get(),
                disposableWorldState.updater(),
                postExecutionAccessLocationTracker,
                blockAccessListBuilder);
      }

      // EIP-7685: process EL requests
      final Optional<RequestProcessorCoordinator> requestProcessor =
          newProtocolSpec.getRequestProcessorCoordinator();
      RequestProcessingContext requestProcessingContext =
          new RequestProcessingContext(blockProcessingContext, transactionResults.getReceipts());

      Optional<List<Request>> maybeRequests =
          requestProcessor.map(
              processor ->
                  processor.process(requestProcessingContext, postExecutionAccessLocationTracker));

      if (rewardCoinbase
          && !newProtocolSpec
              .getBlockRewardProcessor()
              .rewardBeneficiaries(
                  disposableWorldState,
                  processableBlockHeader,
                  ommers,
                  miningBeneficiary,
                  postExecutionAccessLocationTracker,
                  blockAccessListBuilder)) {
        LOG.trace("Failed to apply mining reward, exiting.");
        throw new RuntimeException("Failed to apply mining reward.");
      }

      postExecutionAccessLocationTracker.ifPresent(
          tracker ->
              blockAccessListBuilder.ifPresent(
                  builder -> builder.apply(tracker, disposableWorldState.updater().updater())));

      final GasUsage usage =
          computeExcessBlobGas(transactionResults, newProtocolSpec, parentHeader);

      // computed once on the accumulator, persist reuses it to save the trie log
      final StateRootComputation stateRoot =
          stateRootForTrieLog(disposableWorldState, transactionResults, trieLogPersistence);
      BlockHeaderBuilder builder =
          BlockHeaderBuilder.create()
              .populateFrom(processableBlockHeader)
              .ommersHash(BodyValidation.ommersHash(ommers))
              .stateRoot(stateRoot != null ? stateRoot.root() : disposableWorldState.rootHash())
              .transactionsRoot(
                  BodyValidation.transactionsRoot(transactionResults.getSelectedTransactions()))
              .receiptsRoot(BodyValidation.receiptsRoot(transactionResults.getReceipts()))
              .logsBloom(BodyValidation.logsBloom(transactionResults.getReceipts()))
              .gasUsed(
                  Math.max(
                      transactionResults.getCumulativeExecutionGasUsed(),
                      transactionResults.getCumulativeStateGasUsed()))
              .extraData(extraDataCalculator.get(parentHeader))
              .withdrawalsRoot(
                  withdrawalsCanBeProcessed
                      ? BodyValidation.withdrawalsRoot(maybeWithdrawals.get())
                      : null)
              .requestsHash(maybeRequests.map(BodyValidation::requestsHash).orElse(null));

      final Optional<BlockAccessList> blockAccessList =
          blockAccessListBuilder.map(BlockAccessListBuilder::build);
      blockAccessList.ifPresent(b -> builder.balHash(BodyValidation.balHash(b)));
      if (usage != null) {
        builder.blobGasUsed(usage.used.toLong()).excessBlobGas(usage.excessBlobGas);
      }

      final SealableBlockHeader sealableBlockHeader = builder.buildSealableBlockHeader();

      final BlockHeader blockHeader = createFinalBlockHeader(sealableBlockHeader);

      final Optional<List<Withdrawal>> withdrawals =
          withdrawalsCanBeProcessed ? maybeWithdrawals : Optional.empty();
      final BlockBody blockBody =
          new BlockBody(transactionResults.getSelectedTransactions(), ommers, withdrawals);
      final Block block = new Block(blockHeader, blockBody);

      operationTracer.traceEndBlock(blockHeader, blockBody);
      timings.register("blockAssembled");
      final Optional<Runnable> trieLogWrite =
          stateRoot != null
              ? keepTrieLog(
                  disposableWorldState, blockHeader, stateRoot, trieLogPersistence, timings)
              : Optional.empty();
      return new BlockCreationResult(
          block, transactionResults, timings, blockAccessList, maybeRequests, trieLogWrite);
    } catch (final SecurityModuleException ex) {
      throw new IllegalStateException("Failed to create block signature", ex);
    } catch (final CancellationException | StorageException ex) {
      throw ex;
    } catch (final Exception ex) {
      throw new IllegalStateException(
          "Block creation failed unexpectedly. Will restart on next block added to chain.", ex);
    }
  }

  /** Controls when to write the trie log for a created block with transactions. */
  protected enum TrieLogPersistence {
    /** Leaves any trie log write to block import. */
    NONE,
    /** Writes the trie log during block creation. */
    IMMEDIATE,
    /** Leaves the write for the caller via {@link BlockCreationResult#getTrieLogWrite()}. */
    DEFERRED
  }

  /** Returns the requested trie log persistence for created blocks. */
  protected TrieLogPersistence trieLogPersistence() {
    return TrieLogPersistence.NONE;
  }

  private TrieLogPersistence effectiveTrieLogPersistence(final MutableWorldState worldState) {
    if (!(worldState instanceof PathBasedWorldState pathBasedWorldState)) {
      return TrieLogPersistence.NONE;
    }
    final TrieLogPersistence requested = trieLogPersistence();
    return requested == TrieLogPersistence.DEFERRED && !pathBasedWorldState.canDeferTrieLog()
        ? TrieLogPersistence.NONE
        : requested;
  }

  /**
   * Header whose hash keys the trie log of a created block, the block header by default.
   *
   * @param blockHeader the created block header
   * @return the header whose hash keys the trie log
   */
  protected BlockHeader trieLogKeyHeader(final BlockHeader blockHeader) {
    return blockHeader;
  }

  private @Nullable StateRootComputation stateRootForTrieLog(
      final MutableWorldState worldState,
      final TransactionSelectionResults transactionResults,
      final TrieLogPersistence trieLogPersistence) {
    return trieLogPersistence != TrieLogPersistence.NONE
            && !transactionResults.getSelectedTransactions().isEmpty()
        ? STATE_ROOT_COMMITTER.compute(worldState, null, worldState.updater())
        : null;
  }

  private Optional<Runnable> keepTrieLog(
      final MutableWorldState worldState,
      final BlockHeader blockHeader,
      final StateRootComputation stateRoot,
      final TrieLogPersistence trieLogPersistence,
      final BlockCreationTiming timings) {
    if (!(worldState instanceof PathBasedWorldState pathBasedWorldState)) {
      return Optional.empty();
    }
    final boolean defersTrieLog = trieLogPersistence == TrieLogPersistence.DEFERRED;
    if (defersTrieLog) {
      pathBasedWorldState.deferTrieLog();
    }
    try {
      pathBasedWorldState.persist(
          trieLogKeyHeader(blockHeader), (ws, header, updater) -> stateRoot);
      timings.register(defersTrieLog ? "trieLogDeferred" : "trieLogSaved");
      return Optional.of(pathBasedWorldState.takeTrieLogWrite());
    } catch (final RuntimeException e) {
      // block is still valid, import will just execute it again
      LOG.warn("Unable to save the trie log of created block {}", blockHeader.toLogString(), e);
      return Optional.empty();
    }
  }

  record GasUsage(BlobGas excessBlobGas, BlobGas used) {}

  private @Nullable GasUsage computeExcessBlobGas(
      final TransactionSelectionResults transactionResults,
      final ProtocolSpec newProtocolSpec,
      final BlockHeader parentHeader) {

    if (newProtocolSpec.getFeeMarket().implementsBlobFee()) {
      final var gasCalculator = newProtocolSpec.getGasCalculator();
      final int newBlobsCount =
          transactionResults.getTransactionsByType(TransactionType.BLOB).stream()
              .map(tx -> tx.getVersionedHashes().orElseThrow())
              .mapToInt(List::size)
              .sum();
      // casting parent excess blob gas to long since for the moment it should be well below that
      // limit
      BlobGas excessBlobGas =
          ExcessBlobGasCalculator.calculateExcessBlobGasForParent(newProtocolSpec, parentHeader);
      BlobGas used = BlobGas.of(gasCalculator.blobGasCost(newBlobsCount));
      return new GasUsage(excessBlobGas, used);
    }
    return null;
  }

  private static Wei blobGasPrice(final ProtocolSpec protocolSpec, final BlockHeader parentHeader) {
    return protocolSpec
        .getFeeMarket()
        .blobGasPricePerGas(calculateExcessBlobGasForParent(protocolSpec, parentHeader));
  }

  private TransactionSelectionResults selectTransactions(
      final ProcessableBlockHeader processableBlockHeader,
      final MutableWorldState disposableWorldState,
      final Optional<List<Transaction>> transactions,
      final Address miningBeneficiary,
      final ProtocolSpec protocolSpec,
      final PluginTransactionSelector pluginTransactionSelector,
      final SelectorsStateManager selectorsStateManager,
      final BlockHeader parentHeader,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final Set<Transaction> inclusionListTransactions,
      final boolean trackAccessedAncestors)
      throws RuntimeException {
    final MainnetTransactionProcessor transactionProcessor = protocolSpec.getTransactionProcessor();

    final AbstractBlockProcessor.TransactionReceiptFactory transactionReceiptFactory =
        protocolSpec.getTransactionReceiptFactory();

    final Wei blobGasPrice = blobGasPrice(protocolSpec, parentHeader);

    this.selector =
        new BlockTransactionSelector(
            miningConfiguration,
            transactionProcessor,
            protocolContext.getBlockchain(),
            disposableWorldState,
            transactionPool,
            processableBlockHeader,
            transactionReceiptFactory,
            miningBeneficiary,
            blobGasPrice,
            protocolSpec,
            pluginTransactionSelector,
            ethScheduler,
            selectorsStateManager,
            blockAccessListBuilder,
            inclusionListTransactions,
            trackAccessedAncestors);

    if (transactions.isPresent()) {
      return selector.evaluateTransactions(transactions.get());
    } else {
      return selector.buildTransactionListForBlock();
    }
  }

  private MutableWorldState duplicateWorldStateAtParent(final BlockHeader parentHeader) {
    final Hash parentStateRoot = parentHeader.getStateRoot();
    return protocolContext
        .getWorldStateArchive()
        .getWorldState(withBlockHeaderAndNoUpdateNodeHead(parentHeader))
        .orElseThrow(
            () -> {
              LOG.info("Unable to create block because world state is not available");
              return new CancellationException(
                  "World state not available for block "
                      + parentHeader.getNumber()
                      + " with state root "
                      + parentStateRoot);
            });
  }

  /**
   * The world state of the block being created. Closing it waits for the transaction selection
   * tasks to stop, since one that timed out can still be executing a transaction when the block is
   * assembled, and reads on a closed world state find nothing.
   */
  private final class DisposableWorldState implements AutoCloseable {
    private final MutableWorldState worldState;
    private final long blockNumber;

    private DisposableWorldState(final MutableWorldState worldState, final long blockNumber) {
      this.worldState = worldState;
      this.blockNumber = blockNumber;
    }

    @Override
    public void close() throws Exception {
      final var currSelector = selector;
      final var selectionDone =
          currSelector != null
              ? currSelector.selectionTasksDone()
              : CompletableFuture.<Void>completedFuture(null);
      if (selectionDone.isDone()) {
        worldState.close();
        return;
      }
      LOG.debug(
          "Transaction selection for block {} still running, the world state will be closed after it",
          blockNumber);
      final var waitTime = Stopwatch.createStarted();
      selectionDone.whenComplete((unused, error) -> closeWorldState(waitTime));
    }

    private void closeWorldState(final Stopwatch waitTime) {
      try {
        worldState.close();
        LOG.debug(
            "World state of block {} closed {}ms after the block was created",
            blockNumber,
            waitTime.elapsed(TimeUnit.MILLISECONDS));
      } catch (final Exception e) {
        LOG.warn("Failed to close the world state of block {}", blockNumber, e);
      }
    }
  }

  private List<BlockHeader> selectOmmers() {
    return Lists.newArrayList();
  }

  @Override
  public void cancel() {
    LOG.debug("Block creation cancellation requested");
    isCancelled.set(true);
    final var currSelector = selector;
    if (currSelector != null) {
      currSelector.cancel();
    }
  }

  @Override
  public boolean isCancelled() {
    return isCancelled.get();
  }

  protected abstract BlockHeader createFinalBlockHeader(
      final SealableBlockHeader sealableBlockHeader);

  @FunctionalInterface
  public interface MiningBeneficiaryCalculator {
    Address getMiningBeneficiary(long blockTimestamp, ProcessableBlockHeader parentHeader);
  }
}
