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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig.createStatefulConfigWithTrie;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.ImmutableTransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.NoOpTrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.NoOpBonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache.NoOpBonsaiWorldStateCacheManager;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

/**
 * Unit tests for ParallelizedConcurrentTransactionProcessor (Optimistic strategy). Tests verify: -
 * Collision detector is called with correct arguments - Fallback to sequential execution when
 * collision is detected - Access location tracker integration - Partial block access view updates
 */
@ExtendWith(MockitoExtension.class)
class OptimisticTransactionProcessorUnitTest {

  /** Stateless lookup for tests that exercise parallel processors (requires {@code fork}). */
  private static final BlockHashLookup EMPTY_BLOCK_HASH_LOOKUP =
      new BlockHashLookup() {
        @Override
        public Hash apply(final MessageFrame frame, final Long blockNumber) {
          return Hash.EMPTY;
        }

        @Override
        public BlockHashLookup forkForParallelWorker() {
          return this;
        }
      };

  private static final Address MINING_BENEFICIARY = Address.fromHexString("0x1");
  private static final Wei BLOB_GAS_PRICE = Wei.ZERO;
  private final Executor sameThreadExecutor = Runnable::run;

  @Mock private MainnetTransactionProcessor transactionProcessor;
  @Mock private TransactionCollisionDetector collisionDetector;

  private OptimisticConcurrentTransactionProcessor processor;
  private TestEnvironment env;

  @BeforeEach
  void setUp() {
    processor =
        new OptimisticConcurrentTransactionProcessor(transactionProcessor, collisionDetector);
    env = createTestEnvironment();
    // a mock's default empty Optional is a collision, so the check finds none unless a test stubs
    // it
    lenient()
        .when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
        .thenReturn(Optional.of(Map.of()));
  }

  private record TestEnvironment(
      ProtocolContext protocolContext,
      BlockHeader blockHeader,
      Optional<BlockHeader> maybeParentHeader,
      WorldStateArchive worldStateArchive,
      BonsaiWorldState worldState) {}

  private BonsaiWorldState createEmptyWorldState() {
    final BonsaiWorldStateKeyValueStorage storage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG);

    return new BonsaiWorldState(
        storage,
        new NoOpBonsaiCachedMerkleTrieLoader(),
        new NoOpBonsaiWorldStateCacheManager(
            storage, EvmConfiguration.DEFAULT, new BonsaiCodeCache()),
        new NoOpTrieLogManager(),
        EvmConfiguration.DEFAULT,
        createStatefulConfigWithTrie(),
        new BonsaiCodeCache());
  }

  private TestEnvironment createTestEnvironment() {
    final ProtocolContext protocolContext = mock(ProtocolContext.class);
    final BlockHeader parentHeader = mock(BlockHeader.class);
    final BlockHeader blockHeader = mock(BlockHeader.class);
    final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
    final BonsaiWorldState worldState = createEmptyWorldState();

    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(worldStateArchive.getWorldState(any())).thenReturn(Optional.of(worldState));
    when(parentHeader.getBlockHash()).thenReturn(Hash.ZERO);
    when(parentHeader.getStateRoot()).thenReturn(Hash.EMPTY_TRIE_HASH);

    return new TestEnvironment(
        protocolContext, blockHeader, Optional.of(parentHeader), worldStateArchive, worldState);
  }

  private Transaction mockTransaction() {
    final Transaction transaction = mock(Transaction.class);
    when(transaction.detachedCopy()).thenReturn(transaction);
    return transaction;
  }

  private void stubSuccessfulTransaction(final Optional<PartialBlockAccessView> partialView) {
    when(transactionProcessor.processTransaction(
            any(), any(), any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(
            TransactionProcessingResult.successful(
                Collections.emptyList(), 0, 0, Bytes.EMPTY, partialView, ValidationResult.valid()));
  }

  @Nested
  @DisplayName("Transaction Processing")
  class TransactionProcessingTests {

    @Test
    @DisplayName("Transaction processor is called with correct parameters")
    void transactionProcessorCalledWithCorrectParams() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      verify(transactionProcessor, times(1))
          .processTransaction(
              any(WorldUpdater.class),
              eq(env.blockHeader()),
              eq(transaction),
              eq(MINING_BENEFICIARY),
              any(OperationTracer.class),
              any(BlockHashLookup.class),
              eq(TransactionValidationParams.processingBlock()),
              eq(BLOB_GAS_PRICE),
              eq(Optional.empty()));
    }

    @Test
    @DisplayName("Transactions run with a tracer that lets EVM v2 share a journal between frames")
    void tracerAllowsTheJournal() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final ArgumentCaptor<OperationTracer> tracer = ArgumentCaptor.forClass(OperationTracer.class);
      verify(transactionProcessor)
          .processTransaction(
              any(), any(), any(), any(), tracer.capture(), any(), any(), any(), any());
      assertThat(tracer.getValue().allowsJournal()).isTrue();
    }

    @Test
    @DisplayName("Transaction processor is called once per transaction")
    void transactionProcessorCalledOncePerTransaction() {
      final Transaction tx1 = mockTransaction();
      final Transaction tx2 = mockTransaction();
      final Transaction tx3 = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(tx1, tx2, tx3),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      verify(transactionProcessor, times(3))
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("The worker computes the logs bloom of its result")
    void workerComputesTheLogsBloom() {
      final Transaction transaction = mockTransaction();
      final TransactionProcessingResult result =
          spy(
              TransactionProcessingResult.successful(
                  Collections.emptyList(),
                  0,
                  0,
                  Bytes.EMPTY,
                  Optional.empty(),
                  ValidationResult.valid()));
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(result);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      verify(result).getLogsBloom();
    }
  }

  @Nested
  @DisplayName("Parent header and world state loading")
  @MockitoSettings(
      strictness = Strictness.LENIENT) // outer @BeforeEach builds env unused by parent-absent test
  class ParentHeaderAndWorldStateTests {

    @Test
    @DisplayName("Does not query archive or process transaction when parent header is absent")
    void skipsProcessingWhenParentHeaderAbsent() {
      final ProtocolContext protocolContext = mock(ProtocolContext.class);
      final BlockHeader blockHeader = mock(BlockHeader.class);
      final Transaction transaction = mock(Transaction.class);
      final BonsaiWorldState worldStateForResult = createEmptyWorldState();

      processor.runAsyncBlock(
          protocolContext,
          blockHeader,
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          Optional.empty());

      verify(protocolContext, never()).getWorldStateArchive();
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
      assertTrue(
          processor
              .getProcessingResult(
                  worldStateForResult,
                  MINING_BENEFICIARY,
                  transaction,
                  0,
                  Optional.empty(),
                  Optional.empty())
              .isEmpty());
    }

    @Test
    @DisplayName("Does not process transaction when world state archive returns empty")
    void skipsProcessingWhenArchiveHasNoWorldState() {
      when(env.worldStateArchive().getWorldState(any())).thenReturn(Optional.empty());
      final Transaction transaction = mock(Transaction.class);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      verify(env.worldStateArchive(), times(1)).getWorldState(any());
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
      assertTrue(
          processor
              .getProcessingResult(
                  env.worldState(),
                  MINING_BENEFICIARY,
                  transaction,
                  0,
                  Optional.empty(),
                  Optional.empty())
              .isEmpty());
    }

    @Test
    @DisplayName("World state query uses the parent block header")
    void loadWorldStateUsesParentBlockHeader() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      final BlockHeader parent = env.maybeParentHeader().orElseThrow();

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      verify(env.worldStateArchive())
          .getWorldState(argThat((WorldStateQueryParams p) -> p.getBlockHeader() == parent));
      verify(transactionProcessor, times(1))
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
    }
  }

  @Nested
  @DisplayName("Collision Detection")
  class CollisionDetectionTests {

    @Test
    @DisplayName("Collision detector is called with correct transaction")
    void collisionDetectorCalledWithCorrectTransaction() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, transaction, 0, Optional.empty(), Optional.empty());

      verify(collisionDetector, times(1))
          .carryOverIfNoCollision(
              eq(transaction),
              eq(MINING_BENEFICIARY),
              any(ParallelizedTransactionContext.class),
              any());
    }

    @Test
    @DisplayName("Collision detector is called with correct mining beneficiary")
    void collisionDetectorCalledWithCorrectMiningBeneficiary() {
      final Transaction transaction = mockTransaction();
      final Address customBeneficiary = Address.fromHexString("0xABCDEF");
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          customBeneficiary,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      processor.getProcessingResult(
          env.worldState(), customBeneficiary, transaction, 0, Optional.empty(), Optional.empty());

      verify(collisionDetector, times(1))
          .carryOverIfNoCollision(eq(transaction), eq(customBeneficiary), any(), any());
    }

    @Test
    @DisplayName("Collision detector is called for each transaction")
    void collisionDetectorCalledForEachTransaction() {
      final Transaction tx1 = mockTransaction();
      final Transaction tx2 = mockTransaction();
      final Transaction tx3 = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(tx1, tx2, tx3),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx1, 0, Optional.empty(), Optional.empty());
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty());
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx3, 2, Optional.empty(), Optional.empty());

      verify(collisionDetector, times(1))
          .carryOverIfNoCollision(eq(tx1), eq(MINING_BENEFICIARY), any(), any());
      verify(collisionDetector, times(1))
          .carryOverIfNoCollision(eq(tx2), eq(MINING_BENEFICIARY), any(), any());
      verify(collisionDetector, times(1))
          .carryOverIfNoCollision(eq(tx3), eq(MINING_BENEFICIARY), any(), any());
    }
  }

  @Nested
  @DisplayName("Fallback Behavior")
  class FallbackBehaviorTests {

    @Test
    @DisplayName("Returns empty when collision detected - triggers sequential fallback")
    void returnsEmptyWhenCollisionDetected() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.empty());

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isEmpty(), "Expected empty result due to collision - triggers fallback");
    }

    @Test
    @DisplayName("Returns empty when parallel context is null")
    void returnsEmptyWhenParallelContextIsNull() {
      final Transaction transaction = mockTransaction();

      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenThrow(new RuntimeException("Simulated failure"));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(
          result.isEmpty(), "Expected empty result when context is null - triggers fallback");
    }

    @Test
    @DisplayName("Returns empty for an invalid transaction whose sender cannot be recovered")
    void returnsEmptyForInvalidTransactionWithUnrecoverableSender() {
      final OptimisticConcurrentTransactionProcessor processorWithCollisionDetector =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, new TransactionCollisionDetector());
      // r = 5 is a valid scalar but not the x-coordinate of any curve point
      final Transaction transaction =
          Transaction.builder()
              .type(TransactionType.FRONTIER)
              .nonce(0)
              .gasPrice(Wei.ONE)
              .gasLimit(21_000)
              .to(Address.ZERO)
              .value(Wei.ZERO)
              .payload(Bytes.EMPTY)
              .signature(
                  SignatureAlgorithmFactory.getInstance()
                      .createSignature(BigInteger.valueOf(5), BigInteger.ONE, (byte) 0))
              .build();
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(
              TransactionProcessingResult.invalid(
                  ValidationResult.invalid(TransactionInvalidReason.INVALID_SIGNATURE)));

      processorWithCollisionDetector.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> result =
          processorWithCollisionDetector.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isEmpty(), "Expected the invalid transaction to be replayed sequentially");
    }

    @Test
    @DisplayName("Returns result when no collision detected")
    void returnsResultWhenNoCollision() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isPresent(), "Expected result when no collision");
      assertTrue(result.get().isSuccessful(), "Expected successful result");
      assertNull(processor.futures[0], "Expected consumed future reference to be cleared");
    }

    @Test
    @DisplayName("Returns a reverted result when no collision detected")
    void returnsRevertedResultWhenNoCollision() {
      final Transaction transaction = mockTransaction();
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(
              TransactionProcessingResult.failed(
                  0,
                  0,
                  ValidationResult.valid(),
                  Optional.of(Bytes.EMPTY),
                  Optional.empty(),
                  Optional.empty()));
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isPresent(), "Expected the reverted result when no collision");
      assertTrue(result.get().isFailed(), "Expected a failed result");
    }

    @Test
    @DisplayName("Returns empty when the worker failed with an error")
    void returnsEmptyWhenWorkerFailedWithError() {
      final Transaction transaction = mockTransaction();
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenThrow(new StackOverflowError());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      assertThat(processor.futures[0]).isCompletedExceptionally();

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isEmpty(), "Expected the transaction to be executed sequentially");
    }

    @Test
    @DisplayName("First transaction succeeds, second triggers fallback")
    void partialFallbackOnSecondTransaction() {
      final Transaction tx1 = mockTransaction();
      final Transaction tx2 = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(tx1, tx2),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      when(collisionDetector.carryOverIfNoCollision(eq(tx1), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));
      when(collisionDetector.carryOverIfNoCollision(eq(tx2), any(), any(), any()))
          .thenReturn(Optional.empty());

      final Optional<TransactionProcessingResult> result1 =
          processor.getProcessingResult(
              env.worldState(), MINING_BENEFICIARY, tx1, 0, Optional.empty(), Optional.empty());
      final Optional<TransactionProcessingResult> result2 =
          processor.getProcessingResult(
              env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty());

      assertTrue(result1.isPresent(), "First transaction should succeed");
      assertTrue(result2.isEmpty(), "Second transaction should trigger fallback");
    }
  }

  @Nested
  @DisplayName("Access Location Tracker Integration")
  class AccessLocationTrackerTests {

    @Test
    @DisplayName("Access location tracker is passed when BAL builder is provided")
    void accessLocationTrackerPassedWithBalBuilder() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      final BlockAccessListBuilder balBuilder = mock(BlockAccessListBuilder.class);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.of(balBuilder),
          env.maybeParentHeader());

      verify(transactionProcessor)
          .processTransaction(
              any(WorldUpdater.class),
              eq(env.blockHeader()),
              eq(transaction),
              eq(MINING_BENEFICIARY),
              any(OperationTracer.class),
              any(BlockHashLookup.class),
              eq(TransactionValidationParams.processingBlock()),
              eq(BLOB_GAS_PRICE),
              argThat(Optional::isPresent));
    }

    @Test
    @DisplayName("Partial block access view is preserved in result")
    void partialBlockAccessViewPreservedInResult() {
      final Transaction transaction = mockTransaction();

      final PartialBlockAccessView partialView = mock(PartialBlockAccessView.class);

      stubSuccessfulTransaction(Optional.of(partialView));
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));

      final BlockAccessListBuilder balBuilder = mock(BlockAccessListBuilder.class);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.of(balBuilder),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> maybeResult =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(maybeResult.isPresent(), "Expected result to be applied");
      assertTrue(
          maybeResult.get().getPartialBlockAccessView().isPresent(),
          "Expected BAL view to be present");
    }
  }

  @Nested
  @DisplayName("EIP-158 empty fee-recipient cleanup")
  class EmptyMiningBeneficiaryTests {

    /**
     * The serial path calls {@code getOrCreate(miningBeneficiary)}, credits the tip, then runs
     * {@code clearAccountsThatAreEmpty()}. When the tip is zero and EIP-158 cleanup is active the
     * net effect is that the fee recipient is left absent. The parallel merge must reach the same
     * state, otherwise a block whose fee recipient was deleted by an earlier transaction and whose
     * later transaction pays a zero tip yields a different account set, and so a different state
     * root, than every other client.
     */
    @Test
    @DisplayName("Zero reward with EIP-158 active does not materialize the fee recipient")
    void zeroRewardDoesNotMaterializeEmptyMiningBeneficiary() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));
      when(transactionProcessor.getClearEmptyAccounts()).thenReturn(true);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(),
              MINING_BENEFICIARY,
              transaction,
              0,
              Optional.empty(),
              Optional.empty());

      assertTrue(result.isPresent(), "Expected result to be applied");
      assertNull(
          env.worldState().updater().get(MINING_BENEFICIARY),
          "an unrewarded fee recipient must not be left behind as an empty account");
    }

    /**
     * The mirror case: before EIP-158 empty accounts are legitimate, and the serial path leaves the
     * zero-tip fee recipient in place. The parallel path must keep doing so.
     */
    @Test
    @DisplayName("Zero reward without EIP-158 still materializes the fee recipient")
    void zeroRewardStillMaterializesBeneficiaryWhenEmptyAccountsAreKept() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      when(collisionDetector.carryOverIfNoCollision(any(), any(), any(), any()))
          .thenReturn(Optional.of(Map.of()));
      when(transactionProcessor.getClearEmptyAccounts()).thenReturn(false);

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          Collections.singletonList(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, transaction, 0, Optional.empty(), Optional.empty());

      assertNotNull(
          env.worldState().updater().get(MINING_BENEFICIARY),
          "pre-EIP-158 the zero-tip fee recipient is still created, matching the serial path");
    }
  }

  @Nested
  @DisplayName("Same-sender chains and serial loop progress")
  @MockitoSettings(strictness = Strictness.LENIENT) // skipped workers never touch the env
  class ChainAndProgressTests {

    private final Address sender = Address.fromHexString("0xabc");

    private Transaction mockTransactionFrom(final Address from) {
      final Transaction transaction = mockTransaction();
      when(transaction.getSenderIfKnown()).thenReturn(Optional.of(from));
      return transaction;
    }

    /** A transaction the pool did not know, whose sender is known once it was recovered. */
    private Transaction mockTransactionOfUnknownSender(final Address recovered) {
      final Transaction transaction = mockTransaction();
      when(transaction.getSenderIfKnown())
          .thenReturn(Optional.empty())
          .thenReturn(Optional.of(recovered));
      return transaction;
    }

    private void runBlock(final List<Transaction> transactions, final Executor executor) {
      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          transactions,
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          executor,
          Optional.empty(),
          env.maybeParentHeader());
    }

    @Test
    @DisplayName("Transactions of one sender run in order on a single task")
    void sameSenderTransactionsRunInOrderOnOneTask() {
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final Transaction other = mockTransactionFrom(Address.fromHexString("0xdef"));
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, other, tx2), tasks::add);

      assertThat(tasks).hasSize(2);
      tasks.forEach(Runnable::run);

      final InOrder inOrder = Mockito.inOrder(transactionProcessor);
      inOrder
          .verify(transactionProcessor)
          .processTransaction(any(), any(), eq(tx1), any(), any(), any(), any(), any(), any());
      inOrder
          .verify(transactionProcessor)
          .processTransaction(any(), any(), eq(tx2), any(), any(), any(), any(), any(), any());
      assertThat(processor.futures[0]).isDone();
      assertThat(processor.futures[2]).isDone();
      assertNotNull(processor.futures[0].resultNow());
      assertNotNull(processor.futures[2].resultNow());
    }

    @Test
    @DisplayName("Only runs alone record the balances they depend on")
    void onlyRunsAloneRecordBalanceObservations() {
      // each run on a world state of its own, so that each keeps its accumulator
      when(env.worldStateArchive().getWorldState(any()))
          .thenAnswer(__ -> Optional.of(createEmptyWorldState()));
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      stubSuccessfulTransaction(Optional.empty());

      runBlock(List.of(tx1, tx2), sameThreadExecutor);

      assertThat(processor.futures[0].resultNow().transactionAccumulator().getBalanceObservations())
          .as("a run alone can carry balance changes over")
          .isPresent();
      assertThat(processor.futures[1].resultNow().chainPredecessorAccumulator()).isNotNull();
      assertThat(processor.futures[1].resultNow().transactionAccumulator().getBalanceObservations())
          .as("a chained result carries nothing over")
          .isEmpty();
    }

    @Test
    @DisplayName("A chain member whose run failed with an error is executed sequentially")
    void failedChainMemberIsExecutedSequentially() {
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final Transaction tx3 = mockTransactionFrom(sender);
      stubSuccessfulTransaction(Optional.empty());
      when(transactionProcessor.processTransaction(
              any(), any(), eq(tx2), any(), any(), any(), any(), any(), any()))
          .thenThrow(new StackOverflowError());

      runBlock(List.of(tx1, tx2, tx3), sameThreadExecutor);

      assertNotNull(processor.futures[0].resultNow());
      assertThat(processor.futures[1]).isCompletedExceptionally();
      assertThat(processor.futures[2]).isDone();
      assertNull(processor.futures[2].resultNow(), "the member after it lacks its state");
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), eq(tx3), any(), any(), any(), any(), any(), any());
      assertThat(
              processor.getProcessingResult(
                  env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty()))
          .isEmpty();
    }

    @Test
    @DisplayName("Transactions of a sender the pool did not know run again chained once recovered")
    void unknownSenderIsRecoveredAndChained() {
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(sender);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      assertThat(tasks).as("the recovery, then both run alone").hasSize(3);
      tasks.get(0).run();
      verify(tx1).getSender();
      verify(tx2).getSender();
      tasks.get(1).run();
      // the second member runs on the result of the first once that finished
      assertThat(tasks).hasSize(4);
      tasks.get(3).run();

      final Optional<TransactionProcessingResult> result =
          processor.getProcessingResult(
              env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty());
      verify(collisionDetector)
          .carryOverIfNoCollision(
              eq(tx2),
              eq(MINING_BENEFICIARY),
              argThat(context -> context.chainPredecessorAccumulator() != null),
              any());
      assertThat(result).isNotNull();
    }

    @Test
    @DisplayName("Taking a late-chained result cancels the run it replaces")
    void lateChainedResultCancelsTheRunItReplaces() {
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(sender);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      final CompletableFuture<ParallelizedTransactionContext> runAlone = processor.futures[1];
      // the recovery and the first run alone, after which the late chain is queued
      tasks.get(0).run();
      tasks.get(1).run();
      tasks.get(3).run();
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty());

      assertThat(runAlone).isCancelled();
      tasks.get(2).run();
      verify(transactionProcessor, times(1))
          .processTransaction(any(), any(), eq(tx2), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("An unrecoverable sender does not keep the others of its batch from being chained")
    void unrecoverableSenderDoesNotStopChaining() {
      final Transaction unrecoverable = mockTransaction();
      when(unrecoverable.getSenderIfKnown()).thenReturn(Optional.empty());
      when(unrecoverable.getSender())
          .thenThrow(new IllegalStateException("Cannot recover public key from signature"));
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(sender);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(unrecoverable, tx1, tx2), tasks::add);
      tasks.get(0).run();
      verify(tx1).getSender();
      verify(tx2).getSender();
      tasks.get(2).run();

      assertThat(tasks).as("tx2 runs again chained on tx1").hasSize(5);
    }

    @Test
    @DisplayName("Unknown senders are recovered behind the first runs, ahead of the others")
    void unknownSendersAreRecoveredBehindTheFirstRuns() {
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUp -> {}, 1);
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(Address.fromHexString("0xdef"));
      final Transaction tx3 = mockTransactionFrom(Address.fromHexString("0x123"));
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2, tx3), tasks::add);
      assertThat(tasks).as("the first run, the recovery, the other runs").hasSize(4);
      tasks.get(1).run();
      verify(tx1).getSender();
      verify(tx2).getSender();
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
      tasks.get(0).run();

      verify(transactionProcessor)
          .processTransaction(any(), any(), eq(tx1), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("The senders of a block within the first runs are recovered behind all its runs")
    void sendersOfASmallBlockAreRecoveredBehindItsRuns() {
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUp -> {}, 4);
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(Address.fromHexString("0xdef"));
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      assertThat(tasks).hasSize(3);
      tasks.get(2).run();

      verify(tx1).getSender();
      verify(tx2).getSender();
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("A recovered sender is chained together with its transactions the pool knew")
    void recoveredSenderIsChainedWithItsKnownTransactions() {
      final Transaction known1 = mockTransactionFrom(sender);
      final Transaction unknown = mockTransactionOfUnknownSender(sender);
      final Transaction known2 = mockTransactionFrom(sender);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(known1, unknown, known2), tasks::add);
      assertThat(tasks).as("the recovery, the known chain and the unknown run alone").hasSize(3);
      tasks.get(0).run();
      // the known chain, which skipped the unknown transaction
      tasks.get(1).run();
      assertThat(tasks).as("the rest runs again chained on the first known one").hasSize(4);
      tasks.get(3).run();

      verify(transactionProcessor)
          .processTransaction(any(), any(), eq(unknown), any(), any(), any(), any(), any(), any());
      verify(transactionProcessor, times(2))
          .processTransaction(any(), any(), eq(known2), any(), any(), any(), any(), any(), any());
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, unknown, 1, Optional.empty(), Optional.empty());
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, known2, 2, Optional.empty(), Optional.empty());
      final ArgumentCaptor<ParallelizedTransactionContext> contexts =
          ArgumentCaptor.forClass(ParallelizedTransactionContext.class);
      verify(collisionDetector, times(2))
          .carryOverIfNoCollision(any(), any(), contexts.capture(), any());
      assertThat(contexts.getAllValues().get(1).chainPredecessorAccumulator())
          .as("the second known transaction ran on the state the unknown one left")
          .isSameAs(contexts.getAllValues().get(0).transactionAccumulator());
    }

    @Test
    @DisplayName("Recovered senders are chained in block order")
    void recoveredSendersAreChainedInBlockOrder() {
      final Address other = Address.fromHexString("0xdef");
      final Transaction a1 = mockTransactionOfUnknownSender(sender);
      final Transaction b1 = mockTransactionOfUnknownSender(other);
      final Transaction a2 = mockTransactionOfUnknownSender(sender);
      final Transaction b2 = mockTransactionOfUnknownSender(other);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(a1, b1, a2, b2), tasks::add);
      // the runs alone end first, so each chain is queued as soon as it is set up
      tasks.subList(1, 5).forEach(Runnable::run);
      tasks.get(0).run();
      assertThat(tasks).hasSize(7);
      tasks.get(5).run();

      verify(transactionProcessor, times(2))
          .processTransaction(any(), any(), eq(a2), any(), any(), any(), any(), any(), any());
      verify(transactionProcessor, times(1))
          .processTransaction(any(), any(), eq(b2), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("Transactions of a sender past the maximum chain length run alone")
    void chainIsCappedAtTheMaximumLength() {
      final int cap = OptimisticConcurrentTransactionProcessor.MAX_CHAIN_LENGTH;
      final List<Transaction> transactions = new ArrayList<>();
      for (int i = 0; i < cap + 2; i++) {
        transactions.add(mockTransactionFrom(sender));
      }
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(transactions, tasks::add);
      assertThat(tasks).as("the chain and the two past it alone").hasSize(3);
      tasks.forEach(Runnable::run);

      final Transaction lastChained = transactions.get(cap - 1);
      final Transaction firstAlone = transactions.get(cap);
      processor.getProcessingResult(
          env.worldState(),
          MINING_BENEFICIARY,
          lastChained,
          cap - 1,
          Optional.empty(),
          Optional.empty());
      processor.getProcessingResult(
          env.worldState(),
          MINING_BENEFICIARY,
          firstAlone,
          cap,
          Optional.empty(),
          Optional.empty());
      verify(collisionDetector)
          .carryOverIfNoCollision(
              eq(lastChained),
              any(),
              argThat(context -> context.chainPredecessorAccumulator() != null),
              any());
      verify(collisionDetector)
          .carryOverIfNoCollision(
              eq(firstAlone),
              any(),
              argThat(context -> context.chainPredecessorAccumulator() == null),
              any());
    }

    @Test
    @DisplayName("A recovered sender's late chain stops at the maximum chain length")
    void lateChainIsCappedAtTheMaximumLength() {
      final int cap = OptimisticConcurrentTransactionProcessor.MAX_CHAIN_LENGTH;
      final List<Transaction> transactions = new ArrayList<>();
      for (int i = 0; i < cap + 2; i++) {
        transactions.add(mockTransactionOfUnknownSender(sender));
      }
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(transactions, tasks::add);
      final int recoveries = tasks.size() - transactions.size();
      // the recoveries, then the runs alone, after the first of which the late chain is queued
      List.copyOf(tasks).forEach(Runnable::run);
      assertThat(tasks).hasSize(recoveries + transactions.size() + 1);
      tasks.getLast().run();

      verify(transactionProcessor, times(2))
          .processTransaction(
              any(),
              any(),
              eq(transactions.get(cap - 1)),
              any(),
              any(),
              any(),
              any(),
              any(),
              any());
      verify(transactionProcessor, times(1))
          .processTransaction(
              any(), any(), eq(transactions.get(cap)), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("A late chain continuing a known chain ends at the maximum chain length too")
    void lateChainAfterAKnownChainEndsAtTheMaximumLength() {
      final int cap = OptimisticConcurrentTransactionProcessor.MAX_CHAIN_LENGTH;
      final List<Transaction> transactions = new ArrayList<>();
      for (int i = 0; i < cap - 2; i++) {
        transactions.add(mockTransactionFrom(sender));
      }
      for (int i = cap - 2; i < cap + 2; i++) {
        transactions.add(mockTransactionOfUnknownSender(sender));
      }
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(transactions, tasks::add);
      // the recovery, the known chain and the unknown ones alone, then the late chain
      List.copyOf(tasks).forEach(Runnable::run);
      assertThat(tasks).hasSize(1 + 1 + 4 + 1);
      tasks.getLast().run();

      verify(transactionProcessor, times(2))
          .processTransaction(
              any(),
              any(),
              eq(transactions.get(cap - 1)),
              any(),
              any(),
              any(),
              any(),
              any(),
              any());
      verify(transactionProcessor, times(1))
          .processTransaction(
              any(), any(), eq(transactions.get(cap)), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("The later members of a chain are warmed up against the parent state meanwhile")
    void laterChainMembersAreWarmedUp() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final Transaction tx3 = mockTransactionFrom(sender);
      stubSuccessfulTransaction(Optional.empty());

      runBlock(List.of(tx1, tx2, tx3), task -> {});

      assertThat(warmUps).hasSize(2);
      warmUps.forEach(Runnable::run);
      verify(transactionProcessor, times(2))
          .processTransaction(
              any(),
              any(),
              any(),
              any(),
              any(),
              any(),
              eq(OptimisticConcurrentTransactionProcessor.WARM_UP_VALIDATION),
              any(),
              any());
    }

    @Test
    @DisplayName("A warm-up recovers the authorities on the block's transaction before copying it")
    void warmUpRecoversTheAuthoritiesBeforeCopyingTheTransaction() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final CodeDelegation codeDelegation = mock(CodeDelegation.class);
      when(tx2.getCodeDelegationList()).thenReturn(Optional.of(List.of(codeDelegation)));
      stubSuccessfulTransaction(Optional.empty());

      runBlock(List.of(tx1, tx2), task -> {});
      assertThat(warmUps).hasSize(1);
      warmUps.forEach(Runnable::run);

      final InOrder inOrder = Mockito.inOrder(codeDelegation, tx2);
      inOrder.verify(codeDelegation).authorizer();
      inOrder.verify(tx2).detachedCopy();
    }

    @Test
    @DisplayName("A warm-up relaxes only the nonce and the gas payment checks of a block")
    void warmUpRelaxesOnlyTheNonceAndGasPaymentChecks() {
      final TransactionValidationParams warmUp =
          OptimisticConcurrentTransactionProcessor.WARM_UP_VALIDATION;

      assertThat(warmUp.isAllowFutureNonce()).isTrue();
      assertThat(warmUp.allowUnderpricedGas()).isTrue();
      assertThat(
              ImmutableTransactionValidationParams.builder()
                  .from(warmUp)
                  .isAllowFutureNonce(false)
                  .allowUnderpricedGas(false)
                  .build())
          .as("the transaction gas caps and the sender checks stay")
          .isEqualTo(TransactionValidationParams.processingBlock());
    }

    @Test
    @DisplayName("A chain member above the block's gas limit is not warmed up")
    void memberAboveTheBlockGasLimitIsNotWarmedUp() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      when(env.blockHeader().getGasLimit()).thenReturn(30_000_000L);
      when(tx2.getGasLimit()).thenReturn(30_000_001L);

      runBlock(List.of(tx1, tx2), task -> {});
      assertThat(warmUps).hasSize(1);
      warmUps.forEach(Runnable::run);

      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("A member the serial loop has reached is not warmed up")
    void memberTheSerialLoopReachedIsNotWarmedUp() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);

      runBlock(List.of(tx1, tx2), task -> {});
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx2, 1, Optional.empty(), Optional.empty());
      warmUps.forEach(Runnable::run);

      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("The members of a dropped chain are still warmed up")
    void membersOfADroppedChainAreWarmedUp() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final Transaction tx3 = mockTransactionFrom(sender);
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2, tx3), tasks::add);
      // the serial loop reaches the first member before the chain started, which drops the rest
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx1, 0, Optional.empty(), Optional.empty());
      tasks.forEach(Runnable::run);
      warmUps.forEach(Runnable::run);

      verify(transactionProcessor, times(2))
          .processTransaction(
              any(),
              any(),
              any(),
              any(),
              any(),
              any(),
              eq(OptimisticConcurrentTransactionProcessor.WARM_UP_VALIDATION),
              any(),
              any());
    }

    @Test
    @DisplayName("A warm-up whose parent state cannot be loaded is skipped")
    void warmUpWithoutParentStateIsSkipped() {
      final List<Runnable> warmUps = new ArrayList<>();
      processor =
          new OptimisticConcurrentTransactionProcessor(
              transactionProcessor, collisionDetector, warmUps::add);
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      when(env.worldStateArchive().getWorldState(any()))
          .thenThrow(new StorageException("storage closed"));

      runBlock(List.of(tx1, tx2), task -> {});

      assertThat(warmUps).hasSize(1);
      assertThatCode(() -> warmUps.get(0).run()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("A chain stops at an invalid member, as the next would fail its nonce check")
    void chainStopsAtAnInvalidMember() {
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final Transaction tx3 = mockTransactionFrom(sender);
      when(transactionProcessor.processTransaction(
              any(), any(), eq(tx1), any(), any(), any(), any(), any(), any()))
          .thenReturn(
              TransactionProcessingResult.invalid(
                  ValidationResult.invalid(
                      TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE)));

      runBlock(List.of(tx1, tx2, tx3), sameThreadExecutor);

      assertNotNull(processor.futures[0].resultNow());
      assertNull(processor.futures[1].resultNow());
      assertNull(processor.futures[2].resultNow());
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), eq(tx2), any(), any(), any(), any(), any(), any());
      verify(transactionProcessor, never())
          .processTransaction(any(), any(), eq(tx3), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("Aborting the block stops the late chains")
    void abortStopsLateChains() {
      final Transaction tx1 = mockTransactionOfUnknownSender(sender);
      final Transaction tx2 = mockTransactionOfUnknownSender(sender);
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      tasks.get(0).run();
      tasks.get(1).run();
      assertThat(tasks).as("tx2 is chained on tx1").hasSize(4);
      processor.abort();
      tasks.get(3).run();

      verify(transactionProcessor, never())
          .processTransaction(any(), any(), eq(tx2), any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("A sender recovered meanwhile does not keep its transaction from running alone")
    void senderRecoveredMeanwhileStillRunsAlone() {
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction unknown = mockTransaction();
      // the transaction pool recovers the sender while the block's runs are being set up
      when(unknown.getSenderIfKnown()).thenReturn(Optional.empty()).thenReturn(Optional.of(sender));
      final Transaction tx2 = mockTransactionFrom(sender);

      runBlock(List.of(tx1, unknown, tx2), task -> {});

      assertNotNull(processor.futures[1], "the transaction of the unknown sender runs alone");
    }

    @Test
    @DisplayName("A run recovers the sender of the block's transaction before copying it")
    void runRecoversTheSenderBeforeCopyingTheTransaction() {
      final Transaction transaction = mockTransactionFrom(sender);
      stubSuccessfulTransaction(Optional.empty());

      runBlock(List.of(transaction), sameThreadExecutor);

      final InOrder inOrder = Mockito.inOrder(transaction);
      inOrder.verify(transaction).getSender();
      inOrder.verify(transaction).detachedCopy();
    }

    @Test
    @DisplayName("A chain is dropped once the serial loop has reached one of its members")
    void chainStopsWhenSerialLoopReachedAMember() {
      final Transaction tx1 = mockTransactionFrom(sender);
      final Transaction tx2 = mockTransactionFrom(sender);
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      final CompletableFuture<ParallelizedTransactionContext> future1 = processor.futures[1];

      // the serial loop reaches the first member before the worker started
      assertThat(
              processor.getProcessingResult(
                  env.worldState(), MINING_BENEFICIARY, tx1, 0, Optional.empty(), Optional.empty()))
          .isEmpty();
      tasks.forEach(Runnable::run);

      verify(transactionProcessor, never())
          .processTransaction(any(), any(), any(), any(), any(), any(), any(), any(), any());
      assertThat(future1).isDone();
      assertNull(future1.resultNow());
    }

    @Test
    @DisplayName("A worker skips a transaction the serial loop has already reached")
    void workerSkipsTransactionTheSerialLoopReached() {
      final Transaction tx1 = mockTransaction();
      final Transaction tx2 = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());
      final List<Runnable> tasks = new ArrayList<>();

      runBlock(List.of(tx1, tx2), tasks::add);
      processor.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, tx1, 0, Optional.empty(), Optional.empty());
      tasks.forEach(Runnable::run);

      verify(transactionProcessor, never())
          .processTransaction(any(), any(), eq(tx1), any(), any(), any(), any(), any(), any());
      verify(transactionProcessor)
          .processTransaction(any(), any(), eq(tx2), any(), any(), any(), any(), any(), any());
    }
  }

  @Nested
  @DisplayName("Read/write sets of the handoff processor's runs")
  class HandoffRunReadWriteSetTests {
    private HandoffTransactionProcessor handoff;

    @BeforeEach
    void setUpHandoff() {
      handoff =
          new HandoffTransactionProcessor(
              transactionProcessor,
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              Optional.empty());
    }

    private Optional<TransactionProcessingResult> reach(final Transaction transaction) {
      return handoff.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, transaction, 0, Optional.empty(), Optional.empty());
    }

    @Test
    @DisplayName("Block processing drops the read/write set of a run it reaches")
    void blockProcessingDropsTheReadWriteSetOfARunItReaches() {
      final Transaction transaction = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      handoff.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());
      assertThat(handoff.runReadWriteSets.get(0)).isNotNull();

      assertThat(reach(transaction)).isPresent();
      assertThat(handoff.runReadWriteSets.get(0)).isNull();
    }

    @Test
    @DisplayName("A run that block processing passed while it ran leaves no read/write set")
    void runPassedWhileItRanLeavesNoReadWriteSet() throws InterruptedException {
      final Transaction transaction = mockTransaction();
      final CountDownLatch running = new CountDownLatch(1);
      final CountDownLatch passed = new CountDownLatch(1);
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                running.countDown();
                passed.await();
                return TransactionProcessingResult.successful(
                    Collections.emptyList(),
                    0,
                    0,
                    Bytes.EMPTY,
                    Optional.empty(),
                    ValidationResult.valid());
              });

      final ExecutorService runner = Executors.newSingleThreadExecutor();
      try {
        handoff.runAsyncBlock(
            env.protocolContext(),
            env.blockHeader(),
            List.of(transaction),
            MINING_BENEFICIARY,
            EMPTY_BLOCK_HASH_LOOKUP,
            BLOB_GAS_PRICE,
            runner,
            Optional.empty(),
            env.maybeParentHeader());
        assertTrue(running.await(10, TimeUnit.SECONDS));

        assertThat(reach(transaction)).isEmpty();
        passed.countDown();
        runner.shutdown();
        assertTrue(runner.awaitTermination(10, TimeUnit.SECONDS));
      } finally {
        runner.shutdownNow();
      }

      assertThat(handoff.runReadWriteSets.get(0)).isNull();
    }
  }

  @Nested
  @DisplayName("Runs of heavy transactions")
  class HeavyRunTests {

    @Test
    @DisplayName("A heavy transaction runs on the heavy-run executor, a light one on the block's")
    void heavyTransactionRunsOnTheHeavyRunExecutor() {
      final Transaction light = mockTransaction();
      final Transaction heavy = mockTransaction();
      when(light.getGasLimit()).thenReturn(HandoffTransactionProcessor.HEAVY_RUN_GAS_LIMIT - 1);
      when(heavy.getGasLimit()).thenReturn(HandoffTransactionProcessor.HEAVY_RUN_GAS_LIMIT);
      stubSuccessfulTransaction(Optional.empty());
      final AtomicInteger heavyRuns = new AtomicInteger();
      final Executor heavyRunExecutor =
          runnable -> {
            heavyRuns.incrementAndGet();
            runnable.run();
          };
      final HandoffTransactionProcessor handoff =
          new HandoffTransactionProcessor(
              transactionProcessor,
              Optional.of(heavyRunExecutor),
              Optional.empty(),
              Optional.empty(),
              Optional.empty());

      handoff.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(light, heavy),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          sameThreadExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      assertThat(heavyRuns).hasValue(1);
      assertThat(handoff.runReadWriteSets.get(0)).isNotNull();
      assertThat(handoff.runReadWriteSets.get(1)).isNotNull();
    }
  }

  @Nested
  @DisplayName("Waiting for a run that has started")
  // a run that never starts uses none of the environment's stubs
  @MockitoSettings(strictness = Strictness.LENIENT)
  class StartedRunWaitTests {
    private HandoffTransactionProcessor handoff;

    @BeforeEach
    void setUpHandoff() {
      handoff =
          new HandoffTransactionProcessor(
              transactionProcessor,
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              Optional.empty());
    }

    private Optional<TransactionProcessingResult> reach(final Transaction transaction) {
      return handoff.getProcessingResult(
          env.worldState(), MINING_BENEFICIARY, transaction, 0, Optional.empty(), Optional.empty());
    }

    private void runBlock(final Transaction transaction, final Executor executor) {
      handoff.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(transaction),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          executor,
          Optional.empty(),
          env.maybeParentHeader());
    }

    private void stubRunUntilReleased(final CountDownLatch running, final CountDownLatch release) {
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                running.countDown();
                release.await();
                return TransactionProcessingResult.successful(
                    Collections.emptyList(),
                    0,
                    0,
                    Bytes.EMPTY,
                    Optional.empty(),
                    ValidationResult.valid());
              });
    }

    @Test
    @DisplayName("Block processing takes the result of a run that ends while it waits")
    void takesTheResultOfARunThatEndsWhileItWaits() throws InterruptedException {
      final Transaction transaction = mockTransaction();
      final CountDownLatch running = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      stubRunUntilReleased(running, release);
      final Thread blockProcessing = Thread.currentThread();
      // released only once block processing waits for the run
      final Thread releaser =
          new Thread(
              () -> {
                while (release.getCount() > 0
                    && blockProcessing.getState() != Thread.State.TIMED_WAITING) {
                  Thread.onSpinWait();
                }
                release.countDown();
              });

      final ExecutorService runner = Executors.newSingleThreadExecutor();
      try {
        runBlock(transaction, runner);
        assertTrue(running.await(10, TimeUnit.SECONDS));
        releaser.start();

        assertThat(reach(transaction)).isPresent();
      } finally {
        release.countDown();
        releaser.join();
        runner.shutdownNow();
      }
    }

    @Test
    @DisplayName("Block processing does not wait for a run that has not started")
    void doesNotWaitForARunThatHasNotStarted() {
      final Transaction transaction = mockTransaction();
      final List<Runnable> queued = new ArrayList<>();
      runBlock(transaction, queued::add);

      final long start = System.nanoTime();
      assertThat(reach(transaction)).isEmpty();
      assertThat(Duration.ofNanos(System.nanoTime() - start))
          .isLessThan(HandoffTransactionProcessor.STARTED_RUN_WAIT);
    }

    @Test
    @DisplayName("Block processing stops waiting for a run that runs on")
    void stopsWaitingForARunThatRunsOn() throws InterruptedException {
      final Transaction transaction = mockTransaction();
      final CountDownLatch running = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      stubRunUntilReleased(running, release);

      final ExecutorService runner = Executors.newSingleThreadExecutor();
      try {
        runBlock(transaction, runner);
        assertTrue(running.await(10, TimeUnit.SECONDS));

        final long start = System.nanoTime();
        assertThat(reach(transaction)).isEmpty();
        assertThat(Duration.ofNanos(System.nanoTime() - start))
            .isGreaterThanOrEqualTo(HandoffTransactionProcessor.STARTED_RUN_WAIT);
      } finally {
        release.countDown();
        runner.shutdownNow();
      }
    }
  }

  @Nested
  @DisplayName("abort() cleanup of speculative futures")
  @MockitoSettings(strictness = Strictness.LENIENT)
  class AbortTests {

    @Test
    @DisplayName("abort() before runAsyncBlock is a no-op")
    void abortBeforeRunIsNoOp() {
      processor.abort();
      processor.abort();
      assertThat(processor.futures).isNull();
    }

    @Test
    @DisplayName("abort() cancels and nulls all pending futures")
    void abortCancelsAndNullsFutures() {
      final Transaction tx1 = mockTransaction();
      final Transaction tx2 = mockTransaction();
      stubSuccessfulTransaction(Optional.empty());

      // An executor that never runs submitted tasks, so the futures stay pending and abort()'s
      // cancel(true) is observable (cancel on an already-completed future is a no-op).
      final Executor noOpExecutor = runnable -> {};

      processor.runAsyncBlock(
          env.protocolContext(),
          env.blockHeader(),
          List.of(tx1, tx2),
          MINING_BENEFICIARY,
          EMPTY_BLOCK_HASH_LOOKUP,
          BLOB_GAS_PRICE,
          noOpExecutor,
          Optional.empty(),
          env.maybeParentHeader());

      // Capture the futures before abort() nulls the slots, then verify they were actually
      // cancelled
      final CompletableFuture<ParallelizedTransactionContext> future0 = processor.futures[0];
      final CompletableFuture<ParallelizedTransactionContext> future1 = processor.futures[1];
      assertThat(future0).isNotNull().isNotDone();
      assertThat(future1).isNotNull().isNotDone();

      processor.abort();

      assertThat(processor.futures[0]).isNull();
      assertThat(processor.futures[1]).isNull();
      assertThat(future0).isCancelled();
      assertThat(future1).isCancelled();

      processor.abort();
    }
  }

  @Nested
  @DisplayName("Refreshed runs")
  class RefreshedRunTests {
    private final Address contract = Address.fromHexString("0xc0");
    private final StorageSlotKey seededSlot = new StorageSlotKey(UInt256.ONE);
    private final StorageSlotKey predictedSlot = new StorageSlotKey(UInt256.valueOf(2));

    @Test
    @DisplayName("A refresh starts the slots it loads from their seeds, then from more seeds")
    void aRefreshStartsTheSlotsItLoadsFromTheirSeedsThenFromMoreSeeds() {
      final BonsaiWorldStateUpdateAccumulator parent =
          (BonsaiWorldStateUpdateAccumulator) env.worldState().updater();
      final MutableAccount account = parent.createAccount(contract, 1, Wei.ZERO);
      account.setStorageValue(UInt256.ONE, UInt256.valueOf(10));
      account.setStorageValue(UInt256.valueOf(2), UInt256.valueOf(20));
      parent.commit();
      env.worldState().persist(null);

      final OptimisticConcurrentTransactionProcessor withMoreSeeds =
          new OptimisticConcurrentTransactionProcessor(transactionProcessor, collisionDetector) {
            @Override
            protected RefreshAccumulator.Seeds moreSeeds(final int transactionLocation) {
              return (address, slotKey) -> {
                if (!address.equals(contract)) {
                  return null;
                }

                if (slotKey.equals(seededSlot)) {
                  return UInt256.valueOf(15);
                }

                return slotKey.equals(predictedSlot) ? UInt256.valueOf(21) : null;
              };
            }
          };
      final AtomicReference<UInt256> seededRead = new AtomicReference<>();
      final AtomicReference<UInt256> seededOriginal = new AtomicReference<>();
      final AtomicReference<UInt256> predictedRead = new AtomicReference<>();
      when(transactionProcessor.processTransaction(
              any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                final WorldUpdater updater = invocation.getArgument(0);
                final Account seededAccount = updater.get(contract);
                seededRead.set(seededAccount.getStorageValue(UInt256.ONE));
                seededOriginal.set(seededAccount.getOriginalStorageValue(UInt256.ONE));
                predictedRead.set(seededAccount.getStorageValue(UInt256.valueOf(2)));
                return TransactionProcessingResult.successful(
                    Collections.emptyList(),
                    0,
                    0,
                    Bytes.EMPTY,
                    Optional.empty(),
                    ValidationResult.valid());
              });

      final ParallelizedTransactionContext context =
          withMoreSeeds.runSeeded(
              env.protocolContext(),
              env.blockHeader(),
              0,
              mockTransaction(),
              MINING_BENEFICIARY,
              EMPTY_BLOCK_HASH_LOOKUP,
              BLOB_GAS_PRICE,
              Optional.empty(),
              env.maybeParentHeader(),
              Map.of(
                  contract,
                  Map.of(
                      seededSlot,
                      UInt256.valueOf(11),
                      new StorageSlotKey(UInt256.valueOf(3)),
                      UInt256.valueOf(30))));

      assertThat(seededRead.get()).isEqualTo(UInt256.valueOf(11));
      assertThat(seededOriginal.get()).isEqualTo(UInt256.valueOf(11));
      assertThat(predictedRead.get()).isEqualTo(UInt256.valueOf(21));
      // the seed of slot 3, which it didn't load, is no value it started from
      assertThat(context.seeds())
          .containsExactly(
              Map.entry(
                  contract,
                  Map.of(seededSlot, UInt256.valueOf(11), predictedSlot, UInt256.valueOf(21))));
      assertThat(
              context
                  .transactionAccumulator()
                  .getStorageToUpdate()
                  .get(contract)
                  .get(seededSlot)
                  .getPrior())
          .as("the parent's value")
          .isEqualTo(UInt256.valueOf(10));
    }
  }
}
