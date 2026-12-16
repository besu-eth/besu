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
package org.hyperledger.besu.ethereum.eth.sync.common;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION;
import static org.hyperledger.besu.ethereum.eth.core.Utils.blocksToSyncBlocks;
import static org.hyperledger.besu.ethereum.eth.core.Utils.receiptsToSyncReceipts;
import static org.hyperledger.besu.ethereum.eth.core.Utils.serializeReceiptsList;
import static org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode.NO_PEER_AVAILABLE;
import static org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode.PEER_DISCONNECTED;
import static org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode.SUCCESS;
import static org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode.TIMEOUT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator.BlockOptions;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.SyncBlockWithReceipts;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.SyncTransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutor;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResult;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskValidationResponse;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask.Response;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.eth.messages.GetPaginatedReceiptsMessage;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.SimpleNoCopyRlpEncoder;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class DownloadSyncReceiptsStepTest {

  @Mock private EthContext ethContext;
  @Mock private PeerTaskExecutor peerTaskExecutor;
  @Mock private EthPeers ethPeers;
  @Mock private SyncTransactionReceiptEncoder syncTransactionReceiptEncoder;
  private ProtocolSchedule protocolSchedule;
  private final BlockDataGenerator gen = new BlockDataGenerator();

  private DownloadSyncReceiptsStep downloadSyncReceiptsStep;

  @BeforeEach
  public void setUp() {
    protocolSchedule = new DefaultProtocolSchedule(ChainId.of(1));
    when(ethContext.getScheduler()).thenReturn(new DeterministicEthScheduler());
    when(ethContext.getPeerTaskExecutor()).thenReturn(peerTaskExecutor);
    // no peer is connected unless a test says so
    lenient().when(ethContext.getEthPeers()).thenReturn(ethPeers);
    lenient().when(ethPeers.streamAvailablePeers()).thenAnswer(invocation -> Stream.empty());

    downloadSyncReceiptsStep =
        new DownloadSyncReceiptsStep(
            protocolSchedule, ethContext, syncTransactionReceiptEncoder, Duration.ofMinutes(1));
  }

  @Test
  public void shouldDownloadReceiptsForBlocksWithTransactions()
      throws ExecutionException, InterruptedException {
    // skip genesis block, since we do not need to retrieve receipt for it
    final List<Block> blockWithTxs = gen.blockSequence(3).subList(1, 3);

    final List<List<SyncTransactionReceipt>> returnedReceiptsByBlock =
        blockWithTxs.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();
    final var syncBlocks = blocksToSyncBlocks(blockWithTxs);

    // Mock the peer task executor to return receipts for both blocks
    final PeerTaskExecutorResult<Response> executorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(
                    Map.of(
                        syncBlocks.get(0),
                        returnedReceiptsByBlock.get(0),
                        syncBlocks.get(1),
                        returnedReceiptsByBlock.get(1)),
                    List.of())),
            SUCCESS,
            emptyList());
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(executorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return all blocks with receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(2);
    for (int i = 0; i < blocksWithReceipts.size(); i++) {
      assertThat(blocksWithReceipts.get(i).getBlock()).isEqualTo(syncBlocks.get(i));
      assertThat(blocksWithReceipts.get(i).getReceipts()).isEqualTo(returnedReceiptsByBlock.get(i));
    }

    // Verify the task was executed once
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldSkipDownloadForBlocksWithEmptyReceiptsRoot()
      throws ExecutionException, InterruptedException {

    final Block block1_withTxs = gen.blockSequence(gen.genesisBlock(), 1).getFirst();

    gen.setBlockOptionsSupplier(
        () -> BlockOptions.create().hasTransactions(false).setReceiptsRoot(Hash.EMPTY_TRIE_HASH));
    final Block block2_withoutTxs = gen.blockSequence(block1_withTxs, 1).getFirst();

    gen.setBlockOptionsSupplier(() -> BlockOptions.create().hasTransactions(true));
    final Block block3_withTxs = gen.blockSequence(block2_withoutTxs, 1).getFirst();

    final List<Block> blocks = List.of(block1_withTxs, block2_withoutTxs, block3_withTxs);

    // we must not request receipt for block2, so only return receipts for the 2 blocks with txs
    final List<SyncTransactionReceipt> receiptsForBlock1 =
        receiptsToSyncReceipts(gen.receipts(block1_withTxs), ETH69_RECEIPT_CONFIGURATION);
    final List<SyncTransactionReceipt> receiptsForBlock3 =
        receiptsToSyncReceipts(gen.receipts(block3_withTxs), ETH69_RECEIPT_CONFIGURATION);

    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final Response taskResponse =
        new Response(
            Map.of(syncBlocks.get(0), receiptsForBlock1, syncBlocks.get(2), receiptsForBlock3),
            List.of());

    final PeerTaskExecutorResult<Response> executorResult =
        new PeerTaskExecutorResult<>(Optional.of(taskResponse), SUCCESS, emptyList());
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(executorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should also return block with empty receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(3);

    assertThat(blocksWithReceipts.get(0).getBlock()).isEqualTo(syncBlocks.get(0));
    assertThat(blocksWithReceipts.get(0).getReceipts()).isEqualTo(receiptsForBlock1);

    assertThat(blocksWithReceipts.get(1).getBlock()).isEqualTo(syncBlocks.get(1));
    assertThat(blocksWithReceipts.get(1).getReceipts()).isEmpty();

    assertThat(blocksWithReceipts.get(2).getBlock()).isEqualTo(syncBlocks.get(2));
    assertThat(blocksWithReceipts.get(2).getReceipts()).isEqualTo(receiptsForBlock3);

    // Verify the task was executed once
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldHandlePartialReceiptsFromFirstBlock()
      throws ExecutionException, InterruptedException {

    // Given: blocks with 3 transactions each, excluding genesis block
    gen.setBlockOptionsSupplier(
        () -> BlockOptions.create().hasTransactions(true).transactionCount(3));
    final List<Block> blocks = gen.blockSequence(3).subList(1, 3);

    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final List<List<SyncTransactionReceipt>> returnedReceiptsByBlock =
        blocks.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();

    // First call returns partial receipts for first block
    final List<SyncTransactionReceipt> firstBlockReceipts = returnedReceiptsByBlock.getFirst();
    final List<SyncTransactionReceipt> secondBlockReceipts = returnedReceiptsByBlock.get(1);
    final List<SyncTransactionReceipt> partialReceipts =
        firstBlockReceipts.subList(0, firstBlockReceipts.size() / 2);

    final PeerTaskExecutorResult<Response> firstExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(new Response(Map.of(), partialReceipts)), SUCCESS, emptyList());

    // Second call returns combined receipts (partial + remaining) for first block and second block
    // Note: processResponse in AbstractGetReceiptsFromPeerTask combines firstBlockPartialReceipts
    // with newly received receipts, so the result contains the full receipt list
    final PeerTaskExecutorResult<Response> secondExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(
                    Map.of(
                        syncBlocks.getFirst(),
                        firstBlockReceipts,
                        syncBlocks.get(1),
                        secondBlockReceipts),
                    List.of())),
            SUCCESS,
            emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(firstExecutorResult)
        .thenReturn(secondExecutorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return blocks with complete receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(2);
    assertThat(blocksWithReceipts.get(0).getReceipts()).isEqualTo(firstBlockReceipts);
    assertThat(blocksWithReceipts.get(1).getReceipts()).isEqualTo(secondBlockReceipts);

    // Verify the task was executed twice
    verify(peerTaskExecutor, times(2)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldHandlePartialReceiptsFromBlockAdvanced()
      throws ExecutionException, InterruptedException {

    // Given: block with 3 transactions
    gen.setBlockOptionsSupplier(
        () -> BlockOptions.create().hasTransactions(true).transactionCount(3));
    final Block block = gen.block();

    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(List.of(block));

    final List<SyncTransactionReceipt> returnedReceipts =
        receiptsToSyncReceipts(gen.receipts(block), ETH69_RECEIPT_CONFIGURATION);

    // Receipts for the block are split in three responses
    // Note: processResponse combines partial receipts, so each result contains cumulative receipts
    final List<SyncTransactionReceipt> firstCallReturnedReceipts = returnedReceipts.subList(0, 1);
    final List<SyncTransactionReceipt> secondCallReturnedReceipts = returnedReceipts.subList(0, 2);
    final List<SyncTransactionReceipt> thirdCallReturnedReceipts = returnedReceipts;

    final PeerTaskExecutorResult<Response> firstExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(new Response(Map.of(), firstCallReturnedReceipts)), SUCCESS, emptyList());

    final PeerTaskExecutorResult<Response> secondExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(new Response(Map.of(), secondCallReturnedReceipts)), SUCCESS, emptyList());

    final PeerTaskExecutorResult<Response> thirdExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(Map.of(syncBlocks.getFirst(), thirdCallReturnedReceipts), List.of())),
            SUCCESS,
            emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(firstExecutorResult)
        .thenReturn(secondExecutorResult)
        .thenReturn(thirdExecutorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return block with complete receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(1);
    assertThat(blocksWithReceipts.getFirst().getReceipts()).isEqualTo(returnedReceipts);

    // Verify the task was executed twice
    verify(peerTaskExecutor, times(3)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldRetryUntilAllReceiptsDownloaded()
      throws ExecutionException, InterruptedException {
    // Given: 3 blocks with transactions
    final List<Block> blocks = gen.blockSequence(4).subList(1, 4);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final List<List<SyncTransactionReceipt>> receiptsPerBlock =
        blocks.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();

    // First call returns first block only
    final PeerTaskExecutorResult<Response> firstExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(Map.of(syncBlocks.get(0), receiptsPerBlock.get(0)), List.of())),
            SUCCESS,
            emptyList());

    // Second call returns second block only
    final PeerTaskExecutorResult<Response> secondExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(Map.of(syncBlocks.get(1), receiptsPerBlock.get(1)), List.of())),
            SUCCESS,
            emptyList());

    // Third call returns third block only
    final PeerTaskExecutorResult<Response> thirdExecutorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(Map.of(syncBlocks.get(2), receiptsPerBlock.get(2)), List.of())),
            SUCCESS,
            emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(firstExecutorResult)
        .thenReturn(secondExecutorResult)
        .thenReturn(thirdExecutorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return all blocks with receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(3);
    for (int i = 0; i < blocksWithReceipts.size(); i++) {
      assertThat(blocksWithReceipts.get(i).getReceipts()).isEqualTo(receiptsPerBlock.get(i));
    }

    // Verify the task was executed three times
    verify(peerTaskExecutor, times(3)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void combineBlocksAndReceiptsShouldThrowWhenReceiptCountMismatch() {
    // Given: a block with transactions and fewer receipts than transactions
    gen.setBlockOptionsSupplier(
        () -> BlockOptions.create().hasTransactions(true).transactionCount(3));
    final Block block = gen.block();
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(List.of(block));

    final List<SyncTransactionReceipt> allReceipts =
        receiptsToSyncReceipts(gen.receipts(block), ETH69_RECEIPT_CONFIGURATION);

    // Add fewer receipts than transactions
    final Map<Hash, List<SyncTransactionReceipt>> receiptsByRootHash =
        Map.of(
            syncBlocks.get(0).getHeader().getReceiptsRoot(),
            allReceipts.subList(0, allReceipts.size() - 1));

    // When/Then: should throw IllegalStateException
    assertThatThrownBy(
            () -> downloadSyncReceiptsStep.combineBlocksAndReceipts(syncBlocks, receiptsByRootHash))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("incorrect number of receipts returned");
  }

  @Test
  public void combineBlocksAndReceiptsShouldReturnEmptyReceiptsWhenNotInMap() {
    // Given: blocks without transactions and without receipts in map
    gen.setBlockOptionsSupplier(() -> BlockOptions.create().hasTransactions(false));
    final Block blockWithoutTxs = gen.block();
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(List.of(blockWithoutTxs));

    final Map<Hash, List<SyncTransactionReceipt>> receiptsByRootHash = Map.of();

    // When: combining blocks and receipts
    final List<SyncBlockWithReceipts> result =
        downloadSyncReceiptsStep.combineBlocksAndReceipts(syncBlocks, receiptsByRootHash);

    // Then: should return blocks with empty receipts
    assertThat(result).hasSize(1);
    assertThat(result.getFirst().getReceipts()).isEmpty();
  }

  @Test
  public void shouldRetryAfterSingleFailureAndEventuallySucceed()
      throws ExecutionException, InterruptedException {
    // Given: 2 blocks with transactions
    final List<Block> blocks = gen.blockSequence(3).subList(1, 3);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final var receiptsPerBlock =
        blocks.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();

    final Map<SyncBlock, List<SyncTransactionReceipt>> returnedReceiptsByBlock = new HashMap<>();
    for (int i = 0; i < syncBlocks.size(); i++) {
      returnedReceiptsByBlock.put(syncBlocks.get(i), receiptsPerBlock.get(i));
    }

    // First call returns failure (e.g., peer disconnected)
    final PeerTaskExecutorResult<Response> failureResult =
        new PeerTaskExecutorResult<>(Optional.empty(), PEER_DISCONNECTED, emptyList());

    // Second call returns success with all receipts
    final PeerTaskExecutorResult<Response> successResult =
        new PeerTaskExecutorResult<>(
            Optional.of(new Response(returnedReceiptsByBlock, emptyList())), SUCCESS, emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(failureResult)
        .thenReturn(successResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should eventually succeed after retry
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(2);
    for (int i = 0; i < blocksWithReceipts.size(); i++) {
      assertThat(blocksWithReceipts.get(i).getBlock()).isEqualTo(syncBlocks.get(i));
      assertThat(blocksWithReceipts.get(i).getReceipts()).isEqualTo(receiptsPerBlock.get(i));
    }

    // Verify the task was executed twice (1 failure + 1 success)
    verify(peerTaskExecutor, times(2)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldRetryMultipleTimesAfterConsecutiveFailures()
      throws ExecutionException, InterruptedException {
    // Given: 1 block with transactions
    final List<Block> blocks = gen.blockSequence(2).subList(1, 2);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final var receiptsPerBlock =
        blocks.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();

    // First three calls return different failures
    final PeerTaskExecutorResult<Response> timeoutResult =
        new PeerTaskExecutorResult<>(Optional.empty(), TIMEOUT, emptyList());
    final PeerTaskExecutorResult<Response> noPeerResult =
        new PeerTaskExecutorResult<>(Optional.empty(), NO_PEER_AVAILABLE, emptyList());
    final PeerTaskExecutorResult<Response> disconnectedResult =
        new PeerTaskExecutorResult<>(Optional.empty(), PEER_DISCONNECTED, emptyList());

    // Fourth call returns success
    final PeerTaskExecutorResult<Response> successResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(
                    Map.of(syncBlocks.getFirst(), receiptsPerBlock.getFirst()), List.of())),
            SUCCESS,
            emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(timeoutResult)
        .thenReturn(noPeerResult)
        .thenReturn(disconnectedResult)
        .thenReturn(successResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should eventually succeed after multiple retries
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(1);
    assertThat(blocksWithReceipts.getFirst().getBlock()).isEqualTo(syncBlocks.getFirst());

    assertThat(blocksWithReceipts.getFirst().getReceipts()).isEqualTo(receiptsPerBlock.getFirst());

    // Verify the task was executed 4 times (3 failures + 1 success)
    verify(peerTaskExecutor, times(4)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldThrowIllegalStateExceptionWhenSuccessWithEmptyResult() {
    // Given: 1 block with transactions
    final List<Block> blocks = gen.blockSequence(2).subList(1, 2);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    // Mock returns SUCCESS but with empty Optional (should never happen in practice)
    final PeerTaskExecutorResult<Response> invalidResult =
        new PeerTaskExecutorResult<>(Optional.empty(), SUCCESS, emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(invalidResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should throw IllegalStateException (wrapped in ExecutionException and
    // CompletionException)
    assertThatThrownBy(result::get)
        .isInstanceOf(ExecutionException.class)
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasRootCauseMessage("Task validation failure, it must flag empty result as failure");

    // Verify the task was executed once
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldDeduplicateBlocksWithSameReceiptRoot()
      throws ExecutionException, InterruptedException {
    // Given: Create 3 blocks where block2 has the same receipt root as block1.
    // The dedup in prepareRequest sends only one request per unique receipt root, so block2 is
    // excluded from the request. combineBlocksAndReceipts looks up by receipt root hash, so block2
    // still gets block1's receipts.
    final List<Block> allBlocks = gen.blockSequence(4).subList(1, 4);
    final Block block1 = allBlocks.get(0);
    final Block block3 = allBlocks.get(2);

    gen.setBlockOptionsSupplier(
        () ->
            BlockOptions.create()
                .hasTransactions(true)
                .setReceiptsRoot(block1.getHeader().getReceiptsRoot()));
    final Block block2WithSameRoot = gen.blockSequence(block1, 1).getFirst();

    final List<Block> blocks = List.of(block1, block2WithSameRoot, block3);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    // Only 2 unique receipt requests should be made (for block1 and block3)
    final List<SyncTransactionReceipt> receiptsForBlock1 =
        receiptsToSyncReceipts(gen.receipts(block1), ETH69_RECEIPT_CONFIGURATION);
    final List<SyncTransactionReceipt> receiptsForBlock3 =
        receiptsToSyncReceipts(gen.receipts(block3), ETH69_RECEIPT_CONFIGURATION);

    final Map<SyncBlock, List<SyncTransactionReceipt>> returnedReceiptsByBlock =
        Map.of(syncBlocks.get(0), receiptsForBlock1, syncBlocks.get(2), receiptsForBlock3);

    final PeerTaskExecutorResult<Response> executorResult =
        new PeerTaskExecutorResult<>(
            Optional.of(new Response(returnedReceiptsByBlock, List.of())), SUCCESS, emptyList());
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(executorResult);

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return all 3 blocks with receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(3);

    // block1 should have its receipts
    assertThat(blocksWithReceipts.get(0).getBlock()).isEqualTo(syncBlocks.get(0));
    assertThat(blocksWithReceipts.get(0).getReceipts()).isEqualTo(receiptsForBlock1);

    // block2 was deduped out of the request; combineBlocksAndReceipts finds its receipts via the
    // shared receipt root, so it gets the same receipts as block1
    assertThat(blocksWithReceipts.get(1).getBlock()).isEqualTo(syncBlocks.get(1));
    assertThat(blocksWithReceipts.get(1).getReceipts()).isEqualTo(receiptsForBlock1);

    // block3 should have its own receipts
    assertThat(blocksWithReceipts.get(2).getBlock()).isEqualTo(syncBlocks.get(2));
    assertThat(blocksWithReceipts.get(2).getReceipts()).isEqualTo(receiptsForBlock3);

    // Verify the task was executed only once (deduplication worked)
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldHandlePartialSuccessThenFailureThenSuccess()
      throws ExecutionException, InterruptedException {
    // Given: 4 blocks with transactions
    final List<Block> blocks = gen.blockSequence(5).subList(1, 5);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final List<List<SyncTransactionReceipt>> allReceiptsPerBlock =
        blocks.stream()
            .map(gen::receipts)
            .map(rs -> receiptsToSyncReceipts(rs, ETH69_RECEIPT_CONFIGURATION))
            .toList();

    // First call returns partial success (first 2 blocks only)
    final PeerTaskExecutorResult<Response> firstSuccessResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(
                    Map.of(
                        syncBlocks.get(0), allReceiptsPerBlock.get(0),
                        syncBlocks.get(1), allReceiptsPerBlock.get(1)),
                    List.of())),
            SUCCESS,
            emptyList());

    // Second call for remaining blocks returns failure
    final PeerTaskExecutorResult<Response> failureResult =
        new PeerTaskExecutorResult<>(Optional.empty(), TIMEOUT, emptyList());

    // Third call (retry) returns the remaining 2 blocks successfully
    final PeerTaskExecutorResult<Response> secondSuccessResult =
        new PeerTaskExecutorResult<>(
            Optional.of(
                new Response(
                    Map.of(
                        syncBlocks.get(2), allReceiptsPerBlock.get(2),
                        syncBlocks.get(3), allReceiptsPerBlock.get(3)),
                    List.of())),
            SUCCESS,
            emptyList());

    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenReturn(firstSuccessResult) // Iteration 1: SUCCESS with 2 blocks
        .thenReturn(failureResult) // Iteration 2: FAILURE on remaining 2 blocks
        .thenReturn(secondSuccessResult); // Iteration 3: SUCCESS with remaining 2 blocks

    // When: downloading receipts
    final CompletableFuture<List<SyncBlockWithReceipts>> result =
        downloadSyncReceiptsStep.apply(syncBlocks);

    // Then: should return all 4 blocks with receipts
    final List<SyncBlockWithReceipts> blocksWithReceipts = result.get();
    assertThat(blocksWithReceipts).hasSize(4);

    // Verify all blocks have correct receipts
    for (int i = 0; i < blocksWithReceipts.size(); i++) {
      assertThat(blocksWithReceipts.get(i).getBlock()).isEqualTo(syncBlocks.get(i));
      assertThat(blocksWithReceipts.get(i).getReceipts()).isEqualTo(allReceiptsPerBlock.get(i));
    }

    // Verify the task was executed 3 times:
    // 1. Partial success (2 blocks)
    // 2. Failure on remaining blocks
    // 3. Success on retry for remaining blocks
    verify(peerTaskExecutor, times(3)).execute(any(GetSyncReceiptsFromPeerTask.class));
  }

  @Test
  public void shouldTimeoutAfterConfiguredDuration() throws Exception {
    // Given: 1 block with transactions and a very short timeout
    final List<Block> blocks = gen.blockSequence(2).subList(1, 2);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    // Create a real EthScheduler (not deterministic) to test timeout behavior
    final EthScheduler realScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    final EthContext realEthContext = mock(EthContext.class);
    when(realEthContext.getScheduler()).thenReturn(realScheduler);
    when(realEthContext.getPeerTaskExecutor()).thenReturn(peerTaskExecutor);

    try {
      // Create a new instance with a very short timeout for testing (100ms)
      final DownloadSyncReceiptsStep shortTimeoutStep =
          new DownloadSyncReceiptsStep(
              protocolSchedule,
              realEthContext,
              syncTransactionReceiptEncoder,
              Duration.ofMillis(100));

      // Mock continuous failures that would retry indefinitely without timeout
      final PeerTaskExecutorResult<Response> failureResult =
          new PeerTaskExecutorResult<>(Optional.empty(), TIMEOUT, emptyList());

      when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
          .thenReturn(failureResult);

      // When: downloading receipts with short timeout
      final CompletableFuture<List<SyncBlockWithReceipts>> result =
          shortTimeoutStep.apply(syncBlocks);

      // Then: should timeout quickly with TimeoutException (wrapped in ExecutionException)
      assertThatThrownBy(result::get)
          .isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
    } finally {
      // Clean up the real scheduler
      realScheduler.stop();
      realScheduler.awaitStop();
    }
  }

  @Test
  public void shouldNotRetryAfterTimeout() throws Exception {
    // The first request fails transiently, scheduling a retry after RETRY_DELAY (1 s).
    // The overall timeout fires before that retry, setting the cancelled flag.
    // When the retry eventually runs it must observe cancelled=true and exit without
    // making a second peer request.
    final List<Block> blocks = gen.blockSequence(2).subList(1, 2);
    final List<SyncBlock> syncBlocks = blocksToSyncBlocks(blocks);

    final EthScheduler realScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    final EthContext realEthContext = mock(EthContext.class);
    when(realEthContext.getScheduler()).thenReturn(realScheduler);
    when(realEthContext.getPeerTaskExecutor()).thenReturn(peerTaskExecutor);
    when(realEthContext.getEthPeers()).thenReturn(ethPeers);

    try {
      final DownloadSyncReceiptsStep step =
          new DownloadSyncReceiptsStep(
              protocolSchedule,
              realEthContext,
              syncTransactionReceiptEncoder,
              Duration.ofMillis(500));

      when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
          .thenReturn(
              new PeerTaskExecutorResult<>(Optional.empty(), NO_PEER_AVAILABLE, emptyList()));

      final CompletableFuture<List<SyncBlockWithReceipts>> result = step.apply(syncBlocks);

      // Timeout fires at ~500 ms; the retry is scheduled ~1 000 ms after the first failure.
      assertThatThrownBy(result::get)
          .isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);

      verify(peerTaskExecutor, after(1200).times(1))
          .execute(any(GetSyncReceiptsFromPeerTask.class));
    } finally {
      realScheduler.stop();
      realScheduler.awaitStop();
    }
  }

  static Stream<Arguments> receiptWireConfigurations() {
    return Stream.of(
        Arguments.of("eth/69 receipts", ETH69_RECEIPT_CONFIGURATION),
        Arguments.of(
            "receipts with bloom",
            TransactionReceiptEncodingConfiguration.DEFAULT_NETWORK_CONFIGURATION));
  }

  /**
   * The receipts a peer sends for a block it cut short are carried into the next request without a
   * receipts root check, which only a complete block allows. The rest of the block is therefore
   * asked only of that peer, so a mismatch is its own fault; when it fails, the block is asked for
   * again from its first receipt, of any peer. Here an attacker cuts the block with a wrong
   * receipt, and an honest peer must still finish it without ever being asked to complete the
   * attacker's receipts.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("receiptWireConfigurations")
  public void shouldAskTheRestOfACutBlockOnlyOfThePeerThatCutIt(
      final String description, final TransactionReceiptEncodingConfiguration wireConfiguration)
      throws ExecutionException, InterruptedException {
    final List<TransactionReceipt> honestReceipts =
        List.of(
            new TransactionReceipt(1, 21_000L, emptyList(), Optional.empty()),
            new TransactionReceipt(1, 42_000L, emptyList(), Optional.empty()));
    final TransactionReceipt attackerReceipt =
        new TransactionReceipt(0, 21_000L, emptyList(), Optional.empty());
    final SyncBlock block = syncBlockWithReceipts(513L, honestReceipts);
    final EthPeer attacker = mock(EthPeer.class);
    final EthPeer honest = mock(EthPeer.class);

    final List<Integer> requestedFromIndex = new ArrayList<>();
    final List<Boolean> honestPeerAdmitted = new ArrayList<>();
    final List<PeerTaskValidationResponse> validations = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requestedFromIndex.size() >= 6) {
                throw new AssertionError("no recovery after " + validations);
              }
              final int from =
                  GetPaginatedReceiptsMessage.readFrom(
                          task.getRequestMessage(Set.of(EthProtocol.LATEST)))
                      .firstBlockReceiptIndex();
              requestedFromIndex.add(from);
              final boolean admitsHonest =
                  task.getPeerRequirementFilter().test(peerAttributes(honest));
              honestPeerAdmitted.add(admitsHonest);
              // the first request is answered by the attacker, and so is any request only it may
              // serve; the rest by the honest peer
              final boolean attackerAnswers = requestedFromIndex.size() == 1 || !admitsHonest;
              final MessageData page =
                  attackerAnswers
                      ? eth70Page(List.of(attackerReceipt), from == 0, wireConfiguration)
                      : eth70Page(
                          honestReceipts.subList(from, honestReceipts.size()),
                          false,
                          wireConfiguration);
              final Response response = task.processResponse(page, Set.of(EthProtocol.LATEST));
              final PeerTaskValidationResponse validation = task.validateResult(response);
              validations.add(validation);
              return new PeerTaskExecutorResult<>(
                  Optional.of(response),
                  validation == PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD
                      ? SUCCESS
                      : PeerTaskExecutorResponseCode.INVALID_RESPONSE,
                  List.of(attackerAnswers ? attacker : honest));
            });

    final DownloadSyncReceiptsStep step =
        new DownloadSyncReceiptsStep(
            protocolScheduleWithoutTxGasLimitCap(),
            ethContext,
            new SyncTransactionReceiptEncoder(new SimpleNoCopyRlpEncoder()),
            Duration.ofMinutes(1));

    final List<SyncBlockWithReceipts> result = step.apply(List.of(block)).get();

    assertThat(result).hasSize(1);
    assertThat(result.getFirst().getReceipts()).hasSize(honestReceipts.size());
    assertThat(requestedFromIndex).containsExactly(0, 1, 0);
    assertThat(honestPeerAdmitted).containsExactly(true, false, true);
    assertThat(validations)
        .containsExactly(
            PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD,
            PeerTaskValidationResponse.RESULTS_DO_NOT_MATCH_QUERY,
            PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD);
  }

  /**
   * Peers are chosen by chain height, so the best peer would be asked again for a block whose rest
   * it failed to send, and could keep the block cut without being blamed. The block is therefore
   * asked for again of another peer, and of those that failed it only once no other is left. Here
   * the best peer cuts the block, then sends none of its rest.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("peersOfABlockItsBestPeerFailsToComplete")
  public void shouldAskABlockAgainOfAnotherPeerThanTheOneThatFailedToCompleteIt(
      final String description,
      final boolean otherPeerConnected,
      final List<String> expectedRequests)
      throws ExecutionException, InterruptedException {
    final List<TransactionReceipt> receipts = receipts(0, 2);
    final SyncBlock block = syncBlockWithReceipts(513L, receipts);
    final EthPeer best = mock(EthPeer.class);
    final EthPeer other = mock(EthPeer.class);
    final Map<EthPeer, String> names = Map.of(best, "best", other, "other");
    final List<EthPeer> peersBestFirst = otherPeerConnected ? List.of(best, other) : List.of(best);

    final List<String> requests = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requests.size() >= 6) {
                throw new AssertionError("still asked after " + requests);
              }
              // mirrors PeerTaskExecutor, which picks the best peer the task admits
              final Optional<EthPeer> chosen =
                  peersBestFirst.stream()
                      .filter(peer -> task.getPeerRequirementFilter().test(peerAttributes(peer)))
                      .findFirst();
              if (chosen.isEmpty()) {
                requests.add("none");
                return new PeerTaskExecutorResult<>(Optional.empty(), NO_PEER_AVAILABLE, List.of());
              }
              final int from = requestedFrom(task);
              requests.add(names.get(chosen.get()) + "@" + from);
              // the first page cuts the block, the rest of it never comes, a whole block always
              // does
              final MessageData page;
              if (requests.size() == 1) {
                page = eth70Page(receipts.subList(0, 1), true, ETH69_RECEIPT_CONFIGURATION);
              } else if (from > 0) {
                page = eth70Page(List.of(), true, ETH69_RECEIPT_CONFIGURATION);
              } else {
                page = eth70Page(receipts, false, ETH69_RECEIPT_CONFIGURATION);
              }
              return answer(task, page, chosen.get());
            });

    final List<SyncBlockWithReceipts> result = realStep().apply(List.of(block)).get();

    assertThat(result.getFirst().getReceipts()).hasSize(receipts.size());
    assertThat(requests).containsExactlyElementsOf(expectedRequests);
  }

  static Stream<Arguments> peersOfABlockItsBestPeerFailsToComplete() {
    return Stream.of(
        Arguments.of("another peer connected", true, List.of("best@0", "best@1", "other@0")),
        Arguments.of("best peer alone", false, List.of("best@0", "best@1", "none", "best@0")));
  }

  /**
   * A peer that keeps a block cut, sending a receipt at a time, is blamed once it has been asked
   * for the rest too many times, and the block is asked for again from its first receipt, of
   * another peer.
   */
  @ParameterizedTest(name = "gas limit {0}")
  @ValueSource(longs = {30_000_000L, 200_000_000L})
  public void shouldBlameAPeerThatKeepsABlockCut(final long gasLimit)
      throws ExecutionException, InterruptedException {
    final int maxContinuations =
        GetSyncReceiptsFromPeerTask.maxContinuations(
            new BlockHeaderTestFixture().gasLimit(gasLimit).buildHeader());
    final List<TransactionReceipt> receipts = receipts(0, maxContinuations + 2);
    final SyncBlock block = syncBlockWithReceipts(513L, receipts, gasLimit);
    final EthPeer dripping = mock(EthPeer.class);
    final EthPeer honest = mock(EthPeer.class);

    final List<Integer> requestedFromIndex = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requestedFromIndex.size() > maxContinuations + 2) {
                throw new AssertionError("still asked from " + requestedFromIndex);
              }
              final int from = requestedFrom(task);
              requestedFromIndex.add(from);
              // the dripping peer is the best one, so it answers every request it may serve
              final boolean dripped =
                  task.getPeerRequirementFilter().test(peerAttributes(dripping));
              final MessageData page =
                  dripped
                      ? eth70Page(
                          receipts.subList(from, from + 1), true, ETH69_RECEIPT_CONFIGURATION)
                      : eth70Page(
                          receipts.subList(from, receipts.size()),
                          false,
                          ETH69_RECEIPT_CONFIGURATION);
              return answer(task, page, dripped ? dripping : honest);
            });

    final List<SyncBlockWithReceipts> result = realStep().apply(List.of(block)).get();

    assertThat(result.getFirst().getReceipts()).hasSize(receipts.size());
    final List<Integer> expected = new ArrayList<>();
    IntStream.rangeClosed(0, maxContinuations).forEach(expected::add);
    expected.add(0);
    assertThat(requestedFromIndex).containsExactlyElementsOf(expected);
    verify(dripping).recordUselessResponse(any());
    verify(honest, never()).recordUselessResponse(any());
  }

  /**
   * PeerTaskExecutor leaves out a peer with no request capacity left, so the rest of a cut block
   * finds no peer while the peer that cut it is only busy. The block is kept and its rest asked
   * again of that peer, each wait counting toward the continuation limit. At the limit the block
   * goes to another peer, and the peer that cut it is blamed only if it sent a page that left the
   * block cut.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("busyPeersThatCutABlock")
  public void shouldWaitForTheBusyPeerThatCutABlock(
      final String description,
      final int drippedPages,
      final int busyAnswers,
      final List<String> expectedRequests,
      final boolean blamed)
      throws ExecutionException, InterruptedException {
    final List<TransactionReceipt> receipts = receipts(0, 3);
    final SyncBlock block = syncBlockWithReceipts(513L, receipts);
    final EthPeer cutter = mock(EthPeer.class);
    final EthPeer other = mock(EthPeer.class);
    final Map<EthPeer, String> names = Map.of(cutter, "cutter", other, "other");
    final List<EthPeer> peersBestFirst = List.of(cutter, other);
    when(ethPeers.streamAvailablePeers())
        .thenAnswer(
            invocation ->
                peersBestFirst.stream().map(DownloadSyncReceiptsStepTest::peerAttributes));

    final AtomicInteger dripsLeft = new AtomicInteger(drippedPages);
    final AtomicInteger busyLeft = new AtomicInteger(busyAnswers);
    final List<String> requests = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requests.size() >= expectedRequests.size()) {
                throw new AssertionError("still asked after " + requests);
              }
              final int from = requestedFrom(task);
              // the peer that cut the block sends one more receipt of it, then has no room
              // whenever its rest is asked
              if (from > 0 && dripsLeft.getAndDecrement() > 0) {
                requests.add("cutter@" + from);
                return answer(
                    task,
                    eth70Page(receipts.subList(from, from + 1), true, ETH69_RECEIPT_CONFIGURATION),
                    cutter);
              }
              if (from > 0 && busyLeft.getAndDecrement() > 0) {
                requests.add("busy");
                return new PeerTaskExecutorResult<>(Optional.empty(), NO_PEER_AVAILABLE, List.of());
              }
              final EthPeer chosen =
                  peersBestFirst.stream()
                      .filter(peer -> task.getPeerRequirementFilter().test(peerAttributes(peer)))
                      .findFirst()
                      .orElseThrow();
              requests.add(names.get(chosen) + "@" + from);
              final MessageData page =
                  requests.size() == 1
                      ? eth70Page(receipts.subList(0, 1), true, ETH69_RECEIPT_CONFIGURATION)
                      : eth70Page(
                          receipts.subList(from, receipts.size()),
                          false,
                          ETH69_RECEIPT_CONFIGURATION);
              return answer(task, page, chosen);
            });

    final List<SyncBlockWithReceipts> result = realStep().apply(List.of(block)).get();

    assertThat(result.getFirst().getReceipts()).hasSize(receipts.size());
    assertThat(requests).containsExactlyElementsOf(expectedRequests);
    verify(cutter, times(blamed ? 1 : 0)).recordUselessResponse(any());
    verify(other, never()).recordUselessResponse(any());
  }

  static Stream<Arguments> busyPeersThatCutABlock() {
    final int maxContinuations =
        GetSyncReceiptsFromPeerTask.maxContinuations(
            new BlockHeaderTestFixture().gasLimit(30_000_000L).buildHeader());
    final List<String> busyPastTheLimit = new ArrayList<>();
    busyPastTheLimit.add("cutter@0");
    busyPastTheLimit.addAll(Collections.nCopies(maxContinuations, "busy"));
    busyPastTheLimit.add("other@0");
    final List<String> drippingThenBusyPastTheLimit = new ArrayList<>();
    drippingThenBusyPastTheLimit.add("cutter@0");
    drippingThenBusyPastTheLimit.add("cutter@1");
    drippingThenBusyPastTheLimit.addAll(Collections.nCopies(maxContinuations - 1, "busy"));
    drippingThenBusyPastTheLimit.add("other@0");
    return Stream.of(
        Arguments.of(
            "busy for a while", 0, 2, List.of("cutter@0", "busy", "busy", "cutter@1"), false),
        Arguments.of("busy past the limit", 0, Integer.MAX_VALUE, busyPastTheLimit, false),
        Arguments.of(
            "dripping, then busy past the limit",
            1,
            Integer.MAX_VALUE,
            drippingThenBusyPastTheLimit,
            true));
  }

  /**
   * A block whose best peer failed to complete it is asked of the other peers. While one of those
   * is only busy, NO_PEER_AVAILABLE means waiting for it, not that only the failed peer is left, so
   * the block stays out of the failed peer's reach. That holds too when another peer was tried
   * first and failed.
   */
  @ParameterizedTest(name = "a peer failed first: {0}")
  @ValueSource(booleans = {false, true})
  public void shouldKeepLeavingOutThePeerThatFailedABlockWhileTheOthersAreBusy(
      final boolean aPeerFailedFirst) throws ExecutionException, InterruptedException {
    final List<TransactionReceipt> receipts = receipts(0, 2);
    final SyncBlock block = syncBlockWithReceipts(513L, receipts);
    final EthPeer best = mock(EthPeer.class);
    final EthPeer other = mock(EthPeer.class);
    final EthPeer slow = mock(EthPeer.class);
    final Map<EthPeer, String> names = Map.of(best, "best", other, "other");
    final List<EthPeer> peersBestFirst = List.of(best, other, slow);
    when(ethPeers.streamAvailablePeers())
        .thenAnswer(
            invocation ->
                peersBestFirst.stream().map(DownloadSyncReceiptsStepTest::peerAttributes));

    final AtomicInteger otherBusyLeft = new AtomicInteger(1);
    final List<String> requests = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requests.size() >= 6) {
                throw new AssertionError("still asked after " + requests);
              }
              final EthPeer chosen =
                  peersBestFirst.stream()
                      .filter(peer -> task.getPeerRequirementFilter().test(peerAttributes(peer)))
                      .findFirst()
                      .orElseThrow();
              // PeerTaskExecutor passes over the busy peer, and may first try one that times out
              if (chosen == other && otherBusyLeft.getAndDecrement() > 0) {
                requests.add("busy");
                return new PeerTaskExecutorResult<>(
                    Optional.empty(),
                    NO_PEER_AVAILABLE,
                    aPeerFailedFirst ? List.of(slow) : List.of());
              }
              final int from = requestedFrom(task);
              requests.add(names.get(chosen) + "@" + from);
              // the first page cuts the block, the rest of it never comes, a whole block always
              // does
              final MessageData page;
              if (requests.size() == 1) {
                page = eth70Page(receipts.subList(0, 1), true, ETH69_RECEIPT_CONFIGURATION);
              } else if (from > 0) {
                page = eth70Page(List.of(), true, ETH69_RECEIPT_CONFIGURATION);
              } else {
                page = eth70Page(receipts, false, ETH69_RECEIPT_CONFIGURATION);
              }
              return answer(task, page, chosen);
            });

    final List<SyncBlockWithReceipts> result = realStep().apply(List.of(block)).get();

    assertThat(result.getFirst().getReceipts()).hasSize(receipts.size());
    assertThat(requests).containsExactly("best@0", "best@1", "busy", "other@0");
  }

  /**
   * An honest peer whose every page completes a block and cuts the next one is asked for the rest
   * each time without limit: the limit counts only pages that leave the same block cut.
   */
  @Test
  public void shouldNotBlameAPeerWhosePagesEachCompleteABlock()
      throws ExecutionException, InterruptedException {
    // 19 receipts per block and pages of 20: every page completes a block and cuts the next, until
    // the 19th page ends on a block boundary
    final int receiptsPerBlock = 19;
    final int pageSize = 20;
    final Map<SyncBlock, List<TransactionReceipt>> receiptsByBlock = new LinkedHashMap<>();
    for (int i = 0; i < receiptsPerBlock; i++) {
      final List<TransactionReceipt> receipts = receipts(i, receiptsPerBlock);
      receiptsByBlock.put(syncBlockWithReceipts(500L + i, receipts), receipts);
    }
    final EthPeer peer = mock(EthPeer.class);

    final List<Integer> requestedFromIndex = new ArrayList<>();
    when(peerTaskExecutor.execute(any(GetSyncReceiptsFromPeerTask.class)))
        .thenAnswer(
            invocation -> {
              final GetSyncReceiptsFromPeerTask task = invocation.getArgument(0);
              if (requestedFromIndex.size() > receiptsPerBlock) {
                throw new AssertionError("still asked from " + requestedFromIndex);
              }
              final int from = requestedFrom(task);
              requestedFromIndex.add(from);
              return answer(task, honestPage(task, from, receiptsByBlock, pageSize), peer);
            });

    final List<SyncBlockWithReceipts> result =
        realStep().apply(new ArrayList<>(receiptsByBlock.keySet())).get();

    assertThat(result).hasSize(receiptsPerBlock);
    assertThat(requestedFromIndex).hasSize(receiptsPerBlock);
    assertThat(requestedFromIndex.subList(1, receiptsPerBlock)).doesNotContain(0);
    verify(peer, never()).recordUselessResponse(any());
  }

  private DownloadSyncReceiptsStep realStep() {
    return new DownloadSyncReceiptsStep(
        protocolScheduleWithoutTxGasLimitCap(),
        ethContext,
        new SyncTransactionReceiptEncoder(new SimpleNoCopyRlpEncoder()),
        Duration.ofMinutes(1));
  }

  private static List<TransactionReceipt> receipts(final int block, final int count) {
    return IntStream.rangeClosed(1, count)
        .mapToObj(
            i ->
                new TransactionReceipt(
                    1, 21_000L * i + 1_000_000L * block, emptyList(), Optional.empty()))
        .toList();
  }

  private static int requestedFrom(final GetSyncReceiptsFromPeerTask task) {
    return GetPaginatedReceiptsMessage.readFrom(task.getRequestMessage(Set.of(EthProtocol.LATEST)))
        .firstBlockReceiptIndex();
  }

  // the receipts from the first one asked, cut after a page, as an honest eth/70 peer sends them
  private static MessageData honestPage(
      final GetSyncReceiptsFromPeerTask task,
      final int from,
      final Map<SyncBlock, List<TransactionReceipt>> receiptsByBlock,
      final int pageSize) {
    final List<List<TransactionReceipt>> page = new ArrayList<>();
    int left = pageSize;
    final List<SyncBlock> blocks = task.getRequestedBlocks();
    for (int i = 0; i < blocks.size() && left > 0; i++) {
      final List<TransactionReceipt> all = receiptsByBlock.get(blocks.get(i));
      final List<TransactionReceipt> rest = i == 0 ? all.subList(from, all.size()) : all;
      final int taken = Math.min(left, rest.size());
      page.add(rest.subList(0, taken));
      if (taken < rest.size()) {
        return eth70Pages(page, true);
      }
      left -= taken;
    }
    return eth70Pages(page, false);
  }

  // mirrors PeerTaskExecutor: a response that validates succeeds, any other is invalid
  private static PeerTaskExecutorResult<Response> answer(
      final GetSyncReceiptsFromPeerTask task, final MessageData page, final EthPeer peer)
      throws Exception {
    final Response response = task.processResponse(page, Set.of(EthProtocol.LATEST));
    return new PeerTaskExecutorResult<>(
        Optional.of(response),
        task.validateResult(response) == PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD
            ? SUCCESS
            : PeerTaskExecutorResponseCode.INVALID_RESPONSE,
        List.of(peer));
  }

  private static EthPeerImmutableAttributes peerAttributes(final EthPeer peer) {
    return new EthPeerImmutableAttributes(
        UInt256.ZERO, true, 1_000L, 0, 0, 0L, false, true, false, true, false, peer);
  }

  private static SyncBlock syncBlockWithReceipts(
      final long number, final List<TransactionReceipt> receipts) {
    return syncBlockWithReceipts(number, receipts, 30_000_000L);
  }

  private static SyncBlock syncBlockWithReceipts(
      final long number, final List<TransactionReceipt> receipts, final long gasLimit) {
    final BlockHeader header = mock(BlockHeader.class);
    lenient().when(header.getNumber()).thenReturn(number);
    lenient().when(header.getHash()).thenReturn(Hash.hash(Bytes.ofUnsignedLong(number)));
    lenient().when(header.getReceiptsRoot()).thenReturn(BodyValidation.receiptsRoot(receipts));
    lenient().when(header.getGasLimit()).thenReturn(gasLimit);
    final SyncBlockBody body = mock(SyncBlockBody.class);
    lenient().when(body.getTransactionCount()).thenReturn(receipts.size());
    return new SyncBlock(header, body);
  }

  private static ProtocolSchedule protocolScheduleWithoutTxGasLimitCap() {
    final ProtocolSchedule schedule = mock(ProtocolSchedule.class);
    final ProtocolSpec spec = mock(ProtocolSpec.class);
    final GasLimitCalculator gasLimitCalculator = mock(GasLimitCalculator.class);
    when(gasLimitCalculator.transactionGasLimitCap()).thenReturn(Long.MAX_VALUE);
    when(spec.getGasLimitCalculator()).thenReturn(gasLimitCalculator);
    when(schedule.getByBlockHeader(any())).thenReturn(spec);
    return schedule;
  }

  private static MessageData eth70Page(
      final List<TransactionReceipt> receipts,
      final boolean lastBlockIncomplete,
      final TransactionReceiptEncodingConfiguration wireConfiguration) {
    return eth70Pages(List.of(receipts), lastBlockIncomplete, wireConfiguration);
  }

  private static MessageData eth70Pages(
      final List<List<TransactionReceipt>> receiptsByBlock, final boolean lastBlockIncomplete) {
    return eth70Pages(receiptsByBlock, lastBlockIncomplete, ETH69_RECEIPT_CONFIGURATION);
  }

  private static MessageData eth70Pages(
      final List<List<TransactionReceipt>> receiptsByBlock,
      final boolean lastBlockIncomplete,
      final TransactionReceiptEncodingConfiguration wireConfiguration) {
    final BytesValueRLPOutput flag = new BytesValueRLPOutput();
    flag.writeLongScalar(lastBlockIncomplete ? 1 : 0);
    return new RawMessage(
        EthProtocolMessages.RECEIPTS,
        Bytes.concatenate(
            flag.encoded(), serializeReceiptsList(receiptsByBlock, wireConfiguration)));
  }
}
