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
package org.hyperledger.besu.ethereum.chain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator.BlockOptions;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.LogWithMetadata;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncBlockAccessList;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.SyncBlockWithReceipts;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPInput;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueStoragePrefixedKeyBlockchainStorage;
import org.hyperledger.besu.ethereum.storage.keyvalue.VariablesKeyValueStorage;
import org.hyperledger.besu.metrics.MetricsSystemFactory;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.metrics.prometheus.MetricsConfiguration;
import org.hyperledger.besu.plugin.data.AddedBlockContext;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.cache.Cache;
import com.google.common.collect.Lists;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

public class DefaultBlockchainTest {

  @Test
  public void initializeNew() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    assertBlockDataIsStored(blockchain, genesisBlock, Collections.emptyList());
    assertBlockIsHead(blockchain, genesisBlock);
    assertTotalDifficultiesAreConsistent(blockchain, genesisBlock);
    assertThat(blockchain.getForks()).isEmpty();
  }

  @Test
  public void inclusionListStatusIsStoredAndSurvivesRestart() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final Hash blockHash = gen.hash();

    // created with the block caches disabled, as with the default configuration
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);
    assertThat(blockchain.getInclusionListStatus(blockHash)).isEmpty();

    final InclusionListStatus unsatisfied = new InclusionListStatus(Bytes32.random(), false);
    blockchain.putInclusionListStatus(blockHash, unsatisfied);
    assertThat(blockchain.getInclusionListStatus(blockHash)).contains(unsatisfied);

    // a new status, e.g. for another inclusion list, replaces the cached one
    final InclusionListStatus satisfied = new InclusionListStatus(Bytes32.random(), true);
    blockchain.putInclusionListStatus(blockHash, satisfied);
    assertThat(blockchain.getInclusionListStatus(blockHash)).contains(satisfied);

    final DefaultBlockchain restartedBlockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);
    assertThat(restartedBlockchain.getInclusionListStatus(blockHash)).contains(satisfied);
  }

  @Test
  public void initializeExisting() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    // Write to kv store
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    // Initialize a new blockchain store with kvStore that already contains data
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    assertBlockDataIsStored(blockchain, genesisBlock, Collections.emptyList());
    assertBlockIsHead(blockchain, genesisBlock);
    assertTotalDifficultiesAreConsistent(blockchain, genesisBlock);
    assertThat(blockchain.getForks()).isEmpty();
  }

  @Test
  public void initializeExistingWithWrongGenesisBlock() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    // Write to kv store
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    // Initialize a new blockchain store with same kvStore, but different genesis block
    assertThatThrownBy(
            () ->
                createMutableBlockchain(
                    kvStore, kvStoreVariables, gen.genesisBlock(), "/test/path"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "Supplied genesis block does not match chain data stored in /test/path\n"
                + "Please specify a different data directory with --data-path, specify the original genesis file with "
                + "--genesis-file or supply a testnet/mainnet option with --network.");
  }

  @Test
  public void initializeReadOnly_withGenesisBlock() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();

    // Write genesis block to storage
    createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    // Create read only chain
    final Blockchain blockchain = createBlockchain(kvStore, kvStoreVariables);

    assertBlockDataIsStored(blockchain, genesisBlock, Collections.emptyList());
    assertBlockIsHead(blockchain, genesisBlock);
    assertTotalDifficultiesAreConsistent(blockchain, genesisBlock);
  }

  @Test
  public void initializeReadOnly_withSmallChain() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final List<Block> blocks = gen.blockSequence(10);
    final List<List<TransactionReceipt>> blockReceipts = new ArrayList<>(blocks.size());
    blockReceipts.add(Collections.emptyList());

    // Write small chain to storage
    final MutableBlockchain mutableBlockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, blocks.get(0));
    for (int i = 1; i < blocks.size(); i++) {
      final Block block = blocks.get(i);
      final List<TransactionReceipt> receipts = gen.receipts(block);
      blockReceipts.add(receipts);
      mutableBlockchain.appendBlock(block, receipts);
    }

    // Create read only chain
    final Blockchain blockchain = createBlockchain(kvStore, kvStoreVariables);

    for (int i = 0; i < blocks.size(); i++) {
      assertBlockDataIsStored(blockchain, blocks.get(i), blockReceipts.get(i));
    }
    final Block lastBlock = blocks.get(blocks.size() - 1);
    assertBlockIsHead(blockchain, lastBlock);
    assertTotalDifficultiesAreConsistent(blockchain, lastBlock);
  }

  @Test
  public void initializeReadOnly_withGiantDifficultyAndLiveMetrics() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    gen.setBlockOptionsSupplier(
        () -> BlockOptions.create().setDifficulty(Difficulty.of(Long.MAX_VALUE)));
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final ArrayDeque<Block> blocks = new ArrayDeque<>(gen.blockSequence(10));
    final List<List<TransactionReceipt>> blockReceipts = new ArrayList<>(blocks.size());
    blockReceipts.add(Collections.emptyList());

    // Write small chain to storage
    final MutableBlockchain mutableBlockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, blocks.getFirst());
    blocks.stream()
        .filter(block -> !block.equals(blocks.getFirst()))
        .forEach(
            block -> {
              final List<TransactionReceipt> receipts = gen.receipts(block);
              blockReceipts.add(receipts);
              mutableBlockchain.appendBlock(block, receipts);
            });

    // To make sure there are no surprising NPEs during DefaultBlockchain.<init>
    BlockchainStorage blockchainStorage = createStorage(kvStore, kvStoreVariables);
    BlockchainStorage.Updater updater = blockchainStorage.updater();
    updater.setFinalized(blocks.getLast().getHash());
    updater.setSafeBlock(blocks.getLast().getHash());
    updater.setChainHead(blocks.getLast().getHash());
    updater.commit();

    // Create read only chain
    final Blockchain blockchain =
        DefaultBlockchain.create(
            blockchainStorage,
            MetricsSystemFactory.create(MetricsConfiguration.builder().enabled(true).build()),
            0);

    assertThat(blockReceipts.size()).isEqualTo(blocks.size());
    Iterator<List<TransactionReceipt>> it = blockReceipts.iterator();
    blocks.forEach(block -> assertBlockDataIsStored(blockchain, block, it.next()));
    assertBlockIsHead(blockchain, blocks.getLast());
    assertTotalDifficultiesAreConsistent(blockchain, blocks.getLast());
  }

  @Test
  public void initializeReadOnly_emptyStorage() {
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    assertThatThrownBy(() -> createBlockchain(kvStore, kvStoreVariables))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot create Blockchain from empty storage");
  }

  @Test
  public void appendBlock() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .addTransaction(gen.transactions(5))
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);
    blockchain.observeBlockAdded(
        (event ->
            assertThat(event.getLogsWithMetadata())
                .containsExactly(
                    LogWithMetadata.generate(newBlock, receipts, false)
                        .toArray(new LogWithMetadata[] {}))));
    blockchain.appendBlock(newBlock, receipts);

    assertBlockIsHead(blockchain, newBlock);
    assertTotalDifficultiesAreConsistent(blockchain, newBlock);
    assertThat(blockchain.getForks()).isEmpty();
  }

  @Test
  public void unsafeImportSyncBodiesAndReceiptsPublishesHeadStateAfterCommit() throws Exception {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final CommitBlockingKeyValueStorage chainStorage = new CommitBlockingKeyValueStorage();
    final KeyValueStorage variablesStorage = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final MetricsSystem metricsSystem = mock(MetricsSystem.class);
    final AtomicReference<IntSupplier> chainHeadTransactionCount =
        chainHeadTransactionCount(metricsSystem);
    final DefaultBlockchain blockchain =
        createMutableBlockchain(chainStorage, variablesStorage, genesisBlock, metricsSystem);
    final Block importedBlock = blockWithTwoTransactions(gen, genesisBlock);
    blockchain.storeBlockHeaders(List.of(importedBlock.getHeader()));
    final SyncBlockWithReceipts syncBlockWithReceipts = toSyncBlockWithReceipts(importedBlock);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final Difficulty initialTotalDifficulty = blockchain.getChainHead().getTotalDifficulty();

    chainStorage.blockNextCommit();
    final Future<?> importFuture =
        executor.submit(
            () ->
                blockchain.unsafeImportSyncBodiesAndReceipts(
                    List.of(syncBlockWithReceipts), false));
    try {
      assertThat(chainStorage.awaitCommit()).isTrue();
      assertThat(blockchain.getChainHeadBlockNumber())
          .isEqualTo(genesisBlock.getHeader().getNumber());
      assertThat(blockchain.getChainHead().getTotalDifficulty()).isEqualTo(initialTotalDifficulty);
      assertThat(blockchain.getBlockByNumber(blockchain.getChainHeadBlockNumber())).isPresent();
      assertThat(chainHeadTransactionCount.get()).isNotNull();
      assertThat(chainHeadTransactionCount.get().getAsInt())
          .isEqualTo(genesisBlock.getBody().getTransactions().size());

      chainStorage.releaseCommit();
      importFuture.get(10, TimeUnit.SECONDS);

      assertThat(blockchain.getChainHeadBlockNumber())
          .isEqualTo(importedBlock.getHeader().getNumber());
      assertThat(blockchain.getChainHead().getTotalDifficulty())
          .isEqualTo(initialTotalDifficulty.add(importedBlock.getHeader().getDifficulty()));
      assertThat(blockchain.getBlockByNumber(blockchain.getChainHeadBlockNumber())).isPresent();
      assertThat(chainHeadTransactionCount.get().getAsInt())
          .isEqualTo(importedBlock.getBody().getTransactions().size());
    } finally {
      chainStorage.releaseCommit();
      executor.shutdownNow();
    }
  }

  @Test
  public void appendBlockPublishesTheChainHeadAfterCommit() throws Exception {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final CommitBlockingKeyValueStorage chainStorage = new CommitBlockingKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(chainStorage, new InMemoryKeyValueStorage(), genesisBlock);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);
    final ExecutorService executor = Executors.newSingleThreadExecutor();

    chainStorage.blockNextCommit();
    final Future<?> appendFuture = executor.submit(() -> blockchain.appendBlock(block, receipts));
    try {
      assertThat(chainStorage.awaitCommit()).isTrue();
      assertChainHeadIsReadable(blockchain, genesisBlock);

      chainStorage.releaseCommit();
      appendFuture.get(10, TimeUnit.SECONDS);

      assertChainHeadIsReadable(blockchain, block);
    } finally {
      chainStorage.releaseCommit();
      executor.shutdownNow();
    }
  }

  @Test
  public void forwardToBlockPublishesTheChainHeadAfterCommit() throws Exception {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final CommitBlockingKeyValueStorage chainStorage = new CommitBlockingKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(chainStorage, new InMemoryKeyValueStorage(), genesisBlock);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    blockchain.appendBlock(block, gen.receipts(block));
    blockchain.rewindToBlock(genesisBlock.getHash());
    final ExecutorService executor = Executors.newSingleThreadExecutor();

    chainStorage.blockNextCommit();
    final Future<?> forwardFuture =
        executor.submit(() -> blockchain.forwardToBlock(block.getHeader()));
    try {
      assertThat(chainStorage.awaitCommit()).isTrue();
      assertChainHeadIsReadable(blockchain, genesisBlock);

      chainStorage.releaseCommit();
      forwardFuture.get(10, TimeUnit.SECONDS);

      assertChainHeadIsReadable(blockchain, block);
    } finally {
      chainStorage.releaseCommit();
      executor.shutdownNow();
    }
  }

  @Test
  public void appendUnconnectedBlock() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions().setBlockNumber(1L).setParentHash(Hash.ZERO);
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);
    assertThatThrownBy(() -> blockchain.appendBlock(newBlock, receipts))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void appendBlockWithMismatchedReceipts() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);
    receipts.add(gen.receipt());
    assertThatThrownBy(() -> blockchain.appendBlock(newBlock, receipts))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void createSmallChain() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final List<Block> chain = gen.blockSequence(3);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
    }

    for (int i = 1; i < chain.size(); i++) {
      assertBlockDataIsStored(blockchain, chain.get(i), blockReceipts.get(i));
    }

    final Block head = chain.get(chain.size() - 1);
    assertBlockIsHead(blockchain, head);
    assertTotalDifficultiesAreConsistent(blockchain, head);
    assertThat(blockchain.getForks()).isEmpty();
  }

  @Test
  public void appendBlockWithReorgToChainAtEqualHeight() {
    final BlockDataGenerator gen = new BlockDataGenerator(1);

    // Setup
    final int chainLength = 3;
    final List<Block> chain = gen.blockSequence(chainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));

    // Listen to block events and add the Logs here
    List<LogWithMetadata> logsWithMetadata = new ArrayList<>();
    blockchain.observeBlockAdded(event -> logsWithMetadata.addAll(event.getLogsWithMetadata()));
    List<LogWithMetadata> expectedLogsWithMetadata = new ArrayList<>();

    // Add initial blocks
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(chain.get(i), blockReceipts.get(i), false));
    }
    assertThat(blockchain.getForks()).isEmpty();
    final Block originalHead = chain.get(chainLength - 1);

    // Create parallel fork of length 1
    final int forkBlock = 2;
    final int commonAncestor = 1;
    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkBlock)
            .setDifficulty(chain.get(forkBlock).getHeader().getDifficulty().add(10L));
    final Block fork = gen.block(options);
    final List<TransactionReceipt> forkReceipts = gen.receipts(fork);
    final List<Block> reorgedChain = new ArrayList<>(chain.subList(0, forkBlock));
    reorgedChain.add(fork);
    final List<List<TransactionReceipt>> reorgedReceipts =
        new ArrayList<>(blockReceipts.subList(0, forkBlock));
    reorgedReceipts.add(forkReceipts);

    // Add fork
    blockchain.appendBlock(fork, forkReceipts);

    // Check chain has reorganized
    for (int i = 0; i < reorgedChain.size(); i++) {
      assertBlockDataIsStored(blockchain, reorgedChain.get(i), reorgedReceipts.get(i));
    }
    // Check old transactions have been removed
    for (final Transaction tx : originalHead.getBody().getTransactions()) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }

    // LogWithMetadata reflecting removal of originalHead's logs
    final List<LogWithMetadata> removedLogs =
        Lists.reverse(
            LogWithMetadata.generate(
                originalHead, blockchain.getTxReceipts(originalHead.getHash()).get(), true));
    expectedLogsWithMetadata.addAll(removedLogs);
    // LogWithMetadata reflecting addition of originalHead's logs
    expectedLogsWithMetadata.addAll(LogWithMetadata.generate(fork, forkReceipts, false));

    assertBlockIsHead(blockchain, fork);
    assertTotalDifficultiesAreConsistent(blockchain, fork);
    // Old chain head should now be tracked as a fork.
    final Set<Hash> forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(1);
    assertThat(forks.stream().anyMatch(f -> f.equals(originalHead.getHash()))).isTrue();
    // Old chain should not be on canonical chain.
    for (int i = commonAncestor + 1; i < chainLength; i++) {
      assertThat(blockchain.blockIsOnCanonicalChain(chain.get(i).getHash())).isFalse();
    }
    assertThat(logsWithMetadata)
        .containsExactly(expectedLogsWithMetadata.toArray(new LogWithMetadata[] {}));
  }

  @Test
  public void appendBlockWithReorgToShorterChain() {
    final BlockDataGenerator gen = new BlockDataGenerator(2);

    // Setup an initial blockchain
    final int originalChainLength = 4;
    final List<Block> chain = gen.blockSequence(originalChainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    // Listen to block events and add the Logs here
    List<LogWithMetadata> logsWithMetadata = new ArrayList<>();
    blockchain.observeBlockAdded(event -> logsWithMetadata.addAll(event.getLogsWithMetadata()));
    List<LogWithMetadata> expectedLogsWithMetadata = new ArrayList<>();
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(chain.get(i), blockReceipts.get(i), false));
    }
    final Block originalHead = chain.get(originalChainLength - 1);

    // Create parallel fork of length 2 from 3 blocks back
    final List<Block> forkBlocks = new ArrayList<>();
    final int forkStart = 1;
    final int commonAncestor = 0;
    // Generate first block
    BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkStart)
            .setDifficulty(chain.get(forkStart).getHeader().getDifficulty().subtract(5L));
    forkBlocks.add(gen.block(options));
    // Generate second block
    final Difficulty remainingDifficultyToOutpace =
        chain
            .get(forkStart + 1)
            .getHeader()
            .getDifficulty()
            .add(chain.get(forkStart + 2).getHeader().getDifficulty());
    options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(forkBlocks.get(0).getHash())
            .setBlockNumber(forkStart + 1)
            .setDifficulty(remainingDifficultyToOutpace.add(10L));
    forkBlocks.add(gen.block(options));
    // Generate corresponding receipts
    final List<List<TransactionReceipt>> forkReceipts =
        forkBlocks.stream().map(gen::receipts).collect(Collectors.toList());

    // Collect fork data
    final List<Block> reorgedChain = new ArrayList<>(chain.subList(0, forkStart));
    reorgedChain.addAll(forkBlocks);
    final List<List<TransactionReceipt>> reorgedReceipts =
        new ArrayList<>(blockReceipts.subList(0, forkStart));
    reorgedReceipts.addAll(forkReceipts);

    // Add first block in fork, which should not cause a reorg
    blockchain.appendBlock(forkBlocks.get(0), forkReceipts.get(0));
    // Check chain has not reorganized
    for (int i = 0; i < chain.size(); i++) {
      assertBlockDataIsStored(blockchain, chain.get(i), blockReceipts.get(i));
    }
    assertBlockIsHead(blockchain, originalHead);
    assertTotalDifficultiesAreConsistent(blockchain, originalHead);
    // Check transactions were not indexed
    for (final Transaction tx : forkBlocks.get(0).getBody().getTransactions()) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }
    // Appended block should be tracked as a fork
    assertThat(blockchain.blockIsOnCanonicalChain(forkBlocks.get(0).getHash())).isFalse();
    Set<Hash> forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(1);
    assertThat(forks.stream().anyMatch(f -> f.equals(forkBlocks.get(0).getHash()))).isTrue();

    // Add second block in fork, which should cause a reorg
    blockchain.appendBlock(forkBlocks.get(1), forkReceipts.get(1));
    // Check chain has reorganized
    for (int i = 0; i < reorgedChain.size(); i++) {
      assertBlockDataIsStored(blockchain, reorgedChain.get(i), reorgedReceipts.get(i));
    }
    assertBlockIsHead(blockchain, forkBlocks.get(1));
    assertTotalDifficultiesAreConsistent(blockchain, forkBlocks.get(1));
    // Check old transactions have been removed
    final List<Transaction> removedTransactions = new ArrayList<>();
    for (int i = forkStart; i < originalChainLength; i++) {
      removedTransactions.addAll(chain.get(i).getBody().getTransactions());
    }
    for (final Transaction tx : removedTransactions) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }
    // LogWithMetadata reflecting removal of logs
    for (int i = originalChainLength - 1; i >= forkStart; i--) {
      final Block currentBlock = chain.get(i);
      expectedLogsWithMetadata.addAll(
          Lists.reverse(
              LogWithMetadata.generate(
                  currentBlock, blockchain.getTxReceipts(currentBlock.getHash()).get(), true)));
    }
    // LogWithMetadata reflecting addition of logs
    for (int i = 0; i < forkBlocks.size(); i++) {
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(forkBlocks.get(i), forkReceipts.get(i), false));
    }

    // Check that blockNumber index for previous chain head has been removed
    assertThat(blockchain.getBlockHashByNumber(originalChainLength - 1)).isNotPresent();
    // Old chain head should now be tracked as a fork.
    forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(1);
    assertThat(forks.stream().anyMatch(f -> f.equals(originalHead.getHash()))).isTrue();
    // Old chain should not be on canonical chain.
    for (int i = commonAncestor + 1; i < originalChainLength; i++) {
      assertThat(blockchain.blockIsOnCanonicalChain(chain.get(i).getHash())).isFalse();
    }
    assertThat(logsWithMetadata)
        .containsExactly(expectedLogsWithMetadata.toArray(new LogWithMetadata[] {}));
  }

  @Test
  public void appendBlockWithReorgToLongerChain() {
    final BlockDataGenerator gen = new BlockDataGenerator(2);

    // Setup an initial blockchain
    final int originalChainLength = 4;
    final List<Block> chain = gen.blockSequence(originalChainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    // Listen to block events and add the Logs here
    List<LogWithMetadata> logsWithMetadata = new ArrayList<>();
    blockchain.observeBlockAdded(event -> logsWithMetadata.addAll(event.getLogsWithMetadata()));
    List<LogWithMetadata> expectedLogsWithMetadata = new ArrayList<>();
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(chain.get(i), blockReceipts.get(i), false));
    }
    final Block originalHead = chain.get(originalChainLength - 1);

    // Create parallel fork of length 2 from 3 blocks back
    final List<Block> forkBlocks = new ArrayList<>();
    final int forkStart = 3;
    final int commonAncestor = 2;
    // Generate first block
    BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkStart)
            .setDifficulty(chain.get(forkStart).getHeader().getDifficulty().subtract(5L));
    forkBlocks.add(gen.block(options));
    // Generate second block
    options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(forkBlocks.get(0).getHash())
            .setBlockNumber(forkStart + 1)
            .setDifficulty(Difficulty.of(10L));
    forkBlocks.add(gen.block(options));
    // Generate corresponding receipts
    final List<List<TransactionReceipt>> forkReceipts =
        forkBlocks.stream().map(gen::receipts).collect(Collectors.toList());

    // Collect fork data
    final List<Block> reorgedChain = new ArrayList<>(chain.subList(0, forkStart));
    reorgedChain.addAll(forkBlocks);
    final List<List<TransactionReceipt>> reorgedReceipts =
        new ArrayList<>(blockReceipts.subList(0, forkStart));
    reorgedReceipts.addAll(forkReceipts);

    // Add first block in fork, which should not cause a reorg
    blockchain.appendBlock(forkBlocks.get(0), forkReceipts.get(0));
    // Check chain has not reorganized
    for (int i = 0; i < chain.size(); i++) {
      assertBlockDataIsStored(blockchain, chain.get(i), blockReceipts.get(i));
    }
    assertBlockIsHead(blockchain, originalHead);
    assertTotalDifficultiesAreConsistent(blockchain, originalHead);
    // Check transactions were not indexed
    for (final Transaction tx : forkBlocks.get(0).getBody().getTransactions()) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }
    // Appended block should be tracked as a fork
    assertThat(blockchain.blockIsOnCanonicalChain(forkBlocks.get(0).getHash())).isFalse();
    Set<Hash> forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(1);
    assertThat(forks.stream().anyMatch(f -> f.equals(forkBlocks.get(0).getHash()))).isTrue();

    // Add second block in fork, which should cause a reorg
    blockchain.appendBlock(forkBlocks.get(1), forkReceipts.get(1));
    // Check chain has reorganized
    for (int i = 0; i < reorgedChain.size(); i++) {
      assertBlockDataIsStored(blockchain, reorgedChain.get(i), reorgedReceipts.get(i));
    }
    assertBlockIsHead(blockchain, forkBlocks.get(1));
    assertTotalDifficultiesAreConsistent(blockchain, forkBlocks.get(1));
    // Check old transactions have been removed
    final List<Transaction> removedTransactions = new ArrayList<>();
    for (int i = forkStart; i < originalChainLength; i++) {
      removedTransactions.addAll(chain.get(i).getBody().getTransactions());
    }
    for (final Transaction tx : removedTransactions) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }
    // LogWithMetadata reflecting removal of logs
    for (int i = originalChainLength - 1; i >= forkStart; i--) {
      final Block currentBlock = chain.get(i);
      expectedLogsWithMetadata.addAll(
          Lists.reverse(
              LogWithMetadata.generate(
                  currentBlock, blockchain.getTxReceipts(currentBlock.getHash()).get(), true)));
    }
    // LogWithMetadata reflecting addition of logs
    for (int i = 0; i < forkBlocks.size(); i++) {
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(forkBlocks.get(i), forkReceipts.get(i), false));
    }
    // Old chain head should now be tracked as a fork.
    forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(1);
    assertThat(forks.stream().anyMatch(f -> f.equals(originalHead.getHash()))).isTrue();
    // Old chain should not be on canonical chain.
    for (int i = commonAncestor + 1; i < originalChainLength; i++) {
      assertThat(blockchain.blockIsOnCanonicalChain(chain.get(i).getHash())).isFalse();
    }
    assertThat(logsWithMetadata)
        .containsExactly(expectedLogsWithMetadata.toArray(new LogWithMetadata[] {}));
  }

  @Test
  public void reorgWithOverlappingTransactions() {
    final BlockDataGenerator gen = new BlockDataGenerator(1);

    // Setup an initial blockchain
    final int chainLength = 3;
    final List<Block> chain = gen.blockSequence(chainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    // Listen to block events and add the Logs here
    List<LogWithMetadata> logsWithMetadata = new ArrayList<>();
    blockchain.observeBlockAdded(event -> logsWithMetadata.addAll(event.getLogsWithMetadata()));
    List<LogWithMetadata> expectedLogsWithMetadata = new ArrayList<>();
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(chain.get(i), blockReceipts.get(i), false));
    }
    final Transaction overlappingTx = chain.get(chainLength - 1).getBody().getTransactions().get(0);

    // Create parallel fork of length 1
    final int forkBlock = 2;
    final int commonAncestor = 1;
    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkBlock)
            .setDifficulty(chain.get(forkBlock).getHeader().getDifficulty().add(10L))
            .addTransaction(overlappingTx)
            .addTransaction(gen.transaction());
    final Block fork = gen.block(options);
    final List<TransactionReceipt> forkReceipts = gen.receipts(fork);
    final List<Block> reorgedChain = new ArrayList<>(chain.subList(0, forkBlock));
    reorgedChain.add(fork);
    final List<List<TransactionReceipt>> reorgedReceipts =
        new ArrayList<>(blockReceipts.subList(0, forkBlock));
    reorgedReceipts.add(forkReceipts);

    // Add fork
    blockchain.appendBlock(fork, forkReceipts);

    // Check chain has reorganized
    for (int i = 0; i < reorgedChain.size(); i++) {
      assertBlockDataIsStored(blockchain, reorgedChain.get(i), reorgedReceipts.get(i));
    }

    // Check old transactions have been removed
    for (final Transaction tx : chain.get(chainLength - 1).getBody().getTransactions()) {
      final Optional<Transaction> actualTransaction = blockchain.getTransactionByHash(tx.getHash());
      if (tx.equals(overlappingTx)) {
        assertThat(actualTransaction).isPresent();
      } else {
        assertThat(actualTransaction).isNotPresent();
      }
    }
    // LogWithMetadata reflecting removal of logs
    for (int i = chainLength - 1; i >= forkBlock; i--) {
      final Block currentBlock = chain.get(i);
      expectedLogsWithMetadata.addAll(
          Lists.reverse(
              LogWithMetadata.generate(
                  currentBlock, blockchain.getTxReceipts(currentBlock.getHash()).get(), true)));
    }
    // LogWithMetadata reflecting addition of logs
    expectedLogsWithMetadata.addAll(LogWithMetadata.generate(fork, forkReceipts, false));
    assertThat(logsWithMetadata)
        .containsExactly(expectedLogsWithMetadata.toArray(new LogWithMetadata[] {}));
  }

  @Test
  public void deepReorgReindexesBranchesAndStreamsItsLogsWithoutReturningTransactions() {
    final BlockDataGenerator gen = new BlockDataGenerator(3);
    final List<Block> chain = gen.blockSequence(700);
    final List<List<TransactionReceipt>> chainReceipts = chain.stream().map(gen::receipts).toList();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.getFirst());
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), chainReceipts.get(i));
    }
    // a stored fork off block 1, shorter than the chain it replaces and longer than one loading
    // chunk
    final List<Block> fork = gen.blockSequence(chain.get(1), 600);
    final List<List<TransactionReceipt>> forkReceipts = fork.stream().map(gen::receipts).toList();
    for (int i = 0; i < fork.size(); i++) {
      blockchain.storeBlock(fork.get(i), forkReceipts.get(i), Optional.empty());
    }
    final AtomicReference<BlockAddedEvent> reorgEvent = new AtomicReference<>();
    blockchain.observeBlockAdded(reorgEvent::set);

    blockchain.rewindToBlock(fork.getLast().getHash());

    assertBlockIsHead(blockchain, fork.getLast());
    for (int i = 0; i < fork.size(); i++) {
      assertBlockDataIsStored(blockchain, fork.get(i), forkReceipts.get(i));
    }
    for (final Block removed : chain.subList(2, chain.size())) {
      assertThat(blockchain.blockIsOnCanonicalChain(removed.getHash())).isFalse();
      for (final Transaction tx : removed.getBody().getTransactions()) {
        assertThat(blockchain.getTransactionByHash(tx.getHash())).isEmpty();
      }
    }
    assertThat(blockchain.getBlockHashByNumber(fork.getLast().getHeader().getNumber() + 1))
        .isEmpty();

    final BlockAddedEvent event = reorgEvent.get();
    assertThat(event.getEventType()).isEqualTo(AddedBlockContext.EventType.CHAIN_REORG);
    assertThat(event.isDeepChainReorg()).isTrue();
    assertThat(event.getCommonAncestorHash()).isEqualTo(chain.get(1).getHash());
    assertThat(event.getRemovedTransactions()).isEmpty();
    assertThat(event.getAddedTransactions()).isEqualTo(fork.getLast().getBody().getTransactions());
    final List<LogWithMetadata> expectedLogs = new ArrayList<>();
    for (int i = chain.size() - 1; i >= 2; i--) {
      expectedLogs.addAll(
          Lists.reverse(LogWithMetadata.generate(chain.get(i), chainReceipts.get(i), true)));
    }
    for (int i = 0; i < fork.size(); i++) {
      expectedLogs.addAll(LogWithMetadata.generate(fork.get(i), forkReceipts.get(i), false));
    }
    assertThat(event.streamLogsWithMetadata()).containsExactlyElementsOf(expectedLogs);
    // streamed again from storage
    assertThat(event.streamLogsWithMetadata()).containsExactlyElementsOf(expectedLogs);
  }

  @Test
  public void deepReorgKeepsTransactionsBothBranchesIncludeIndexed() {
    final BlockDataGenerator gen = new BlockDataGenerator(4);
    final List<Block> chain = gen.blockSequence(100);
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.getFirst());
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), gen.receipts(chain.get(i)));
    }
    final Transaction includedAgain = chain.get(50).getBody().getTransactions().getFirst();
    // a fork off block 1 that includes a transaction of the replaced chain in its block 80
    Block parent = chain.get(1);
    for (long number = 2; number <= 90; number++) {
      final BlockDataGenerator.BlockOptions options =
          new BlockDataGenerator.BlockOptions()
              .setParentHash(parent.getHash())
              .setBlockNumber(number)
              .addTransaction(gen.transaction());
      if (number == 80) {
        options.addTransaction(includedAgain);
      }
      final Block block = gen.block(options);
      blockchain.storeBlock(block, gen.receipts(block), Optional.empty());
      parent = block;
    }

    blockchain.rewindToBlock(parent.getHash());

    assertBlockIsHead(blockchain, parent);
    assertThat(blockchain.getTransactionLocation(includedAgain.getHash()))
        .map(TransactionLocation::getBlockHash)
        .contains(blockchain.getBlockHashByNumber(80).orElseThrow());
    assertThat(
            blockchain.getTransactionByHash(
                chain.get(60).getBody().getTransactions().getFirst().getHash()))
        .isEmpty();
  }

  @Test
  public void deepReorgKeepsSenderNonceEntriesThatNoLongerResolve() {
    final BlockDataGenerator gen = new BlockDataGenerator(5);
    final List<Block> chain = gen.blockSequence(100);
    final DefaultBlockchain blockchain =
        (DefaultBlockchain)
            DefaultBlockchain.createMutable(
                chain.getFirst(),
                createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage()),
                new NoOpMetricsSystem(),
                0,
                "",
                0,
                0,
                0,
                true);
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), gen.receipts(chain.get(i)));
    }
    final List<Block> fork = gen.blockSequence(chain.get(1), 90);
    for (final Block block : fork) {
      blockchain.storeBlock(block, gen.receipts(block), Optional.empty());
    }

    blockchain.rewindToBlock(fork.getLast().getHash());

    final Transaction added = fork.get(40).getBody().getTransactions().getFirst();
    assertThat(blockchain.getTransactionHashBySenderAndNonce(added.getSender(), added.getNonce()))
        .contains(added.getHash());
    final Transaction removed = chain.get(60).getBody().getTransactions().getFirst();
    assertThat(
            blockchain
                .getTransactionHashBySenderAndNonce(removed.getSender(), removed.getNonce())
                .flatMap(blockchain::getTransactionByHash))
        .isEmpty();
  }

  @Test
  public void rewindChain() {
    final BlockDataGenerator gen = new BlockDataGenerator(2);

    // Setup an initial blockchain
    final int originalChainLength = 4;
    final List<Block> chain = gen.blockSequence(originalChainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
    }
    final Block originalHead = blockchain.getChainHeadBlock();
    final Block targetHead =
        blockchain.getBlockByHash(originalHead.getHeader().getParentHash()).get();

    // rewind it by 1 block
    blockchain.rewindToBlock(targetHead.getHeader().getNumber());

    // Check chain has the expected blocks
    for (int i = 0; i < chain.size() - 1; i++) {
      assertBlockDataIsStored(blockchain, chain.get(i), blockReceipts.get(i));
    }
    assertBlockIsHead(blockchain, targetHead);

    // Check transactions were not indexed
    for (final Transaction tx : originalHead.getBody().getTransactions()) {
      assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
    }

    // Check that blockNumber index for previous chain head has been removed
    assertThat(blockchain.getBlockHashByNumber(originalHead.getHeader().getNumber()))
        .isNotPresent();
    // Old chain head should not be tracked.
    assertThat(blockchain.blockIsOnCanonicalChain(originalHead.getHash())).isFalse();
  }

  @Test
  public void appendBlockForFork() {
    final BlockDataGenerator gen = new BlockDataGenerator(2);

    // Setup an initial blockchain
    final int originalChainLength = 4;
    final List<Block> chain = gen.blockSequence(originalChainLength);
    final List<List<TransactionReceipt>> blockReceipts =
        chain.stream().map(gen::receipts).collect(Collectors.toList());
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, chain.get(0));
    // Listen to block events and add the Logs here
    List<LogWithMetadata> logsWithMetadata = new ArrayList<>();
    blockchain.observeBlockAdded(event -> logsWithMetadata.addAll(event.getLogsWithMetadata()));
    List<LogWithMetadata> expectedLogsWithMetadata = new ArrayList<>();
    for (int i = 1; i < chain.size(); i++) {
      blockchain.appendBlock(chain.get(i), blockReceipts.get(i));
      expectedLogsWithMetadata.addAll(
          LogWithMetadata.generate(chain.get(i), blockReceipts.get(i), false));
    }
    final Block originalHead = chain.get(originalChainLength - 1);

    // Create fork of length 2
    final List<Block> forkBlocks = new ArrayList<>();
    final int forkStart = 2;
    final int commonAncestor = 1;
    // Generate first block
    BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkStart)
            .setDifficulty(chain.get(forkStart).getHeader().getDifficulty().subtract(5L));
    forkBlocks.add(gen.block(options));
    // Generate second block
    options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(forkBlocks.get(0).getHash())
            .setBlockNumber(forkStart + 1)
            .setDifficulty(chain.get(forkStart + 1).getHeader().getDifficulty().subtract(5L));
    forkBlocks.add(gen.block(options));
    // Generate corresponding receipts
    final List<List<TransactionReceipt>> forkReceipts =
        forkBlocks.stream().map(gen::receipts).collect(Collectors.toList());

    // Add fork blocks, which should not cause a reorg
    for (int i = 0; i < forkBlocks.size(); i++) {
      final Block forkBlock = forkBlocks.get(i);
      blockchain.appendBlock(forkBlock, forkReceipts.get(i));
      // Check chain has not reorganized
      for (int j = 0; j < chain.size(); j++) {
        assertBlockDataIsStored(blockchain, chain.get(j), blockReceipts.get(j));
      }
      assertBlockIsHead(blockchain, originalHead);
      assertTotalDifficultiesAreConsistent(blockchain, originalHead);
      // Check transactions were not indexed
      for (final Transaction tx : forkBlock.getBody().getTransactions()) {
        assertThat(blockchain.getTransactionByHash(tx.getHash())).isNotPresent();
      }
      // Appended block should be tracked as a fork
      assertThat(blockchain.blockIsOnCanonicalChain(forkBlock.getHash())).isFalse();
      final Set<Hash> forks = blockchain.getForks();
      assertThat(forks.size()).isEqualTo(1);
      final Optional<Hash> trackedFork =
          forks.stream().filter(f -> f.equals(forkBlock.getHash())).findAny();
      assertThat(trackedFork).isPresent();
    }

    // Add another independent fork
    options =
        new BlockDataGenerator.BlockOptions()
            .setParentHash(chain.get(commonAncestor).getHash())
            .setBlockNumber(forkStart)
            .setDifficulty(chain.get(forkStart).getHeader().getDifficulty().subtract(5L));
    final Block secondFork = gen.block(options);
    blockchain.appendBlock(secondFork, gen.receipts(secondFork));

    // We should now be tracking 2 forks
    assertThat(blockchain.blockIsOnCanonicalChain(secondFork.getHash())).isFalse();
    final Set<Hash> forks = blockchain.getForks();
    assertThat(forks.size()).isEqualTo(2);
    final Optional<Hash> trackedFork =
        forks.stream().filter(f -> f.equals(secondFork.getHash())).findAny();
    assertThat(trackedFork).isPresent();

    // Head should not have changed
    assertBlockIsHead(blockchain, originalHead);
    // We should only have the log events from when we initially created the chain. None from forks.
    assertThat(logsWithMetadata)
        .containsExactly(expectedLogsWithMetadata.toArray(new LogWithMetadata[] {}));
  }

  @Test
  public void blockAddedObserver_removeNonexistentObserver() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    assertThat(blockchain.removeObserver(7)).isFalse();
  }

  @Test
  public void blockAddedObserver_addRemoveSingle() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final long observerId = blockchain.observeBlockAdded(__ -> {});
    assertThat(blockchain.observerCount()).isEqualTo(1);

    assertThat(blockchain.removeObserver(observerId)).isTrue();
    assertThat(blockchain.observerCount()).isEqualTo(0);
  }

  @Test
  public void blockAddedObserver_nullObserver() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    assertThatThrownBy(() -> blockchain.observeBlockAdded(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  public void blockAddedObserver_addRemoveMultiple() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final long observerId1 = blockchain.observeBlockAdded(__ -> {});
    assertThat(blockchain.observerCount()).isEqualTo(1);

    final long observerId2 = blockchain.observeBlockAdded(__ -> {});
    assertThat(blockchain.observerCount()).isEqualTo(2);

    final long observerId3 = blockchain.observeBlockAdded(__ -> {});
    assertThat(blockchain.observerCount()).isEqualTo(3);

    assertThat(blockchain.removeObserver(observerId1)).isTrue();
    assertThat(blockchain.observerCount()).isEqualTo(2);

    assertThat(blockchain.removeObserver(observerId2)).isTrue();
    assertThat(blockchain.observerCount()).isEqualTo(1);

    assertThat(blockchain.removeObserver(observerId3)).isTrue();
    assertThat(blockchain.observerCount()).isEqualTo(0);
  }

  @Test
  public void blockAddedObserver_invokedSingle() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);

    final AtomicBoolean observerInvoked = new AtomicBoolean(false);
    blockchain.observeBlockAdded(__ -> observerInvoked.set(true));

    blockchain.appendBlock(newBlock, receipts);

    assertThat(observerInvoked.get()).isTrue();
  }

  @Test
  public void blockAddedObserver_invokedMultiple() {
    final BlockDataGenerator gen = new BlockDataGenerator();

    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);

    final AtomicBoolean observer1Invoked = new AtomicBoolean(false);
    blockchain.observeBlockAdded(__ -> observer1Invoked.set(true));

    final AtomicBoolean observer2Invoked = new AtomicBoolean(false);
    blockchain.observeBlockAdded(__ -> observer2Invoked.set(true));

    final AtomicBoolean observer3Invoked = new AtomicBoolean(false);
    blockchain.observeBlockAdded(__ -> observer3Invoked.set(true));

    blockchain.appendBlock(newBlock, receipts);

    assertThat(observer1Invoked.get()).isTrue();
    assertThat(observer2Invoked.get()).isTrue();
    assertThat(observer3Invoked.get()).isTrue();
  }

  @Test
  public void testCacheEmptyWhenNumberOfBlocksToCacheIsZero() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock);

    assertThat(blockchain.getBlockHeadersCache()).isEmpty();
    assertThat(blockchain.getBlockBodiesCache()).isEmpty();
    assertThat(blockchain.getTransactionReceiptsCache()).isEmpty();
    assertThat(blockchain.getBlockAccessListCache()).isEmpty();
  }

  @Test
  public void testCacheUsedWhenNumberOfBlocksToCacheNotZero() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock, "/data/test", 512, 0);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);

    assertThat(blockchain.getBlockHeadersCache()).isNotEmpty();
    assertThat(blockchain.getBlockBodiesCache()).isNotEmpty();
    assertThat(blockchain.getTransactionReceiptsCache()).isNotEmpty();

    assertThat(blockchain.getBlockHeadersCache().get().size()).isEqualTo(0);
    assertThat(blockchain.getBlockBodiesCache().get().size()).isEqualTo(0);
    assertThat(blockchain.getTransactionReceiptsCache().get().size()).isEqualTo(0);

    blockchain.appendBlock(newBlock, receipts);

    assertThat(blockchain.getBlockHeadersCache().get().size()).isEqualTo(1);
    assertThat(blockchain.getBlockHeadersCache().get().getIfPresent(newBlock.getHash()))
        .isEqualTo(newBlock.getHeader());

    assertThat(blockchain.getBlockBodiesCache().get().size()).isEqualTo(1);
    assertThat(blockchain.getBlockBodiesCache().get().getIfPresent(newBlock.getHash()))
        .isEqualTo(newBlock.getBody());

    assertThat(blockchain.getTransactionReceiptsCache().get().size()).isEqualTo(1);
    assertThat(blockchain.getTransactionReceiptsCache().get().getIfPresent(newBlock.getHash()))
        .isEqualTo(receipts);
  }

  @Test
  public void totalDifficultyOfCachedBlockIsTheTotalDifficulty() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock, "/data/test", 512, 0);
    final Block newBlock =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(genesisBlock.getHash()));

    blockchain.appendBlock(newBlock, gen.receipts(newBlock));

    assertThat(blockchain.getTotalDifficultyByHash(newBlock.getHash()))
        .contains(
            genesisBlock.getHeader().getDifficulty().add(newBlock.getHeader().getDifficulty()));
  }

  @Test
  public void blockAccessListIsServedFromCacheAfterStorageRemoval() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            kvStore,
            kvStoreVariables,
            genesisBlock,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            DefaultBlockchain.DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY);
    final Block block =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(genesisBlock.getHash()));
    final Hash blockHash = block.getHash();
    final BlockAccessList blockAccessList = gen.blockAccessList();

    blockchain.appendBlock(block, gen.receipts(block), Optional.of(blockAccessList));
    final BlockchainStorage storage = createStorage(kvStore, kvStoreVariables);
    final Optional<BlockAccessList> storedBlockAccessList = storage.getBlockAccessList(blockHash);
    assertThat(storedBlockAccessList).contains(blockAccessList);
    removeBlockAccessListFromStorage(storage, blockHash);

    assertThat(blockchain.getBlockAccessListRlp(blockHash)).contains(blockAccessList.encode());
    assertThat(blockchain.getBlockAccessList(blockHash)).isEqualTo(storedBlockAccessList);
  }

  @Test
  public void blockAccessListReadFromStorageIsNotCached() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            kvStore,
            kvStoreVariables,
            gen.genesisBlock(),
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            DefaultBlockchain.DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY);
    final Hash blockHash = gen.hash();
    final BlockchainStorage storage = createStorage(kvStore, kvStoreVariables);
    final BlockchainStorage.Updater updater = storage.updater();
    updater.putBlockAccessList(blockHash, gen.blockAccessList());
    updater.commit();

    assertThat(blockchain.getBlockAccessList(blockHash)).isPresent();
    assertThat(blockchain.getBlockAccessListRlp(blockHash)).isPresent();
    removeBlockAccessListFromStorage(storage, blockHash);

    assertThat(blockchain.getBlockAccessList(blockHash)).isEmpty();
    assertThat(blockchain.getBlockAccessListRlp(blockHash)).isEmpty();
  }

  @Test
  public void blockAccessListCacheHoldsAtMostNumberOfBlocksToCache() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(),
            new InMemoryKeyValueStorage(),
            genesisBlock,
            2,
            DefaultBlockchain.DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY);
    final List<Block> blocks = gen.blockSequence(genesisBlock, 3);

    blocks.forEach(
        block ->
            blockchain.appendBlock(block, gen.receipts(block), Optional.of(gen.blockAccessList())));

    final Cache<Hash, Bytes> cache = blockchain.getBlockAccessListCache().orElseThrow();
    assertThat(cache.size()).isEqualTo(2);
    assertThat(cache.getIfPresent(blocks.get(0).getHash())).isNull();
    assertThat(cache.getIfPresent(blocks.get(1).getHash())).isNotNull();
    assertThat(cache.getIfPresent(blocks.get(2).getHash())).isNotNull();
  }

  @Test
  public void blockAccessListCacheEvictsOldestOnceCapacityIsFull() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final List<Block> blocks = gen.blockSequence(genesisBlock, 3);
    final List<BlockAccessList> blockAccessLists =
        List.of(gen.blockAccessList(), gen.blockAccessList(), gen.blockAccessList());
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(),
            new InMemoryKeyValueStorage(),
            genesisBlock,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            weight(blockAccessLists.get(1)) + weight(blockAccessLists.get(2)));

    for (int i = 0; i < blocks.size(); i++) {
      final Block block = blocks.get(i);
      blockchain.appendBlock(block, gen.receipts(block), Optional.of(blockAccessLists.get(i)));
    }

    final Cache<Hash, Bytes> cache = blockchain.getBlockAccessListCache().orElseThrow();
    assertThat(cache.getIfPresent(blocks.get(0).getHash())).isNull();
    assertThat(cache.getIfPresent(blocks.get(1).getHash())).isNotNull();
    assertThat(cache.getIfPresent(blocks.get(2).getHash())).isNotNull();
  }

  @Test
  public void blockAccessListOverCapacityIsNotCachedAndEvictsNothing() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final List<Block> blocks = gen.blockSequence(genesisBlock, 2);
    final BlockAccessList small = gen.blockAccessList(1);
    final BlockAccessList large = gen.blockAccessList(50);
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(),
            new InMemoryKeyValueStorage(),
            genesisBlock,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            weight(small));

    blockchain.appendBlock(blocks.get(0), gen.receipts(blocks.get(0)), Optional.of(small));
    blockchain.appendBlock(blocks.get(1), gen.receipts(blocks.get(1)), Optional.of(large));

    final Cache<Hash, Bytes> cache = blockchain.getBlockAccessListCache().orElseThrow();
    assertThat(cache.getIfPresent(blocks.get(0).getHash())).isNotNull();
    assertThat(cache.getIfPresent(blocks.get(1).getHash())).isNull();
  }

  @ParameterizedTest
  @CsvSource({"0, 134217728", "128, 0", "128, 1"})
  public void blockAccessListIsNotCachedWhenCacheIsDisabledOrTooSmall(
      final int numberOfBlocksToCache, final long blockAccessListsCacheMaxCapacity) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            kvStore,
            kvStoreVariables,
            genesisBlock,
            numberOfBlocksToCache,
            blockAccessListsCacheMaxCapacity);
    final Block block =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(genesisBlock.getHash()));

    blockchain.appendBlock(block, gen.receipts(block), Optional.of(gen.blockAccessList()));
    removeBlockAccessListFromStorage(createStorage(kvStore, kvStoreVariables), block.getHash());

    assertThat(blockchain.getBlockAccessListRlp(block.getHash())).isEmpty();
  }

  private static long weight(final BlockAccessList blockAccessList) {
    return (long) blockAccessList.encode().size()
        + DefaultBlockchain.BLOCK_ACCESS_LIST_CACHE_ENTRY_OVERHEAD;
  }

  private static void removeBlockAccessListFromStorage(
      final BlockchainStorage storage, final Hash blockHash) {
    final BlockchainStorage.Updater updater = storage.updater();
    updater.removeBlockAccessList(blockHash);
    updater.commit();
  }

  @Test
  public void testCacheUsedWhenNumberOfBlockHeadersToCacheNotZero() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock, "/data/test", 0, 10000);

    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(1L)
            .setParentHash(genesisBlock.getHash());
    final Block newBlock = gen.block(options);
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);

    assertThat(blockchain.getBlockHeadersCache()).isNotEmpty();
    assertThat(blockchain.getBlockBodiesCache()).isEmpty();
    assertThat(blockchain.getTransactionReceiptsCache()).isEmpty();

    assertThat(blockchain.getBlockHeadersCache().get().size()).isEqualTo(0);

    blockchain.appendBlock(newBlock, receipts);

    assertThat(blockchain.getBlockHeadersCache().get().size()).isEqualTo(1);
    assertThat(blockchain.getBlockHeadersCache().get().getIfPresent(newBlock.getHash()))
        .isEqualTo(newBlock.getHeader());
  }

  @Test
  public void forwardToBlockReusesCachedBlockData() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock, "/data/test", 512, 512);

    final Block newBlock =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(genesisBlock.getHash()));
    blockchain.storeBlock(newBlock, gen.receipts(newBlock));

    final List<BlockAddedEvent> events = new ArrayList<>();
    blockchain.observeBlockAdded(events::add);

    assertThat(blockchain.forwardToBlock(newBlock.getHeader())).isTrue();

    assertThat(events).hasSize(1);
    assertThat(events.getFirst().getBlock().getBody()).isSameAs(newBlock.getBody());
    assertBlockIsHead(blockchain, newBlock);
  }

  @Test
  public void forwardToBlockReadsFromStorageWhenCachesAreDisabled() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final KeyValueStorage kvStore = new InMemoryKeyValueStorage();
    final KeyValueStorage kvStoreVariables = new InMemoryKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    // 0 cache sizes disable the block and receipts caches
    final DefaultBlockchain blockchain =
        createMutableBlockchain(kvStore, kvStoreVariables, genesisBlock, "/data/test", 0, 0);

    final Block newBlock =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(genesisBlock.getHash()));
    final List<TransactionReceipt> receipts = gen.receipts(newBlock);
    blockchain.storeBlock(newBlock, receipts);

    final List<BlockAddedEvent> events = new ArrayList<>();
    blockchain.observeBlockAdded(events::add);

    assertThat(blockchain.forwardToBlock(newBlock.getHeader())).isTrue();

    assertThat(events).hasSize(1);
    assertThat(events.getFirst().getBlock()).isEqualTo(newBlock);
    assertBlockIsHead(blockchain, newBlock);
    assertBlockDataIsStored(blockchain, newBlock, receipts);
  }

  /*
   * Check that block header, block body, block number, transaction locations, and receipts for this
   * block are all stored.
   */
  private void assertBlockDataIsStored(
      final Blockchain blockchain, final Block block, final List<TransactionReceipt> receipts) {
    final Hash hash = block.getHash();
    assertThat(blockchain.getBlockHashByNumber(block.getHeader().getNumber()).get())
        .isEqualTo(hash);
    assertThat(blockchain.getBlockHeader(block.getHeader().getNumber()).get())
        .isEqualTo(block.getHeader());
    assertThat(blockchain.getBlockHeader(hash).get()).isEqualTo(block.getHeader());
    assertThat(blockchain.getBlockBody(hash).get()).isEqualTo(block.getBody());
    assertThat(blockchain.blockIsOnCanonicalChain(block.getHash())).isTrue();

    final List<Transaction> txs = block.getBody().getTransactions();
    for (int i = 0; i < txs.size(); i++) {
      final Transaction expected = txs.get(i);
      final Transaction actual = blockchain.getTransactionByHash(expected.getHash()).get();
      assertThat(actual).isEqualTo(expected);
    }
    final List<TransactionReceipt> actualReceipts = blockchain.getTxReceipts(hash).get();
    assertThat(actualReceipts).isEqualTo(receipts);
  }

  // the chain head, and the block behind it, as a call at latest reads them on another thread
  private static void assertChainHeadIsReadable(final Blockchain blockchain, final Block head) {
    final BlockHeader chainHead = blockchain.getChainHeadHeader();
    assertThat(chainHead).isEqualTo(head.getHeader());
    assertThat(blockchain.getBlockHeader(chainHead.getHash())).contains(head.getHeader());
    assertThat(blockchain.getBlockHashByNumber(chainHead.getNumber())).contains(head.getHash());
  }

  private void assertBlockIsHead(final Blockchain blockchain, final Block head) {
    assertThat(blockchain.getChainHeadHash()).isEqualTo(head.getHash());
    assertThat(blockchain.getChainHeadBlockNumber()).isEqualTo(head.getHeader().getNumber());
    assertThat(blockchain.getChainHead().getHash()).isEqualTo(head.getHash());
  }

  private void assertTotalDifficultiesAreConsistent(final Blockchain blockchain, final Block head) {
    // Check that total difficulties are summed correctly
    long num = BlockHeader.GENESIS_BLOCK_NUMBER;
    Difficulty td = Difficulty.ZERO;
    while (num <= head.getHeader().getNumber()) {
      final Hash curHash = blockchain.getBlockHashByNumber(num).get();
      final BlockHeader curHead = blockchain.getBlockHeader(curHash).get();
      td = td.add(curHead.getDifficulty());
      assertThat(blockchain.getTotalDifficultyByHash(curHash).get()).isEqualTo(td);

      num += 1;
    }

    // Check reported chainhead td
    assertThat(blockchain.getChainHead().getTotalDifficulty()).isEqualTo(td);
  }

  private BlockchainStorage createStorage(
      final KeyValueStorage kvStoreChain, final KeyValueStorage kvStorageVariables) {
    return new KeyValueStoragePrefixedKeyBlockchainStorage(
        kvStoreChain,
        new VariablesKeyValueStorage(kvStorageVariables),
        new MainnetBlockHeaderFunctions(),
        false);
  }

  @Test
  public void storesSyncBlockAccessListsWithoutMovingTheChainHead() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 2, Difficulty.ONE);
    final List<BlockAccessList> accessLists =
        List.of(gen.blockAccessList(3), gen.blockAccessList(2));

    blockchain.unsafeStoreSyncBlockAccessLists(
        Map.of(
            blocks.get(0).getHash(),
            new SyncBlockAccessList(accessLists.get(0).encode()),
            blocks.get(1).getHash(),
            new SyncBlockAccessList(accessLists.get(1).encode())));

    assertThat(blockchain.getChainHeadBlockNumber()).isZero();
    for (int i = 0; i < blocks.size(); i++) {
      assertThat(blockchain.getBlockAccessList(blocks.get(i).getHash()))
          .contains(accessLists.get(i));
    }
  }

  @Test
  public void storesSyncBodiesInAnyOrderWithoutMovingTheChainHead() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 4, Difficulty.ONE);
    final List<List<TransactionReceipt>> receipts = blocks.stream().map(gen::receipts).toList();
    blockchain.storeBlockHeaders(blocks.stream().map(Block::getHeader).toList());

    for (final int index : new int[] {3, 1, 2, 0}) {
      blockchain.unsafeStoreSyncBodiesAndReceipts(
          List.of(toSyncBlockWithReceipts(blocks.get(index), receipts.get(index))), true);
    }

    assertThat(blockchain.getChainHeadBlockNumber()).isZero();
    for (int i = 0; i < blocks.size(); i++) {
      final Block block = blocks.get(i);
      assertThat(blockchain.getBlockBody(block.getHash())).isPresent();
      assertThat(blockchain.getTxReceipts(block.getHash())).contains(receipts.get(i));
      block
          .getBody()
          .getTransactions()
          .forEach(
              transaction ->
                  assertThat(blockchain.getTransactionLocation(transaction.getHash())).isPresent());
    }
  }

  @Test
  public void storesProofOfStakeHeadersWithTheirTotalDifficulty() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<BlockHeader> headers =
        blocksAbove(gen, genesisBlock, 3, Difficulty.ZERO).stream().map(Block::getHeader).toList();
    final Difficulty totalDifficulty = Difficulty.of(17);

    blockchain.storeBlockHeaders(headers, totalDifficulty);

    assertThat(blockchain.getChainHeadBlockNumber()).isZero();
    for (final BlockHeader header : headers) {
      assertThat(blockchain.getBlockHeader(header.getNumber())).contains(header);
      assertThat(blockchain.getTotalDifficultyByHash(header.getHash())).contains(totalDifficulty);
    }
  }

  @Test
  public void rejectsProofOfWorkHeadersWithASingleTotalDifficulty() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<BlockHeader> headers =
        blocksAbove(gen, genesisBlock, 2, Difficulty.ONE).stream().map(Block::getHeader).toList();

    assertThatThrownBy(() -> blockchain.storeBlockHeaders(headers, Difficulty.of(17)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(blockchain.getBlockHeader(1)).isEmpty();
  }

  @Test
  public void findsTheEarliestBlockFromTheBlockTheBodiesAreStoredFrom() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 8, Difficulty.ONE);
    blockchain.storeBlockHeaders(blocks.stream().map(Block::getHeader).toList());
    // block 4 is where a search from block 1 looks first, its body stored apart
    storeBodies(blockchain, blocks, 4, 7, 8);
    blockchain.unsafeSetBodiesFrom(7);
    // recorded by a sync whose chain head is still below
    assertThat(blockchain.getEarliestBlockNumber()).isEmpty();
    blockchain.unsafeSetChainHead(blocks.getLast().getHeader(), Difficulty.of(9));

    assertThat(blockchain.getEarliestBlockNumber()).contains(7L);
    // above the chain head a caller read before the sync moved it up
    assertThat(blockchain.getEarliestBlockNumber(6)).isEmpty();

    // the back-fill moves the record down
    storeBodies(blockchain, blocks, 5, 6);
    blockchain.unsafeSetBodiesFrom(4);
    assertThat(blockchain.getEarliestBlockNumber()).contains(4L);
  }

  @Test
  public void keepsTheBlockTheBodiesAreStoredFromAndTheFloorOfTheSync() {
    final Block genesisBlock = new BlockDataGenerator().genesisBlock();
    final KeyValueStorage chainKv = new InMemoryKeyValueStorage();
    final KeyValueStorage variablesKv = new InMemoryKeyValueStorage();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(chainKv, variablesKv, genesisBlock);
    assertThat(blockchain.getBodiesFrom()).isEmpty();
    assertThat(blockchain.getSyncFloor()).isEmpty();

    blockchain.unsafeSetBodiesFrom(7);
    blockchain.unsafeSetSyncFloor(1);

    // stored apart, so a restarted node reads both back
    final DefaultBlockchain restarted = createMutableBlockchain(chainKv, variablesKv, genesisBlock);
    assertThat(restarted.getBodiesFrom()).contains(7L);
    assertThat(restarted.getSyncFloor()).contains(1L);
  }

  @Test
  public void storesSyncBodiesPastTheLogAndFlushesThemBeforeRecordingThem() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final KeyValueStorage chainKv = spy(new InMemoryKeyValueStorage());
    final BlockchainStorage storage = spy(createStorage(chainKv, new InMemoryKeyValueStorage()));
    final DefaultBlockchain blockchain =
        (DefaultBlockchain)
            DefaultBlockchain.createMutable(genesisBlock, storage, new NoOpMetricsSystem(), 0);
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 2, Difficulty.ONE);
    blockchain.storeBlockHeaders(blocks.stream().map(Block::getHeader).toList());
    clearInvocations(chainKv, storage);

    storeBodies(blockchain, blocks, 1, 2);
    blockchain.unsafeSetBodiesFrom(1);

    final InOrder order = inOrder(chainKv, storage);
    order.verify(chainKv).startUnloggedBatchTransaction();
    order.verify(chainKv).flush();
    order.verify(storage).updater();
    assertThat(blockchain.getBodiesFrom()).contains(1L);
  }

  @Test
  public void tellsWhetherTheBlockStorageIsBehindOnWrites() {
    final KeyValueStorage chainKv = spy(new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            chainKv, new InMemoryKeyValueStorage(), new BlockDataGenerator().genesisBlock());

    assertThat(blockchain.isBlockStorageBehindOnWrites()).isFalse();
    doReturn(true).when(chainKv).isBehindOnWrites();
    assertThat(blockchain.isBlockStorageBehindOnWrites()).isTrue();
  }

  @Test
  public void writesTheTotalDifficultiesOfTheHeadersAboveTheParentInOneBatch() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        spy(createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage()));
    final DefaultBlockchain blockchain =
        (DefaultBlockchain)
            DefaultBlockchain.createMutable(genesisBlock, storage, new NoOpMetricsSystem(), 0);
    final Difficulty genesisTotal = blockchain.getChainHead().getTotalDifficulty();
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 4, Difficulty.ONE);
    clearInvocations(storage);
    blockchain.storeBlockHeaders(blocks.stream().map(Block::getHeader).toList());
    // a total difficulty already stored is computed again
    final BlockchainStorage.Updater updater = storage.updater();
    updater.putTotalDifficulty(blocks.get(1).getHash(), Difficulty.ONE);
    updater.commit();

    final Difficulty total = blockchain.unsafeStoreSyncTotalDifficulties(0, genesisTotal, 3);

    blockchain.unsafeSetChainHead(blocks.get(2).getHeader(), total);
    assertTotalDifficultiesAreConsistent(blockchain, blocks.get(2));
    assertThat(blockchain.getTotalDifficultyByHash(blocks.get(3).getHash())).isEmpty();
    // the headers, then their total difficulties, each in one batch without conflict checks
    verify(storage, times(2)).batchUpdater();
  }

  @Test
  public void rejectsAHeaderThatDoesNotFollowTheCanonicalChain() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);
    final List<Block> blocks = blocksAbove(gen, genesisBlock, 3, Difficulty.ONE);
    // the canonical block 2 is not the child of block 1
    final BlockHeader orphan =
        new BlockHeaderTestFixture()
            .number(2)
            .parentHash(Hash.ZERO)
            .difficulty(Difficulty.ONE)
            .buildHeader();
    blockchain.storeBlockHeaders(
        List.of(blocks.get(0).getHeader(), orphan, blocks.get(2).getHeader()));
    final Difficulty genesisTotal = blockchain.getChainHead().getTotalDifficulty();

    assertThatThrownBy(() -> blockchain.unsafeStoreSyncTotalDifficulties(0, genesisTotal, 3))
        .isInstanceOf(IllegalStateException.class);
    // not even the total difficulty of block 1 is written
    assertThat(blockchain.getTotalDifficultyByHash(blocks.get(0).getHash())).isEmpty();
  }

  @Test
  public void rejectsTotalDifficultiesUpToABlockThatIsNotAboveTheParent() {
    final Block genesisBlock = new BlockDataGenerator().genesisBlock();
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage(), genesisBlock);

    assertThatThrownBy(() -> blockchain.unsafeStoreSyncTotalDifficulties(0, Difficulty.ONE, 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void countsTheTransactionsOfTheChainHeadASyncSets() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final MetricsSystem metricsSystem = mock(MetricsSystem.class);
    final AtomicReference<IntSupplier> transactionCount = chainHeadTransactionCount(metricsSystem);
    final DefaultBlockchain blockchain =
        createMutableBlockchain(
            new InMemoryKeyValueStorage(),
            new InMemoryKeyValueStorage(),
            genesisBlock,
            metricsSystem);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    blockchain.storeBlockHeaders(List.of(block.getHeader()));
    blockchain.unsafeStoreSyncBodiesAndReceipts(List.of(toSyncBlockWithReceipts(block)), false);

    blockchain.unsafeSetChainHead(block.getHeader(), Difficulty.ONE);
    assertThat(transactionCount.get().getAsInt()).isEqualTo(2);

    // a checkpoint, whose body is not stored
    final BlockHeader checkpoint =
        blocksAbove(gen, block, 1, Difficulty.ZERO).getFirst().getHeader();
    blockchain.unsafeStoreHeader(checkpoint, Difficulty.ONE);
    assertThat(transactionCount.get().getAsInt()).isZero();
  }

  @Test
  public void keepsTheChainHeadWhenItsCommitFails() {
    final Block genesisBlock = new BlockDataGenerator().genesisBlock();
    final BlockchainStorage storage =
        spy(createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage()));
    final DefaultBlockchain blockchain =
        (DefaultBlockchain)
            DefaultBlockchain.createMutable(genesisBlock, storage, new NoOpMetricsSystem(), 0);
    final BlockchainStorage.Updater failing = spy(storage.updater());
    doThrow(new StorageException("not committed")).when(failing).commit();
    doReturn(failing).when(storage).updater();
    final BlockHeader header =
        new BlockHeaderTestFixture().number(1).parentHash(genesisBlock.getHash()).buildHeader();

    assertThatThrownBy(() -> blockchain.unsafeSetChainHead(header, Difficulty.ONE))
        .isInstanceOf(StorageException.class);
    assertThatThrownBy(() -> blockchain.unsafeStoreHeader(header, Difficulty.ONE))
        .isInstanceOf(StorageException.class);
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    assertThatThrownBy(() -> blockchain.appendBlock(block, gen.receipts(block)))
        .isInstanceOf(StorageException.class);
    assertThat(blockchain.getChainHeadHeader()).isEqualTo(genesisBlock.getHeader());
  }

  @ParameterizedTest
  @EnumSource(BlockWrite.class)
  public void blockIsNotVisibleWhileItsCommitIsInProgress(final BlockWrite write) throws Exception {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final CommitBlockingKeyValueStorage chainStorage = new CommitBlockingKeyValueStorage();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage = createStorage(chainStorage, new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);
    final ExecutorService executor = Executors.newSingleThreadExecutor();

    chainStorage.blockNextCommit();
    final Future<?> writeFuture = executor.submit(() -> write.write(blockchain, block, receipts));
    try {
      assertThat(chainStorage.awaitCommit()).isTrue();
      assertBlockIsNotVisible(blockchain, storage, block);

      chainStorage.releaseCommit();
      writeFuture.get(10, TimeUnit.SECONDS);

      assertBlockIsCached(blockchain, block, receipts);
      assertBlockIsStored(blockchain, storage, block, receipts);
    } finally {
      chainStorage.releaseCommit();
      executor.shutdownNow();
    }
  }

  @ParameterizedTest
  @EnumSource(BlockWrite.class)
  public void blockIsNotCachedWhenItsCommitFailsAndARetryStoresIt(final BlockWrite write) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        spy(createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage()));
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    final BlockchainStorage.Updater failing = spy(storage.updater());
    doThrow(new StorageException("not committed")).when(failing).commit();
    doReturn(failing).doCallRealMethod().when(storage).updater();
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);

    assertThatThrownBy(() -> write.write(blockchain, block, receipts))
        .isInstanceOf(StorageException.class)
        .hasMessage("not committed");
    assertBlockIsNotVisible(blockchain, storage, block);
    assertThat(blockchain.getChainHeadHeader()).isEqualTo(genesisBlock.getHeader());

    write.write(blockchain, block, receipts);

    assertBlockIsCached(blockchain, block, receipts);
    assertBlockIsStored(blockchain, storage, block, receipts);
    // a child is connected through storage, so it can only be written on top of a stored block
    final Block child = blockWithTwoTransactions(gen, block);
    final List<TransactionReceipt> childReceipts = gen.receipts(child);
    write.write(blockchain, child, childReceipts);
    assertBlockIsStored(blockchain, storage, child, childReceipts);
    if (write.movesTheChainHead) {
      assertBlockIsHead(blockchain, child);
      assertTotalDifficultiesAreConsistent(blockchain, child);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = BlockWrite.class,
      names = {"APPEND", "APPEND_WITHOUT_INDEXING"})
  public void blockIsNotCachedWhenUpdatingTheCanonicalChainFails(final BlockWrite write) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        spy(createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage()));
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    // the chain head is read only once the block is being added to the canonical chain
    doThrow(new StorageException("chain head not read"))
        .doCallRealMethod()
        .when(storage)
        .getChainHead();
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);

    assertThatThrownBy(() -> write.write(blockchain, block, receipts))
        .isInstanceOf(StorageException.class)
        .hasMessage("chain head not read");
    assertBlockIsNotVisible(blockchain, storage, block);
    assertThat(blockchain.getChainHeadHeader()).isEqualTo(genesisBlock.getHeader());

    write.write(blockchain, block, receipts);

    assertBlockIsCached(blockchain, block, receipts);
    assertBlockIsStored(blockchain, storage, block, receipts);
    assertBlockIsHead(blockchain, block);
  }

  @ParameterizedTest
  @EnumSource(
      value = BlockWrite.class,
      names = {"APPEND", "APPEND_WITHOUT_INDEXING", "STORE"})
  public void rejectedBlockIsNotCached(final BlockWrite write) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);

    final Block unconnected =
        gen.block(new BlockOptions().setBlockNumber(1L).setParentHash(Hash.ZERO));
    assertThatThrownBy(() -> write.write(blockchain, unconnected, gen.receipts(unconnected)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Attempt to append non-connected block.");
    assertBlockIsNotVisible(blockchain, storage, unconnected);

    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> tooFewReceipts = gen.receipts(block).subList(0, 1);
    assertThatThrownBy(() -> write.write(blockchain, block, tooFewReceipts))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Supplied receipts do not match block transactions.");
    assertBlockIsNotVisible(blockchain, storage, block);
    assertThat(blockchain.getChainHeadHeader()).isEqualTo(genesisBlock.getHeader());
  }

  @ParameterizedTest
  @EnumSource(
      value = BlockWrite.class,
      names = {"APPEND", "APPEND_WITHOUT_INDEXING"})
  public void appendingTheChainHeadAgainKeepsTheReceiptsItWasStoredWith(final BlockWrite write) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);
    write.write(blockchain, block, receipts);

    // the chain head is not written again, so the receipts it comes with are not used
    final List<TransactionReceipt> otherReceipts = gen.receipts(block);
    assertThat(otherReceipts).isNotEqualTo(receipts);
    write.write(blockchain, block, otherReceipts);
    assertBlockIsCached(blockchain, block, receipts);

    final List<TransactionReceipt> tooManyReceipts = new ArrayList<>(receipts);
    tooManyReceipts.add(gen.receipt());
    assertThatThrownBy(() -> write.write(blockchain, block, tooManyReceipts))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Supplied receipts do not match block transactions.");
    assertBlockIsCached(blockchain, block, receipts);
    assertBlockIsStored(blockchain, storage, block, receipts);
  }

  @ParameterizedTest
  @CsvSource({
    "2, false",
    // deeper than DEEP_REORG_BLOCKS
    "70, true"
  })
  public void appendBlockReorgsToANewHeadWithTheCachesEnabled(
      final int oldBranchLength, final boolean deep) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    final List<Block> oldBranch = blocksAbove(gen, genesisBlock, oldBranchLength, Difficulty.ONE);
    oldBranch.forEach(block -> blockchain.appendBlock(block, gen.receipts(block)));
    // one block longer, so that its head alone outweighs the old branch
    final List<Block> newBranch =
        blocksAbove(gen, genesisBlock, oldBranchLength + 1, Difficulty.ONE);
    final List<List<TransactionReceipt>> newBranchReceipts =
        newBranch.stream().map(gen::receipts).toList();
    for (int i = 0; i < oldBranchLength; i++) {
      blockchain.appendBlock(newBranch.get(i), newBranchReceipts.get(i));
    }
    assertBlockIsHead(blockchain, oldBranch.getLast());
    final List<Hash> reorgedBlocks = new ArrayList<>();
    blockchain.observeChainReorg(
        (blockWithReceipts, chain) -> reorgedBlocks.add(blockWithReceipts.getHash()));
    final AtomicReference<BlockAddedEvent> reorgEvent = new AtomicReference<>();
    blockchain.observeBlockAdded(reorgEvent::set);

    // the new head is only stored by this call, it is not read back to index it
    blockchain.appendBlock(newBranch.getLast(), newBranchReceipts.getLast());

    assertBlockIsHead(blockchain, newBranch.getLast());
    assertTotalDifficultiesAreConsistent(blockchain, newBranch.getLast());
    // cached after the reorg read the blocks of both branches, so they did not evict it
    assertBlockIsCached(blockchain, newBranch.getLast(), newBranchReceipts.getLast());
    for (int i = 0; i < newBranch.size(); i++) {
      assertBlockDataIsStored(blockchain, newBranch.get(i), newBranchReceipts.get(i));
    }
    oldBranch.forEach(
        block -> {
          assertThat(blockchain.contains(block.getHash())).isTrue();
          assertThat(blockchain.blockIsOnCanonicalChain(block.getHash())).isFalse();
        });
    assertThat(reorgedBlocks).containsExactly(newBranch.getLast().getHash());
    assertThat(reorgEvent.get().getEventType()).isEqualTo(AddedBlockContext.EventType.CHAIN_REORG);
    assertThat(reorgEvent.get().isDeepChainReorg()).isEqualTo(deep);
    assertThat(reorgEvent.get().getCommonAncestorHash()).isEqualTo(genesisBlock.getHash());
  }

  @ParameterizedTest
  @CsvSource({"0", "128"})
  public void appendsABlockWhoseHeaderAloneIsStoredOnTheChainHead(final int blocksToCache) {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain =
        (DefaultBlockchain)
            DefaultBlockchain.createMutable(
                genesisBlock,
                storage,
                new NoOpMetricsSystem(),
                0,
                "/data/test",
                blocksToCache,
                blocksToCache);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);
    // as a sync stores headers before their bodies
    blockchain.storeBlockHeaders(List.of(block.getHeader()));

    blockchain.appendBlock(block, receipts);

    assertBlockIsHead(blockchain, block);
    assertBlockDataIsStored(blockchain, block, receipts);
    assertThat(storage.getBlockBody(block.getHash())).contains(block.getBody());
    assertThat(storage.getTransactionReceipts(block.getHash())).contains(receipts);
  }

  @Test
  public void unsafeImportBlockOverwritesTheCachedBlockDataOnceCommitted() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        createStorage(new InMemoryKeyValueStorage(), new InMemoryKeyValueStorage());
    final DefaultBlockchain blockchain = createMutableBlockchainWithCaches(genesisBlock, storage);
    final Block block = blockWithTwoTransactions(gen, genesisBlock);
    final List<TransactionReceipt> receipts = gen.receipts(block);
    BlockWrite.UNSAFE_IMPORT.write(blockchain, block, receipts);

    // unlike the other writes, an unsafe import writes a stored block again
    final List<TransactionReceipt> otherReceipts = gen.receipts(block);
    BlockWrite.UNSAFE_IMPORT.write(blockchain, block, otherReceipts);

    assertBlockIsCached(blockchain, block, otherReceipts);
    assertBlockIsStored(blockchain, storage, block, otherReceipts);
  }

  // neither in the caches nor in storage
  private static void assertBlockIsNotVisible(
      final DefaultBlockchain blockchain, final BlockchainStorage storage, final Block block) {
    final Hash hash = block.getHash();
    assertThat(blockchain.getBlockHeadersCache().orElseThrow().getIfPresent(hash)).isNull();
    assertThat(blockchain.getBlockBodiesCache().orElseThrow().getIfPresent(hash)).isNull();
    assertThat(blockchain.getTransactionReceiptsCache().orElseThrow().getIfPresent(hash)).isNull();
    assertThat(storage.getBlockHeader(hash)).isEmpty();
    assertThat(blockchain.contains(hash)).isFalse();
    assertThat(blockchain.getBlockHeader(hash)).isEmpty();
    assertThat(blockchain.getBlockBody(hash)).isEmpty();
    assertThat(blockchain.getTxReceipts(hash)).isEmpty();
    assertThat(blockchain.getTotalDifficultyByHash(hash)).isEmpty();
  }

  // checked before anything reads the block, as a read from storage caches it too
  private static void assertBlockIsCached(
      final DefaultBlockchain blockchain,
      final Block block,
      final List<TransactionReceipt> receipts) {
    final Hash hash = block.getHash();
    assertThat(blockchain.getBlockHeadersCache().orElseThrow().getIfPresent(hash))
        .isEqualTo(block.getHeader());
    assertThat(blockchain.getBlockBodiesCache().orElseThrow().getIfPresent(hash))
        .isEqualTo(block.getBody());
    assertThat(blockchain.getTransactionReceiptsCache().orElseThrow().getIfPresent(hash))
        .isEqualTo(receipts);
  }

  // in storage, as a restart would find it, and through the blockchain
  private static void assertBlockIsStored(
      final DefaultBlockchain blockchain,
      final BlockchainStorage storage,
      final Block block,
      final List<TransactionReceipt> receipts) {
    final Hash hash = block.getHash();
    assertThat(storage.getBlockHeader(hash)).contains(block.getHeader());
    assertThat(storage.getBlockBody(hash)).contains(block.getBody());
    assertThat(storage.getTransactionReceipts(hash)).contains(receipts);
    assertThat(storage.getTotalDifficulty(hash)).isPresent();
    assertThat(blockchain.contains(hash)).isTrue();
    assertThat(blockchain.getBlockHeader(hash)).contains(block.getHeader());
    assertThat(blockchain.getBlockBody(hash)).contains(block.getBody());
    assertThat(blockchain.getTxReceipts(hash)).contains(receipts);
    assertThat(blockchain.getTotalDifficultyByHash(hash)).isPresent();
  }

  private static DefaultBlockchain createMutableBlockchainWithCaches(
      final Block genesisBlock, final BlockchainStorage storage) {
    return (DefaultBlockchain)
        DefaultBlockchain.createMutable(
            genesisBlock,
            storage,
            new NoOpMetricsSystem(),
            0,
            "/data/test",
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE);
  }

  // the writes that store a block with its body and receipts
  private enum BlockWrite {
    APPEND(true) {
      @Override
      void write(
          final DefaultBlockchain blockchain,
          final Block block,
          final List<TransactionReceipt> receipts) {
        blockchain.appendBlock(block, receipts);
      }
    },
    APPEND_WITHOUT_INDEXING(true) {
      @Override
      void write(
          final DefaultBlockchain blockchain,
          final Block block,
          final List<TransactionReceipt> receipts) {
        blockchain.appendBlockWithoutIndexingTransactions(block, receipts);
      }
    },
    STORE(false) {
      @Override
      void write(
          final DefaultBlockchain blockchain,
          final Block block,
          final List<TransactionReceipt> receipts) {
        blockchain.storeBlock(block, receipts);
      }
    },
    UNSAFE_IMPORT(false) {
      @Override
      void write(
          final DefaultBlockchain blockchain,
          final Block block,
          final List<TransactionReceipt> receipts) {
        blockchain.unsafeImportBlock(
            block, receipts, Optional.of(blockchain.calculateTotalDifficulty(block.getHeader())));
      }
    };

    final boolean movesTheChainHead;

    BlockWrite(final boolean movesTheChainHead) {
      this.movesTheChainHead = movesTheChainHead;
    }

    abstract void write(
        DefaultBlockchain blockchain, Block block, List<TransactionReceipt> receipts);
  }

  // the supplier of the transaction count gauge of the chain head
  private static AtomicReference<IntSupplier> chainHeadTransactionCount(
      final MetricsSystem metricsSystem) {
    final AtomicReference<IntSupplier> transactionCount = new AtomicReference<>();
    doAnswer(
            invocation -> {
              transactionCount.set(invocation.getArgument(3));
              return null;
            })
        .when(metricsSystem)
        .createIntegerGauge(any(), eq("chain_head_transaction_count"), any(), any());
    return transactionCount;
  }

  private static Block blockWithTwoTransactions(final BlockDataGenerator gen, final Block parent) {
    return gen.block(
        new BlockOptions()
            .setBlockNumber(parent.getHeader().getNumber() + 1)
            .addTransaction(gen.transactions(2))
            .setParentHash(parent.getHash()));
  }

  // count blocks above the parent, each the child of the one before
  private static List<Block> blocksAbove(
      final BlockDataGenerator gen,
      final Block parent,
      final int count,
      final Difficulty difficulty) {
    final List<Block> blocks = new ArrayList<>();
    Block last = parent;
    for (int i = 0; i < count; i++) {
      last =
          gen.block(
              new BlockOptions()
                  .setBlockNumber(last.getHeader().getNumber() + 1)
                  .setParentHash(last.getHash())
                  .setDifficulty(difficulty));
      blocks.add(last);
    }
    return blocks;
  }

  // the bodies of the blocks with these numbers, the first block being block 1
  private void storeBodies(
      final DefaultBlockchain blockchain, final List<Block> blocks, final int... numbers) {
    blockchain.unsafeStoreSyncBodiesAndReceipts(
        IntStream.of(numbers)
            .mapToObj(number -> toSyncBlockWithReceipts(blocks.get(number - 1)))
            .toList(),
        false);
  }

  private SyncBlockWithReceipts toSyncBlockWithReceipts(final Block block) {
    return toSyncBlockWithReceipts(block, Collections.emptyList());
  }

  private SyncBlockWithReceipts toSyncBlockWithReceipts(
      final Block block, final List<TransactionReceipt> receipts) {
    final BytesValueRLPOutput output = new BytesValueRLPOutput();
    block.getBody().writeWrappedBodyTo(output);
    final SyncBlockBody body =
        SyncBlockBody.readWrappedBodyFrom(
            new BytesValueRLPInput(output.encoded(), false),
            false,
            new DefaultProtocolSchedule(ChainId.of(1)));
    return new SyncBlockWithReceipts(
        new SyncBlock(block.getHeader(), body), receipts.stream().map(this::asSent).toList());
  }

  // a receipt as a peer sends it
  private SyncTransactionReceipt asSent(final TransactionReceipt receipt) {
    final BytesValueRLPOutput output = new BytesValueRLPOutput();
    TransactionReceiptEncoder.writeTo(
        receipt, output, TransactionReceiptEncodingConfiguration.DEFAULT_NETWORK_CONFIGURATION);
    final BytesValueRLPInput input = new BytesValueRLPInput(output.encoded(), false);
    return new SyncTransactionReceipt(
        input.nextIsList() ? input.currentListAsBytes() : input.readBytes());
  }

  private DefaultBlockchain createMutableBlockchain(
      final KeyValueStorage kvStore,
      final KeyValueStorage kvStorageVariables,
      final Block genesisBlock) {
    return createMutableBlockchain(
        kvStore, kvStorageVariables, genesisBlock, new NoOpMetricsSystem());
  }

  private DefaultBlockchain createMutableBlockchain(
      final KeyValueStorage kvStore,
      final KeyValueStorage kvStorageVariables,
      final Block genesisBlock,
      final MetricsSystem metricsSystem) {
    return (DefaultBlockchain)
        DefaultBlockchain.createMutable(
            genesisBlock, createStorage(kvStore, kvStorageVariables), metricsSystem, 0);
  }

  private DefaultBlockchain createMutableBlockchain(
      final KeyValueStorage kvStore,
      final KeyValueStorage kvStorageVariables,
      final Block genesisBlock,
      final String dataDirectory) {
    return (DefaultBlockchain)
        DefaultBlockchain.createMutable(
            genesisBlock,
            createStorage(kvStore, kvStorageVariables),
            new NoOpMetricsSystem(),
            0,
            dataDirectory);
  }

  private DefaultBlockchain createMutableBlockchain(
      final KeyValueStorage kvStore,
      final KeyValueStorage kvStorageVariables,
      final Block genesisBlock,
      final int numberOfBlocksToCache,
      final long blockAccessListsCacheMaxCapacity) {
    return (DefaultBlockchain)
        DefaultBlockchain.createMutable(
            genesisBlock,
            createStorage(kvStore, kvStorageVariables),
            new NoOpMetricsSystem(),
            0,
            "/data/test",
            numberOfBlocksToCache,
            blockAccessListsCacheMaxCapacity,
            0,
            false);
  }

  private Blockchain createBlockchain(
      final KeyValueStorage kvStore, final KeyValueStorage kvStorageVariables) {
    return DefaultBlockchain.create(
        createStorage(kvStore, kvStorageVariables), new NoOpMetricsSystem(), 0);
  }

  private DefaultBlockchain createMutableBlockchain(
      final KeyValueStorage kvStore,
      final KeyValueStorage kvStorageVariables,
      final Block genesisBlock,
      final String dataDirectory,
      final int numberOfBlocksToCache,
      final int numberOfBlockHeadersToCache) {
    return (DefaultBlockchain)
        DefaultBlockchain.createMutable(
            genesisBlock,
            createStorage(kvStore, kvStorageVariables),
            new NoOpMetricsSystem(),
            0,
            dataDirectory,
            numberOfBlocksToCache,
            numberOfBlockHeadersToCache);
  }

  @Test
  void testGetEarliestBlockNumber() {
    final long earliestBlockNumber = 3L;
    final long lastBlockNumber = 5L;
    DefaultBlockchain blockchain = mockMutableBlockchain(earliestBlockNumber, lastBlockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(earliestBlockNumber);
  }

  @Test
  void testGetEarliestBlockNumberWhenNoBlocksExist() {
    DefaultBlockchain blockchain = mockMutableBlockchain(0L, 0L);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isEmpty();
  }

  @Test
  void testGetEarliestBlockNumberWithSingleBlock() {
    final long blockNumber = 2L;
    DefaultBlockchain blockchain = mockMutableBlockchain(blockNumber, blockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(blockNumber);
  }

  @Test
  void testGetEarliestBlockNumberWithSingleBlockIsGenesis() {
    final long blockNumber = 1L;
    DefaultBlockchain blockchain = mockMutableBlockchain(blockNumber, blockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(BlockHeader.GENESIS_BLOCK_NUMBER);
  }

  @Test
  void testGetEarliestBlockNumberWithAllBlocks() {
    final long earliestBlockNumber = 0L;
    final long lastBlockNumber = 10L;
    DefaultBlockchain blockchain = mockMutableBlockchain(earliestBlockNumber, lastBlockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(earliestBlockNumber);
  }

  @Test
  void testGetEarliestBlockNumberWithWholeChainIsGenesis() {
    final long earliestBlockNumber = 1L;
    final long lastBlockNumber = 10L;
    DefaultBlockchain blockchain = mockMutableBlockchain(earliestBlockNumber, lastBlockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(BlockHeader.GENESIS_BLOCK_NUMBER);
  }

  @Test
  void testGetEarliestBlockNumberWhenChainHeadIsEarliest() {
    final long blockNumber = 5L;
    DefaultBlockchain blockchain = mockMutableBlockchain(blockNumber, blockNumber);
    Optional<Long> result = blockchain.getEarliestBlockNumber();
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(blockNumber);
  }

  private DefaultBlockchain mockMutableBlockchain(
      final long earliestBlockNumber, final long lastBlockNumber) {
    DefaultBlockchain blockchain = mock(DefaultBlockchain.class);
    when(blockchain.getEarliestBlockNumber()).thenCallRealMethod();
    for (long i = earliestBlockNumber; i <= lastBlockNumber; i++) {
      Block block = mock(Block.class);
      BlockHeader blockHeader = mock(BlockHeader.class);
      when(blockHeader.getNumber()).thenReturn(i);
      when(block.getHeader()).thenReturn(blockHeader);
      when(blockchain.getBlockByNumber(i)).thenReturn(Optional.of(block));
    }
    when(blockchain.getChainHeadBlockNumber()).thenReturn(lastBlockNumber);
    return blockchain;
  }

  private static class CommitBlockingKeyValueStorage extends InMemoryKeyValueStorage {
    private final AtomicBoolean blockNextCommit = new AtomicBoolean();
    private final CountDownLatch commitStarted = new CountDownLatch(1);
    private final CountDownLatch releaseCommit = new CountDownLatch(1);

    void blockNextCommit() {
      blockNextCommit.set(true);
    }

    boolean awaitCommit() throws InterruptedException {
      return commitStarted.await(10, TimeUnit.SECONDS);
    }

    void releaseCommit() {
      releaseCommit.countDown();
    }

    @Override
    public KeyValueStorageTransaction startTransaction() {
      final KeyValueStorageTransaction transaction = super.startTransaction();
      return new KeyValueStorageTransaction() {
        @Override
        public void put(final byte[] key, final byte[] value) {
          transaction.put(key, value);
        }

        @Override
        public void remove(final byte[] key) {
          transaction.remove(key);
        }

        @Override
        public void commit() {
          if (blockNextCommit.compareAndSet(true, false)) {
            commitStarted.countDown();
            try {
              if (!releaseCommit.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting to release the commit");
              }
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Interrupted while waiting to release the commit", e);
            }
          }
          transaction.commit();
        }

        @Override
        public void rollback() {
          transaction.rollback();
        }

        @Override
        public void close() {
          transaction.close();
        }
      };
    }
  }
}
