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
package org.hyperledger.besu.ethereum.chain;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static java.util.Collections.emptyList;
import static java.util.Collections.reverse;
import static java.util.stream.Collectors.joining;
import static org.hyperledger.besu.metrics.BesuMetricCategory.BLOCKCHAIN;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.BlockchainStorage.Updater;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockWithReceipts;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.LogWithMetadata;
import org.hyperledger.besu.ethereum.core.SyncBlockAccessList;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.SyncBlockWithReceipts;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.util.InvalidConfigurationException;
import org.hyperledger.besu.util.Subscribers;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.Weigher;
import com.google.common.collect.Lists;
import com.google.common.collect.Streams;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultBlockchain implements MutableBlockchain {
  private static final Logger LOG = LoggerFactory.getLogger(DefaultBlockchain.class);
  // bounds the memory of a deep reorg, whose blocks are decoded in parallel this many at a time
  private static final int REORG_BLOCKS_LOADED_AT_ONCE = 512;
  // a reorg with more blocks on either branch neither returns its transactions to the transaction
  // pool nor holds its logs in memory
  private static final int DEEP_REORG_BLOCKS = 64;

  /**
   * The default number of last blocks to cache. It is the snap serving window: peers and the
   * consensus client mostly ask for blocks within it.
   */
  public static final int DEFAULT_BLOCKS_TO_CACHE = 128;

  /** The default number of bytes the cache of block access lists may hold. */
  public static final long DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY = 128L * 1024 * 1024;

  // cache node, hash key and Bytes wrapper; small lists would otherwise weigh a few bytes
  static final int BLOCK_ACCESS_LIST_CACHE_ENTRY_OVERHEAD = 200;

  private final Comparator<BlockHeader> heaviestChainBlockChoiceRule =
      Comparator.comparing(this::calculateTotalDifficulty);

  protected final BlockchainStorage blockchainStorage;

  private final Subscribers<BlockAddedObserver> blockAddedObservers = Subscribers.create();
  private final Subscribers<ChainReorgObserver> blockReorgObservers = Subscribers.create();
  private final long reorgLoggingThreshold;

  private volatile BlockHeader chainHeader;
  private volatile Difficulty totalDifficulty;
  private volatile int chainHeadTransactionCount;
  private volatile Long earliestBlockNumber;

  private Comparator<BlockHeader> blockChoiceRule;

  private boolean senderNonceIndexing = false;

  private Optional<Cache<Hash, BlockHeader>> blockHeadersCache;
  private Optional<Cache<Hash, BlockBody>> blockBodiesCache;
  private Optional<Cache<Hash, List<TransactionReceipt>>> transactionReceiptsCache;
  // RLP, bounded by size as well: one block access list can hold tens of thousands of accounts
  private Optional<Cache<Hash, Bytes>> blockAccessListCache;
  private Optional<Cache<Hash, InclusionListStatus>> inclusionListStatusCache;

  private Counter gasUsedCounter = NoOpMetricsSystem.NO_OP_COUNTER;
  private Counter numberOfTransactionsCounter = NoOpMetricsSystem.NO_OP_COUNTER;

  private Difficulty difficultyForSyncing = null;

  private DefaultBlockchain(
      final Optional<Block> genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold) {
    this(
        genesisBlock,
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        null,
        0,
        DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY,
        0,
        false);
  }

  private DefaultBlockchain(
      final Optional<Block> genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold,
      final String dataDirectory,
      final int numberOfBlocksToCache,
      final int numberOfBlockHeadersToCache) {
    this(
        genesisBlock,
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        dataDirectory,
        numberOfBlocksToCache,
        DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY,
        numberOfBlockHeadersToCache,
        false);
  }

  private DefaultBlockchain(
      final Optional<Block> genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold,
      final String dataDirectory,
      final int numberOfBlocksToCache,
      final long blockAccessListsCacheMaxCapacity,
      final int numberOfBlockHeadersToCache,
      final boolean senderNonceIndexingEnabled) {
    checkNotNull(genesisBlock);
    checkNotNull(blockchainStorage);
    checkNotNull(metricsSystem);

    this.blockchainStorage = blockchainStorage;
    genesisBlock.ifPresent(block -> this.setGenesis(block, dataDirectory));
    final Hash chainHead = blockchainStorage.getChainHead().get();
    chainHeader = blockchainStorage.getBlockHeader(chainHead).get();
    totalDifficulty = blockchainStorage.getTotalDifficulty(chainHead).get();

    blockchainStorage
        .getBlockBody(chainHead)
        .ifPresent(
            headBlockBody -> {
              chainHeadTransactionCount = headBlockBody.getTransactions().size();
            });

    this.reorgLoggingThreshold = reorgLoggingThreshold;
    this.blockChoiceRule = heaviestChainBlockChoiceRule;
    this.senderNonceIndexing = senderNonceIndexingEnabled;

    initializeCaches(
        metricsSystem,
        numberOfBlockHeadersToCache,
        numberOfBlocksToCache,
        blockAccessListsCacheMaxCapacity);
    createCounters(metricsSystem);
    createGauges(metricsSystem);
  }

  private void initializeCaches(
      final MetricsSystem metricsSystem,
      final int headersCacheSize,
      final int blocksCacheSize,
      final long blockAccessListsCacheMaxCapacity) {
    if (headersCacheSize == 0 && blocksCacheSize == 0) {
      setAllCachesEmpty();
      return;
    }

    final int headersSize = Math.max(headersCacheSize, blocksCacheSize);
    blockHeadersCache =
        Optional.of(CacheBuilder.newBuilder().recordStats().maximumSize(headersSize).build());
    inclusionListStatusCache =
        Optional.of(CacheBuilder.newBuilder().recordStats().maximumSize(headersSize).build());

    if (blocksCacheSize != 0) {
      blockBodiesCache =
          Optional.of(CacheBuilder.newBuilder().recordStats().maximumSize(blocksCacheSize).build());
      transactionReceiptsCache =
          Optional.of(CacheBuilder.newBuilder().recordStats().maximumSize(blocksCacheSize).build());
      blockAccessListCache =
          blockAccessListsCacheMaxCapacity > 0
              ? Optional.of(
                  createBlockAccessListCache(blocksCacheSize, blockAccessListsCacheMaxCapacity))
              : Optional.empty();
      registerCacheMetrics(metricsSystem);
    } else {
      // Only headers cache is created, rest are empty
      setBlockCachesEmpty();
      registerHeadersCacheMetrics(metricsSystem);
    }
  }

  private static Cache<Hash, Bytes> createBlockAccessListCache(
      final int blocksCacheSize, final long maxCapacity) {
    // each list weighs at least an equal share of the capacity, so at most blocksCacheSize fit
    final long minWeight = (maxCapacity + blocksCacheSize - 1) / blocksCacheSize;
    final Weigher<Hash, Bytes> weigher =
        (blockHash, rlp) ->
            (int)
                Math.min(
                    Integer.MAX_VALUE,
                    Math.max(
                        (long) rlp.size() + BLOCK_ACCESS_LIST_CACHE_ENTRY_OVERHEAD, minWeight));
    return CacheBuilder.newBuilder()
        .recordStats()
        // a single segment, as each segment only gets its share of the capacity
        .concurrencyLevel(1)
        .maximumWeight(maxCapacity)
        .weigher(weigher)
        .build();
  }

  private void setAllCachesEmpty() {
    blockHeadersCache = Optional.empty();
    inclusionListStatusCache = Optional.empty();
    setBlockCachesEmpty();
  }

  private void setBlockCachesEmpty() {
    blockBodiesCache = Optional.empty();
    transactionReceiptsCache = Optional.empty();
    blockAccessListCache = Optional.empty();
  }

  private void registerCacheMetrics(final MetricsSystem metricsSystem) {
    registerHeadersCacheMetrics(metricsSystem);
    metricsSystem.createGuavaCacheCollector(BLOCKCHAIN, "blockBodies", blockBodiesCache.get());
    metricsSystem.createGuavaCacheCollector(
        BLOCKCHAIN, "transactionReceipts", transactionReceiptsCache.get());
    blockAccessListCache.ifPresent(
        cache -> metricsSystem.createGuavaCacheCollector(BLOCKCHAIN, "blockAccessLists", cache));
  }

  private void registerHeadersCacheMetrics(final MetricsSystem metricsSystem) {
    metricsSystem.createGuavaCacheCollector(BLOCKCHAIN, "blockHeaders", blockHeadersCache.get());
    metricsSystem.createGuavaCacheCollector(
        BLOCKCHAIN, "inclusionListStatus", inclusionListStatusCache.get());
  }

  private void createCounters(final MetricsSystem metricsSystem) {
    gasUsedCounter =
        metricsSystem.createCounter(
            BLOCKCHAIN, "chain_head_gas_used_counter", "Counter for Gas used");

    numberOfTransactionsCounter =
        metricsSystem.createCounter(
            BLOCKCHAIN,
            "chain_head_transaction_count_counter",
            "Counter for the number of transactions");
  }

  private void createGauges(final MetricsSystem metricsSystem) {
    metricsSystem.createLongGauge(
        BesuMetricCategory.ETHEREUM,
        "blockchain_height",
        "The current height of the canonical chain",
        this::getChainHeadBlockNumber);

    metricsSystem.createLongGauge(
        BesuMetricCategory.ETHEREUM,
        "blockchain_finalized_block",
        "The current finalized block number",
        this::getFinalizedBlockNumber);

    metricsSystem.createLongGauge(
        BesuMetricCategory.ETHEREUM,
        "blockchain_safe_block",
        "The current safe block number",
        this::getSafeBlockNumber);

    metricsSystem.createGauge(
        BLOCKCHAIN,
        "difficulty",
        "Total difficulty of the chainhead",
        () -> this.getChainHead().getTotalDifficulty().toBigInteger().doubleValue());

    metricsSystem.createLongGauge(
        BLOCKCHAIN,
        "chain_head_timestamp",
        "Timestamp from the current chain head",
        () -> getChainHeadHeader().getTimestamp());

    metricsSystem.createLongGauge(
        BLOCKCHAIN,
        "chain_head_gas_used",
        "Gas used by the current chain head block",
        () -> getChainHeadHeader().getGasUsed());

    metricsSystem.createLongGauge(
        BLOCKCHAIN,
        "chain_head_gas_limit",
        "Block gas limit of the current chain head block",
        () -> getChainHeadHeader().getGasLimit());

    metricsSystem.createIntegerGauge(
        BLOCKCHAIN,
        "chain_head_transaction_count",
        "Number of transactions in the current chain head block",
        () -> chainHeadTransactionCount);
  }

  public static MutableBlockchain createMutable(
      final Block genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold) {
    checkNotNull(genesisBlock);
    return new DefaultBlockchain(
        Optional.of(genesisBlock),
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        null,
        0,
        0);
  }

  public static MutableBlockchain createMutable(
      final Block genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold,
      final String dataDirectory) {
    checkNotNull(genesisBlock);
    return new DefaultBlockchain(
        Optional.of(genesisBlock),
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        dataDirectory,
        0,
        0);
  }

  public static MutableBlockchain createMutable(
      final Block genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold,
      final String dataDirectory,
      final int numberOfBlocksToCache,
      final int numberOfBlockHeadersToCache) {
    checkNotNull(genesisBlock);
    return new DefaultBlockchain(
        Optional.of(genesisBlock),
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        dataDirectory,
        numberOfBlocksToCache,
        DEFAULT_BLOCK_ACCESS_LISTS_CACHE_MAX_CAPACITY,
        numberOfBlockHeadersToCache,
        false);
  }

  public static MutableBlockchain createMutable(
      final Block genesisBlock,
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold,
      final String dataDirectory,
      final int numberOfBlocksToCache,
      final long blockAccessListsCacheMaxCapacity,
      final int numberOfBlockHeadersToCache,
      final boolean senderNonceIndexingEnabled) {
    checkNotNull(genesisBlock);
    return new DefaultBlockchain(
        Optional.of(genesisBlock),
        blockchainStorage,
        metricsSystem,
        reorgLoggingThreshold,
        dataDirectory,
        numberOfBlocksToCache,
        blockAccessListsCacheMaxCapacity,
        numberOfBlockHeadersToCache,
        senderNonceIndexingEnabled);
  }

  public static Blockchain create(
      final BlockchainStorage blockchainStorage,
      final MetricsSystem metricsSystem,
      final long reorgLoggingThreshold) {
    checkArgument(
        validateStorageNonEmpty(blockchainStorage), "Cannot create Blockchain from empty storage");
    return new DefaultBlockchain(
        Optional.empty(), blockchainStorage, metricsSystem, reorgLoggingThreshold);
  }

  /**
   * Enables the sender+nonce → transaction hash index. Disabled by default to avoid unexpected
   * storage growth on existing nodes that have not re-synced with this feature enabled.
   *
   * @param enabled whether to maintain the sender-nonce index
   * @return this instance for chaining
   */
  public DefaultBlockchain setSenderNonceIndexingEnabled(final boolean enabled) {
    this.senderNonceIndexing = enabled;
    return this;
  }

  private static boolean validateStorageNonEmpty(final BlockchainStorage blockchainStorage) {
    // Run a few basic checks to make sure data looks available and consistent
    return blockchainStorage
            .getChainHead()
            .flatMap(blockchainStorage::getTotalDifficulty)
            .isPresent()
        && blockchainStorage.getBlockHash(BlockHeader.GENESIS_BLOCK_NUMBER).isPresent();
  }

  @Override
  public ChainHead getChainHead() {
    return new ChainHead(chainHeader, totalDifficulty, chainHeader.getNumber());
  }

  @Override
  public Optional<Hash> getFinalized() {
    return blockchainStorage.getFinalized();
  }

  @Override
  public Optional<Hash> getSafeBlock() {
    return blockchainStorage.getSafeBlock();
  }

  @Override
  public Optional<Long> getEarliestBlockNumber() {
    // a sync stores bodies out of order below the block it records, so the search starts there,
    // read again as the back-fill moves it down
    final Optional<Long> bodiesFrom = getBodiesFrom();
    if (bodiesFrom.isPresent()) {
      return getFirstNonGenesisBlockNumber(bodiesFrom.get());
    }
    if (earliestBlockNumber == null) {
      Optional<Long> maybeEarliestBlockNumber = getFirstNonGenesisBlockNumber(1);
      maybeEarliestBlockNumber.ifPresent(value -> earliestBlockNumber = value);
      return maybeEarliestBlockNumber;
    }
    return Optional.of(earliestBlockNumber);
  }

  @Override
  public Optional<Long> getBodiesFrom() {
    return blockchainStorage.getBodiesFrom();
  }

  @Override
  public Optional<Long> getSyncFloor() {
    return blockchainStorage.getSyncFloor();
  }

  @Override
  public Hash getChainHeadHash() {
    return chainHeader.getHash();
  }

  @Override
  public long getChainHeadBlockNumber() {
    return chainHeader.getNumber();
  }

  @Override
  public BlockHeader getChainHeadHeader() {
    return chainHeader;
  }

  @Override
  public Block getChainHeadBlock() {
    return new Block(
        chainHeader,
        getBlockBody(chainHeader.getHash())
            .orElseGet(() -> getBlockBodySafe(chainHeader.getHash()).get()));
  }

  @Override
  public Optional<BlockHeader> getBlockHeader(final long blockNumber) {
    return blockchainStorage.getBlockHash(blockNumber).flatMap(this::getBlockHeader);
  }

  @Override
  public List<BlockHeader> getBlockHeaders(final long firstBlock, final int numberOfHeaders) {

    List<BlockHeader> headers = new ArrayList<>(numberOfHeaders);

    BlockHeader currentHeader =
        getBlockHeader(firstBlock + numberOfHeaders - 1)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Missing header at block " + (firstBlock + numberOfHeaders - 1)));

    headers.add(currentHeader);

    for (int i = 1; i < numberOfHeaders; i++) {
      final BlockHeader finalCurrentHeader = currentHeader;
      currentHeader =
          getBlockHeader(currentHeader.getParentHash())
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "Missing header for hash " + finalCurrentHeader.getParentHash()));
      headers.add(currentHeader);
    }

    reverse(headers);
    return headers;
  }

  @Override
  public Optional<BlockHeader> getBlockHeader(final Hash blockHeaderHash) {
    return getCached(blockHeadersCache, blockHeaderHash, blockchainStorage::getBlockHeader);
  }

  @Override
  public synchronized Optional<BlockHeader> getBlockHeaderSafe(final Hash blockHeaderHash) {
    return blockHeadersCache
        .map(
            cache ->
                Optional.ofNullable(cache.getIfPresent(blockHeaderHash))
                    .or(() -> blockchainStorage.getBlockHeader(blockHeaderHash)))
        .orElseGet(() -> blockchainStorage.getBlockHeader(blockHeaderHash));
  }

  @Override
  public Optional<BlockBody> getBlockBody(final Hash blockHeaderHash) {
    return getCached(blockBodiesCache, blockHeaderHash, blockchainStorage::getBlockBody);
  }

  @Override
  public Optional<Bytes> getBlockBodyRlp(final Hash blockHeaderHash) {
    return blockchainStorage.getBlockBodyRlp(blockHeaderHash);
  }

  @Override
  public synchronized Optional<BlockBody> getBlockBodySafe(final Hash blockHeaderHash) {
    return getBlockBody(blockHeaderHash);
  }

  @Override
  public Optional<List<TransactionReceipt>> getTxReceipts(final Hash blockHeaderHash) {
    return getCached(
        transactionReceiptsCache, blockHeaderHash, blockchainStorage::getTransactionReceipts);
  }

  private <T> Optional<T> getCached(
      final Optional<Cache<Hash, T>> cache,
      final Hash blockHash,
      final Function<Hash, Optional<T>> storageLookup) {
    return cache
        .map(
            c -> {
              final T cached = c.getIfPresent(blockHash);
              if (cached != null) {
                return Optional.of(cached);
              }
              return storageLookup
                  .apply(blockHash)
                  .map(
                      value -> {
                        c.put(blockHash, value);
                        return value;
                      });
            })
        .orElseGet(() -> storageLookup.apply(blockHash));
  }

  @Override
  public Optional<BlockAccessList> getBlockAccessList(final Hash blockHash) {
    return getCachedBlockAccessListRlp(blockHash)
        .map(blockchainStorage::decodeBlockAccessList)
        .or(() -> blockchainStorage.getBlockAccessList(blockHash));
  }

  @Override
  public Optional<Bytes> getBlockAccessListRlp(final Hash blockHash) {
    return getCachedBlockAccessListRlp(blockHash)
        .or(() -> blockchainStorage.getBlockAccessListRlp(blockHash));
  }

  private Optional<Bytes> getCachedBlockAccessListRlp(final Hash blockHash) {
    return blockAccessListCache.map(cache -> cache.getIfPresent(blockHash));
  }

  @Override
  public Optional<Hash> getBlockHashByNumber(final long number) {
    return blockchainStorage.getBlockHash(number);
  }

  @Override
  public Optional<Difficulty> getTotalDifficultyByHash(final Hash blockHeaderHash) {
    return blockchainStorage.getTotalDifficulty(blockHeaderHash);
  }

  @Override
  public Optional<Transaction> getTransactionByHash(final Hash transactionHash) {
    return blockchainStorage
        .getTransactionLocation(transactionHash)
        .flatMap(
            l ->
                blockchainStorage
                    .getBlockBody(l.getBlockHash())
                    .map(b -> b.getTransactions().get(l.getTransactionIndex())));
  }

  @Override
  public Optional<TransactionLocation> getTransactionLocation(final Hash transactionHash) {
    return blockchainStorage.getTransactionLocation(transactionHash);
  }

  @Override
  public Optional<Hash> getTransactionHashBySenderAndNonce(final Address sender, final long nonce) {
    return blockchainStorage.getTransactionHashBySenderAndNonce(sender, nonce);
  }

  @Override
  public Comparator<BlockHeader> getBlockChoiceRule() {
    return blockChoiceRule;
  }

  @Override
  public void setBlockChoiceRule(final Comparator<BlockHeader> blockChoiceRule) {
    this.blockChoiceRule = blockChoiceRule;
  }

  @Override
  public synchronized void appendBlock(
      final Block block,
      final List<TransactionReceipt> receipts,
      final Optional<BlockAccessList> blockAccessList) {
    cacheBlockData(block, receipts);
    appendBlockHelper(new BlockWithReceipts(block, receipts), blockAccessList, false, true);
  }

  @Override
  public synchronized void appendBlockWithoutIndexingTransactions(
      final Block block,
      final List<TransactionReceipt> receipts,
      final Optional<BlockAccessList> blockAccessList) {
    cacheBlockData(block, receipts);
    appendBlockHelper(new BlockWithReceipts(block, receipts), blockAccessList, false, false);
  }

  @Override
  public synchronized void storeBlock(
      final Block block,
      final List<TransactionReceipt> receipts,
      final Optional<BlockAccessList> blockAccessList) {
    cacheBlockData(block, receipts);
    appendBlockHelper(new BlockWithReceipts(block, receipts), blockAccessList, true, true);
  }

  @Override
  public void storeBlockHeaders(final List<BlockHeader> blockHeaders) {
    final BlockchainStorage.Updater updater = blockchainStorage.batchUpdater();
    blockHeaders.forEach(header -> putCanonicalHeader(updater, header));
    updater.commit();
  }

  @Override
  public void storeBlockHeaders(
      final List<BlockHeader> blockHeaders, final Difficulty totalDifficulty) {
    // one total difficulty fits every header only when none adds to it
    blockHeaders.forEach(
        header ->
            checkArgument(
                header.getDifficulty().isZero(),
                "block %s is not a proof-of-stake block",
                header.getNumber()));
    final BlockchainStorage.Updater updater = blockchainStorage.batchUpdater();
    blockHeaders.forEach(
        header -> {
          putCanonicalHeader(updater, header);
          updater.putTotalDifficulty(header.getHash(), totalDifficulty);
        });
    updater.commit();
  }

  private static void putCanonicalHeader(
      final BlockchainStorage.Updater updater, final BlockHeader header) {
    final Hash hash = header.getHash();
    updater.putBlockHeader(hash, header);
    updater.putBlockHash(header.getNumber(), hash);
  }

  @Override
  public void unsafeRemoveCanonicalIndexRange(
      final long lowerExclusive, final long upperInclusive) {
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    for (long i = lowerExclusive + 1; i <= upperInclusive; i++) {
      updater.removeBlockHash(i);
    }
    updater.commit();
  }

  @Override
  public synchronized void unsafeStoreHeader(
      final BlockHeader blockHeader, final Difficulty totalDifficulty) {
    // as this is used only to store premerge block headers, we don't cache the header in this case
    final int transactionCount = transactionCount(blockHeader);
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    updater.putBlockHeader(blockHeader.getHash(), blockHeader);
    updater.putBlockHash(blockHeader.getNumber(), blockHeader.getBlockHash());
    updater.putTotalDifficulty(blockHeader.getHash(), totalDifficulty);
    updater.setChainHead(blockHeader.getBlockHash());
    updater.commit();
    publishChainHead(blockHeader, totalDifficulty, transactionCount);
  }

  private void cacheBlockData(final Block block, final List<TransactionReceipt> receipts) {
    cacheBlockHeader(block.getHeader());
    blockBodiesCache.ifPresent(cache -> cache.put(block.getHash(), block.getBody()));
    transactionReceiptsCache.ifPresent(cache -> cache.put(block.getHash(), receipts));
  }

  private void cacheBlockHeader(final BlockHeader blockHeader) {
    blockHeadersCache.ifPresent(cache -> cache.put(blockHeader.getHash(), blockHeader));
  }

  private boolean blockShouldBeProcessed(
      final Block block, final List<TransactionReceipt> receipts) {
    checkArgument(
        block.getBody().getTransactions().size() == receipts.size(),
        "Supplied receipts do not match block transactions.");
    if (blockIsAlreadyTracked(block.getHeader())) {
      return false;
    }
    checkArgument(blockIsConnected(block), "Attempt to append non-connected block.");
    return true;
  }

  private void appendBlockHelper(
      final BlockWithReceipts blockWithReceipts,
      final Optional<BlockAccessList> blockAccessList,
      final boolean storeOnly,
      final boolean transactionIndexing) {

    if (!blockShouldBeProcessed(blockWithReceipts.getBlock(), blockWithReceipts.getReceipts())) {
      return;
    }

    final Block block = blockWithReceipts.getBlock();
    final List<TransactionReceipt> receipts = blockWithReceipts.getReceipts();
    final Hash hash = block.getHash();
    final Difficulty td = calculateTotalDifficulty(block.getHeader());

    final BlockchainStorage.Updater updater = blockchainStorage.updater();

    updater.putBlockHeader(hash, block.getHeader());
    updater.putBlockBody(hash, block.getBody());
    final Optional<Bytes> blockAccessListRlp =
        blockAccessList.map(bal -> updater.putBlockAccessList(hash, bal));
    updater.putTransactionReceipts(hash, receipts);
    updater.putTotalDifficulty(hash, td);

    final BlockAddedEvent blockAddedEvent;
    if (storeOnly) {
      blockAddedEvent = handleStoreOnly(blockWithReceipts);
    } else {
      blockAddedEvent = updateCanonicalChainData(updater, blockWithReceipts, transactionIndexing);
    }

    updater.commit();
    // once committed, so that a reader that sees the new head can also read its block by hash
    if (blockAddedEvent.isNewCanonicalHead()) {
      updateCacheForNewCanonicalHead(block, td);
    }
    blockAccessListRlp.ifPresent(
        rlp -> blockAccessListCache.ifPresent(cache -> cache.put(hash, rlp)));
    blockAddedObservers.forEach(observer -> observer.onBlockAdded(blockAddedEvent));
  }

  @Override
  public synchronized void unsafeImportBlock(
      final Block block,
      final List<TransactionReceipt> transactionReceipts,
      final Optional<Difficulty> maybeTotalDifficulty) {
    cacheBlockData(block, transactionReceipts);
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    final Hash blockHash = block.getHash();
    updater.putBlockHeader(blockHash, block.getHeader());
    updater.putBlockHash(block.getHeader().getNumber(), blockHash);
    updater.putBlockBody(blockHash, block.getBody());
    indexTransactionsForBlock(updater, blockHash, block.getBody().getTransactions());
    updater.putTransactionReceipts(blockHash, transactionReceipts);
    maybeTotalDifficulty.ifPresent(
        totalDifficulty -> updater.putTotalDifficulty(blockHash, totalDifficulty));
    updater.commit();
  }

  @Override
  public void unsafeImportSyncBodiesAndReceipts(
      final List<SyncBlockWithReceipts> blocksAndReceipts, final boolean indexTransactions) {
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    BlockHeader lastImportedHeader = chainHeader;
    Difficulty lastImportedTotalDifficulty = totalDifficulty;
    int lastImportedTransactionCount = chainHeadTransactionCount;
    for (final SyncBlockWithReceipts blockAndReceipts : blocksAndReceipts) {
      final BlockHeader header = blockAndReceipts.getHeader();
      final Hash blockHash = header.getHash();
      updater.putBlockHash(header.getNumber(), blockHash);
      putSyncBlock(updater, blockAndReceipts, indexTransactions);
      lastImportedTotalDifficulty = calculateTotalDifficultyForSyncing(header);
      updater.putTotalDifficulty(blockHash, lastImportedTotalDifficulty);
      lastImportedHeader = header;
      lastImportedTransactionCount = blockAndReceipts.getBlock().getBody().getTransactionCount();
    }
    updater.setChainHead(lastImportedHeader.getBlockHash());
    updater.commit();
    chainHeadTransactionCount = lastImportedTransactionCount;
    totalDifficulty = lastImportedTotalDifficulty;
    chainHeader = lastImportedHeader;
  }

  @Override
  public void unsafeStoreSyncBodiesAndReceipts(
      final List<SyncBlockWithReceipts> blocksAndReceipts, final boolean indexTransactions) {
    final BlockchainStorage.Updater updater = blockchainStorage.unloggedBatchUpdater();
    blocksAndReceipts.forEach(block -> putSyncBlock(updater, block, indexTransactions));
    updater.commit();
  }

  private void putSyncBlock(
      final BlockchainStorage.Updater updater,
      final SyncBlockWithReceipts blockAndReceipts,
      final boolean indexTransactions) {
    final Hash blockHash = blockAndReceipts.getHash();
    final SyncBlockBody body = blockAndReceipts.getBlock().getBody();
    updater.putSyncBlockBody(blockHash, body);
    updater.putSyncTransactionReceipts(blockHash, blockAndReceipts.getReceipts());
    if (indexTransactions) {
      indexTransactionHashesForBlock(
          updater, blockHash, body.getEncodedTransactions().stream().map(Hash::hash).toList());
    }
  }

  @Override
  public void unsafeStoreSyncBlockAccessLists(final Map<Hash, SyncBlockAccessList> accessLists) {
    final BlockchainStorage.Updater updater = blockchainStorage.batchUpdater();
    accessLists.forEach(updater::putSyncBlockAccessList);
    updater.commit();
  }

  @Override
  public Difficulty unsafeStoreSyncTotalDifficulties(
      final long parent, final Difficulty parentTotal, final long last) {
    checkArgument(last > parent, "block %s is not above block %s", last, parent);
    Hash parentHash = canonicalHeader(parent).getHash();
    Difficulty total = parentTotal;
    final BlockchainStorage.Updater updater = blockchainStorage.batchUpdater();
    try {
      for (long number = parent + 1; number <= last; number++) {
        final BlockHeader header = canonicalHeader(number);
        if (!header.getParentHash().equals(parentHash)) {
          throw new IllegalStateException(
              "block " + number + " does not follow the canonical chain");
        }
        total = total.add(header.getDifficulty());
        updater.putTotalDifficulty(header.getHash(), total);
        parentHash = header.getHash();
      }
    } catch (final RuntimeException e) {
      updater.rollback();
      throw e;
    }
    updater.commit();
    return total;
  }

  // not through getBlockHeader, whose cache millions of sync headers would flush
  private BlockHeader canonicalHeader(final long number) {
    return blockchainStorage
        .getBlockHash(number)
        .flatMap(blockchainStorage::getBlockHeader)
        .orElseThrow(() -> new IllegalStateException("no canonical header for block " + number));
  }

  @Override
  public void unsafeSetBodiesFrom(final long blockNumber) {
    // the bodies skipped the write-ahead log, so they are on disk before the record that they are
    blockchainStorage.flush();
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    updater.setBodiesFrom(blockNumber);
    updater.commit();
  }

  @Override
  public boolean isBlockStorageBehindOnWrites() {
    return blockchainStorage.isBehindOnWrites();
  }

  @Override
  public void unsafeSetSyncFloor(final long blockNumber) {
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    updater.setSyncFloor(blockNumber);
    updater.commit();
  }

  @Override
  public synchronized void unsafeSetChainHead(
      final BlockHeader blockHeader, final Difficulty totalDifficulty) {
    final int transactionCount = transactionCount(blockHeader);
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    updater.setChainHead(blockHeader.getBlockHash());
    updater.commit();
    publishChainHead(blockHeader, totalDifficulty, transactionCount);
  }

  // read before the commit, so that a body that cannot be read writes nothing
  private int transactionCount(final BlockHeader blockHeader) {
    return blockchainStorage
        .getBlockBody(blockHeader.getBlockHash())
        .map(body -> body.getTransactions().size())
        .orElse(0);
  }

  // once committed, as a failed commit leaves the stored chain head where it was
  private void publishChainHead(
      final BlockHeader blockHeader, final Difficulty totalDifficulty, final int transactionCount) {
    chainHeadTransactionCount = transactionCount;
    this.totalDifficulty = totalDifficulty;
    chainHeader = blockHeader;
  }

  @Override
  public Difficulty calculateTotalDifficulty(final BlockHeader blockHeader) {
    if (blockHeader.getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER) {
      return blockHeader.getDifficulty();
    }

    final Difficulty parentTotalDifficulty =
        blockchainStorage
            .getTotalDifficulty(blockHeader.getParentHash())
            .orElseThrow(
                () -> new IllegalStateException("Blockchain is missing total difficulty data."));
    return blockHeader.getDifficulty().add(parentTotalDifficulty);
  }

  /**
   * Calculates the total difficulty (TD) during the sync. This method calculates the TD relying on
   * the TD of the previous block being available. This method has to be called IN ORDER and is NOT
   * THREAD SAFE.
   *
   * @param blockHeader The block header of the block for which the total difficulty is needed.
   * @return The total difficulty
   */
  private Difficulty calculateTotalDifficultyForSyncing(final BlockHeader blockHeader) {
    if (blockHeader.getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER) {
      difficultyForSyncing = blockHeader.getDifficulty();
    } else if (difficultyForSyncing == null) {
      final Difficulty parentTotalDifficulty =
          blockchainStorage
              .getTotalDifficulty(blockHeader.getParentHash())
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "Blockchain is missing total difficulty data for block "
                              + (blockHeader.getNumber() - 1)
                              + ", block hash "
                              + blockHeader.getParentHash()
                              + "."));
      difficultyForSyncing = parentTotalDifficulty.add(blockHeader.getDifficulty());
    } else {
      difficultyForSyncing = difficultyForSyncing.add(blockHeader.getDifficulty());
    }
    return difficultyForSyncing;
  }

  private BlockAddedEvent updateCanonicalChainData(
      final Updater updater,
      final BlockWithReceipts blockWithReceipts,
      final boolean transactionIndexing) {

    final Block newBlock = blockWithReceipts.getBlock();
    final Hash chainHead = blockchainStorage.getChainHead().orElse(null);

    if (newBlock.getHeader().getNumber() != BlockHeader.GENESIS_BLOCK_NUMBER && chainHead == null) {
      throw new IllegalStateException("Blockchain is missing chain head.");
    }

    try {
      if (newBlock.getHeader().getParentHash().equals(chainHead) || chainHead == null) {
        return handleNewHead(updater, blockWithReceipts, transactionIndexing);
      } else if (blockChoiceRule.compare(newBlock.getHeader(), chainHeader) > 0) {
        // New block represents a chain reorganization
        return handleChainReorg(
            updater,
            blockWithReceipts,
            walkToCommonAncestor(blockWithReceipts.getHeader(), chainHeader));
      } else {
        // New block represents a fork
        return handleFork(updater, newBlock);
      }
    } catch (final NoSuchElementException e) {
      // Any Optional.get() calls in this block should be present, missing data means data
      // corruption or a bug.
      updater.rollback();
      throw new IllegalStateException("Blockchain is missing data that should be present.", e);
    }
  }

  private BlockAddedEvent handleStoreOnly(final BlockWithReceipts blockWithReceipts) {
    return BlockAddedEvent.createForStoredOnly(blockWithReceipts.getBlock());
  }

  private BlockAddedEvent handleNewHead(
      final Updater updater,
      final BlockWithReceipts blockWithReceipts,
      final boolean transactionIndexing) {
    // This block advances the chain, update the chain head
    final Hash newBlockHash = blockWithReceipts.getHash();

    updater.putBlockHash(blockWithReceipts.getNumber(), newBlockHash);
    updater.setChainHead(newBlockHash);
    if (transactionIndexing) {
      indexTransactionsForBlock(
          updater, newBlockHash, blockWithReceipts.getBlock().getBody().getTransactions());
    }
    gasUsedCounter.inc(blockWithReceipts.getHeader().getGasUsed());
    numberOfTransactionsCounter.inc(
        blockWithReceipts.getBlock().getBody().getTransactions().size());

    return BlockAddedEvent.createForHeadAdvancement(
        blockWithReceipts.getBlock(),
        LogWithMetadata.generate(
            blockWithReceipts.getBlock(), blockWithReceipts.getReceipts(), false),
        blockWithReceipts.getReceipts());
  }

  private BlockAddedEvent handleFork(final BlockchainStorage.Updater updater, final Block fork) {
    final Collection<Hash> forkHeads = blockchainStorage.getForkHeads();

    // Check to see if this block advances any existing fork.
    // This block will replace its parent
    forkHeads.stream()
        .filter(head -> head.equals(fork.getHeader().getParentHash()))
        .findAny()
        .ifPresent(forkHeads::remove);

    forkHeads.add(fork.getHash());

    updater.setForkHeads(forkHeads);
    return BlockAddedEvent.createForFork(fork);
  }

  private BlockAddedEvent handleChainReorg(
      final BlockchainStorage.Updater updater,
      final BlockWithReceipts newChainHeadWithReceipts,
      final ReorgBranches branches) {
    final BlockHeader oldChainHead = chainHeader;
    final BlockHeader newChainHead = newChainHeadWithReceipts.getHeader();

    // Update chain head
    updater.setChainHead(newChainHead.getHash());

    // a deep reorg moves too many transactions and logs to hold, and its old transactions are
    // rarely worth keeping, so they are not put back into the transaction pool and its logs are
    // read back from storage when the event is consumed
    final boolean deepReorg = branches.isDeep();

    // Unindex the old branch first: the transactions the new branch includes again are then
    // indexed again by the writes below
    final List<Transaction> removedTransactions = new ArrayList<>();
    final List<LogWithMetadata> removedLogsWithMetadata = new ArrayList<>();
    forEachBlockWithReceipts(
        branches.oldBranch(),
        null,
        !deepReorg,
        blockWithReceipts -> {
          if (blockWithReceipts.getNumber() > newChainHead.getNumber()) {
            updater.removeBlockHash(blockWithReceipts.getNumber());
          }
          final List<Transaction> transactions =
              blockWithReceipts.getBlock().getBody().getTransactions();
          clearIndexedTransactionsForBlock(updater, transactions, !deepReorg);
          if (!deepReorg) {
            removedTransactions.addAll(transactions);
            removedLogsWithMetadata.addAll(removedLogs(blockWithReceipts));
          }
        });

    // Index the new branch. Its senders are read by the sender-nonce index, and by the transaction
    // pool unless the reorg is deep
    final List<Transaction> addedTransactions = new ArrayList<>();
    final List<List<LogWithMetadata>> addedLogsByBlock = new ArrayList<>();
    forEachBlockWithReceipts(
        branches.newBranch(),
        newChainHeadWithReceipts,
        senderNonceIndexing || !deepReorg,
        blockWithReceipts -> {
          final Hash blockHash = blockWithReceipts.getHash();
          final List<Transaction> transactions =
              blockWithReceipts.getBlock().getBody().getTransactions();
          updater.putBlockHash(blockWithReceipts.getNumber(), blockHash);
          indexTransactionsForBlock(updater, blockHash, transactions);
          if (!deepReorg) {
            addedTransactions.addAll(transactions);
            addedLogsByBlock.add(addedLogs(blockWithReceipts));
          }
          if (blockWithReceipts.getNumber() > oldChainHead.getNumber()) {
            notifyChainReorgBlockAdded(blockWithReceipts);
          }
        });

    updateTrackedForks(updater, oldChainHead, newChainHead);
    maybeLogReorg(newChainHead, oldChainHead, branches.commonAncestor());

    if (deepReorg) {
      return deepChainReorgEvent(newChainHeadWithReceipts, branches);
    }

    // a transaction in both branches is not removed
    final Set<Hash> addedTransactionHashes = new HashSet<>();
    addedTransactions.forEach(tx -> addedTransactionHashes.add(tx.getHash()));
    removedTransactions.removeIf(tx -> addedTransactionHashes.contains(tx.getHash()));
    // the new branch was walked down, its logs are reported in chain order
    final List<LogWithMetadata> addedLogsWithMetadata =
        Lists.reverse(addedLogsByBlock).stream().flatMap(List::stream).toList();
    return BlockAddedEvent.createForChainReorg(
        newChainHeadWithReceipts.getBlock(),
        addedTransactions,
        removedTransactions,
        newChainHeadWithReceipts.getReceipts(),
        Stream.concat(removedLogsWithMetadata.stream(), addedLogsWithMetadata.stream()).toList(),
        branches.commonAncestor().getHash());
  }

  /**
   * Moves the chain head to a block a deep reorg away, committing a chunk of blocks at a time, so
   * no storage transaction holds the index changes of the whole reorg. Every commit leaves the
   * chain head at a block of the old or the new branch with the index consistent up to it.
   */
  private BlockAddedEvent rewindInChunks(
      final BlockWithReceipts newChainHeadWithReceipts, final ReorgBranches branches) {
    final BlockHeader oldChainHead = chainHeader;
    final BlockHeader newChainHead = newChainHeadWithReceipts.getHeader();

    // Unindex the old branch from its head down, the new branch indexes again the transactions
    // it includes too
    for (final List<BlockHeader> chunk : chunks(branches.oldBranch()).toList()) {
      commitChunk(
          updater -> {
            for (final BlockWithReceipts blockWithReceipts : loadInParallel(chunk, null, false)) {
              updater.removeBlockHash(blockWithReceipts.getNumber());
              clearIndexedTransactionsForBlock(
                  updater, blockWithReceipts.getBlock().getBody().getTransactions(), false);
            }
            return parentHeader(chunk.getLast());
          });
    }

    // Index the new branch from the common ancestor up
    for (final List<BlockHeader> chunk : chunks(Lists.reverse(branches.newBranch())).toList()) {
      commitChunk(
          updater -> {
            for (final BlockWithReceipts blockWithReceipts :
                loadInParallel(chunk, null, senderNonceIndexing)) {
              final Hash blockHash = blockWithReceipts.getHash();
              updater.putBlockHash(blockWithReceipts.getNumber(), blockHash);
              indexTransactionsForBlock(
                  updater, blockHash, blockWithReceipts.getBlock().getBody().getTransactions());
              if (blockWithReceipts.getNumber() > oldChainHead.getNumber()) {
                notifyChainReorgBlockAdded(blockWithReceipts);
              }
            }
            return chunk.getLast();
          });
    }

    commitChunk(
        updater -> {
          updateTrackedForks(updater, oldChainHead, newChainHead);
          return newChainHead;
        });
    maybeLogReorg(newChainHead, oldChainHead, branches.commonAncestor());
    return deepChainReorgEvent(newChainHeadWithReceipts, branches);
  }

  /**
   * Commits one chunk of a chunked reorg.
   *
   * @param chunk writes the chunk and returns the chain head it leaves
   */
  private void commitChunk(final Function<BlockchainStorage.Updater, BlockHeader> chunk) {
    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    try {
      final BlockHeader head = chunk.apply(updater);
      updater.setChainHead(head.getHash());
      updater.commit();
      updateCacheForNewCanonicalHead(
          new Block(head, blockchainStorage.getBlockBody(head.getHash()).get()),
          calculateTotalDifficulty(head));
    } catch (final NoSuchElementException e) {
      updater.rollback();
      throw new IllegalStateException("Blockchain is missing data that should be present.", e);
    }
  }

  private void updateTrackedForks(
      final BlockchainStorage.Updater updater,
      final BlockHeader oldChainHead,
      final BlockHeader newChainHead) {
    final Collection<Hash> forks = blockchainStorage.getForkHeads();
    // Old head is now a fork
    forks.add(oldChainHead.getHash());
    // Remove new chain head's parent if it was tracked as a fork
    final Optional<Hash> parentFork =
        forks.stream().filter(f -> f.equals(newChainHead.getParentHash())).findAny();
    parentFork.ifPresent(forks::remove);
    updater.setForkHeads(forks);
  }

  private BlockAddedEvent deepChainReorgEvent(
      final BlockWithReceipts newChainHeadWithReceipts, final ReorgBranches branches) {
    LOG.debug(
        "Not returning the transactions of a reorg deeper than {} blocks to the transaction pool",
        DEEP_REORG_BLOCKS);
    return BlockAddedEvent.createForDeepChainReorg(
        newChainHeadWithReceipts.getBlock(),
        newChainHeadWithReceipts.getReceipts(),
        () -> streamReorgLogs(branches.oldBranch(), branches.newBranch()),
        branches.commonAncestor().getHash());
  }

  /** The blocks of both branches of a reorg, from their heads down, and their common ancestor. */
  private record ReorgBranches(
      List<BlockHeader> newBranch, List<BlockHeader> oldBranch, BlockHeader commonAncestor) {
    boolean isDeep() {
      return Math.max(newBranch.size(), oldBranch.size()) > DEEP_REORG_BLOCKS;
    }
  }

  /** Walks both branches back to their common ancestor by header. */
  private ReorgBranches walkToCommonAncestor(
      final BlockHeader newChainHead, final BlockHeader oldChainHead) {
    final List<BlockHeader> newBranch = new ArrayList<>();
    final List<BlockHeader> oldBranch = new ArrayList<>();
    BlockHeader newBranchHeader = newChainHead;
    BlockHeader oldBranchHeader = oldChainHead;
    while (newBranchHeader.getNumber() > oldBranchHeader.getNumber()) {
      newBranch.add(newBranchHeader);
      newBranchHeader = parentHeader(newBranchHeader);
    }
    while (oldBranchHeader.getNumber() > newBranchHeader.getNumber()) {
      oldBranch.add(oldBranchHeader);
      oldBranchHeader = parentHeader(oldBranchHeader);
    }
    while (!oldBranchHeader.getHash().equals(newBranchHeader.getHash())) {
      newBranch.add(newBranchHeader);
      oldBranch.add(oldBranchHeader);
      newBranchHeader = parentHeader(newBranchHeader);
      oldBranchHeader = parentHeader(oldBranchHeader);
    }
    return new ReorgBranches(newBranch, oldBranch, newBranchHeader);
  }

  private BlockHeader parentHeader(final BlockHeader header) {
    return blockchainStorage.getBlockHeader(header.getParentHash()).get();
  }

  private static List<LogWithMetadata> removedLogs(final BlockWithReceipts blockWithReceipts) {
    return Lists.reverse(
        LogWithMetadata.generate(
            blockWithReceipts.getBlock(), blockWithReceipts.getReceipts(), true));
  }

  private static List<LogWithMetadata> addedLogs(final BlockWithReceipts blockWithReceipts) {
    return LogWithMetadata.generate(
        blockWithReceipts.getBlock(), blockWithReceipts.getReceipts(), false);
  }

  /** Streams the logs of a deep reorg in event order, loading a chunk of blocks at a time. */
  private Stream<LogWithMetadata> streamReorgLogs(
      final List<BlockHeader> oldBranch, final List<BlockHeader> newBranch) {
    return Stream.concat(
        chunks(oldBranch)
            .flatMap(chunk -> loadInParallel(chunk, null, false).stream())
            .flatMap(blockWithReceipts -> removedLogs(blockWithReceipts).stream()),
        chunks(Lists.reverse(newBranch))
            .flatMap(chunk -> loadInParallel(chunk, null, false).stream())
            .flatMap(blockWithReceipts -> addedLogs(blockWithReceipts).stream()));
  }

  /**
   * Runs an action on the blocks of a branch in order. Decoding the blocks and receipts of a deep
   * reorg, and recovering the senders the transaction index needs, dominate its cost, so the blocks
   * are loaded in parallel, a chunk at a time to bound memory.
   *
   * @param branchHeaders the headers of the branch, in the order to run the action on
   * @param branchHead the first block of the branch if it is not stored yet, or null
   * @param recoverSenders whether the senders of the transactions are read, by the transaction
   *     index or the transaction pool
   */
  private void forEachBlockWithReceipts(
      final List<BlockHeader> branchHeaders,
      final BlockWithReceipts branchHead,
      final boolean recoverSenders,
      final Consumer<BlockWithReceipts> action) {
    chunks(branchHeaders)
        .forEach(chunk -> loadInParallel(chunk, branchHead, recoverSenders).forEach(action));
  }

  private static Stream<List<BlockHeader>> chunks(final List<BlockHeader> headers) {
    return IntStream.iterate(
            0, start -> start < headers.size(), start -> start + REORG_BLOCKS_LOADED_AT_ONCE)
        .mapToObj(
            start ->
                headers.subList(
                    start, Math.min(start + REORG_BLOCKS_LOADED_AT_ONCE, headers.size())));
  }

  private List<BlockWithReceipts> loadInParallel(
      final List<BlockHeader> headers,
      final BlockWithReceipts notStoredYet,
      final boolean recoverSenders) {
    return headers.parallelStream()
        .map(
            header -> {
              final BlockWithReceipts blockWithReceipts =
                  notStoredYet != null && header.getHash().equals(notStoredYet.getHash())
                      ? notStoredYet
                      : getBlockWithReceipts(header).get();
              if (recoverSenders) {
                blockWithReceipts
                    .getBlock()
                    .getBody()
                    .getTransactions()
                    .forEach(Transaction::getSender);
              }
              return blockWithReceipts;
            })
        .toList();
  }

  private void maybeLogReorg(
      final BlockHeader newChainHead,
      final BlockHeader oldChainHead,
      final BlockHeader commonAncestor) {
    if ((newChainHead.getNumber() - commonAncestor.getNumber() > reorgLoggingThreshold
            || oldChainHead.getNumber() - commonAncestor.getNumber() > reorgLoggingThreshold)
        && LOG.isWarnEnabled()) {
      LOG.warn(
          "Chain Reorganization +{} new / -{} old\n{}",
          newChainHead.getNumber() - commonAncestor.getNumber(),
          oldChainHead.getNumber() - commonAncestor.getNumber(),
          Streams.zip(
                  Stream.of("Old", "New", "Ancestor"),
                  Stream.of(oldChainHead, newChainHead, commonAncestor)
                      .map(
                          header ->
                              String.format(
                                  "hash: %s, height: %s", header.getHash(), header.getNumber())),
                  (label, values) -> String.format("%10s - %s", label, values))
              .collect(joining("\n")));
    }
  }

  @Override
  public boolean rewindToBlock(final long blockNumber) {
    return blockchainStorage.getBlockHash(blockNumber).map(this::rewindToBlock).orElse(false);
  }

  @Override
  public boolean rewindToBlock(final Hash blockHash) {
    final BlockWithReceipts blockWithReceipts;
    final ReorgBranches branches;
    try {
      final BlockHeader oldBlockHeader = blockchainStorage.getBlockHeader(blockHash).get();
      blockWithReceipts = getBlockWithReceipts(oldBlockHeader).get();
      branches = walkToCommonAncestor(oldBlockHeader, chainHeader);
    } catch (final NoSuchElementException e) {
      throw new IllegalStateException("Blockchain is missing data that should be present.", e);
    }

    if (branches.isDeep()) {
      final BlockAddedEvent reorgEvent = rewindInChunks(blockWithReceipts, branches);
      blockAddedObservers.forEach(o -> o.onBlockAdded(reorgEvent));
      return true;
    }

    final BlockchainStorage.Updater updater = blockchainStorage.updater();
    try {
      final Block block = blockWithReceipts.getBlock();
      var reorgEvent = handleChainReorg(updater, blockWithReceipts, branches);
      updater.commit();
      blockAddedObservers.forEach(o -> o.onBlockAdded(reorgEvent));

      updateCacheForNewCanonicalHead(block, calculateTotalDifficulty(block.getHeader()));
      return true;
    } catch (final NoSuchElementException e) {
      // Any Optional.get() calls in this block should be present, missing data means data
      // corruption or a bug.
      updater.rollback();
      throw new IllegalStateException("Blockchain is missing data that should be present.", e);
    }
  }

  @Override
  public boolean forwardToBlock(final BlockHeader blockHeader) {
    checkArgument(
        chainHeader.getHash().equals(blockHeader.getParentHash()),
        "Supplied block header is not a child of the current chain head.");

    final BlockchainStorage.Updater updater = blockchainStorage.updater();

    try {
      final BlockWithReceipts blockWithReceipts = getBlockWithReceipts(blockHeader).get();

      BlockAddedEvent newHeadEvent = handleNewHead(updater, blockWithReceipts, true);
      final Difficulty totalDifficulty = calculateTotalDifficulty(blockHeader);
      updater.commit();
      // once committed, so that a reader that sees the new head can also read its block by hash
      updateCacheForNewCanonicalHead(blockWithReceipts.getBlock(), totalDifficulty);
      blockAddedObservers.forEach(observer -> observer.onBlockAdded(newHeadEvent));
      return true;
    } catch (final NoSuchElementException e) {
      // Any Optional.get() calls in this block should be present, missing data means data
      // corruption or a bug.
      updater.rollback();
      throw new IllegalStateException("Blockchain is missing data that should be present.", e);
    }
  }

  @Override
  public void setFinalized(final Hash blockHash) {
    final var updater = blockchainStorage.updater();
    updater.setFinalized(blockHash);
    updater.commit();
  }

  @Override
  public void setSafeBlock(final Hash blockHash) {
    final var updater = blockchainStorage.updater();
    updater.setSafeBlock(blockHash);
    updater.commit();
  }

  private long getFinalizedBlockNumber() {
    return this.getFinalized().flatMap(this::getBlockHeader).map(BlockHeader::getNumber).orElse(0L);
  }

  private long getSafeBlockNumber() {
    return this.getSafeBlock().flatMap(this::getBlockHeader).map(BlockHeader::getNumber).orElse(0L);
  }

  @Override
  public void putInclusionListStatus(
      final Hash blockHash, final InclusionListStatus inclusionListStatus) {
    final var updater = blockchainStorage.updater();
    updater.putInclusionListStatus(blockHash, inclusionListStatus);
    updater.commit();
    inclusionListStatusCache.ifPresent(cache -> cache.put(blockHash, inclusionListStatus));
  }

  @Override
  public Optional<InclusionListStatus> getInclusionListStatus(final Hash blockHash) {
    return getCached(
        inclusionListStatusCache, blockHash, blockchainStorage::getInclusionListStatus);
  }

  private void updateCacheForNewCanonicalHead(final Block block, final Difficulty uInt256) {
    chainHeader = block.getHeader();
    totalDifficulty = uInt256;
    chainHeadTransactionCount = block.getBody().getTransactions().size();
  }

  private void indexTransactionsForBlock(
      final BlockchainStorage.Updater updater,
      final Hash blockHash,
      final List<Transaction> transactions) {
    for (int index = 0; index < transactions.size(); index++) {
      final Transaction tx = transactions.get(index);
      final TransactionLocation loc = new TransactionLocation(blockHash, index);
      updater.putTransactionLocation(tx.getHash(), loc);
      if (senderNonceIndexing) {
        updater.putTransactionHashBySenderAndNonce(tx.getSender(), tx.getNonce(), tx.getHash());
      }
    }
  }

  // Used during sync where only tx hashes are available (no decoded Transaction objects).
  // Indexes txHash→location only; sender+nonce index is not populated for this path.
  private static void indexTransactionHashesForBlock(
      final BlockchainStorage.Updater updater, final Hash blockHash, final List<Hash> txsHashes) {
    for (int index = 0; index < txsHashes.size(); index++) {
      final TransactionLocation loc = new TransactionLocation(blockHash, index);
      updater.putTransactionLocation(txsHashes.get(index), loc);
    }
  }

  /**
   * Removes the index entries of transactions no longer on the chain.
   *
   * @param removeSenderNonceEntries false to keep the sender-nonce entries, which are only resolved
   *     through the location index and so find nothing once it is removed: a deep reorg keeps them
   *     rather than recovering the sender of every transaction it removes
   */
  private void clearIndexedTransactionsForBlock(
      final BlockchainStorage.Updater updater,
      final List<Transaction> txs,
      final boolean removeSenderNonceEntries) {
    for (final Transaction tx : txs) {
      updater.removeTransactionLocation(tx.getHash());
      if (senderNonceIndexing && removeSenderNonceEntries) {
        updater.removeTransactionHashBySenderAndNonce(tx.getSender(), tx.getNonce());
      }
    }
  }

  @VisibleForTesting
  Set<Hash> getForks() {
    return new HashSet<>(blockchainStorage.getForkHeads());
  }

  private void setGenesis(final Block genesisBlock, final String dataDirectory) {
    checkArgument(
        genesisBlock.getHeader().getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER,
        "Invalid genesis block.");
    final Optional<Hash> maybeHead = blockchainStorage.getChainHead();
    if (maybeHead.isEmpty()) {
      // Initialize blockchain store with genesis block.
      final BlockchainStorage.Updater updater = blockchainStorage.updater();
      final Hash hash = genesisBlock.getHash();
      updater.putBlockHeader(hash, genesisBlock.getHeader());
      updater.putBlockBody(hash, genesisBlock.getBody());
      updater.putTransactionReceipts(hash, emptyList());
      updater.putTotalDifficulty(hash, calculateTotalDifficulty(genesisBlock.getHeader()));
      updater.putBlockHash(genesisBlock.getHeader().getNumber(), hash);
      updater.setChainHead(hash);
      updater.commit();
    } else {
      // Verify genesis block is consistent with stored blockchain.
      final Optional<Hash> genesisHash = getBlockHashByNumber(BlockHeader.GENESIS_BLOCK_NUMBER);
      if (genesisHash.isEmpty()) {
        throw new IllegalStateException("Blockchain is missing genesis block data.");
      }
      if (!genesisHash.get().equals(genesisBlock.getHash())) {
        throw new InvalidConfigurationException(
            "Supplied genesis block does not match chain data stored in "
                + dataDirectory
                + "\n"
                + "Please specify a different data directory with --data-path, specify the original genesis file with "
                + "--genesis-file or supply a testnet/mainnet option with --network.");
      }
    }
  }

  private boolean blockIsAlreadyTracked(final BlockHeader header) {
    if (header.getParentHash().equals(chainHeader.getHash())) {
      // If this block builds on our chain head it would have a higher TD and be the chain head
      // but since it isn't we mustn't have imported it yet.
      // Saves a db read for the most common case
      return false;
    }
    return blockchainStorage.getBlockHeader(header.getHash()).isPresent();
  }

  private boolean blockIsConnected(final Block block) {
    return blockchainStorage.getBlockHeader(block.getHeader().getParentHash()).isPresent();
  }

  private Optional<BlockWithReceipts> getBlockWithReceipts(final BlockHeader blockHeader) {
    return getBlockBody(blockHeader.getHash())
        .map(body -> new Block(blockHeader, body))
        .flatMap(
            block ->
                getTxReceipts(blockHeader.getHash())
                    .map(receipts -> new BlockWithReceipts(block, receipts)));
  }

  @Override
  public long observeBlockAdded(final BlockAddedObserver observer) {
    checkNotNull(observer);
    return blockAddedObservers.subscribe(observer);
  }

  @Override
  public void removeAllBlockAddedObservers() {
    blockAddedObservers.unsubscribeAll();
  }

  @Override
  public boolean removeObserver(final long observerId) {
    return blockAddedObservers.unsubscribe(observerId);
  }

  @Override
  public long observeChainReorg(final ChainReorgObserver observer) {
    checkNotNull(observer);
    return blockReorgObservers.subscribe(observer);
  }

  @Override
  public boolean removeChainReorgObserver(final long observerId) {
    return blockReorgObservers.unsubscribe(observerId);
  }

  @VisibleForTesting
  int observerCount() {
    return blockAddedObservers.getSubscriberCount();
  }

  private void notifyChainReorgBlockAdded(final BlockWithReceipts blockWithReceipts) {
    blockReorgObservers.forEach(observer -> observer.onBlockAdded(blockWithReceipts, this));
  }

  public Optional<Cache<Hash, BlockHeader>> getBlockHeadersCache() {
    return blockHeadersCache;
  }

  public Optional<Cache<Hash, BlockBody>> getBlockBodiesCache() {
    return blockBodiesCache;
  }

  public Optional<Cache<Hash, List<TransactionReceipt>>> getTransactionReceiptsCache() {
    return transactionReceiptsCache;
  }

  public Optional<Cache<Hash, Bytes>> getBlockAccessListCache() {
    return blockAccessListCache;
  }

  /**
   * Performs a binary search to find the first existing block number in the blockchain. This method
   * starts the search from {@code lowest}, at least block number 1, as the genesis block (block 0)
   * is assumed to always exist. It uses the chain head block number as the upper limit for the
   * search.
   *
   * <p>The search involves checking the presence of blocks by their numbers, narrowing down the
   * range until the first existing block is identified. If a block is found, its number is returned
   * wrapped in an {@code Optional}. If no block is found, an empty {@code Optional} is returned.
   *
   * @param lowest the block number to start the search from
   * @return an {@code Optional<Long>} containing the number of the first existing block, or {@code
   *     Optional.empty()} if no block is found.
   */
  private Optional<Long> getFirstNonGenesisBlockNumber(final long lowest) {
    long low = lowest;
    long high = getChainHeadBlockNumber();
    // a sync records bodies above the chain head before it moves the head up to them
    if (low > high) {
      return Optional.empty();
    }
    while (low < high) {
      long mid = (low + high) / 2;
      if (getBlockByNumber(mid).isPresent()) {
        high = mid;
      } else {
        low = mid + 1;
      }
    }
    return getBlockByNumber(low)
        .map(
            earliestBlock -> {
              // if the earliestBlock's parent is genesis, we have the whole chain, return the
              // genesis number
              if (earliestBlock.getHeader().getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER + 1) {
                return BlockHeader.GENESIS_BLOCK_NUMBER;
              }
              return earliestBlock.getHeader().getNumber();
            });
  }
}
