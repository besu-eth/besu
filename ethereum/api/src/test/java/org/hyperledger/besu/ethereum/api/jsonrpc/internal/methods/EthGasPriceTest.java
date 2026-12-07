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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.LogsBloomFilter;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.ApiConfiguration;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.chain.BlockAddedObserver;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class EthGasPriceTest {
  private static final String JSON_RPC_VERSION = "2.0";
  private static final String ETH_METHOD = "eth_gasPrice";
  private static final long DEFAULT_BLOCK_GAS_LIMIT = 100_000;
  private static final long DEFAULT_BLOCK_GAS_USED = 21_000;
  private static final Wei DEFAULT_MIN_GAS_PRICE = Wei.of(1_000);
  private static final Wei DEFAULT_BASE_FEE = Wei.of(100_000);

  @Mock private ProtocolSchedule protocolSchedule;
  @Mock private Blockchain blockchain;
  private EthGasPrice method;
  private MiningConfiguration miningConfiguration;

  @BeforeEach
  public void setUp() {
    ApiConfiguration apiConfig = createDefaultApiConfiguration();
    miningConfiguration =
        MiningConfiguration.newDefault().setMinTransactionGasPrice(DEFAULT_MIN_GAS_PRICE);
    method = createEthGasPriceMethod(apiConfig);
  }

  @Test
  public void returnsCorrectMethodName() {
    assertThat(method.getName()).isEqualTo(ETH_METHOD);
  }

  @Test
  public void shouldReturnMinValueWhenNoTransactionsExist() {
    final JsonRpcRequestContext request = requestWithParams();
    final String expectedWei = "0x4d2"; // minGasPrice > nextBlockBaseFee
    miningConfiguration.setMinTransactionGasPrice(Wei.fromHexString(expectedWei));
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), expectedWei);

    mockBaseFeeMarket();

    mockBlockchain(1000, 0);

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);

    verify(blockchain).getChainHeadHeader();
    verify(blockchain, times(100)).getBlockBody(any(Hash.class));
  }

  @Test
  public void shouldReturnLowerBoundWhenFeeOracleSnapshotCannotLoadFullWindow() {
    final JsonRpcRequestContext request = requestWithParams();
    final String expectedWei = "0x4d2"; // minGasPrice > nextBlockBaseFee
    miningConfiguration.setMinTransactionGasPrice(Wei.fromHexString(expectedWei));
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), expectedWei);

    mockBaseFeeMarket();
    mockBlockchain(1000, 1);
    when(blockchain.getBlockBody(any(Hash.class))).thenReturn(Optional.empty());

    final JsonRpcResponse actualResponse = method.response(request);

    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);
    verify(blockchain).getChainHeadHeader();
    // The head's body is missing, so no further block is read.
    verify(blockchain).getBlockBody(any(Hash.class));
  }

  @Test
  public void shouldReturnBaseFeeAsMinValueOnGenesis() {
    final JsonRpcRequestContext request = requestWithParams();
    final String expectedWei =
        DEFAULT_BASE_FEE.toShortHexString(); // nextBlockBaseFee > minGasPrice
    miningConfiguration.setMinTransactionGasPrice(Wei.fromHexString(expectedWei));
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), expectedWei);

    mockBaseFeeMarket();

    mockBlockchain(0, 0);

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);

    verify(blockchain).getChainHeadHeader();
  }

  @Test
  public void shouldReturnMedianWhenTransactionsExist() {
    final JsonRpcRequestContext request = requestWithParams();
    final String expectedWei = "0x911c70"; // 9.51 mwei, gas prices are 9.01-10 mwei.
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), expectedWei);

    mockBaseFeeMarket();

    mockBlockchain(1000L, 1);

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);

    verify(blockchain).getChainHeadHeader();
    verify(blockchain, times(100)).getBlockBody(any(Hash.class));
  }

  @Test
  public void newHeadReadsOnlyTheBodyOfTheBlockEnteringTheWindow() {
    mockBaseFeeMarket();
    final Map<Long, Block> blocks = mockBlockchain(1001L, 1);
    when(blockchain.getChainHeadHeader()).thenReturn(blocks.get(1000L).getHeader());
    method.response(requestWithParams());

    when(blockchain.getChainHeadHeader()).thenReturn(blocks.get(1001L).getHeader());
    final JsonRpcRequestContext request = requestWithParams();
    final JsonRpcResponse actualResponse = method.response(request);

    // 9.52 mwei, gas prices are 9.02-10.01 mwei.
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), "0x914380");
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);
    verify(blockchain).getBlockBody(blocks.get(1001L).getHash());
    verify(blockchain).getBlockBody(blocks.get(1000L).getHash());
    verify(blockchain, times(101)).getBlockBody(any(Hash.class));
    // Only the first head reads the headers of its window (plus 2 parent lookups for
    // EIP-8198 spacing).
    verify(blockchain, times(101)).getBlockHeader(any(Hash.class));
  }

  @Test
  public void newHeadsArePrecomputedOnlyWhileTheOracleIsCalled() {
    mockBaseFeeMarket();
    final Map<Long, Block> blocks = mockBlockchain(1003L, 1);
    method =
        createEthGasPriceMethod(
            createDefaultApiConfiguration(), Optional.of(new DeterministicEthScheduler()));
    final ArgumentCaptor<BlockAddedObserver> observer =
        ArgumentCaptor.forClass(BlockAddedObserver.class);
    verify(blockchain).observeBlockAdded(observer.capture());

    advanceHead(observer.getValue(), blocks.get(1000L));
    verify(blockchain, never()).getBlockBody(any(Hash.class));

    method.response(requestWithParams());
    verify(blockchain, times(100)).getBlockBody(any(Hash.class));

    advanceHead(observer.getValue(), blocks.get(1001L));
    verify(blockchain).getBlockBody(blocks.get(1001L).getHash());
    final JsonRpcRequestContext request = requestWithParams();
    // 9.52 mwei, gas prices are 9.02-10.01 mwei.
    assertThat(method.response(request))
        .usingRecursiveComparison()
        .isEqualTo(new JsonRpcSuccessResponse(request.getRequest().getId(), "0x914380"));
    verify(blockchain, times(101)).getBlockBody(any(Hash.class));

    advanceHead(observer.getValue(), blocks.get(1002L));
    verify(blockchain).getBlockBody(blocks.get(1002L).getHash());

    // Not called at head 1002, so head 1003 is computed on request.
    advanceHead(observer.getValue(), blocks.get(1003L));
    verify(blockchain, never()).getBlockBody(blocks.get(1003L).getHash());
    method.response(requestWithParams());
    verify(blockchain).getBlockBody(blocks.get(1003L).getHash());
    verify(blockchain, times(103)).getBlockBody(any(Hash.class));
  }

  @Test
  public void forkBlockDoesNotClearTheCallForTheNextHead() {
    mockBaseFeeMarket();
    final Map<Long, Block> blocks = mockBlockchain(1001L, 1);
    method =
        createEthGasPriceMethod(
            createDefaultApiConfiguration(), Optional.of(new DeterministicEthScheduler()));
    final ArgumentCaptor<BlockAddedObserver> observer =
        ArgumentCaptor.forClass(BlockAddedObserver.class);
    verify(blockchain).observeBlockAdded(observer.capture());
    advanceHead(observer.getValue(), blocks.get(1000L));
    method.response(requestWithParams());

    final Block fork = createFakeBlock(blocks.get(999L).getHash(), 1000L, 2, DEFAULT_BASE_FEE);
    observer.getValue().onBlockAdded(BlockAddedEvent.createForFork(fork));
    verify(blockchain, never()).getBlockBody(fork.getHash());

    advanceHead(observer.getValue(), blocks.get(1001L));
    verify(blockchain).getBlockBody(blocks.get(1001L).getHash());
  }

  @Test
  public void headsAddedBeforeThePrecomputeRunsArePrecomputed() {
    mockBaseFeeMarket();
    final Map<Long, Block> blocks = mockBlockchain(1002L, 1);
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    scheduler.disableAutoRun();
    method = createEthGasPriceMethod(createDefaultApiConfiguration(), Optional.of(scheduler));
    final ArgumentCaptor<BlockAddedObserver> observer =
        ArgumentCaptor.forClass(BlockAddedObserver.class);
    verify(blockchain).observeBlockAdded(observer.capture());
    advanceHead(observer.getValue(), blocks.get(1000L));
    method.response(requestWithParams());

    advanceHead(observer.getValue(), blocks.get(1001L));
    advanceHead(observer.getValue(), blocks.get(1002L));
    scheduler.runPendingFutures();

    verify(blockchain).getBlockBody(blocks.get(1001L).getHash());
    verify(blockchain).getBlockBody(blocks.get(1002L).getHash());
    verify(blockchain, times(102)).getBlockBody(any(Hash.class));
    method.response(requestWithParams());
    verify(blockchain, times(102)).getBlockBody(any(Hash.class));
  }

  @Test
  public void whenGasPriceBlocksIsZeroNewHeadsAreNotObserved() {
    createEthGasPriceMethod(
        ImmutableApiConfiguration.builder().gasPriceBlocks(0L).build(),
        Optional.of(new DeterministicEthScheduler()));

    verify(blockchain, never()).observeBlockAdded(any());
  }

  @Test
  public void shortChainQueriesAllBlocks() {
    final JsonRpcRequestContext request = requestWithParams();
    final String expectedWei = "0x64190"; // 410 kwei
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), expectedWei);

    mockBaseFeeMarket();

    mockBlockchain(80L, 1);

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);

    verify(blockchain).getChainHeadHeader();
    // Short-chain window: chainHead=80 with default getGasPriceBlocks=100 means startBlock=0,
    // so the window covers all 81 blocks (genesis through head).
    verify(blockchain, times(81)).getBlockBody(any(Hash.class));
  }

  /**
   * Test to verify that the method returns the lower bound gas price when the lower bound parameter
   * is present.
   */
  @Test
  public void shouldReturnLimitedPriceWhenLowerBoundIsPresent() {
    long expectedGasPrice = 31_841 * 2;
    long lowerBoundCoefficient = 200;
    verifyGasPriceLimit(lowerBoundCoefficient, null, expectedGasPrice);
  }

  /**
   * Test to verify that the method returns the upper bound gas price when the upper bound parameter
   * is present.
   */
  @Test
  public void shouldReturnLimitedPriceWhenUpperBoundIsPresent() {
    long expectedGasPrice = (long) (31_841 * 1.5);
    long upperBoundCoefficient = 150;
    verifyGasPriceLimit(null, upperBoundCoefficient, expectedGasPrice);
  }

  /**
   * Test to verify that the method returns the actual gas price when the gas price is within the
   * bound range.
   */
  @Test
  public void shouldReturnActualGasPriceWhenWithinBoundRange() {
    long gasPrice = 60_000;
    long lowerBoundCoefficient = 120;
    long upperBoundCoefficient = 200;
    verifyGasPriceLimit(lowerBoundCoefficient, upperBoundCoefficient, gasPrice);
  }

  @Test
  public void whenGasPriceBlocksIsZeroReturnLowerBoundWithoutReadingHistoricalBlocks() {
    mockBaseFeeMarket();

    // Only stub chain head header — getChainHeadBlock and getBlockByNumber must never be called
    final Block chainHeadBlock = createFakeBlock(Hash.ZERO, 1000L, 1, DEFAULT_BASE_FEE);
    when(blockchain.getChainHeadHeader()).thenReturn(chainHeadBlock.getHeader());

    method =
        createEthGasPriceMethod(ImmutableApiConfiguration.builder().gasPriceBlocks(0L).build());

    final JsonRpcRequestContext request = requestWithParams();
    // gasPriceBlocks=0 → no historical blocks are read; returns gasPriceLowerBound() directly.
    // nextBlockBaseFee = DEFAULT_BASE_FEE − EIP-1559 delta(gasUsed=21_000, gasLimit=100_000) =
    // 92_750
    // lowerBound = max(nextBlockBaseFee=92_750, DEFAULT_MIN_GAS_PRICE=1_000) = 92_750
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), Wei.of(92_750).toShortHexString());

    final JsonRpcResponse actualResponse = method.response(request);

    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);
    verify(blockchain).getChainHeadHeader();
    verify(blockchain).getBlockHeader(chainHeadBlock.getHeader().getParentHash());
    verify(blockchain, never()).getChainHeadBlock();
    verify(blockchain, never()).getBlockByNumber(anyLong());
    verifyNoMoreInteractions(blockchain);
  }

  @Test
  public void whenGasPriceBlocksIsZeroAndMinGasPriceIsZeroReturnZero() {
    miningConfiguration.setMinTransactionGasPrice(Wei.ZERO);
    mockGasPriceMarket();

    when(blockchain.getChainHeadHeader())
        .thenReturn(createFakeBlock(Hash.ZERO, 0, 0, null).getHeader());

    final var methodWithZeroBlocks =
        createEthGasPriceMethod(ImmutableApiConfiguration.builder().gasPriceBlocks(0L).build());

    final JsonRpcRequestContext request = requestWithParams();
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(request.getRequest().getId(), Wei.ZERO.toShortHexString());

    assertThat(methodWithZeroBlocks.response(request))
        .usingRecursiveComparison()
        .isEqualTo(expectedResponse);
    verify(blockchain).getChainHeadHeader();
    verify(blockchain, never()).getChainHeadBlock();
    verify(blockchain, never()).getBlockByNumber(anyLong());
    verifyNoMoreInteractions(blockchain);
  }

  private static Stream<Arguments> ethGasPriceAtGenesis() {
    return Stream.of(
        // base fee > min gas price
        Arguments.of(
            DEFAULT_MIN_GAS_PRICE.divide(2),
            Optional.of(DEFAULT_MIN_GAS_PRICE),
            DEFAULT_MIN_GAS_PRICE.subtract(
                DEFAULT_MIN_GAS_PRICE
                    .multiply(125)
                    .divide(1000)) // expect base fee for the 1st block
            ),
        // base fee < min gas price
        Arguments.of(
            DEFAULT_BASE_FEE.multiply(2),
            Optional.of(DEFAULT_BASE_FEE),
            DEFAULT_BASE_FEE.multiply(2)) // expect min gas price value
        ,

        // no base fee market
        Arguments.of(
            DEFAULT_MIN_GAS_PRICE,
            Optional.empty(),
            DEFAULT_MIN_GAS_PRICE // expect min gas price value
            ));
  }

  @ParameterizedTest
  @MethodSource("ethGasPriceAtGenesis")
  public void ethGasPriceAtGenesis(
      final Wei minGasPrice, final Optional<Wei> maybeGenesisBaseFee, final Wei expectedGasPrice) {
    miningConfiguration.setMinTransactionGasPrice(minGasPrice);

    if (maybeGenesisBaseFee.isPresent()) {
      mockBaseFeeMarket();
      mockBlockchain(maybeGenesisBaseFee.get(), 0, 0);
    } else {
      mockGasPriceMarket();
      mockBlockchain(null, 0, 0);
    }

    final JsonRpcRequestContext request = requestWithParams();
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(
            request.getRequest().getId(), expectedGasPrice.toShortHexString());

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);

    verify(blockchain).getChainHeadHeader();
  }

  /**
   * Helper method to verify the gas price limit.
   *
   * @param lowerBoundCoefficient The lower bound of the gas price.
   * @param upperBoundCoefficient The upper bound of the gas price.
   * @param expectedGasPrice The expected gas price.
   */
  private void verifyGasPriceLimit(
      final Long lowerBoundCoefficient,
      final Long upperBoundCoefficient,
      final long expectedGasPrice) {
    miningConfiguration.setMinTransactionGasPrice(Wei.of(100));

    mockBaseFeeMarket();

    var apiConfig =
        createApiConfiguration(
            Optional.ofNullable(lowerBoundCoefficient), Optional.ofNullable(upperBoundCoefficient));
    method = createEthGasPriceMethod(apiConfig);

    final JsonRpcRequestContext request = requestWithParams();
    final JsonRpcResponse expectedResponse =
        new JsonRpcSuccessResponse(
            request.getRequest().getId(), Wei.of(expectedGasPrice).toShortHexString());

    final var chainHeadBlockNumber = 10L;
    mockBlockchain(chainHeadBlockNumber, 1);

    final JsonRpcResponse actualResponse = method.response(request);
    assertThat(actualResponse).usingRecursiveComparison().isEqualTo(expectedResponse);
  }

  private void mockBaseFeeMarket() {
    mockFeeMarket(FeeMarket.london(0));
  }

  private void mockGasPriceMarket() {
    mockFeeMarket(FeeMarket.legacy());
  }

  private void mockFeeMarket(final FeeMarket feeMarket) {
    final var protocolSpec = mock(ProtocolSpec.class);
    when(protocolSpec.getFeeMarket()).thenReturn(feeMarket);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(protocolSpec);
  }

  private Map<Long, Block> mockBlockchain(final long chainHeadBlockNumber, final int txsNum) {
    return mockBlockchain(DEFAULT_BASE_FEE, chainHeadBlockNumber, txsNum);
  }

  private Map<Long, Block> mockBlockchain(
      final Wei genesisBaseFee, final long chainHeadBlockNumber, final int txsNum) {
    final var blocksByNumber = new HashMap<Long, Block>();
    final var blocksByHash = new HashMap<Hash, Block>();

    final var genesisBlock = createFakeBlock(Hash.ZERO, 0, 0, genesisBaseFee);
    blocksByNumber.put(0L, genesisBlock);
    blocksByHash.put(genesisBlock.getHash(), genesisBlock);

    final var baseFeeMarket = FeeMarket.cancunDefault(0, Optional.empty());

    var baseFee = genesisBaseFee;
    for (long i = 1; i <= chainHeadBlockNumber; i++) {
      final var parentHeader = blocksByNumber.get(i - 1).getHeader();
      baseFee =
          baseFeeMarket.computeBaseFee(
              i,
              parentHeader.getBaseFee().get(),
              parentHeader.getGasUsed(),
              parentHeader.getGasLimit());
      final var block = createFakeBlock(parentHeader.getHash(), i, txsNum, baseFee);
      blocksByNumber.put(i, block);
      blocksByHash.put(block.getHash(), block);
    }

    final Block chainHeadBlock = blocksByNumber.get(chainHeadBlockNumber);
    lenient().when(blockchain.getChainHeadHeader()).thenReturn(chainHeadBlock.getHeader());
    // The fee oracle window walks back from the head by parent hash.
    lenient()
        .when(blockchain.getBlockHeader(any(Hash.class)))
        .thenAnswer(
            invocation ->
                Optional.ofNullable(blocksByHash.get(invocation.getArgument(0, Hash.class)))
                    .map(Block::getHeader));
    lenient()
        .when(blockchain.getBlockBody(any(Hash.class)))
        .thenAnswer(
            invocation -> {
              final Hash hash = invocation.getArgument(0, Hash.class);
              return Optional.ofNullable(blocksByHash.get(hash)).map(Block::getBody);
            });
    return blocksByNumber;
  }

  private Block createFakeBlock(
      final Hash parentHash, final long height, final int txsNum, final Wei baseFee) {
    return createFakeBlock(
        parentHash,
        height,
        txsNum,
        baseFee,
        DEFAULT_BLOCK_GAS_LIMIT,
        DEFAULT_BLOCK_GAS_USED * txsNum);
  }

  private Block createFakeBlock(
      final Hash parentHash,
      final long height,
      final int txsNum,
      final Wei baseFee,
      final long gasLimit,
      final long gasUsed) {
    return new Block(
        new BlockHeader(
            parentHash,
            Hash.EMPTY_TRIE_HASH,
            Address.ZERO,
            Hash.EMPTY_TRIE_HASH,
            Hash.EMPTY_TRIE_HASH,
            Hash.EMPTY_TRIE_HASH,
            LogsBloomFilter.builder().build(),
            Difficulty.ONE,
            height,
            gasLimit,
            gasUsed,
            0,
            Bytes.EMPTY,
            baseFee,
            Bytes32.wrap(Hash.EMPTY.getBytes()),
            0,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            new MainnetBlockHeaderFunctions()),
        new BlockBody(
            IntStream.range(0, txsNum)
                .mapToObj(
                    i ->
                        new Transaction.Builder()
                            .nonce(i)
                            .gasPrice(Wei.of(height * 10_000L))
                            .gasLimit(gasUsed)
                            .value(Wei.ZERO)
                            .build())
                .toList(),
            List.of()));
  }

  private JsonRpcRequestContext requestWithParams(final Object... params) {
    return new JsonRpcRequestContext(new JsonRpcRequest(JSON_RPC_VERSION, ETH_METHOD, params));
  }

  private ApiConfiguration createDefaultApiConfiguration() {
    return createApiConfiguration(Optional.empty(), Optional.empty());
  }

  private ApiConfiguration createApiConfiguration(
      final Optional<Long> lowerBoundCoefficient, final Optional<Long> upperBoundCoefficient) {
    ImmutableApiConfiguration.Builder builder = ImmutableApiConfiguration.builder();

    lowerBoundCoefficient.ifPresent(
        value ->
            builder
                .isGasAndPriorityFeeLimitingEnabled(true)
                .lowerBoundGasAndPriorityFeeCoefficient(value));
    upperBoundCoefficient.ifPresent(
        value ->
            builder
                .isGasAndPriorityFeeLimitingEnabled(true)
                .upperBoundGasAndPriorityFeeCoefficient(value));

    return builder.build();
  }

  private EthGasPrice createEthGasPriceMethod(final ApiConfiguration apiConfig) {
    return createEthGasPriceMethod(apiConfig, Optional.empty());
  }

  private EthGasPrice createEthGasPriceMethod(
      final ApiConfiguration apiConfig, final Optional<EthScheduler> scheduler) {
    return new EthGasPrice(
        new BlockchainQueries(
            protocolSchedule,
            blockchain,
            null,
            Optional.empty(),
            scheduler,
            apiConfig,
            miningConfiguration),
        apiConfig);
  }

  private void advanceHead(final BlockAddedObserver observer, final Block block) {
    lenient().when(blockchain.getChainHeadHeader()).thenReturn(block.getHeader());
    lenient().when(blockchain.getChainHeadHash()).thenReturn(block.getHash());
    observer.onBlockAdded(BlockAddedEvent.createForHeadAdvancement(block, List.of(), List.of()));
  }
}
