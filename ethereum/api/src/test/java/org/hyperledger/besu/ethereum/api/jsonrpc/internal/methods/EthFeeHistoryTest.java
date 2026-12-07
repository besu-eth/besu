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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.CANCUN;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.LONDON;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryBlockchain;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.merge.blockcreation.MergeCoordinator;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.api.ApiConfiguration;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcParameters;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.FeeHistory;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ImmutableFeeHistory;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ImmutableFeeHistoryResult;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.blockcreation.MiningCoordinator;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.CancunTargetingGasLimitCalculator;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.QuickSlotsLondonFeeMarket;
import org.hyperledger.besu.evm.gascalculator.CancunGasCalculator;
import org.hyperledger.besu.evm.gascalculator.LondonGasCalculator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class EthFeeHistoryTest {
  final BlockDataGenerator gen = new BlockDataGenerator();
  private BlockchainQueries blockchainQueries;
  private MutableBlockchain blockchain;
  private EthFeeHistory method;
  private ProtocolSchedule protocolSchedule;
  private MiningCoordinator miningCoordinator;

  @BeforeEach
  public void setUp() {
    protocolSchedule = mock(ProtocolSchedule.class);
    final Block genesisBlock = gen.genesisBlock();
    blockchain = createInMemoryBlockchain(genesisBlock);
    gen.blockSequence(genesisBlock, 10)
        .forEach(block -> blockchain.appendBlock(block, gen.receipts(block)));
    miningCoordinator = mock(MergeCoordinator.class);

    blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(7));

    mockFork();

    method =
        new EthFeeHistory(
            protocolSchedule,
            blockchainQueries,
            miningCoordinator,
            ImmutableApiConfiguration.builder().build());
  }

  @Test
  public void params() {
    // should fail because no required params given
    assertThatThrownBy(this::feeHistoryRequest).isInstanceOf(InvalidJsonRpcParameters.class);
    // should fail because newestBlock not given
    assertThatThrownBy(() -> feeHistoryRequest("0x1")).isInstanceOf(InvalidJsonRpcParameters.class);
    // should fail because blockCount not given
    assertThatThrownBy(() -> feeHistoryRequest("latest"))
        .isInstanceOf(InvalidJsonRpcParameters.class);
    // should pass because both required params given
    feeHistoryRequest("0x1", "latest");
    // should pass because both required params and optional param given
    feeHistoryRequest("0x1", "latest", new double[] {1, 20.4});
    // should pass because both required params and optional param given
    feeHistoryRequest("0x1", "latest", new double[] {1, 20.4});
  }

  @Test
  public void shouldRejectInvalidRewardPercentiles() {
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", new double[] {80, 20}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", new double[] {20, 20}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", new double[] {150}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", new double[] {-5}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", Arrays.asList(10.0, null)))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", Arrays.asList(Double.NaN)))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", new double[] {-0.0, 0.0}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    final List<Double> oversizeInvalid =
        IntStream.rangeClosed(1, 500).mapToObj(i -> 1.0).collect(Collectors.toList());
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", oversizeInvalid))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);
    feeHistoryRequest("0x1", "latest", new double[] {12.5, 80.3});
    feeHistoryRequest("0x1", "latest", new double[] {0, 100});
  }

  @Test
  public void allFieldsPresentForLatestBlock() {

    final Object latest =
        ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest", new double[] {100.0}))
            .getResult();
    assertThat(latest)
        .isEqualTo(
            FeeHistory.FeeHistoryResult.from(
                ImmutableFeeHistory.builder()
                    .oldestBlock(10)
                    .baseFeePerGas(List.of(Wei.of(25496L), Wei.of(28683L)))
                    .gasUsedRatio(List.of(0.9999999992132459))
                    .baseFeePerBlobGas(List.of(Wei.of(0), Wei.of(0)))
                    .blobGasUsedRatio(List.of(0.0))
                    .reward(List.of(List.of(Wei.of(1524763764L))))
                    .build()));
  }

  @Test
  public void shouldComputeRewardsCorrectly() {
    // Define the percentiles of rewards we want to compute
    List<Double> rewardPercentiles =
        Arrays.asList(0.0, 5.0, 10.0, 27.50, 31.0, 59.0, 60.0, 61.0, 100.0);

    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(7));

    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(
            null,
            blockchainQueries,
            miningCoordinator,
            ImmutableApiConfiguration.builder().build());

    List<Wei> rewards = ethFeeHistory.computeRewards(rewardPercentiles, block, Wei.of(7));

    // Define the expected rewards for each percentile
    // The expected rewards match the fees of the transactions at each percentile in the
    // rewardPercentiles list
    List<Wei> expectedRewards = Stream.of(1, 1, 2, 4, 5, 6, 6, 7, 7).map(Wei::of).toList();

    // Check that the number of computed rewards is equal to the number of requested percentiles
    assertThat(rewards.size()).isEqualTo(rewardPercentiles.size());
    assertThat(expectedRewards).isEqualTo(rewards);
  }

  @Test
  public void shouldBoundRewardsCorrectly() {
    // This test checks that the rewards are correctly bounded by the lower and upper limits.
    // The lower and upper limits are defined by the lowerBoundPriorityFeeCoefficient and
    // upperBoundPriorityFeeCoefficient in the ApiConfiguration.
    // The lower limit is 2.0 (Wei.One * 200L / 100) and the upper limit is 5.0 (Wei.One * 500L /
    // 100).
    // The rewards are computed for a list of percentiles, and the expected bounded rewards are
    // defined for each percentile.
    // The test checks that the computed rewards match the expected bounded rewards.

    List<Double> rewardPercentiles =
        Arrays.asList(0.0, 5.0, 10.0, 27.50, 31.0, 59.0, 60.0, 61.0, 100.0);

    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);

    ApiConfiguration apiConfiguration =
        ImmutableApiConfiguration.builder()
            .isGasAndPriorityFeeLimitingEnabled(true)
            .lowerBoundGasAndPriorityFeeCoefficient(200L) // Min reward = Wei.One * 200L / 100 = 2.0
            .upperBoundGasAndPriorityFeeCoefficient(500L)
            .build(); // Max reward = Wei.One * 500L / 100 = 5.0

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(7));
    when(miningCoordinator.getMinPriorityFeePerGas()).thenReturn(Wei.ONE);

    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(null, blockchainQueries, miningCoordinator, apiConfiguration);

    List<Wei> rewards = ethFeeHistory.computeRewards(rewardPercentiles, block, Wei.of(7));

    // Define the expected bounded rewards for each percentile
    List<Wei> expectedBoundedRewards = Stream.of(2, 2, 2, 4, 5, 5, 5, 5, 5).map(Wei::of).toList();
    assertThat(rewards).isEqualTo(expectedBoundedRewards);
  }

  @Test
  public void shouldApplyLowerBoundRewardsCorrectly() {
    // This test checks that the rewards are correctly bounded by the lower and upper limits,
    // when the calculated lower bound for the priority fee is greater than the configured one.
    // Configured minPriorityFeePerGas is 0 wei, minGasPrice is 10 wei and baseFee is 8 wei,
    // so for a tx to be mined the minPriorityFeePerGas is raised to 2 wei before applying the
    // coefficients.

    List<Double> rewardPercentiles =
        Arrays.asList(0.0, 5.0, 10.0, 27.50, 31.0, 59.0, 60.0, 61.0, 100.0);

    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);

    ApiConfiguration apiConfiguration =
        ImmutableApiConfiguration.builder()
            .isGasAndPriorityFeeLimitingEnabled(true)
            .lowerBoundGasAndPriorityFeeCoefficient(200L) // Min reward = 2 * 200L / 100 = 4.0
            .upperBoundGasAndPriorityFeeCoefficient(300L)
            .build(); // Max reward = 2 * 300L / 100 = 6.0

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(10));
    when(miningCoordinator.getMinPriorityFeePerGas()).thenReturn(Wei.ZERO);

    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(null, blockchainQueries, miningCoordinator, apiConfiguration);

    List<Wei> rewards = ethFeeHistory.computeRewards(rewardPercentiles, block, Wei.of(8));

    // Define the expected bounded rewards for each percentile
    List<Wei> expectedBoundedRewards = Stream.of(4, 4, 4, 4, 5, 6, 6, 6, 6).map(Wei::of).toList();
    assertThat(rewards).isEqualTo(expectedBoundedRewards);
  }

  @Test
  public void shouldNotUnderflowWhenNextBaseFeeExceedsGasPriceLowerBound() {
    // gasPriceLowerBound = 10, nextBaseFee = 50: lowerBoundPriorityFee = ZERO (not negative).
    // forcedMinPriorityFee = max(minPriorityFee=1, 0) = 1 → lowerBound=1, upperBound=2.
    List<Double> rewardPercentiles =
        Arrays.asList(0.0, 5.0, 10.0, 27.50, 31.0, 59.0, 60.0, 61.0, 100.0);

    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);

    ApiConfiguration apiConfiguration =
        ImmutableApiConfiguration.builder()
            .isGasAndPriorityFeeLimitingEnabled(true)
            .lowerBoundGasAndPriorityFeeCoefficient(100L)
            .upperBoundGasAndPriorityFeeCoefficient(200L)
            .build();

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(10));
    when(miningCoordinator.getMinPriorityFeePerGas()).thenReturn(Wei.ONE);

    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(null, blockchainQueries, miningCoordinator, apiConfiguration);

    List<Wei> rewards = ethFeeHistory.computeRewards(rewardPercentiles, block, Wei.of(50));

    List<Wei> expectedBoundedRewards = Stream.of(1, 1, 2, 2, 2, 2, 2, 2, 2).map(Wei::of).toList();
    assertThat(rewards).isEqualTo(expectedBoundedRewards);
  }

  @Test
  public void shouldReturnZeroLowerBoundPriorityFeeWhenNextBaseFeeEqualsGasPriceLowerBound() {
    // Equal case: nextBaseFee == lowerBoundGasPrice → lowerBoundPriorityFee must be ZERO,
    // not a wraparound. forcedMinPriorityFee = max(1, 0) = 1 → lowerBound=1, upperBound=2.
    List<Double> rewardPercentiles =
        Arrays.asList(0.0, 5.0, 10.0, 27.50, 31.0, 59.0, 60.0, 61.0, 100.0);

    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);

    ApiConfiguration apiConfiguration =
        ImmutableApiConfiguration.builder()
            .isGasAndPriorityFeeLimitingEnabled(true)
            .lowerBoundGasAndPriorityFeeCoefficient(100L)
            .upperBoundGasAndPriorityFeeCoefficient(200L)
            .build();

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(50));
    when(miningCoordinator.getMinPriorityFeePerGas()).thenReturn(Wei.ONE);

    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(null, blockchainQueries, miningCoordinator, apiConfiguration);

    List<Wei> rewards = ethFeeHistory.computeRewards(rewardPercentiles, block, Wei.of(50));

    List<Wei> expectedBoundedRewards = Stream.of(1, 1, 2, 2, 2, 2, 2, 2, 2).map(Wei::of).toList();
    assertThat(rewards).isEqualTo(expectedBoundedRewards);
  }

  @Test
  public void throwsWhenReceiptCountDiffersFromTransactionCount() {
    // A receipt count differing from the body's transaction count means corrupted local storage;
    // the reward computation must fail loudly instead of truncating to the shorter list.
    Block block = mock(Block.class);
    Blockchain blockchain = mockBlockchainTransactionsWithPriorityFee(block);
    // Re-stub the receipts with fewer entries than the block's transactions.
    when(blockchain.getTxReceipts(any()))
        .thenReturn(Optional.of(List.of(mock(TransactionReceipt.class))));

    final var blockchainQueries = mockBlockchainQueries(blockchain, Wei.of(7));
    EthFeeHistory ethFeeHistory =
        new EthFeeHistory(
            null,
            blockchainQueries,
            miningCoordinator,
            ImmutableApiConfiguration.builder().build());

    assertThatThrownBy(() -> ethFeeHistory.computeRewards(List.of(50.0), block, Wei.of(7)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("receipts/body storage mismatch");
  }

  private Blockchain mockBlockchainTransactionsWithPriorityFee(final Block block) {
    final Blockchain blockchain = mock(Blockchain.class);

    // Define a list of gas used and fee pairs. Each pair represents a transaction in the block.
    // The first number is the gas used by the transaction, and the second number the fee.
    // The comments indicate the cumulative gas used up as a percentage of the total gas limit.
    List<Object[]> gasUsedAndFee = new ArrayList<>();
    gasUsedAndFee.add(new Object[] {100, 1L}); // 5%
    gasUsedAndFee.add(new Object[] {150, 2L}); // 12.5%
    gasUsedAndFee.add(new Object[] {200, 3L}); // 22.5%
    gasUsedAndFee.add(new Object[] {100, 4L}); // 27.5%
    gasUsedAndFee.add(new Object[] {200, 5L}); // 37.5%
    gasUsedAndFee.add(new Object[] {450, 6L}); // 60.0%
    gasUsedAndFee.add(new Object[] {800, 7L}); // 100.0%
    Collections.shuffle(gasUsedAndFee);

    when(block.getHash()).thenReturn(Hash.wrap(Bytes32.wrap(Bytes.random(32))));
    BlockBody body = mock(BlockBody.class);
    BlockHeader blockHeader = mock(BlockHeader.class);
    when(block.getHeader()).thenReturn(blockHeader);
    when(block.getBody()).thenReturn(body);
    long cumulativeGasUsed = 0;
    List<Transaction> transactions = new ArrayList<>();
    List<TransactionReceipt> receipts = new ArrayList<>();
    for (Object[] objects : gasUsedAndFee) {
      Transaction transaction = mock(Transaction.class);
      when(transaction.getEffectivePriorityFeePerGas(any())).thenReturn(Wei.of((Long) objects[1]));
      cumulativeGasUsed += (int) objects[0];
      transactions.add(transaction);
      TransactionReceipt receipt = mock(TransactionReceipt.class);
      when(receipt.getCumulativeGasUsed()).thenReturn(cumulativeGasUsed);
      receipts.add(receipt);
    }
    when(blockHeader.getGasUsed()).thenReturn(cumulativeGasUsed);
    when(blockchain.getTxReceipts(any())).thenReturn(Optional.of(receipts));
    when(body.getTransactions()).thenReturn(transactions);
    return blockchain;
  }

  @Test
  public void cantGetBlockHigherThanChainHead() {
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x2", "0xb", new double[] {100.0}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_BLOCK_NUMBER_PARAMS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"finalized", "safe"})
  public void resolvesFinalizedAndSafeToTheirBlock(final String tag) {
    stubHeader(tag, blockchain.getBlockHeader(5));
    final FeeHistory.FeeHistoryResult result =
        (ImmutableFeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", tag)).getResult();
    assertThat(Long.decode(result.getOldestBlock())).isEqualTo(5);
    assertThat(result.getGasUsedRatio()).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"finalized", "safe"})
  public void unknownBlockWhenFinalizedOrSafeBlockIsNotKnown(final String tag) {
    stubHeader(tag, Optional.empty());
    assertThat(((JsonRpcErrorResponse) feeHistoryRequest("0x1", tag)).getErrorType())
        .isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
  }

  private void stubHeader(final String tag, final Optional<BlockHeader> header) {
    if ("finalized".equals(tag)) {
      when(blockchainQueries.finalizedBlockHeader()).thenReturn(header);
    } else {
      when(blockchainQueries.safeBlockHeader()).thenReturn(header);
    }
  }

  @Test
  public void blockCountBounds() {
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x0", "latest", new double[] {100.0}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_BLOCK_COUNT_PARAMS);
    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x401", "latest", new double[] {100.0}))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_BLOCK_COUNT_PARAMS);
  }

  @Test
  public void doesntGoPastChainHeadWithHighBlockCount() {
    final FeeHistory.FeeHistoryResult result =
        (ImmutableFeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x14", "latest")).getResult();
    assertThat(Long.decode(result.getOldestBlock())).isEqualTo(0);
    assertThat(result.getBaseFeePerGas()).hasSize(12);
    assertThat(result.getGasUsedRatio()).hasSize(11);
    assertThat(result.getBaseFeePerBlobGas()).hasSize(12);
    assertThat(result.getBlobGasUsedRatio()).hasSize(11);
    assertThat(result.getReward()).isNull();
  }

  @Test
  public void feeValuesAreInTheBlockCountAndHighestBlock() {
    double[] percentile = new double[] {100.0};

    final Object ninth =
        ((JsonRpcSuccessResponse) feeHistoryRequest(2, "0x9", percentile)).getResult();
    assertFeeMetadataSize(ninth, 2);

    final Object eighth =
        ((JsonRpcSuccessResponse) feeHistoryRequest(4, "0x8", percentile)).getResult();
    assertFeeMetadataSize(eighth, 4);
  }

  @Test
  public void feeValuesDontGoPastHighestBlock() {
    double[] percentile = new double[] {100.0};

    final Object second =
        ((JsonRpcSuccessResponse) feeHistoryRequest(4, "0x2", percentile)).getResult();
    assertFeeMetadataSize(second, 3);

    final Object third =
        ((JsonRpcSuccessResponse) feeHistoryRequest(11, "0x3", percentile)).getResult();
    assertFeeMetadataSize(third, 4);
  }

  @Test
  public void correctlyHandlesForkBlock() {
    // This spec now serves every next-block resolution in the request (result-cache key, blob
    // fees and next base fee all use the chain head timestamp), so it needs the full stubbing.
    final ProtocolSpec londonSpec = mock(ProtocolSpec.class);
    when(londonSpec.getGasCalculator()).thenReturn(new LondonGasCalculator());
    when(londonSpec.getFeeMarket()).thenReturn(FeeMarket.london(11));
    when(londonSpec.getGasLimitCalculator()).thenReturn(mock(GasLimitCalculator.class));
    when(londonSpec.getHardforkId()).thenReturn(LONDON);
    when(protocolSchedule.getForNextBlockHeader(
            eq(blockchain.getChainHeadHeader()),
            eq(blockchain.getChainHeadHeader().getTimestamp())))
        .thenReturn(londonSpec);
    final FeeHistory.FeeHistoryResult result =
        (FeeHistory.FeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest")).getResult();
    assertThat(Wei.fromHexString(result.getBaseFeePerGas().get(1)))
        .isEqualTo(FeeMarket.london(11).getInitialBasefee());
  }

  @Test
  public void nextBaseFeeReflectsTenSecondSlotSpacing() {
    // head: slot 100, ts 1000s, base fee 1 gwei, gas used above target
    // parent: slot 99, ts 990s -> 10s per slot spacing -> max change 5/48 (not 1/8)
    final long headNumber = 10L;
    final Hash parentHash = Hash.EMPTY;
    final BlockHeader parentHeader =
        new BlockHeaderTestFixture()
            .number(headNumber - 1)
            .parentHash(parentHash)
            .gasLimit(20_000_000L)
            .gasUsed(10_000_000L)
            .baseFeePerGas(Wei.of(1_000_000_000L))
            .timestamp(990L)
            .slotNumber(99L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .buildHeader();
    final BlockHeader headHeader =
        new BlockHeaderTestFixture()
            .number(headNumber)
            .parentHash(parentHeader.getHash())
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_000_000_000L))
            .timestamp(1000L)
            .slotNumber(100L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .buildHeader();

    final ProtocolSpec spec = mock(ProtocolSpec.class);
    when(spec.getFeeMarket())
        .thenReturn(new QuickSlotsLondonFeeMarket(5, Optional.of(Wei.of(1_000_000_000L))));
    when(spec.getGasCalculator()).thenReturn(new LondonGasCalculator());
    when(spec.getGasLimitCalculator()).thenReturn(mock(GasLimitCalculator.class));

    final Blockchain mockBlockchain = mock(Blockchain.class);
    when(mockBlockchain.getChainHeadHeader()).thenReturn(headHeader);
    when(mockBlockchain.getBlockHeaders(headNumber, 1)).thenReturn(List.of(headHeader));
    when(mockBlockchain.getBlockHeader(headHeader.getParentHash()))
        .thenReturn(Optional.of(parentHeader));

    final BlockchainQueries localBlockchainQueries = mock(BlockchainQueries.class);
    when(localBlockchainQueries.getBlockchain()).thenReturn(mockBlockchain);
    when(localBlockchainQueries.gasPriceLowerBound()).thenReturn(Wei.of(7));

    final ProtocolSchedule localProtocolSchedule = mock(ProtocolSchedule.class);
    when(localProtocolSchedule.getForNextBlockHeader(eq(headHeader), eq(1000L))).thenReturn(spec);
    when(localProtocolSchedule.getByBlockHeader(any())).thenReturn(spec);

    this.method =
        new EthFeeHistory(
            localProtocolSchedule,
            localBlockchainQueries,
            miningCoordinator,
            ImmutableApiConfiguration.builder().build());

    final FeeHistory.FeeHistoryResult result =
        (FeeHistory.FeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest")).getResult();

    final List<String> baseFeePerGas = result.getBaseFeePerGas();
    assertThat(baseFeePerGas).hasSize(2);
    assertThat(Wei.fromHexString(baseFeePerGas.get(0))).isEqualTo(Wei.of(1_000_000_000L));
    // 10s spacing -> max change 5/48 -> next base fee 1_010_416_666 (not 1_012_500_000 for 1/8).
    assertThat(Wei.fromHexString(baseFeePerGas.get(1))).isEqualTo(Wei.of(1_010_416_666L));
    assertThat(Wei.fromHexString(baseFeePerGas.get(1))).isLessThan(Wei.of(1_012_500_000L));
  }

  @Test
  public void allZeroPercentilesForZeroBlock() {
    // setUp's mockFork() already resolves every next-block lookup to a fully stubbed London spec.
    final BlockDataGenerator.BlockOptions blockOptions = BlockDataGenerator.BlockOptions.create();
    blockOptions.hasTransactions(false);
    blockOptions.setParentHash(blockchain.getChainHeadHash());
    blockOptions.setBlockNumber(11);
    final Block emptyBlock = gen.block(blockOptions);
    blockchain.appendBlock(emptyBlock, gen.receipts(emptyBlock));
    final FeeHistory.FeeHistoryResult result =
        (FeeHistory.FeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest", new double[] {100.0}))
                .getResult();
    assertThat(result.getReward()).isEqualTo(List.of(List.of("0x0")));
  }

  @Test
  public void assertMaximumPercentilesArraySize() {
    // setUp's mockFork() already resolves every next-block lookup to a fully stubbed London spec.
    final BlockDataGenerator.BlockOptions blockOptions = BlockDataGenerator.BlockOptions.create();
    blockOptions.hasTransactions(false);
    blockOptions.setParentHash(blockchain.getChainHeadHash());
    blockOptions.setBlockNumber(11);
    final Block emptyBlock = gen.block(blockOptions);
    blockchain.appendBlock(emptyBlock, gen.receipts(emptyBlock));

    List<Double> oversizeRewardPercentiles =
        IntStream.rangeClosed(1, 500)
            .mapToDouble(i -> i / 5.0)
            .boxed()
            .collect(Collectors.toList());

    List<Double> maxRewardPercentiles =
        IntStream.rangeClosed(1, 100)
            .mapToDouble(i -> i / 100d)
            .boxed()
            .collect(Collectors.toList());

    assertThat(
            ((JsonRpcErrorResponse) feeHistoryRequest("0x1", "latest", oversizeRewardPercentiles))
                .getErrorType())
        .isEqualTo(RpcErrorType.INVALID_REWARD_PERCENTILES_PARAMS);

    // assert we will return percentiles for array sizes <= 100
    final FeeHistory.FeeHistoryResult resultOk =
        (FeeHistory.FeeHistoryResult)
            ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest", maxRewardPercentiles))
                .getResult();
    assertThat(resultOk.getReward()).isNotNull();
    assertThat(resultOk.getReward().get(0).size()).isEqualTo(100);
  }

  private void assertFeeMetadataSize(final Object feeObject, final int blockCount) {
    assertThat(((ImmutableFeeHistoryResult) feeObject).getBaseFeePerGas().size())
        .isEqualTo(blockCount + 1);
    assertThat(((ImmutableFeeHistoryResult) feeObject).getReward().size()).isEqualTo(blockCount);
    assertThat(((ImmutableFeeHistoryResult) feeObject).getGasUsedRatio().size())
        .isEqualTo(blockCount);
    assertThat(((ImmutableFeeHistoryResult) feeObject).getBaseFeePerBlobGas().size())
        .isEqualTo(blockCount + 1);
    assertThat(((ImmutableFeeHistoryResult) feeObject).getBlobGasUsedRatio().size())
        .isEqualTo(blockCount);
  }

  @Test
  public void shouldCalculateBlobFeeCorrectly_preBlob() {
    assertBlobBaseFee(List.of(Wei.ZERO, Wei.ZERO));
  }

  @Test
  public void shouldCalculateBlobFeeCorrectly_postBlob() {
    mockPostBlobFork();
    assertBlobBaseFee(List.of(Wei.ONE, Wei.ONE));
  }

  @Test
  public void shouldCalculateBlobFeeCorrectly_transitionFork() {
    mockTransitionBlobFork();
    assertBlobBaseFee(List.of(Wei.ZERO, Wei.ONE));
  }

  @Test
  public void latestResultCacheMissesWhenNextBlockHardforkChanges() {
    final ProtocolSpec londonSpec = mock(ProtocolSpec.class);
    when(londonSpec.getGasCalculator()).thenReturn(new LondonGasCalculator());
    when(londonSpec.getFeeMarket()).thenReturn(FeeMarket.london(5));
    when(londonSpec.getGasLimitCalculator()).thenReturn(mock(GasLimitCalculator.class));
    when(londonSpec.getHardforkId()).thenReturn(LONDON);

    final ProtocolSpec cancunSpec = mock(ProtocolSpec.class);
    when(cancunSpec.getGasCalculator()).thenReturn(new CancunGasCalculator());
    when(cancunSpec.getFeeMarket()).thenReturn(FeeMarket.cancunDefault(5, Optional.empty()));
    when(cancunSpec.getGasLimitCalculator())
        .thenReturn(mock(CancunTargetingGasLimitCalculator.class));
    when(cancunSpec.getHardforkId()).thenReturn(CANCUN);

    when(protocolSchedule.getByBlockHeader(any())).thenReturn(londonSpec);
    // With chain-time fork resolution, the next-block spec for a fixed head only changes when the
    // schedule itself does (e.g. a config update scheduling a fork). Flip the resolved spec
    // between two identical requests: the second must miss the result cache and recompute.
    final AtomicReference<ProtocolSpec> nextBlockSpec = new AtomicReference<>(londonSpec);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong()))
        .thenAnswer(invocation -> nextBlockSpec.get());

    assertBlobBaseFee(List.of(Wei.ZERO, Wei.ZERO));
    nextBlockSpec.set(cancunSpec);
    assertBlobBaseFee(List.of(Wei.ZERO, Wei.ONE));
  }

  private void mockFork() {
    final ProtocolSpec londonSpec = mock(ProtocolSpec.class);
    when(londonSpec.getGasCalculator()).thenReturn(new LondonGasCalculator());
    when(londonSpec.getFeeMarket()).thenReturn(FeeMarket.london(5));
    when(londonSpec.getGasLimitCalculator()).thenReturn(mock(GasLimitCalculator.class));
    when(londonSpec.getHardforkId()).thenReturn(LONDON);

    when(protocolSchedule.getByBlockHeader(any())).thenReturn(londonSpec);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(londonSpec);
  }

  private void mockPostBlobFork() {
    final ProtocolSpec cancunSpec = mock(ProtocolSpec.class);
    when(cancunSpec.getGasCalculator()).thenReturn(new CancunGasCalculator());
    when(cancunSpec.getFeeMarket()).thenReturn(FeeMarket.cancunDefault(5, Optional.empty()));
    when(cancunSpec.getGasLimitCalculator())
        .thenReturn(mock(CancunTargetingGasLimitCalculator.class));
    when(cancunSpec.getHardforkId()).thenReturn(CANCUN);
    when(protocolSchedule.getByBlockHeader(any())).thenReturn(cancunSpec);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(cancunSpec);
  }

  private void mockTransitionBlobFork() {
    final ProtocolSpec cancunSpec = mock(ProtocolSpec.class);
    when(cancunSpec.getGasCalculator()).thenReturn(new CancunGasCalculator());
    when(cancunSpec.getFeeMarket()).thenReturn(FeeMarket.cancunDefault(5, Optional.empty()));
    when(cancunSpec.getGasLimitCalculator())
        .thenReturn(mock(CancunTargetingGasLimitCalculator.class));
    when(cancunSpec.getHardforkId()).thenReturn(CANCUN);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(cancunSpec);
  }

  private void assertBlobBaseFee(final List<Wei> baseFeePerBlobGas) {
    final Object latest = ((JsonRpcSuccessResponse) feeHistoryRequest("0x1", "latest")).getResult();
    assertThat(latest)
        .isEqualTo(
            FeeHistory.FeeHistoryResult.from(
                ImmutableFeeHistory.builder()
                    .oldestBlock(10)
                    .baseFeePerGas(List.of(Wei.of(25496L), Wei.of(28683L)))
                    .gasUsedRatio(List.of(0.9999999992132459))
                    .baseFeePerBlobGas(baseFeePerBlobGas)
                    .blobGasUsedRatio(List.of(0.0))
                    .build()));
  }

  private JsonRpcResponse feeHistoryRequest(final Object... params) {
    return method.response(
        new JsonRpcRequestContext(new JsonRpcRequest("2.0", "eth_feeHistory", params)));
  }

  private BlockchainQueries mockBlockchainQueries(
      final Blockchain blockchain, final Wei gasPriceLowerBound) {
    final var blockchainQueries = mock(BlockchainQueries.class);
    when(blockchainQueries.getBlockchain()).thenReturn(blockchain);
    when(blockchainQueries.gasPriceLowerBound()).thenReturn(gasPriceLowerBound);
    return blockchainQueries;
  }
}
