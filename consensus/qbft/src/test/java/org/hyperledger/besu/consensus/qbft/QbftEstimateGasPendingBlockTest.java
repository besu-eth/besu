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
package org.hyperledger.besu.consensus.qbft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.JsonGenesisConfigOptions;
import org.hyperledger.besu.config.JsonQbftConfigOptions;
import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.consensus.common.ForkSpec;
import org.hyperledger.besu.consensus.common.ForksSchedule;
import org.hyperledger.besu.consensus.common.bft.BftExtraDataCodec;
import org.hyperledger.besu.consensus.common.bft.BftProtocolSchedule;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.EthEstimateGas;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.CallParameter;
import org.hyperledger.besu.ethereum.transaction.ImmutableCallParameter;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulatorResult;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Regression for #12191: {@code eth_estimateGas} against {@code pending} simulates the next block
 * one slot after the chain head. On a QBFT chain that slot is the block period, not the 12 seconds
 * that Paris sets on a proof of stake network.
 */
public class QbftEstimateGasPendingBlockTest {

  private static final long BLOCK_GAS_LIMIT = 30_000_000L;
  private static final long MIN_TX_GAS_COST = 21_000L;
  private static final long HEAD_TIMESTAMP = 1_700_000_000L;
  private static final long HEAD_NUMBER = 100L;

  private final BftExtraDataCodec bftExtraDataCodec = mock(BftExtraDataCodec.class);

  @Test
  public void estimateGasSimulatesPendingBlockOneBlockPeriodAfterTheChainHead() {
    final TransactionSimulator transactionSimulator = spy(transactionSimulatorWithBlockPeriod(2));

    estimateGasOnPending(transactionSimulator);

    assertThat(simulatedPendingHeader(transactionSimulator).getTimestamp())
        .isEqualTo(HEAD_TIMESTAMP + 2);
  }

  @Test
  public void estimateGasFollowsALongerBlockPeriod() {
    final TransactionSimulator transactionSimulator = spy(transactionSimulatorWithBlockPeriod(5));

    estimateGasOnPending(transactionSimulator);

    assertThat(simulatedPendingHeader(transactionSimulator).getTimestamp())
        .isEqualTo(HEAD_TIMESTAMP + 5);
  }

  private void estimateGasOnPending(final TransactionSimulator transactionSimulator) {
    final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);
    final Blockchain blockchain = mock(Blockchain.class);
    final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
    final BlockHeader chainHead = chainHead();
    when(blockchainQueries.getBlockchain()).thenReturn(blockchain);
    when(blockchainQueries.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(blockchainQueries.headBlockNumber()).thenReturn(HEAD_NUMBER);
    when(blockchainQueries.getMinimumTransactionCost(any())).thenReturn(MIN_TX_GAS_COST);
    when(blockchainQueries.accountBalance(any(), any())).thenReturn(Optional.of(Wei.MAX_WEI));
    when(blockchainQueries.getTransactionGasLimitCap(any())).thenReturn(Long.MAX_VALUE);
    when(blockchain.getChainHeadHeader()).thenReturn(chainHead);

    final TransactionSimulatorResult simulatorResult = mock(TransactionSimulatorResult.class);
    final TransactionProcessingResult processingResult = mock(TransactionProcessingResult.class);
    when(processingResult.getEstimateGasUsedByTransaction()).thenReturn(MIN_TX_GAS_COST);
    when(simulatorResult.result()).thenReturn(processingResult);
    when(simulatorResult.isSuccessful()).thenReturn(true);
    doReturn(Optional.of(simulatorResult))
        .when(transactionSimulator)
        .processOnPending(any(), any(), any(TransactionValidationParams.class), any(), any());

    final EthEstimateGas method =
        new EthEstimateGas(
            blockchainQueries, transactionSimulator, ImmutableApiConfiguration.builder().build());
    final CallParameter callParameter =
        ImmutableCallParameter.builder()
            .sender(Address.fromHexString("0x0"))
            .to(Address.fromHexString("0x0"))
            .gasPrice(Wei.of(10))
            .build();

    final JsonRpcResponse response =
        method.response(
            new JsonRpcRequestContext(
                new JsonRpcRequest(
                    "2.0", "eth_estimateGas", new Object[] {callParameter, "pending"})));

    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
  }

  private ProcessableBlockHeader simulatedPendingHeader(
      final TransactionSimulator transactionSimulator) {
    final ArgumentCaptor<ProcessableBlockHeader> captor =
        ArgumentCaptor.forClass(ProcessableBlockHeader.class);
    verify(transactionSimulator)
        .processOnPending(
            any(), any(), any(TransactionValidationParams.class), any(), captor.capture());
    return captor.getValue();
  }

  private TransactionSimulator transactionSimulatorWithBlockPeriod(final int blockPeriodSeconds) {
    final Blockchain blockchain = mock(Blockchain.class);
    when(blockchain.getChainHeadHeader()).thenReturn(chainHead());
    return new TransactionSimulator(
        blockchain,
        mock(WorldStateArchive.class),
        qbftScheduleWithBlockPeriod(blockPeriodSeconds),
        MiningConfiguration.newDefault(),
        Long.MAX_VALUE);
  }

  private BlockHeader chainHead() {
    return new BlockHeaderTestFixture()
        .number(HEAD_NUMBER)
        .timestamp(HEAD_TIMESTAMP)
        .gasLimit(BLOCK_GAS_LIMIT)
        .gasUsed(0)
        .baseFeePerGas(Wei.of(7))
        .buildHeader();
  }

  private BftProtocolSchedule qbftScheduleWithBlockPeriod(final int blockPeriodSeconds) {
    // shanghaiTime 0 puts the chain past Paris, which is where the slot duration was overwritten
    final ObjectNode genesisConfigNode = JsonUtil.createEmptyObjectNode();
    genesisConfigNode.put("shanghaitime", 0);
    final MutableQbftConfigOptions qbftConfig =
        new MutableQbftConfigOptions(JsonQbftConfigOptions.DEFAULT);
    qbftConfig.setBlockPeriodSeconds(blockPeriodSeconds);

    return QbftProtocolScheduleBuilder.create(
        JsonGenesisConfigOptions.fromJsonObject(genesisConfigNode),
        new ForksSchedule<>(List.of(new ForkSpec<>(0, qbftConfig))),
        false,
        bftExtraDataCodec,
        EvmConfiguration.DEFAULT,
        MiningConfiguration.MINING_DISABLED,
        new BadBlockManager(),
        false,
        BalConfiguration.DEFAULT,
        new NoOpMetricsSystem(),
        BLOCK_GAS_LIMIT);
  }
}
