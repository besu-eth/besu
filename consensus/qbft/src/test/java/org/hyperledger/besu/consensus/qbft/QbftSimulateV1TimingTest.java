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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.consensus.common.ForkSpec;
import org.hyperledger.besu.consensus.common.ForksSchedule;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.EthSimulateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.BlockStateCallResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.chain.ChainHead;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.ethereum.transaction.pluginadapter.BlockSimulatorServiceImpl;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.data.BlockOverrides;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

class QbftSimulateV1TimingTest {

  @Test
  void usesQbftPeriodForRpcGapBlocksAndKeepsThePluginDefault() {
    final var base =
        BlockHeaderBuilder.createDefault().timestamp(100L).baseFee(Wei.of(7)).buildBlockHeader();
    final var genesis =
        GenesisConfig.fromConfig(
                """
                {"config":{"chainId":1337,"shanghaiTime":0,"qbft":{"blockperiodseconds":2}}}
                """)
            .getConfigOptions();
    final var mining = MiningConfiguration.MINING_DISABLED;
    final var schedule =
        QbftProtocolScheduleBuilder.create(
            genesis,
            new ForksSchedule<>(List.of(new ForkSpec<>(0, genesis.getQbftConfigOptions()))),
            false,
            new QbftExtraDataCodec(),
            EvmConfiguration.DEFAULT,
            mining,
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem(),
            base.getGasLimit());
    final var blockchain = mock(Blockchain.class);
    when(blockchain.getChainHead())
        .thenReturn(new ChainHead(base, Difficulty.ONE, base.getNumber()));
    when(blockchain.getChainHeadHeader()).thenReturn(base);
    when(blockchain.getBlockHeader(base.getNumber())).thenReturn(Optional.of(base));
    final var worldStateArchive = mock(WorldStateArchive.class);
    when(worldStateArchive.getWorldState(any()))
        .thenAnswer(
            unused -> Optional.of(InMemoryKeyValueStorageProvider.createInMemoryWorldState()));
    final var blockchainQueries = mock(BlockchainQueries.class);
    when(blockchainQueries.getBlockchain()).thenReturn(blockchain);
    when(blockchainQueries.getWorldStateArchive()).thenReturn(worldStateArchive);
    final var transactionSimulator =
        new TransactionSimulator(blockchain, worldStateArchive, schedule, mining, 0);
    final var rpc =
        new EthSimulateV1(
            null,
            blockchainQueries,
            schedule,
            transactionSimulator,
            mining,
            ImmutableApiConfiguration.builder().build());
    final var request =
        new JsonRpcRequest(
            "2.0",
            rpc.getName(),
            new Object[] {
              Map.of("blockStateCalls", List.of(Map.of("blockOverrides", Map.of("number", "0x3")))),
              "latest"
            });

    final var response = rpc.response(new JsonRpcRequestContext(request));
    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    final var blocks = (List<?>) ((JsonRpcSuccessResponse) response).getResult();
    assertThat(blocks)
        .extracting(block -> ((BlockStateCallResult) block).getTimestamp())
        .containsExactly(Quantity.create(102L), Quantity.create(104L), Quantity.create(106L));

    final var plugin =
        new BlockSimulatorServiceImpl(
            worldStateArchive, mining, transactionSimulator, schedule, blockchain);
    final var result =
        plugin.simulate(base.getNumber(), List.of(), BlockOverrides.builder().build(), null);
    assertThat(result.getBlockHeader().getTimestamp()).isEqualTo(112L);
  }
}
