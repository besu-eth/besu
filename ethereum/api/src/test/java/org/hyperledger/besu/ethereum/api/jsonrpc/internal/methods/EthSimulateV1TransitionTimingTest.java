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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.merge.MergeContext;
import org.hyperledger.besu.consensus.merge.TransitionProtocolSchedule;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.BlockStateCallResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.chain.ChainHead;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockGasAccountingStrategy;
import org.hyperledger.besu.ethereum.mainnet.BlockRewardProcessor;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.MiningBeneficiaryCalculator;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.blockhash.PreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.log.TransferLogEmitter;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

class EthSimulateV1TransitionTimingTest {

  @Test
  void usesPostMergePeriodAfterZeroDifficultyOverrideOnHistoricalPowBase() {
    final BlockHeader base =
        BlockHeaderBuilder.createDefault()
            .number(10L)
            .timestamp(100L)
            .difficulty(Difficulty.ONE)
            .baseFee(Wei.of(7))
            .blockHeaderFunctions(new MainnetBlockHeaderFunctions())
            .buildBlockHeader();
    final ProtocolSpec preMergeSpec = configuredSpec(Optional.empty(), false);
    final ProtocolSpec postMergeSpec = configuredSpec(Optional.of(Duration.ofSeconds(6)), true);
    final ProtocolSchedule preMergeSchedule = new DefaultProtocolSchedule(ChainId.of(1));
    preMergeSchedule.putBlockNumberMilestone(0, preMergeSpec);
    final ProtocolSchedule postMergeSchedule = new DefaultProtocolSchedule(ChainId.of(1));
    postMergeSchedule.putBlockNumberMilestone(0, postMergeSpec);
    final MergeContext mergeContext = mock(MergeContext.class);
    when(mergeContext.isPostMerge()).thenReturn(true);
    final ProtocolSchedule transitionSchedule =
        new TransitionProtocolSchedule(preMergeSchedule, postMergeSchedule, mergeContext);

    final Blockchain blockchain = mock(Blockchain.class);
    when(blockchain.getChainHead())
        .thenReturn(new ChainHead(base, Difficulty.ONE, base.getNumber()));
    when(blockchain.getChainHeadHeader()).thenReturn(base);
    when(blockchain.getBlockHeader(base.getNumber())).thenReturn(Optional.of(base));
    final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
    when(worldStateArchive.getWorldState(any()))
        .thenAnswer(
            unused -> Optional.of(InMemoryKeyValueStorageProvider.createInMemoryWorldState()));
    final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);
    when(blockchainQueries.getBlockchain()).thenReturn(blockchain);
    when(blockchainQueries.getWorldStateArchive()).thenReturn(worldStateArchive);
    final MiningConfiguration mining = MiningConfiguration.MINING_DISABLED;
    final var rpc =
        new EthSimulateV1(
            null,
            blockchainQueries,
            transitionSchedule,
            new TransactionSimulator(blockchain, worldStateArchive, transitionSchedule, mining, 0),
            mining,
            ImmutableApiConfiguration.builder().build());
    final var request =
        new JsonRpcRequest(
            "2.0",
            rpc.getName(),
            new Object[] {
              Map.of(
                  "blockStateCalls",
                  List.of(
                      Map.of("blockOverrides", Map.of("difficulty", "0x0")),
                      Map.of("calls", List.of()))),
              "latest"
            });

    final var response = rpc.response(new JsonRpcRequestContext(request));

    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    final var blocks = (List<?>) ((JsonRpcSuccessResponse) response).getResult();
    assertThat(blocks)
        .extracting(block -> ((BlockStateCallResult) block).getTimestamp())
        .containsExactly(Quantity.create(112L), Quantity.create(118L));
  }

  private ProtocolSpec configuredSpec(
      final Optional<Duration> configuredPeriod, final boolean isPoS) {
    final ProtocolSpec spec = mock(ProtocolSpec.class);
    when(spec.getConfiguredBlockPeriod()).thenReturn(configuredPeriod);
    when(spec.isPoS()).thenReturn(isPoS);
    when(spec.getHardforkId()).thenReturn(HardforkId.MainnetHardforkId.FRONTIER);
    final MainnetTransactionProcessor transactionProcessor =
        mock(MainnetTransactionProcessor.class);
    when(transactionProcessor.getTransferLogEmitter()).thenReturn(TransferLogEmitter.NOOP);
    when(spec.getTransactionProcessor()).thenReturn(transactionProcessor);
    final MiningBeneficiaryCalculator beneficiaryCalculator =
        mock(MiningBeneficiaryCalculator.class);
    when(beneficiaryCalculator.calculateBeneficiary(any())).thenReturn(Address.ZERO);
    when(spec.getMiningBeneficiaryCalculator()).thenReturn(beneficiaryCalculator);
    final GasLimitCalculator gasLimitCalculator = mock(GasLimitCalculator.class);
    when(gasLimitCalculator.computeExcessBlobGas(anyLong(), anyLong(), anyLong())).thenReturn(0L);
    when(spec.getGasLimitCalculator()).thenReturn(gasLimitCalculator);
    when(spec.getFeeMarket()).thenReturn(mock(FeeMarket.class));
    when(spec.getPreExecutionProcessor()).thenReturn(mock(PreExecutionProcessor.class));
    when(spec.getBlockGasAccountingStrategy()).thenReturn(BlockGasAccountingStrategy.FRONTIER);
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    when(gasCalculator.stateGasCostCalculator()).thenReturn(StateGasCostCalculator.NONE);
    when(spec.getGasCalculator()).thenReturn(gasCalculator);
    final PrecompileContractRegistry precompileRegistry = mock(PrecompileContractRegistry.class);
    when(precompileRegistry.getPrecompileAddresses()).thenReturn(java.util.Set.of());
    when(spec.getPrecompileContractRegistry()).thenReturn(precompileRegistry);
    when(spec.getBlockRewardProcessor()).thenReturn(mock(BlockRewardProcessor.class));
    return spec;
  }
}
