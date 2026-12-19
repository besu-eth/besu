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
package org.hyperledger.besu.consensus.common.bft;

import org.hyperledger.besu.config.BftConfigOptions;
import org.hyperledger.besu.config.GenesisConfigOptions;
import org.hyperledger.besu.config.JsonBftConfigOptions;
import org.hyperledger.besu.consensus.common.ForksSchedule;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockValidator;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.MainnetBlockValidatorBuilder;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockImporter;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockHeaderValidator;
import org.hyperledger.besu.ethereum.mainnet.BlockRewardProcessor;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockBodyValidator;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockImporter;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolScheduleBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecAdapters;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecBuilder;
import org.hyperledger.besu.ethereum.mainnet.WithdrawalsValidator;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.plugin.services.MetricsSystem;

import java.math.BigInteger;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;

/** Defines the protocol behaviours for a blockchain using a BFT consensus mechanism. */
public abstract class BaseBftProtocolScheduleBuilder {

  private static final BigInteger DEFAULT_CHAIN_ID = BigInteger.ONE;

  /** The genesis block gas limit, used for validating per-transaction gas limit overrides. */
  protected long blockGasLimit;

  /** Default constructor. */
  protected BaseBftProtocolScheduleBuilder() {}

  /**
   * Create protocol schedule.
   *
   * @param config the config
   * @param forksSchedule the forks schedule
   * @param isRevertReasonEnabled the is revert reason enabled
   * @param bftExtraDataCodec the bft extra data codec
   * @param evmConfiguration the evm configuration
   * @param miningConfiguration the mining parameters
   * @param badBlockManager the cache to use to keep invalid blocks
   * @param isParallelTxProcessingEnabled indicates whether parallel transaction is enabled.
   * @param balConfiguration configuration related to block access lists.
   * @param metricsSystem metricsSystem A metricSystem instance to be able to expose metrics in the
   *     underlying calls
   * @return the protocol schedule
   */
  public BftProtocolSchedule createProtocolSchedule(
      final GenesisConfigOptions config,
      final ForksSchedule<? extends BftConfigOptions> forksSchedule,
      final boolean isRevertReasonEnabled,
      final BftExtraDataCodec bftExtraDataCodec,
      final EvmConfiguration evmConfiguration,
      final MiningConfiguration miningConfiguration,
      final BadBlockManager badBlockManager,
      final boolean isParallelTxProcessingEnabled,
      final BalConfiguration balConfiguration,
      final MetricsSystem metricsSystem) {
    final Map<Long, Function<ProtocolSpecBuilder, ProtocolSpecBuilder>> specMap = new HashMap<>();

    forksSchedule
        .getForks()
        .forEach(
            forkSpec ->
                specMap.put(
                    forkSpec.getBlock(),
                    builder -> applyBftChanges(builder, forkSpec.getValue(), bftExtraDataCodec)));

    final ProtocolSpecAdapters specAdapters = new ProtocolSpecAdapters(specMap);

    final ProtocolSchedule protocolSchedule =
        new ProtocolScheduleBuilder(
                config,
                Optional.of(DEFAULT_CHAIN_ID),
                specAdapters,
                isRevertReasonEnabled,
                evmConfiguration,
                miningConfiguration,
                badBlockManager,
                isParallelTxProcessingEnabled,
                balConfiguration,
                metricsSystem)
            .createProtocolSchedule();
    final BftProtocolSchedule bftSchedule =
        new BftProtocolSchedule((DefaultProtocolSchedule) protocolSchedule);

    // Once we have the schedule we can update the fork schedule with the type of each milestone
    forksSchedule.applyMilestoneTypes(bftSchedule);

    return bftSchedule;
  }

  /**
   * Create block header ruleset.
   *
   * @param config the config
   * @param feeMarket the fee market
   * @return the block header validator . builder
   */
  protected abstract BlockHeaderValidator.Builder createBlockHeaderRuleset(
      final BftConfigOptions config, final FeeMarket feeMarket);

  /**
   * Create the block importer of each protocol spec.
   *
   * @param blockValidator the block validator of the protocol spec
   * @return the block importer
   */
  protected BlockImporter createBlockImporter(final BlockValidator blockValidator) {
    return new MainnetBlockImporter(blockValidator);
  }

  private ProtocolSpecBuilder applyBftChanges(
      final ProtocolSpecBuilder builder,
      final BftConfigOptions configOptions,
      final BftExtraDataCodec bftExtraDataCodec) {
    if (configOptions.getEpochLength() <= 0) {
      throw new IllegalArgumentException("Epoch length in config must be greater than zero");
    }
    if (configOptions.getBlockRewardWei().signum() < 0) {
      throw new IllegalArgumentException("Bft Block reward in config cannot be negative");
    }

    final BlockRewardProcessor mainnetRewardProcessor =
        BlockRewardProcessor.of(Wei.of(configOptions.getBlockRewardWei()));

    return builder
        .blockHeaderValidatorBuilder(
            (feeMarket, gasCalculator, gasLimitCalculator) ->
                createBlockHeaderRuleset(configOptions, feeMarket))
        .ommerHeaderValidatorBuilder(
            (feeMarket, gasCalculator, gasLimitCalculator) ->
                createBlockHeaderRuleset(configOptions, feeMarket))
        .blockBodyValidatorBuilder(MainnetBlockBodyValidator::new)
        .blockValidatorBuilder(MainnetBlockValidatorBuilder::frontier)
        .blockImporterBuilder(this::createBlockImporter)
        .difficultyCalculator((time, parent) -> BigInteger.ONE)
        // BFT is a PoA consensus, so specs must not be marked as PoS even when the network is
        // configured with an execution fork that is PoS on mainnet (Paris and later). Otherwise
        // any behaviour conditioned on ProtocolSpec.isPoS() would wrongly follow the PoS path.
        .isPoS(false)
        // Same for slot duration: Paris overwrites the genesis block period with the PoS slot
        // (default 12s). eth_estimateGas pending headers advance by getSlotDuration().toSeconds(),
        // so keep the BFT block period here. eth_simulateV1 still uses a fixed PoS slot elsewhere.
        // Block production itself still reads blockperiodseconds / xblockperiodmilliseconds
        // from BftConfigOptions (BlockTimer), not from ProtocolSpec.slotDuration.
        .slotDuration(blockPeriodDuration(configOptions))
        .blockHeaderFunctions(BftBlockHeaderFunctions.forOnchainBlock(bftExtraDataCodec))
        .blockRewardProcessorBuilder(
            transactionProcessor ->
                // Only a configured beneficiary contract and a non-zero reward change anything.
                // Otherwise the reward is paid exactly as before.
                configOptions.getBeneficiariesContractAddress().isPresent()
                        && !mainnetRewardProcessor.getBlockReward().isZero()
                    ? new ContractBeneficiaryBlockRewardProcessor(
                        transactionProcessor,
                        configOptions.getBeneficiariesContractAddress().get(),
                        mainnetRewardProcessor)
                    : mainnetRewardProcessor)
        .withdrawalsValidator(new WithdrawalsValidator.NotApplicableWithdrawals())
        .miningBeneficiaryCalculator(
            header -> configOptions.getMiningBeneficiary().orElseGet(header::getCoinbase))
        .gasLimitCalculatorBuilder(createCustomGasCalculator(builder, configOptions));
  }

  /**
   * Slot duration used by pending-block RPC. Prefer {@code xblockperiodmilliseconds} when set
   * (test-only); otherwise {@code blockperiodseconds}.
   *
   * <p>{@link
   * org.hyperledger.besu.ethereum.transaction.TransactionSimulator#simulatePendingBlockHeader()}
   * advances the pending timestamp with {@link Duration#toSeconds()}, which truncates a sub-second
   * period to 0 and would reuse the head timestamp. Cap the converted period at a minimum of 1
   * second (ceiling of whole seconds) so estimate/simulate still move forward. Production block
   * timing is unaffected: {@code BlockTimer} reads the raw config period.
   */
  private static Duration blockPeriodDuration(final BftConfigOptions configOptions) {
    final long millis = configOptions.getBlockPeriodMilliseconds();
    if (millis > 0) {
      final long seconds = Math.max(1L, (millis + 999L) / 1000L);
      return Duration.ofSeconds(seconds);
    }
    return Duration.ofSeconds(configOptions.getBlockPeriodSeconds());
  }

  private ProtocolSpecBuilder.GasLimitCalculatorBuilder createCustomGasCalculator(
      final ProtocolSpecBuilder builder, final BftConfigOptions configOptions) {
    final OptionalLong perTxGasLimit = configOptions.getTransactionGasLimit();
    if (perTxGasLimit.isEmpty()) {
      return builder.getGasLimitCalculatorBuilder();
    }

    final long cap = perTxGasLimit.getAsLong();
    if (cap < 0 || cap > blockGasLimit) {
      throw new IllegalArgumentException(
          "config.bft."
              + JsonBftConfigOptions.TRANSACTION_GAS_LIMIT
              + " ("
              + cap
              + ") must be >= 0 and <= the genesis block gas limit ("
              + blockGasLimit
              + ")");
    }

    // Pass the raw configured cap. 0 disables the BFT override (keep fork caps); N > 0 overrides
    // tx.gas, intrinsic/storage, and EIP-8037 execution-gas caps to N (can raise above
    // Osaka/Amsterdam defaults). Do not rewrite 0 to Long.MAX_VALUE — that used to disable
    // EIP-7825 via the "no cap" sentinel.
    //
    // ProtocolScheduleBuilder reuses the previous milestone's ProtocolSpecBuilder when inserting a
    // BFT transition, so the builder may already carry an earlier fork's override. An explicit 0
    // must unwrap those overrides; otherwise block N would keep the previous pertxgaslimit.
    final ProtocolSpecBuilder.GasLimitCalculatorBuilder currentBuilder =
        builder.getGasLimitCalculatorBuilder();
    if (cap == 0L) {
      return (feeMarket, gasCalculator, blobSchedule) ->
          unwrapBftTransactionGasLimitOverride(
              currentBuilder.apply(feeMarket, gasCalculator, blobSchedule));
    }
    return (feeMarket, gasCalculator, blobSchedule) -> {
      final GasLimitCalculator delegate =
          currentBuilder.apply(feeMarket, gasCalculator, blobSchedule);
      return new TransactionGasLimitOverrideGasLimitCalculator(delegate, cap);
    };
  }

  private static GasLimitCalculator unwrapBftTransactionGasLimitOverride(
      final GasLimitCalculator calculator) {
    GasLimitCalculator current = calculator;
    while (current instanceof TransactionGasLimitOverrideGasLimitCalculator override) {
      current = override.getDelegate();
    }
    return current;
  }
}
