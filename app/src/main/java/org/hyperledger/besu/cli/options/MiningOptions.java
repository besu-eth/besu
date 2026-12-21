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
package org.hyperledger.besu.cli.options;

import static com.google.common.base.Preconditions.checkNotNull;
import static java.util.Collections.singletonList;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.DEFAULT_PLUGIN_BLOCK_TXS_SELECTION_MAX_TIME;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.DEFAULT_POA_BLOCK_TXS_SELECTION_MAX_TIME;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.DEFAULT_POS_BLOCK_TXS_SELECTION_MAX_TIME;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.MutableInitValues.DEFAULT_EXTRA_DATA;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.MutableInitValues.DEFAULT_MIN_PRIORITY_FEE_PER_GAS;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.MutableInitValues.DEFAULT_MIN_TRANSACTION_GAS_PRICE;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_MEMPOOL_PREWARM_GAS_LIMIT_MULTIPLIER;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_MEMPOOL_PREWARM_THREADS;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_BLOCK_CREATION_MAX_TIME;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_BLOCK_CREATION_REPETITION_MIN_DURATION;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_BLOCK_FINALIZATION_TIMEOUT_MS;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_BLOCK_PROPOSAL_VALIDATE_EXECUTION;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_BUILT_BLOCK_CACHE_SIZE;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_SKIP_BUILT_BLOCK_EXECUTION;
import static org.hyperledger.besu.ethereum.core.MiningConfiguration.Unstable.DEFAULT_POS_SLOT_DURATION_SECS;

import org.hyperledger.besu.cli.converter.PositiveNumberConverter;
import org.hyperledger.besu.cli.util.CommandLineUtils;
import org.hyperledger.besu.config.GenesisConfigOptions;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration.MutableInitValues;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.plugin.services.TransactionSelectionService;
import org.hyperledger.besu.util.number.PositiveNumber;

import java.util.List;
import java.util.OptionalInt;

import jakarta.validation.constraints.Positive;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import picocli.CommandLine;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/** The Mining CLI options. */
public class MiningOptions implements CLIOptions<MiningConfiguration> {

  @Option(
      names = {"--miner-extra-data"},
      description =
          "A hex string representing the (32) bytes to be included in the extra data "
              + "field of a mined block (default: ${DEFAULT-VALUE})")
  private Bytes extraData = DEFAULT_EXTRA_DATA;

  @Option(
      names = {"--min-gas-price"},
      description =
          "Minimum price (in Wei) offered by a transaction for it to be included in a mined "
              + "block (default: ${DEFAULT-VALUE})")
  private Wei minTransactionGasPrice = DEFAULT_MIN_TRANSACTION_GAS_PRICE;

  @Option(
      names = {"--min-priority-fee"},
      description =
          "Minimum priority fee per gas (in Wei) offered by a transaction for it to be included in a "
              + "block (default: ${DEFAULT-VALUE})")
  private Wei minPriorityFeePerGas = DEFAULT_MIN_PRIORITY_FEE_PER_GAS;

  @Option(
      names = {"--target-gas-limit"},
      description =
          "Sets target gas limit per block."
              + " If set, each block's gas limit will approach this setting over time.")
  private Long targetGasLimit = null;

  @Option(
      names = {"--block-txs-selection-max-time"},
      converter = PositiveNumberConverter.class,
      description =
          "Specifies the maximum time, in milliseconds, that could be spent selecting transactions to be included in the block on PoS networks."
              + " Not compatible with PoA networks, see poa-block-txs-selection-max-time. (default: ${DEFAULT-VALUE})")
  private PositiveNumber posBlockTxsSelectionMaxTime = DEFAULT_POS_BLOCK_TXS_SELECTION_MAX_TIME;

  @Option(
      names = {"--poa-block-txs-selection-max-time"},
      converter = PositiveNumberConverter.class,
      description =
          "Specifies the maximum time that could be spent selecting transactions to be included in the block, as a percentage of the fixed block time of the PoA network."
              + " To be only used on PoA networks, for PoS networks see block-txs-selection-max-time."
              + " (default: ${DEFAULT-VALUE})")
  private PositiveNumber poaBlockTxsSelectionMaxTime = DEFAULT_POA_BLOCK_TXS_SELECTION_MAX_TIME;

  @Option(
      names = {"--plugin-block-txs-selection-max-time"},
      converter = PositiveNumberConverter.class,
      description =
          "Specifies the maximum time that plugins could spent selecting transactions to be included in the block, as a percentage of the max block selection time."
              + " (default: ${DEFAULT-VALUE})")
  private PositiveNumber pluginBlockTxsSelectionMaxTime =
      DEFAULT_PLUGIN_BLOCK_TXS_SELECTION_MAX_TIME;

  @Option(
      names = {"--max-blobs-per-transaction"},
      description =
          "Maximum number of blobs allowed per transaction in the transaction pool and when building blocks. "
              + "Block validation always uses the protocol limit. Values above the protocol limit are clamped. "
              + "Only applies from Osaka hardfork onwards. (default: protocol limit)")
  private Integer maxBlobsPerTransaction = null;

  @Option(
      names = {"--max-blobs-per-block"},
      description =
          "Maximum number of blobs allowed per block when building blocks. "
              + "Only applies from Osaka hardfork onwards. Values above the protocol maximum are clamped. (default: protocol maximum)")
  private Integer maxBlobsPerBlock = null;

  @Option(
      names = {"--mempool-prewarm-enabled"},
      paramLabel = "<Boolean>",
      description =
          "Execute pending transactions against the head state between blocks, so the state the next block is likely to read is cached when it arrives"
              + " (default: true on mainnet, Sepolia, Hoodi and Ephemery with Bonsai storage, false otherwise)",
      fallbackValue = "true",
      arity = "0..1")
  private Boolean mempoolPrewarmEnabled = null;

  @CommandLine.ArgGroup(validate = false)
  private final Unstable unstableOptions = new Unstable();

  static class Unstable {

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-block-creation-max-time"},
        description =
            "Specifies the maximum time, in milliseconds, a PoS block creation jobs is allowed to run. Must be positive and ≤ 12000 (default: ${DEFAULT-VALUE} milliseconds)")
    private Long posBlockCreationMaxTime = DEFAULT_POS_BLOCK_CREATION_MAX_TIME;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-block-creation-repetition-min-duration"},
        description =
            "If a PoS block creation repetition takes less than this duration, in milliseconds,"
                + " then it waits before next repetition. Must be positive and ≤ 2000 (default: ${DEFAULT-VALUE} milliseconds)")
    private Long posBlockCreationRepetitionMinDuration =
        DEFAULT_POS_BLOCK_CREATION_REPETITION_MIN_DURATION;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-slot-duration"},
        description = "The slot duration in PoS in seconds (default: ${DEFAULT-VALUE})")
    @Positive
    Integer posSlotDuration = DEFAULT_POS_SLOT_DURATION_SECS;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-block-finalization-timeout-ms"},
        description =
            "Specifies the maximum time, in milliseconds, to wait for block building to complete when only an empty block is available (default: ${DEFAULT-VALUE} milliseconds)")
    private Long posBlockFinalizationTimeoutMs = DEFAULT_POS_BLOCK_FINALIZATION_TIMEOUT_MS;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-block-proposal-validate-execution"},
        arity = "0..1",
        fallbackValue = "true",
        description =
            "Validate each block built for a proposal by executing it again before offering it as the payload. This delays every proposal by about as long as building it took (default: ${DEFAULT-VALUE})")
    private Boolean posBlockProposalValidateExecution =
        DEFAULT_POS_BLOCK_PROPOSAL_VALIDATE_EXECUTION;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xmempool-prewarm-threads"},
        description =
            "Number of threads that execute pending transactions to prewarm the state (default: ${DEFAULT-VALUE})")
    Integer mempoolPrewarmThreads = DEFAULT_MEMPOOL_PREWARM_THREADS;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xmempool-prewarm-gas-limit-multiplier"},
        description =
            "Gas the prewarming executes for each head, as a multiple of the block gas limit (default: ${DEFAULT-VALUE})")
    Integer mempoolPrewarmGasLimitMultiplier = DEFAULT_MEMPOOL_PREWARM_GAS_LIMIT_MULTIPLIER;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-skip-built-block-execution"},
        arity = "0..1",
        fallbackValue = "true",
        description =
            "Import a block built by this node without executing it, reusing the outputs and the trie log of building it. Applies only to blocks with transactions when using Bonsai without a plugin trie log factory. Risk: if a node produces an invalid block (due to some bug), skipping execution might cause it to import this block, which other nodes reject (default: ${DEFAULT-VALUE})")
    private Boolean posSkipBuiltBlockExecution = DEFAULT_POS_SKIP_BUILT_BLOCK_EXECUTION;

    @CommandLine.Option(
        hidden = true,
        names = {"--Xpos-built-block-cache-size"},
        description =
            "Number of blocks built by this node kept for importing them without executing them. Effective only when --Xpos-skip-built-block-execution is enabled. Every block built for a payload is kept, so the size should exceed the number of blocks built after the one engine_getPayload returns (default: ${DEFAULT-VALUE})")
    private Long posBuiltBlockCacheSize = DEFAULT_POS_BUILT_BLOCK_CACHE_SIZE;
  }

  private TransactionSelectionService transactionSelectionService;
  private boolean mempoolPrewarmEnabledByDefault = false;

  private MiningOptions() {}

  /**
   * Create mining options.
   *
   * @return the mining options
   */
  public static MiningOptions create() {
    return new MiningOptions();
  }

  /**
   * Set the transaction selection service
   *
   * @param transactionSelectionService the transaction selection service
   */
  public void setTransactionSelectionService(
      final TransactionSelectionService transactionSelectionService) {
    this.transactionSelectionService = transactionSelectionService;
  }

  /**
   * Sets the default for mempool prewarming when {@code --mempool-prewarm-enabled} is not set.
   *
   * @param enabledByDefault the default for the node's network and storage format
   */
  public void setMempoolPrewarmEnabledByDefault(final boolean enabledByDefault) {
    this.mempoolPrewarmEnabledByDefault = enabledByDefault;
  }

  /**
   * Whether mempool prewarming is enabled.
   *
   * @return the value of {@code --mempool-prewarm-enabled}, or the default when it is not set
   */
  private boolean isMempoolPrewarmEnabled() {
    return mempoolPrewarmEnabled != null ? mempoolPrewarmEnabled : mempoolPrewarmEnabledByDefault;
  }

  /**
   * Validate that there are no inconsistencies in the specified options. For example that the
   * options are valid for the selected implementation.
   *
   * @param commandLine the full commandLine to check all the options specified by the user
   * @param genesisConfigOptions genesis config determines whether we are running PoA or PoS
   * @param isBuiltInGenesis true when the active genesis is a Besu built-in network (no
   *     --genesis-file override)
   * @param logger the logger
   */
  public void validate(
      final CommandLine commandLine,
      final GenesisConfigOptions genesisConfigOptions,
      final boolean isBuiltInGenesis,
      final Logger logger) {

    if (unstableOptions.posBlockCreationMaxTime <= 0
        || unstableOptions.posBlockCreationMaxTime > DEFAULT_POS_BLOCK_CREATION_MAX_TIME) {
      throw new ParameterException(
          commandLine,
          "--Xpos-block-creation-max-time must be positive and ≤ "
              + DEFAULT_POS_BLOCK_CREATION_MAX_TIME);
    }

    if (unstableOptions.posBlockCreationRepetitionMinDuration <= 0
        || unstableOptions.posBlockCreationRepetitionMinDuration > 2000) {
      throw new ParameterException(
          commandLine, "--Xpos-block-creation-repetition-min-duration must be positive and ≤ 2000");
    }

    if (unstableOptions.posBlockFinalizationTimeoutMs < 0
        || unstableOptions.posBlockFinalizationTimeoutMs > 12000) {
      throw new ParameterException(
          commandLine, "--Xpos-block-finalization-timeout-ms must be non-negative and ≤ 12000");
    }

    if (unstableOptions.mempoolPrewarmThreads <= 0) {
      throw new ParameterException(commandLine, "--Xmempool-prewarm-threads must be positive");
    }

    if (unstableOptions.mempoolPrewarmGasLimitMultiplier <= 0) {
      throw new ParameterException(
          commandLine, "--Xmempool-prewarm-gas-limit-multiplier must be positive");
    }

    if (unstableOptions.posBuiltBlockCacheSize < 1) {
      throw new ParameterException(commandLine, "--Xpos-built-block-cache-size must be positive");
    }

    CommandLineUtils.failIfOptionDoesntMeetRequirement(
        commandLine,
        "--block-txs-selection-max-time can only be used on networks with PoS support in the genesis file,"
            + " see --poa-block-txs-selection-max-time instead",
        genesisConfigOptions.hasPos(),
        singletonList("--block-txs-selection-max-time"));

    CommandLineUtils.failIfOptionDoesntMeetRequirement(
        commandLine,
        "--poa-block-txs-selection-max-time can be only used with PoA networks,"
            + " see --block-txs-selection-max-time instead",
        genesisConfigOptions.isPoa(),
        singletonList("--poa-block-txs-selection-max-time"));

    if (maxBlobsPerTransaction != null && maxBlobsPerTransaction < 0) {
      throw new ParameterException(
          commandLine, "--max-blobs-per-transaction must be a non-negative value");
    }

    if (maxBlobsPerBlock != null && maxBlobsPerBlock < 0) {
      throw new ParameterException(
          commandLine, "--max-blobs-per-block must be a non-negative value");
    }

    if (maxBlobsPerBlock != null
        && maxBlobsPerTransaction != null
        && maxBlobsPerBlock < maxBlobsPerTransaction) {
      logger.warn(
          "--max-blobs-per-block ({}) is less than --max-blobs-per-transaction ({}). "
              + "The block limit will be the binding constraint during block building.",
          maxBlobsPerBlock,
          maxBlobsPerTransaction);
    }

    if (targetGasLimit != null
        && isBuiltInGenesis
        && genesisConfigOptions.getAmsterdamTime().isPresent()) {
      logger.warn(
          "--target-gas-limit is set to {} but Amsterdam is scheduled (at timestamp {}). "
              + "From Amsterdam onwards the consensus layer supplies targetGasLimit via "
              + "engine_forkchoiceUpdatedV4 and will override this CLI value when building payloads.",
          targetGasLimit,
          genesisConfigOptions.getAmsterdamTime().getAsLong());
    }
  }

  static MiningOptions fromConfig(final MiningConfiguration miningConfiguration) {
    final MiningOptions miningOptions = MiningOptions.create();
    miningOptions.setTransactionSelectionService(
        miningConfiguration.getTransactionSelectionService());
    miningOptions.extraData = miningConfiguration.getExtraData();
    miningOptions.minTransactionGasPrice = miningConfiguration.getMinTransactionGasPrice();
    miningOptions.minPriorityFeePerGas = miningConfiguration.getMinPriorityFeePerGas();
    miningOptions.posBlockTxsSelectionMaxTime =
        miningConfiguration.getPosBlockTxsSelectionMaxTime();
    miningOptions.poaBlockTxsSelectionMaxTime =
        miningConfiguration.getPoaBlockTxsSelectionMaxTime();
    miningOptions.pluginBlockTxsSelectionMaxTime =
        miningConfiguration.getPluginBlockTxsSelectionMaxTime();
    miningConfiguration
        .getMaxBlobsPerTransaction()
        .ifPresent(v -> miningOptions.maxBlobsPerTransaction = v);
    miningConfiguration.getMaxBlobsPerBlock().ifPresent(v -> miningOptions.maxBlobsPerBlock = v);
    miningOptions.mempoolPrewarmEnabled = miningConfiguration.isMempoolPrewarmEnabled();

    miningOptions.unstableOptions.posBlockCreationMaxTime =
        miningConfiguration.getUnstable().getPosBlockCreationMaxTime();
    miningOptions.unstableOptions.posBlockCreationRepetitionMinDuration =
        miningConfiguration.getUnstable().getPosBlockCreationRepetitionMinDuration();
    miningOptions.unstableOptions.posSlotDuration =
        miningConfiguration.getUnstable().getPosSlotDuration();
    miningOptions.unstableOptions.posBlockFinalizationTimeoutMs =
        miningConfiguration.getUnstable().getPosBlockFinalizationTimeoutMs();
    miningOptions.unstableOptions.posBlockProposalValidateExecution =
        miningConfiguration.getUnstable().getPosBlockProposalValidateExecution();
    miningOptions.unstableOptions.mempoolPrewarmThreads =
        miningConfiguration.getUnstable().getMempoolPrewarmThreads();
    miningOptions.unstableOptions.mempoolPrewarmGasLimitMultiplier =
        miningConfiguration.getUnstable().getMempoolPrewarmGasLimitMultiplier();
    miningOptions.unstableOptions.posSkipBuiltBlockExecution =
        miningConfiguration.getUnstable().getPosSkipBuiltBlockExecution();
    miningOptions.unstableOptions.posBuiltBlockCacheSize =
        miningConfiguration.getUnstable().getPosBuiltBlockCacheSize();

    miningConfiguration.getTargetGasLimit().ifPresent(tgl -> miningOptions.targetGasLimit = tgl);
    return miningOptions;
  }

  @Override
  public MiningConfiguration toDomainObject() {
    checkNotNull(
        transactionSelectionService,
        "transactionSelectionService must be set before using this object");

    final var updatableInitValuesBuilder =
        MutableInitValues.builder()
            .extraData(extraData)
            .minTransactionGasPrice(minTransactionGasPrice)
            .minPriorityFeePerGas(minPriorityFeePerGas);

    if (maxBlobsPerTransaction != null) {
      updatableInitValuesBuilder.maxBlobsPerTransaction(maxBlobsPerTransaction);
    }

    if (targetGasLimit != null) {
      updatableInitValuesBuilder.targetGasLimit(targetGasLimit);
    }

    return ImmutableMiningConfiguration.builder()
        .transactionSelectionService(transactionSelectionService)
        .mutableInitValues(updatableInitValuesBuilder.build())
        .maxBlobsPerBlock(
            maxBlobsPerBlock != null ? OptionalInt.of(maxBlobsPerBlock) : OptionalInt.empty())
        .posBlockTxsSelectionMaxTime(posBlockTxsSelectionMaxTime)
        .poaBlockTxsSelectionMaxTime(poaBlockTxsSelectionMaxTime)
        .pluginBlockTxsSelectionMaxTime(pluginBlockTxsSelectionMaxTime)
        .isMempoolPrewarmEnabled(isMempoolPrewarmEnabled())
        .unstable(
            ImmutableMiningConfiguration.Unstable.builder()
                .posBlockCreationMaxTime(unstableOptions.posBlockCreationMaxTime)
                .posBlockCreationRepetitionMinDuration(
                    unstableOptions.posBlockCreationRepetitionMinDuration)
                .posSlotDuration(unstableOptions.posSlotDuration)
                .posBlockFinalizationTimeoutMs(unstableOptions.posBlockFinalizationTimeoutMs)
                .posBlockProposalValidateExecution(
                    unstableOptions.posBlockProposalValidateExecution)
                .mempoolPrewarmThreads(unstableOptions.mempoolPrewarmThreads)
                .mempoolPrewarmGasLimitMultiplier(unstableOptions.mempoolPrewarmGasLimitMultiplier)
                .posSkipBuiltBlockExecution(unstableOptions.posSkipBuiltBlockExecution)
                .posBuiltBlockCacheSize(unstableOptions.posBuiltBlockCacheSize)
                .build())
        .build();
  }

  @Override
  public List<String> getCLIOptions() {
    return CommandLineUtils.getCLIOptions(this, new MiningOptions());
  }
}
