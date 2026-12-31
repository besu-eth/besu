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
package org.hyperledger.besu.ethereum.mainnet;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPPrivateKey;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.CodeDelegation;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.vm.DebugOperationTracer;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder;
import org.hyperledger.besu.evm.tracing.TraceFrame;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * EIP-7702 adds {@code PER_EMPTY_ACCOUNT_COST - PER_AUTH_BASE_COST} (12,500) to the refund counter
 * for each authority that already exists, before execution begins. Struct logs must report that
 * accumulated counter.
 */
class CodeDelegationTraceRefundTest {

  private static final long EXISTING_AUTHORITY_REFUND = 12_500L;
  private static final long SSTORE_CLEAR_REFUND = 4_800L;
  private static final Address TARGET = Address.fromHexString("0xaaaa1");
  private static final Address COINBASE = Address.fromHexString("0x3000");
  // PUSH1 1 PUSH0 SSTORE PUSH0 PUSH0 SSTORE STOP, with slot 0 starting at 1
  private static final Bytes TARGET_CODE = Bytes.fromHexString("0x60015f555f5f5500");
  private static final Bytes REVERT_CODE = Bytes.fromHexString("0x60006000fd");
  private static final KeyPair SENDER_KEYS = keyPair("0x" + "11".repeat(32));
  private static final KeyPair AUTHORITY_KEYS = keyPair("0x" + "22".repeat(32));
  private static final Address SENDER = Address.extract(SENDER_KEYS.getPublicKey());
  private static final Address AUTHORITY = Address.extract(AUTHORITY_KEYS.getPublicKey());

  @ParameterizedTest
  @ValueSource(strings = {"prague", "osaka"})
  void structLogsIncludeExistingAuthorityRefundBeforeExecution(final String fork) {
    final TraceResult result = process(fork, TARGET_CODE, true, 1L);

    assertThat(result.processingResult.isSuccessful())
        .as("transaction result %s", result.processingResult)
        .isTrue();
    assertThat(result.frames).isNotEmpty();
    for (int i = 0; i < result.frames.size() - 1; i++) {
      assertThat(result.frames.get(i).getGasRefund())
          .as("refund before opcode %s", result.frames.get(i).getOpcode())
          .isEqualTo(EXISTING_AUTHORITY_REFUND);
    }
    assertThat(result.frames.getLast().getOpcode()).isEqualTo("STOP");
    assertThat(result.frames.getLast().getGasRefund())
        .isEqualTo(EXISTING_AUTHORITY_REFUND + SSTORE_CLEAR_REFUND);
  }

  @ParameterizedTest
  @ValueSource(strings = {"prague", "osaka"})
  void emptyAuthorityDoesNotAddAuthorizationRefund(final String fork) {
    final TraceResult result = process(fork, TARGET_CODE, false, 0L);

    assertThat(result.processingResult.isSuccessful())
        .as("transaction result %s", result.processingResult)
        .isTrue();
    assertThat(result.frames.getFirst().getGasRefund()).isZero();
    assertThat(result.frames.getLast().getGasRefund()).isEqualTo(SSTORE_CLEAR_REFUND);
  }

  @ParameterizedTest
  @ValueSource(strings = {"prague", "osaka"})
  void revertedCallStillReportsExistingAuthorityRefund(final String fork) {
    final TraceResult result = process(fork, REVERT_CODE, true, 1L);

    assertThat(result.processingResult.isSuccessful()).isFalse();
    assertThat(result.frames).isNotEmpty();
    assertThat(result.frames.getFirst().getGasRefund()).isEqualTo(EXISTING_AUTHORITY_REFUND);
  }

  private static TraceResult process(
      final String fork,
      final Bytes targetCode,
      final boolean authorityExists,
      final long authorityNonce) {
    final ProtocolSchedule protocolSchedule =
        MainnetProtocolSchedule.fromConfig(
            GenesisConfig.fromConfig(genesis(fork)).getConfigOptions(),
            EvmConfiguration.DEFAULT,
            MiningConfiguration.MINING_DISABLED,
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .number(1)
            .timestamp(1)
            .baseFeePerGas(Wei.ZERO)
            .gasLimit(30_000_000)
            .buildHeader();
    final MainnetTransactionProcessor processor =
        protocolSchedule.getByBlockHeader(header).getTransactionProcessor();

    final MutableWorldState worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater genesis = worldState.updater();
    genesis.createAccount(SENDER, 0, Wei.fromEth(1));
    final var targetAccount = genesis.createAccount(TARGET, 1, Wei.ZERO);
    targetAccount.setCode(targetCode);
    targetAccount.setStorageValue(UInt256.ZERO, UInt256.ONE);
    if (authorityExists) {
      genesis.createAccount(AUTHORITY, authorityNonce, Wei.ONE);
    }
    genesis.commit();

    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.DELEGATE_CODE)
            .chainId(BigInteger.valueOf(42))
            .nonce(0)
            .maxPriorityFeePerGas(Wei.ZERO)
            .maxFeePerGas(Wei.ZERO)
            .gasLimit(200_000)
            .to(TARGET)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .codeDelegations(
                List.of(
                    CodeDelegation.builder()
                        .chainId(BigInteger.valueOf(42))
                        .address(TARGET)
                        .nonce(authorityNonce)
                        .signAndBuild(AUTHORITY_KEYS)))
            .signAndBuild(SENDER_KEYS);

    final DebugOperationTracer tracer =
        new DebugOperationTracer(OpCodeTracerConfigBuilder.OpCodeTracerConfig.DEFAULT, true);
    final TransactionProcessingResult processingResult =
        processor.processTransaction(
            worldState.updater().updater(),
            header,
            transaction,
            COINBASE,
            tracer,
            (frame, number) -> Hash.ZERO,
            TransactionValidationParams.processingBlock(),
            Wei.ZERO);
    return new TraceResult(processingResult, tracer.getTraceFrames());
  }

  private static String genesis(final String fork) {
    final String osaka =
        "osaka".equals(fork)
            ? """
              , "osakaTime": 0,
                "blobSchedule": {
                  "cancun": {"target": 3, "max": 6, "baseFeeUpdateFraction": 3338477},
                  "prague": {"target": 6, "max": 9, "baseFeeUpdateFraction": 5007716},
                  "osaka": {"target": 6, "max": 9, "baseFeeUpdateFraction": 5007716}}
              """
            : """
              ,
                "blobSchedule": {
                  "cancun": {"target": 3, "max": 6, "baseFeeUpdateFraction": 3338477},
                  "prague": {"target": 6, "max": 9, "baseFeeUpdateFraction": 5007716}}
              """;
    return """
        {"config": {"chainId": 42, "homesteadBlock": 0, "eip150Block": 0, "eip155Block": 0,
          "eip158Block": 0, "byzantiumBlock": 0, "constantinopleBlock": 0, "petersburgBlock": 0,
          "istanbulBlock": 0, "berlinBlock": 0, "londonBlock": 0, "terminalTotalDifficulty": 0,
          "shanghaiTime": 0, "cancunTime": 0, "pragueTime": 0,
          "depositContractAddress": "0x00000000219ab540356cbb839cbe05303d7705fa"%s}}
        """
        .formatted(osaka);
  }

  private static KeyPair keyPair(final String privateKey) {
    return SignatureAlgorithmFactory.getInstance()
        .createKeyPair(
            SECPPrivateKey.create(Bytes32.fromHexString(privateKey), SignatureAlgorithm.ALGORITHM));
  }

  private record TraceResult(
      TransactionProcessingResult processingResult, List<TraceFrame> frames) {}
}
