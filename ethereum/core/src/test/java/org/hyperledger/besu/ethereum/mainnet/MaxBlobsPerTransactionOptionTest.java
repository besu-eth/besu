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
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class MaxBlobsPerTransactionOptionTest {

  private static final String OSAKA_GENESIS =
      """
      {"config": {"chainId": 1337, "londonBlock": 0, "terminalTotalDifficulty": 0,
        "shanghaiTime": 0, "cancunTime": 0, "pragueTime": 0, "osakaTime": 0,
        "depositContractAddress": "0x00000000219ab540356cbb839cbe05303d7705fa",
        "blobSchedule": {
          "cancun": {"target": 3, "max": 6, "baseFeeUpdateFraction": 3338477},
          "prague": {"target": 6, "max": 9, "baseFeeUpdateFraction": 5007716},
          "osaka": {"target": 6, "max": 9, "baseFeeUpdateFraction": 5007716}}}}
      """;

  private static final KeyPair KEYS = SignatureAlgorithmFactory.getInstance().generateKeyPair();

  // Block import validates transactions in an imported block with these params.
  private static ValidationResult<TransactionInvalidReason> validateAsInImportedBlock(
      final MiningConfiguration miningConfiguration, final Transaction tx) {
    final ProtocolSchedule schedule =
        MainnetProtocolSchedule.fromConfig(
            GenesisConfig.fromConfig(OSAKA_GENESIS).getConfigOptions(),
            EvmConfiguration.DEFAULT,
            miningConfiguration,
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    final ProtocolSpec spec =
        schedule.getByBlockHeader(
            new BlockHeaderTestFixture().number(1).timestamp(12).buildHeader());
    assertThat(spec.getHardforkId().name()).isEqualTo("OSAKA");
    return spec.getTransactionValidatorFactory()
        .get()
        .validate(
            tx,
            Optional.of(Wei.of(7)),
            Optional.of(Wei.ONE),
            TransactionValidationParams.processingBlock());
  }

  // A blob transaction as it appears in a block: versioned hashes, no sidecar.
  private static Transaction twoBlobTransaction() {
    return new TransactionTestFixture()
        .type(TransactionType.BLOB)
        .to(Optional.of(Address.fromHexString("0xaa")))
        .gasLimit(21_000)
        .versionedHashes(
            Optional.of(
                List.of(
                    new VersionedHash(VersionedHash.SHA256_VERSION_ID, Hash.ZERO),
                    new VersionedHash(VersionedHash.SHA256_VERSION_ID, Hash.EMPTY))))
        .createTransaction(KEYS);
  }

  @Test
  void twoBlobTransactionIsValidInABlockWithDefaultSettings() {
    assertThat(validateAsInImportedBlock(MiningConfiguration.newDefault(), twoBlobTransaction()))
        .matches(ValidationResult::isValid, "valid");
  }

  @Test
  void lowerMaxBlobsPerTransactionDoesNotRejectValidBlocks() {
    final MiningConfiguration maxOneBlobPerTx =
        ImmutableMiningConfiguration.builder()
            .mutableInitValues(
                ImmutableMiningConfiguration.MutableInitValues.builder()
                    .maxBlobsPerTransaction(1)
                    .build())
            .build();
    final ValidationResult<TransactionInvalidReason> result =
        validateAsInImportedBlock(maxOneBlobPerTx, twoBlobTransaction());
    assertThat(result.isValid())
        .as(
            () ->
                "a 2-blob tx in a block, with --max-blobs-per-transaction=1: "
                    + result.getErrorMessage())
        .isTrue();
  }

  @Test
  void higherMaxBlobsPerTransactionDoesNotAcceptInvalidBlocks() {
    final MiningConfiguration maxNineBlobsPerTx =
        ImmutableMiningConfiguration.builder()
            .mutableInitValues(
                ImmutableMiningConfiguration.MutableInitValues.builder()
                    .maxBlobsPerTransaction(9)
                    .build())
            .build();
    final List<VersionedHash> sevenHashes =
        IntStream.range(0, 7)
            .mapToObj(
                i -> new VersionedHash(VersionedHash.SHA256_VERSION_ID, Hash.hash(Bytes.of(i))))
            .toList();
    final Transaction sevenBlobTx =
        new TransactionTestFixture()
            .type(TransactionType.BLOB)
            .to(Optional.of(Address.fromHexString("0xaa")))
            .gasLimit(21_000)
            .versionedHashes(Optional.of(sevenHashes))
            .createTransaction(KEYS);
    // execution-specs osaka: BLOB_COUNT_LIMIT = 6, so this transaction makes a block invalid
    assertThat(validateAsInImportedBlock(MiningConfiguration.newDefault(), sevenBlobTx).isValid())
        .as("control: default settings reject a 7-blob tx")
        .isFalse();
    assertThat(validateAsInImportedBlock(maxNineBlobsPerTx, sevenBlobTx).isValid())
        .as("a 7-blob tx in a block, with --max-blobs-per-transaction=9")
        .isFalse();
  }
}
