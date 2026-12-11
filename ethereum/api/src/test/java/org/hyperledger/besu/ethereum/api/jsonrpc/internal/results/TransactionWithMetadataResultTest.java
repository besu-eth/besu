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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.query.TransactionWithMetadata;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

public class TransactionWithMetadataResultTest {

  @Test
  public void eip1559TransactionWithShortWeiVals() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    TransactionWithMetadataResult zeroPriorityFeeTx =
        new TransactionWithMetadataResult(
            new TransactionWithMetadata(
                new TransactionTestFixture()
                    .type(TransactionType.EIP1559)
                    .maxFeePerGas(Optional.of(Wei.ONE))
                    .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
                    .createTransaction(gen.generateKeyPair()),
                0L,
                Optional.of(Wei.of(7L)),
                Hash.ZERO,
                0,
                0L));

    assertThat(zeroPriorityFeeTx.getMaxFeePerGas()).isEqualTo("0x1");
    assertThat(zeroPriorityFeeTx.getMaxPriorityFeePerGas()).isEqualTo("0x0");
  }

  @Test
  public void eip1559TransactionFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction transaction = gen.transaction(TransactionType.EIP1559);
    TransactionWithMetadataResult tcr =
        new TransactionWithMetadataResult(
            new TransactionWithMetadata(
                transaction, 0L, Optional.of(Wei.of(7L)), Hash.ZERO, 0, 0L));
    assertThat(tcr.getMaxFeePerGas()).isNotEmpty();
    assertThat(tcr.getMaxPriorityFeePerGas()).isNotEmpty();
    assertThat(tcr.getGasPrice()).isNotEmpty();
    assertThat(tcr.getGasPrice())
        .isEqualTo(Quantity.create(transaction.getEffectiveGasPrice(Optional.of(Wei.of(7L)))));
  }

  @Test
  public void legacyTransactionPostLondonFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction transaction = gen.transaction(TransactionType.FRONTIER);
    TransactionWithMetadataResult tcr =
        new TransactionWithMetadataResult(
            new TransactionWithMetadata(
                transaction, 0L, Optional.of(Wei.of(7L)), Hash.ZERO, 0, 0L));
    assertThat(tcr.getMaxFeePerGas()).isNull();
    assertThat(tcr.getMaxPriorityFeePerGas()).isNull();
    assertThat(tcr.getGasPrice()).isNotEmpty();
    assertThat(tcr.getGasPrice())
        .isEqualTo(Quantity.create(transaction.getGasPrice().orElseThrow()));
  }

  @Test
  public void legacyTransactionPreLondonFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction transaction = gen.transaction(TransactionType.FRONTIER);
    TransactionWithMetadataResult tcr =
        new TransactionWithMetadataResult(
            new TransactionWithMetadata(transaction, 0L, Optional.empty(), Hash.ZERO, 0, 0L));
    assertThat(tcr.getMaxFeePerGas()).isNull();
    assertThat(tcr.getMaxPriorityFeePerGas()).isNull();
    assertThat(tcr.getGasPrice()).isNotEmpty();
    assertThat(tcr.getGasPrice())
        .isEqualTo(Quantity.create(transaction.getGasPrice().orElseThrow()));
  }

  @Test
  public void accessListTransactionFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction transaction = gen.transaction(TransactionType.ACCESS_LIST);
    final TransactionWithMetadataResult transactionWithMetadataResult =
        new TransactionWithMetadataResult(
            new TransactionWithMetadata(
                transaction,
                136,
                Optional.empty(),
                Hash.fromHexString(
                    "0xfc84c3946cb419cbd8c2c68d5e79a3b2a03a8faff4d9e2be493f5a07eb5da95e"),
                0,
                0L));

    assertThat(transactionWithMetadataResult.getGasPrice()).isNotEmpty();
    assertThat(transactionWithMetadataResult.getMaxFeePerGas()).isNull();
    assertThat(transactionWithMetadataResult.getMaxPriorityFeePerGas()).isNull();
    final ObjectMapper objectMapper = new ObjectMapper();
    final JsonNode transactionCompleteResultJson =
        objectMapper.valueToTree(transactionWithMetadataResult);
    final List<JsonNode> accessListJson =
        ImmutableList.copyOf(transactionCompleteResultJson.get("accessList").elements());
    assertThat(accessListJson).hasSizeGreaterThan(0);
    accessListJson.forEach(
        accessListEntryJson -> {
          assertThat(accessListEntryJson.get("address").asText()).matches("^0x\\X{40}$");
          ImmutableList.copyOf(accessListEntryJson.get("storageKeys").elements())
              .forEach(
                  storageKeyJson -> assertThat(storageKeyJson.asText()).matches("^0x\\X{64}$"));
        });
  }

  @Test
  public void pendingContractCreationKeepsNullFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction contractCreation =
        new TransactionTestFixture().to(Optional.empty()).createTransaction(gen.generateKeyPair());

    final JsonNode json =
        new ObjectMapper().valueToTree(new TransactionBaseResult(contractCreation));

    for (final String field :
        List.of("to", "blockHash", "blockNumber", "transactionIndex", "blockTimestamp")) {
      assertThat(json.has(field)).as(field).isTrue();
      assertThat(json.get(field).isNull()).as(field).isTrue();
    }
  }

  @Test
  public void frameTransactionRendersMaxFee() {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .createTransaction(new BlockDataGenerator().generateKeyPair());

    final JsonNode json =
        new ObjectMapper()
            .valueToTree(
                new TransactionWithMetadataResult(
                    new TransactionWithMetadata(
                        frameTx, 0L, Optional.of(Wei.of(7L)), Hash.ZERO, 0, 0L)));

    assertThat(json.get("maxFee").asText()).isEqualTo("0xde0b6b3a7640000");
    assertThat(json.get("maxPriorityFeePerGas").asText()).isEqualTo("0x1f4");
    // the base fee of 7 plus the full tip of 500
    assertThat(json.get("gasPrice").asText()).isEqualTo("0x1fb");
    assertThat(json.has("maxFeePerGas")).isFalse();
    assertThat(json.has("maxFeePerBlobGas")).isFalse();
  }

  @Test
  public void frameTransactionWithoutBaseFeeSpreadsMaxFeeOverGasLimit() {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .gasLimit(5000)
            .createTransaction(new BlockDataGenerator().generateKeyPair());

    final TransactionBaseResult result = new TransactionBaseResult(frameTx);

    // 1 ETH over 5000 gas
    assertThat(result.getGasPrice()).isEqualTo("0xb5e620f48000");
    assertThat(result.getMaxFee()).isEqualTo("0xde0b6b3a7640000");
    assertThat(result.getMaxFeePerGas()).isNull();
  }

  @Test
  public void frameTransactionRendersItsFramesAsIsAndItsProofs() throws JsonProcessingException {
    // The "mixed" EIP-8141 test vector (ethereum/EIPs#12845 at f3d69cfa,
    // assets/eip-8141/vectors.py): two proof frames lead a VERIFY frame without a target and a
    // SENDER frame.
    final Address verifier = Address.fromHexString("0x" + "22".repeat(20));
    final Transaction frameTx =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(7)
            .sender(Address.fromHexString("0x" + "11".repeat(20)))
            .frames(
                List.of(
                    new Frame(
                        Frame.MODE_PROOF,
                        0,
                        Optional.of(verifier),
                        8_000L,
                        0L,
                        Wei.ZERO,
                        ProofFrames.proofData(Bytes32.leftPad(Bytes.of(1)), Bytes32.ZERO, 2)),
                    new Frame(
                        Frame.MODE_PROOF,
                        0,
                        Optional.of(verifier),
                        8_000L,
                        0L,
                        Wei.ZERO,
                        ProofFrames.proofData(
                            Bytes32.leftPad(Bytes.of(2)), Bytes32.leftPad(Bytes.of(3)), 2)),
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK,
                        Optional.of(Address.ZERO),
                        80_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.fromHexString("0x12345678")),
                    new Frame(
                        Frame.MODE_SENDER,
                        0,
                        Optional.of(Address.fromHexString("0x" + "33".repeat(20))),
                        30_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.fromHexString("0x0080ff"))))
            .proofs(List.of(Bytes.fromHexString("0x0001"), Bytes.fromHexString("0x0002")))
            .maxFee(Wei.fromEth(1))
            .maxPriorityFeePerGas(Wei.of(1_000_000_000L))
            .versionedHashes(
                List.of(
                    VersionedHash.fromHexString(
                        "0x010657f37554c781402a22917dee2f75def7ab966d7b770905398eba3c444014")))
            .build();

    final ObjectMapper objectMapper = new ObjectMapper();
    final JsonNode json =
        objectMapper.valueToTree(
            new TransactionWithMetadataResult(
                new TransactionWithMetadata(
                    frameTx, 0L, Optional.of(Wei.of(7L)), Hash.ZERO, 0, 0L)));

    assertThat(json.get("hash").asText())
        .isEqualTo("0x7540f351e67cd65cc05a83912936b14e390b258341ee5dbbdd77f68222acc0f6");
    // A proof frame's data is key || msg || the length of its proof, which is in the proofs. The
    // zero address is no target, so the VERIFY frame has none.
    assertThat(json.get("frames"))
        .isEqualTo(
            objectMapper.readTree(
                """
                [
                  {"mode": "0x3", "flags": "0x0", "target": "%1$s", "executionGas": "0x1f40",
                   "stateGas": "0x0", "value": "0x0", "data": "%2$s"},
                  {"mode": "0x3", "flags": "0x0", "target": "%1$s", "executionGas": "0x1f40",
                   "stateGas": "0x0", "value": "0x0", "data": "%3$s"},
                  {"mode": "0x1", "flags": "0x3", "executionGas": "0x13880", "stateGas": "0x0",
                   "value": "0x0", "data": "0x12345678"},
                  {"mode": "0x2", "flags": "0x0", "target": "0x3333333333333333333333333333333333333333",
                   "executionGas": "0x7530", "stateGas": "0x0", "value": "0x0", "data": "0x0080ff"}
                ]
                """
                    .formatted(
                        verifier.getBytes().toHexString(),
                        "0x" + "00".repeat(31) + "01" + "00".repeat(32) + "00000002",
                        "0x" + "00".repeat(31) + "02" + "00".repeat(31) + "03" + "00000002")));
    assertThat(json.get("proofs")).isEqualTo(objectMapper.readTree("[\"0x0001\", \"0x0002\"]"));
  }

  @Test
  public void legacyTransactionStillOmitsNonNullFields() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final Transaction legacy =
        new TransactionTestFixture()
            .type(TransactionType.FRONTIER)
            .chainId(Optional.empty())
            .createTransaction(gen.generateKeyPair());

    final JsonNode json = new ObjectMapper().valueToTree(new TransactionBaseResult(legacy));

    for (final String field :
        List.of(
            "chainId",
            "accessList",
            "maxPriorityFeePerGas",
            "maxFeePerGas",
            "maxFeePerBlobGas",
            "maxFee",
            "blobVersionedHashes",
            "authorizationList",
            "yParity",
            "frames",
            "proofs")) {
      assertThat(json.has(field)).as(field).isFalse();
    }
  }
}
