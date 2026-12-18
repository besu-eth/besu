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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.query.TransactionReceiptWithMetadata;
import org.hyperledger.besu.ethereum.api.query.TransactionWithMetadata;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;

import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class FrameTransactionResultTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Address SENDER =
      Address.fromHexString("0x00000000000000000000000000000000000000aa");
  private static final Address TARGET =
      Address.fromHexString("0x00000000000000000000000000000000000000bb");
  private static final Address PAYER =
      Address.fromHexString("0x00000000000000000000000000000000000000cc");

  private static Transaction frameTransaction() {
    return new TransactionTestFixture()
        .type(TransactionType.FRAME)
        .sender(SENDER)
        .frames(
            List.of(
                new Frame(
                    Frame.MODE_VERIFY,
                    Frame.APPROVE_SCOPE_MASK,
                    Optional.empty(),
                    50_000L,
                    1_000L,
                    Wei.ZERO,
                    Bytes.EMPTY),
                new Frame(
                    Frame.MODE_SENDER,
                    0,
                    Optional.of(TARGET),
                    75_000L,
                    0L,
                    Wei.of(42),
                    Bytes.fromHexString("0xdeadbeef"))))
        .createTransaction(new BlockDataGenerator().generateKeyPair());
  }

  @Test
  void transactionCarriesFrames() {
    final JsonNode json =
        MAPPER.valueToTree(
            new TransactionWithMetadataResult(
                new TransactionWithMetadata(
                    frameTransaction(), 1L, Optional.of(Wei.of(7)), Hash.ZERO, 0, 0L)));

    assertThat(json.get("type").asText()).isEqualTo("0x6");
    assertThat(json.has("v")).isFalse();
    assertThat(json.has("r")).isFalse();
    assertThat(json.has("s")).isFalse();
    assertThat(json.has("yParity")).isFalse();

    final JsonNode verify = json.get("frames").get(0);
    assertThat(verify.get("mode").asText()).isEqualTo("0x1");
    assertThat(verify.get("flags").asText()).isEqualTo("0x3");
    assertThat(verify.has("target")).isFalse();
    assertThat(verify.get("executionGas").asText()).isEqualTo("0xc350");
    assertThat(verify.get("stateGas").asText()).isEqualTo("0x3e8");
    assertThat(verify.get("value").asText()).isEqualTo("0x0");
    assertThat(verify.get("data").asText()).isEqualTo("0x");

    final JsonNode sender = json.get("frames").get(1);
    assertThat(sender.get("mode").asText()).isEqualTo("0x2");
    assertThat(sender.get("target").asText()).isEqualTo(TARGET.toString());
    assertThat(sender.get("value").asText()).isEqualTo("0x2a");
    assertThat(sender.get("data").asText()).isEqualTo("0xdeadbeef");
  }

  @Test
  void otherTransactionTypesCarryNoFrames() {
    final JsonNode json =
        MAPPER.valueToTree(
            new TransactionWithMetadataResult(
                new TransactionWithMetadata(
                    new TransactionTestFixture()
                        .type(TransactionType.EIP1559)
                        .createTransaction(new BlockDataGenerator().generateKeyPair()),
                    1L,
                    Optional.of(Wei.of(7)),
                    Hash.ZERO,
                    0,
                    0L)));
    assertThat(json.has("frames")).isFalse();
  }

  @Test
  void receiptCarriesPayerAndFrameReceiptsWithContinuousLogIndexes() {
    final Log log = new Log(TARGET, Bytes.of(1), List.<LogTopic>of());
    final TransactionReceipt receipt =
        new TransactionReceipt(
            PAYER,
            90_000L,
            List.of(
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 100L, 50L, List.of(log, log)),
                new FrameReceipt(FrameReceipt.STATUS_FAILURE, 30_000L, 0L, List.of())));
    final Transaction transaction = frameTransaction();
    final JsonNode json =
        MAPPER.valueToTree(
            new TransactionReceiptStatusResult(
                TransactionReceiptWithMetadata.create(
                    receipt,
                    transaction,
                    transaction.getHash(),
                    0,
                    30_150L,
                    Optional.of(Wei.of(7)),
                    Hash.ZERO,
                    0L,
                    1L,
                    Optional.empty(),
                    Optional.empty(),
                    5)));

    assertThat(json.get("payer").asText()).isEqualTo(PAYER.toString());
    assertThat(json.has("blobGasUsed")).isFalse();
    assertThat(json.has("blobGasPrice")).isFalse();

    final JsonNode first = json.get("frameReceipts").get(0);
    assertThat(first.get("status").asText()).isEqualTo("0x1");
    assertThat(first.get("outcome").asText()).isEqualTo("succeeded");
    assertThat(first.get("gasUsed").asText()).isEqualTo("0x96");
    assertThat(first.get("executionGasUsed").asText()).isEqualTo("0x64");
    assertThat(first.get("stateGasUsed").asText()).isEqualTo("0x32");
    assertThat(first.get("logs").get(1).get("logIndex").asText()).isEqualTo("0x6");

    final JsonNode second = json.get("frameReceipts").get(1);
    assertThat(second.get("status").asText()).isEqualTo("0x0");
    assertThat(second.get("outcome").asText()).isEqualTo("failed");
    // Surviving logs only for succeeded frames; the tx-level logs match those two.
    assertThat(second.get("logs")).isEmpty();
    assertThat(json.get("logs")).hasSize(2);
    assertThat(json.get("logs").get(1).get("logIndex").asText()).isEqualTo("0x6");
  }

  @Test
  void atomicBatchRollbackMarksEarlierSuccessAsRolledBack() {
    final Transaction batched =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .frames(
                List.of(
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK | Frame.ATOMIC_BATCH_FLAG,
                        Optional.empty(),
                        50_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.EMPTY),
                    new Frame(
                        Frame.MODE_SENDER,
                        0,
                        Optional.of(TARGET),
                        75_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.EMPTY)))
            .createTransaction(new BlockDataGenerator().generateKeyPair());
    final TransactionReceipt receipt =
        new TransactionReceipt(
            PAYER,
            90_000L,
            List.of(
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 100L, 0L, List.of()),
                new FrameReceipt(FrameReceipt.STATUS_FAILURE, 30_000L, 0L, List.of())));

    final JsonNode json =
        MAPPER.valueToTree(
            new TransactionReceiptStatusResult(
                TransactionReceiptWithMetadata.create(
                    receipt,
                    batched,
                    batched.getHash(),
                    0,
                    30_100L,
                    Optional.of(Wei.of(7)),
                    Hash.ZERO,
                    0L,
                    1L,
                    Optional.empty(),
                    Optional.empty(),
                    0)));

    assertThat(json.get("frameReceipts").get(0).get("outcome").asText()).isEqualTo("rolledBack");
    assertThat(json.get("frameReceipts").get(1).get("outcome").asText()).isEqualTo("failed");
  }

  @Test
  void zeroBlobFrameReceiptOmitsBlobGasFields() {
    final Transaction frameTx = frameTransaction();
    assertThat(frameTx.getBlobCount()).isZero();

    final JsonNode json =
        MAPPER.valueToTree(
            new TransactionReceiptStatusResult(
                TransactionReceiptWithMetadata.create(
                    new TransactionReceipt(PAYER, 21_000L, List.of()),
                    frameTx,
                    frameTx.getHash(),
                    0,
                    21_000L,
                    Optional.of(Wei.of(7)),
                    Hash.ZERO,
                    0L,
                    1L,
                    Optional.empty(),
                    Optional.empty(),
                    0)));

    assertThat(json.has("blobGasUsed")).isFalse();
    assertThat(json.has("blobGasPrice")).isFalse();
  }

  @Test
  void frameTransactionWithBlobsStillRendersVersionedHashes() {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .versionedHashes(Optional.of(List.of(new VersionedHash((byte) 1, Hash.ZERO))))
            .createTransaction(new BlockDataGenerator().generateKeyPair());

    final JsonNode json = MAPPER.valueToTree(new TransactionBaseResult(frameTx));
    assertThat(json.get("blobVersionedHashes")).hasSize(1);
    assertThat(json.get("frames")).isNotNull();
  }
}
