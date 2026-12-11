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
package org.hyperledger.besu.evmtool;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** EIP-8141 frame transactions in the transactions t8n reads and in the body it writes. */
class T8nFrameTransactionTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  // The "no-proofs" vector of EIP-8141 (ethereum/EIPs#12845 at f3d69cfa,
  // assets/eip-8141/transaction-hash-vectors.json): 0x06 || serialize(tx), and its hash.
  private static final Bytes FRAME_TRANSACTION =
      Bytes.fromHexString(
          "0x06080000003601000001010000000000000000000000000000000000000000000000000000000000"
              + "00008800000007000000000000001111111111111111111111111111111111111111880000000000"
              + "64a7b3b6e00d00000000000000000000000000000000000000000000000000ca9a3b000000000000"
              + "000000000000000000000000000000000000000000002d0100000800000057000000010103000000"
              + "00000000000000000000000000000000008038010000000000000000000000000000000000000000"
              + "000000000000000000000000000000000000000000000000004a0000001234567801020033333333"
              + "33333333333333333333333333333333307500000000000000000000000000000000000000000000"
              + "0000000000000000000000000000000000000000000000004a0000000080ff");
  private static final Hash FRAME_TRANSACTION_HASH =
      Hash.fromHexString("0x08a3f63e94cf90f051b9d311968c8fb764e2212642cc9cb8aa2b43a0be756e71");

  @Test
  void decodesAFrameTransactionFromItsSszPayload() {
    final List<T8nExecutor.RejectedTransaction> rejections = new ArrayList<>();

    final List<Transaction> transactions = extract(rejections, FRAME_TRANSACTION);

    assertThat(rejections).isEmpty();
    assertThat(transactions)
        .extracting(Transaction::getHash)
        .containsExactly(FRAME_TRANSACTION_HASH);
  }

  /** A transaction of an RLP list that fails to decode is rejected, and the rest are still read. */
  @Test
  void rejectsAFrameTransactionThatIsNotCanonicalSsz() {
    final List<T8nExecutor.RejectedTransaction> rejections = new ArrayList<>();

    final List<Transaction> transactions =
        extract(
            rejections,
            FRAME_TRANSACTION,
            Bytes.concatenate(FRAME_TRANSACTION, Bytes.of(0)),
            FRAME_TRANSACTION);

    assertThat(transactions)
        .extracting(Transaction::getHash)
        .containsExactly(FRAME_TRANSACTION_HASH, FRAME_TRANSACTION_HASH);
    assertThat(rejections).extracting(T8nExecutor.RejectedTransaction::index).containsExactly(1);
  }

  /**
   * A rejection gives a transaction's index in the input, which counts each entry t8n cannot read.
   * Shanghai has no frame transactions, so validation rejects the one that decodes.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("anUnreadableEntryThenAFrameTransaction")
  void rejectsEachTransactionAtItsIndexInTheInput(final JsonNode txs) throws IOException {
    final JsonNode output = runShanghaiT8n(txs);

    final List<Integer> rejected = new ArrayList<>();
    output.get("result").get("rejected").forEach(node -> rejected.add(node.get("index").asInt()));
    assertThat(rejected).containsExactly(0, 1);
  }

  static Stream<Named<JsonNode>> anUnreadableEntryThenAFrameTransaction() {
    final String frameTransactionRlp = txsRlp(FRAME_TRANSACTION).toHexString();
    final ObjectNode accessListNotAnArray =
        MAPPER
            .createObjectNode()
            .put("type", "0x01")
            .put("chainId", "0x01")
            .put("nonce", "0x00")
            .put("gas", "0x5208")
            .put("value", "0x00")
            .put("input", "0x")
            .put("v", "0x00")
            .put("accessList", 5);
    return Stream.of(
        Named.of(
            "an RLP list holding a frame transaction that fails to decode",
            TextNode.valueOf(
                txsRlp(Bytes.concatenate(FRAME_TRANSACTION, Bytes.of(0)), FRAME_TRANSACTION)
                    .toHexString())),
        Named.of(
            "an entry that is neither RLP nor a transaction",
            MAPPER.createArrayNode().add(5).add(frameTransactionRlp)),
        Named.of(
            "a transaction whose accessList is not an array",
            MAPPER.createArrayNode().add(accessListNotAnArray).add(frameTransactionRlp)));
  }

  @Test
  void writesAFrameTransactionToTheBodyAsItsOpaqueBytes() throws IOException {
    // Shanghai has no frame transactions, so validation rejects this one, but the body carries
    // every transaction t8n reads.
    final String txs = txsRlp(FRAME_TRANSACTION).toHexString();

    final JsonNode output = runShanghaiT8n(TextNode.valueOf(txs));

    assertThat(output.get("body").asText()).isEqualTo(txs);
    assertThat(output.get("result").get("txRoot").asText())
        .isEqualTo(Hash.EMPTY_TRIE_HASH.getBytes().toHexString());
    assertThat(output.get("result").get("rejected").get(0).get("index").asInt()).isZero();
  }

  /** The transactions of t8n's RLP input, a list of the opaque bytes of each transaction. */
  private static Bytes txsRlp(final Bytes... transactions) {
    return RLP.encode(
        out -> {
          out.startList();
          for (final Bytes transaction : transactions) {
            out.writeBytes(transaction);
          }
          out.endList();
        });
  }

  private static List<Transaction> extract(
      final List<T8nExecutor.RejectedTransaction> rejections, final Bytes... transactions) {
    return T8nExecutor.extractTransactions(
        List.<JsonNode>of(TextNode.valueOf(txsRlp(transactions).toHexString())).iterator(),
        new ArrayList<>(),
        rejections);
  }

  /**
   * Runs t8n on the Shanghai spec's alloc and env with the given transactions. It writes the body
   * to stdout, so the run leaves no file behind.
   */
  private static JsonNode runShanghaiT8n(final JsonNode txs) throws IOException {
    final ObjectNode stdin = (ObjectNode) readSpec("t8n/shanghai-invalidTx.json").get("stdin");
    stdin.set("txs", txs);
    return MAPPER.readTree(
        run(
            stdin.toString(),
            "t8n",
            "--input.alloc=stdin",
            "--input.txs=stdin",
            "--input.env=stdin",
            "--output.result=stdout",
            "--output.alloc=stdout",
            "--output.body=stdout",
            "--state.fork=Shanghai",
            "--state.chainid=1",
            "--state.reward=0"));
  }

  private static JsonNode readSpec(final String name) throws IOException {
    try (InputStream in = T8nFrameTransactionTest.class.getResourceAsStream(name)) {
      return MAPPER.readTree(in);
    }
  }

  private static String run(final String stdin, final String... args) {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    new EvmToolCommand()
        .execute(
            new ByteArrayInputStream(stdin.getBytes(UTF_8)),
            new PrintWriter(baos, true, UTF_8),
            args);
    return baos.toString(UTF_8);
  }
}
