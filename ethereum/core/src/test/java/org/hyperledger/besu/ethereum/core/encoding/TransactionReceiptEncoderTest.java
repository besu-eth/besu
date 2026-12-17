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
package org.hyperledger.besu.ethereum.core.encoding;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.LogsBloomFilter;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class TransactionReceiptEncoderTest {
  @Test
  public void testEncode() {
    Hash stateRoot = Hash.fromHexStringLenient("01");
    final long cumulativeGasUsed = 2;
    final List<Log> logs =
        List.of(
            new Log(
                Address.fromHexString("03"),
                Bytes.fromHexStringLenient("04"),
                List.of(LogTopic.fromHexString("05"))));
    final Optional<Bytes> revertReason = Optional.of(Bytes.fromHexString("06"));
    TransactionReceipt transactionReceipt =
        new TransactionReceipt(stateRoot, cumulativeGasUsed, logs, revertReason);

    TransactionReceiptEncoder transactionReceiptRlpEncoder = new TransactionReceiptEncoder();
    Bytes actualRlp =
        transactionReceiptRlpEncoder.encode(
            List.of(transactionReceipt), TransactionReceiptEncodingConfiguration.DEFAULT);

    String expectedRlpHex =
        "0xf90161a0000000000000000000000000000000000000000000000000000000000000000102b9010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000010800000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000020f83af838940000000000000000000000000000000000000003e1a0000000000000000000000000000000000000000000000000000000000000000504";
    Assertions.assertEquals(expectedRlpHex, actualRlp.toHexString());
  }

  static Stream<Arguments> frameTransactionReceiptEncodings() {
    return Stream.of(
        Arguments.of(
            "eth/69",
            TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION,
            FrameTransactionReceiptVector.ETH69_ENTRY),
        Arguments.of(
            "eth/68",
            TransactionReceiptEncodingConfiguration.DEFAULT_NETWORK_CONFIGURATION,
            FrameTransactionReceiptVector.ETH68_ENTRY),
        Arguments.of(
            "storage with compaction",
            TransactionReceiptEncodingConfiguration.STORAGE_WITH_COMPACTION,
            FrameTransactionReceiptVector.ETH68_ENTRY),
        Arguments.of(
            "storage without compaction",
            TransactionReceiptEncodingConfiguration.STORAGE_WITHOUT_COMPACTION,
            FrameTransactionReceiptVector.ETH68_ENTRY),
        Arguments.of(
            "EIP-2718 encoding",
            TransactionReceiptEncodingConfiguration.TRIE_ROOT,
            FrameTransactionReceiptVector.TYPED));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("frameTransactionReceiptEncodings")
  public void encodesFrameTransactionReceipt(
      final String form,
      final TransactionReceiptEncodingConfiguration configuration,
      final Bytes expected) {
    assertThat(
            RLP.encode(
                out ->
                    TransactionReceiptEncoder.writeTo(
                        FrameTransactionReceiptVector.RECEIPT, out, configuration)))
        .isEqualTo(expected);
  }

  static Stream<Arguments> trieValues() {
    return Stream.of(
        Arguments.of(
            "frame transaction receipt",
            FrameTransactionReceiptVector.RECEIPT,
            FrameTransactionReceiptVector.TRIE_VALUE),
        Arguments.of(
            "EIP-1559 receipt",
            new TransactionReceipt(
                TransactionType.EIP1559, 1, 21_000L, List.of(), Optional.empty()),
            // Its EIP-2718 encoding: the type, then rlp([status, cumulative gas used, bloom,
            // logs]).
            Bytes.concatenate(
                Bytes.of(TransactionType.EIP1559.getSerializedType()),
                RLP.encode(
                    out -> {
                      out.startList();
                      out.writeLongScalar(1);
                      out.writeLongScalar(21_000L);
                      out.writeBytes(Bytes.wrap(new byte[LogsBloomFilter.BYTE_SIZE]));
                      out.writeEmptyList();
                      out.endList();
                    }))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("trieValues")
  public void encodesTrieValue(
      final String receiptType, final TransactionReceipt receipt, final Bytes trieValue) {
    assertThat(TransactionReceiptEncoder.encodeTrieValue(receipt)).isEqualTo(trieValue);
  }
}
