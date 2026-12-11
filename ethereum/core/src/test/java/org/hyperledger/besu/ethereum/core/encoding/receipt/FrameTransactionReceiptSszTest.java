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
package org.hyperledger.besu.ethereum.core.encoding.receipt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.HASH_TREE_ROOT;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.PAYLOAD;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.RECEIPT;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.TRIE_VALUE;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.nio.ByteOrder;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class FrameTransactionReceiptSszTest {

  private static final Address PAYER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");
  private static final Address LOGGER =
      Address.fromHexString("0x2222222222222222222222222222222222222222");
  private static final Bytes DATA = Bytes.fromHexString("0x0080ff");

  @Test
  void serializesTheReceiptAsTheEipVector() {
    assertThat(FrameTransactionReceiptSsz.encode(RECEIPT)).isEqualTo(PAYLOAD);
  }

  @Test
  void hashTreeRootIsTheOneOfTheEipVector() {
    assertThat(FrameTransactionReceiptSsz.hashTreeRoot(RECEIPT)).isEqualTo(HASH_TREE_ROOT);
  }

  @Test
  void trieValueIsTheTypeAndTheHashTreeRoot() {
    assertThat(FrameTransactionReceiptSsz.trieValue(RECEIPT)).isEqualTo(TRIE_VALUE);
  }

  @Test
  void decodesTheEipVector() {
    assertThat(FrameTransactionReceiptSsz.decode(PAYLOAD)).isEqualTo(RECEIPT);
  }

  @Test
  void decodesTheTrieValueOfTheEipVector() {
    assertThat(FrameTransactionReceiptSsz.decodeTrieValue(PAYLOAD)).isEqualTo(TRIE_VALUE);
  }

  static Stream<Arguments> malformedPayloads() {
    return Stream.of(
        Arguments.of("empty", Bytes.EMPTY),
        Arguments.of("truncated", PAYLOAD.slice(0, PAYLOAD.size() - 1)),
        Arguments.of("trailing byte", Bytes.concatenate(PAYLOAD, Bytes.of(0))),
        Arguments.of("receipt selector 0, None", Bytes.of(0)),
        Arguments.of("receipt selector 0 before a receipt", replaced(0, "0x00")),
        Arguments.of("receipt selector 2", replaced(0, "0x02")),
        Arguments.of("receipt selector 0x80", replaced(0, "0x80")),
        // The last frame receipt starts at byte 313.
        Arguments.of(
            "frame receipt selector 0, None",
            Bytes.concatenate(PAYLOAD.slice(0, 313), Bytes.of(0))),
        Arguments.of("frame receipt selector 2", replaced(313, "0x02")),
        // The offset of frame_receipts is at byte 29, and those of its four elements follow it.
        Arguments.of("frame_receipts offset past the fixed part", replaced(29, "0x24000000")),
        Arguments.of("frame receipt offsets decreasing", replaced(41, "0x25000000")),
        Arguments.of("frame receipt offset past the end", replaced(45, "0x00020000")),
        Arguments.of(
            "MAX_FRAMES + 1 frame receipts",
            FrameTransactionReceiptSsz.encode(receiptOfFrames(Frame.MAX_FRAMES + 1))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("malformedPayloads")
  void malformedPayloadIsRejected(final String malformation, final Bytes payload) {
    assertThatThrownBy(() -> FrameTransactionReceiptSsz.decode(payload))
        .isInstanceOf(RLPException.class);
    assertThatThrownBy(() -> FrameTransactionReceiptSsz.decodeTrieValue(payload))
        .isInstanceOf(RLPException.class);
  }

  @Test
  void aFrameReceiptForEachOfMaxFramesFramesIsAccepted() {
    final TransactionReceipt receipt = receiptOfFrames(Frame.MAX_FRAMES);
    final Bytes payload = FrameTransactionReceiptSsz.encode(receipt);

    assertThat(FrameTransactionReceiptSsz.decode(payload)).isEqualTo(receipt);
    assertThat(FrameTransactionReceiptSsz.decodeTrieValue(payload))
        .isEqualTo(FrameTransactionReceiptSsz.trieValue(receipt));
  }

  @Test
  void logWithFourTopicsIsAccepted() {
    final List<LogTopic> topics =
        IntStream.rangeClosed(1, 4)
            .mapToObj(topic -> LogTopic.wrap(Bytes32.leftPad(Bytes.of(topic))))
            .toList();
    final TransactionReceipt receipt =
        new TransactionReceipt(
            PAYER,
            21_000L,
            List.of(
                new FrameReceipt(
                    FrameReceipt.STATUS_SUCCESS,
                    21_000L,
                    0L,
                    List.of(new Log(LOGGER, DATA, topics)))));
    final Bytes payload =
        oneLogReceipt(Bytes.concatenate(topics.stream().map(LogTopic::getBytes).toList()));

    assertThat(FrameTransactionReceiptSsz.encode(receipt)).isEqualTo(payload);
    assertThat(FrameTransactionReceiptSsz.decode(payload)).isEqualTo(receipt);
  }

  @ParameterizedTest(name = "{0} bytes of topics")
  // Five topics, then a length that is not a whole number of topics.
  @ValueSource(ints = {160, 33})
  void logTopicsThatAreNotAListOfAtMostFourTopicsAreRejected(final int topicsSize) {
    final Bytes payload = oneLogReceipt(Bytes.wrap(new byte[topicsSize]));

    assertThatThrownBy(() -> FrameTransactionReceiptSsz.decode(payload))
        .isInstanceOf(RLPException.class);
  }

  /** A receipt with a successful frame receipt, without logs, for each of the given frames. */
  private static TransactionReceipt receiptOfFrames(final int frames) {
    return new TransactionReceipt(
        PAYER,
        21_000L * frames,
        Collections.nCopies(
            frames, new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 21_000L, 0L, List.of())));
  }

  private static Bytes replaced(final int index, final String hex) {
    final MutableBytes payload = PAYLOAD.mutableCopy();
    payload.set(index, Bytes.fromHexString(hex));
    return payload;
  }

  /**
   * Serializes, by hand, a receipt of one successful frame that emitted one log, with the given
   * bytes as the topics of the log.
   */
  private static Bytes oneLogReceipt(final Bytes topics) {
    final Bytes log =
        Bytes.concatenate(LOGGER.getBytes(), uint32(28), uint32(28 + topics.size()), topics, DATA);
    final Bytes basicFrameReceipt =
        Bytes.concatenate(
            Bytes.of(FrameReceipt.STATUS_SUCCESS),
            uint64(21_000L),
            uint64(0L),
            uint32(21),
            uint32(4),
            log);
    return Bytes.concatenate(
        Bytes.of(1),
        uint64(21_000L),
        PAYER.getBytes(),
        uint32(32),
        uint32(4),
        Bytes.of(1),
        basicFrameReceipt);
  }

  private static Bytes uint32(final int value) {
    return Bytes.ofUnsignedInt(value, ByteOrder.LITTLE_ENDIAN);
  }

  private static Bytes uint64(final long value) {
    return Bytes.ofUnsignedLong(value, ByteOrder.LITTLE_ENDIAN);
  }
}
