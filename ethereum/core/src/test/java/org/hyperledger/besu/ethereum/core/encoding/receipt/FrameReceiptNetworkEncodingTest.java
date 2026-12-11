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
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.PAYLOAD;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.TRIE_VALUE;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.FrameTransactionReceiptVector.TYPED;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;
import org.hyperledger.besu.ethereum.rlp.SimpleNoCopyRlpEncoder;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The EIP-8141 frame receipt forms that {@code Receipts} messages carry, as received from peers:
 * the eth/69 form of the EIP-8141 Networking section, {@code [0x06, serialize(receipt)]}, and the
 * EIP-2718 encoding, {@code 0x06 || serialize(receipt)}, which eth/68 uses.
 */
class FrameReceiptNetworkEncodingTest {

  private static final Address PAYER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");

  private final SyncTransactionReceiptDecoder syncDecoder = new SyncTransactionReceiptDecoder();
  private final SyncTransactionReceiptEncoder syncEncoder =
      new SyncTransactionReceiptEncoder(new SimpleNoCopyRlpEncoder());

  static Stream<Arguments> receivedFrameReceipts() {
    return Stream.of(
        Arguments.of("eth/69 entry", FrameTransactionReceiptVector.ETH69_ENTRY),
        Arguments.of("eth/68 entry, as ReceiptsMessage reads it", TYPED),
        Arguments.of("eth/68 entry", FrameTransactionReceiptVector.ETH68_ENTRY));
  }

  /**
   * A frame receipt keeps its EIP-2718 encoding, which is what is stored, while the receipts root
   * is computed over its trie value.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("receivedFrameReceipts")
  void frameReceiptSyncsInItsEip2718EncodingWithItsTrieValue(
      final String form, final Bytes receivedReceipt) {
    final SyncTransactionReceipt synced = syncDecoder.decode(receivedReceipt);

    assertThat(synced.getRlpBytes()).isEqualTo(TYPED);
    assertThat(synced.isFormattedForRootCalculation()).isFalse();
    assertThat(synced.getFrameTrieValue()).contains(TRIE_VALUE);
    assertThat(syncEncoder.encodeForRootCalculation(synced)).isEqualTo(TRIE_VALUE);
  }

  /**
   * A block mixing frame receipts with every other receipt type, as each protocol version sends it,
   * syncs to the receipts root computed from the receipts themselves.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("networkConfigurations")
  void mixedBlockSyncsToTheReceiptsRoot(
      final String protocol, final TransactionReceiptEncodingConfiguration configuration) {
    final Log log =
        new Log(
            Address.fromHexString("0x2222222222222222222222222222222222222222"),
            Bytes.fromHexString("0x0badf00d"),
            List.of(LogTopic.wrap(Bytes32.leftPad(Bytes.of(1)))));
    final List<TransactionReceipt> receipts =
        List.of(
            new TransactionReceipt(Hash.hash(Bytes.of(1)), 21_000L, List.of(log), Optional.empty()),
            new TransactionReceipt(
                TransactionType.FRONTIER, 1, 42_000L, List.of(), Optional.empty()),
            new TransactionReceipt(
                PAYER,
                100_000L,
                List.of(
                    new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 20_000L, 0L, List.of()),
                    new FrameReceipt(FrameReceipt.STATUS_FAILURE, 30_000L, 0L, List.of()))),
            new TransactionReceipt(
                TransactionType.ACCESS_LIST, 0, 121_000L, List.of(log), Optional.empty()),
            new TransactionReceipt(
                TransactionType.EIP1559, 1, 142_000L, List.of(log, log), Optional.empty()),
            new TransactionReceipt(TransactionType.BLOB, 1, 163_000L, List.of(), Optional.empty()),
            new TransactionReceipt(
                TransactionType.DELEGATE_CODE, 1, 184_000L, List.of(log), Optional.empty()),
            new TransactionReceipt(
                PAYER,
                300_000L,
                List.of(
                    new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 50_000L, 25_000L, List.of(log)),
                    new FrameReceipt(FrameReceipt.STATUS_SKIPPED, 0L, 0L, List.of()))));

    final List<SyncTransactionReceipt> synced =
        receipts.stream()
            .map(receipt -> syncDecoder.decode(asReceivedFromPeer(encode(receipt, configuration))))
            .toList();

    assertThat(receiptsRoot(synced)).isEqualTo(BodyValidation.receiptsRoot(receipts));
  }

  static Stream<Arguments> networkConfigurations() {
    return Stream.of(
        Arguments.of(
            "eth/68", TransactionReceiptEncodingConfiguration.DEFAULT_NETWORK_CONFIGURATION),
        Arguments.of(
            "eth/69", TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION));
  }

  static Stream<Arguments> malformedEth69FrameReceipts() {
    return Stream.of(
        Arguments.of("no payload", eth69FrameReceipt(out -> {})),
        Arguments.of(
            "payload in a list",
            eth69FrameReceipt(
                out ->
                    out.writeList(
                        List.of(PAYLOAD), (payload, listOut) -> listOut.writeBytes(payload)))),
        Arguments.of(
            "trailing field",
            eth69FrameReceipt(
                out -> {
                  out.writeBytes(PAYLOAD);
                  out.writeLongScalar(1);
                })),
        Arguments.of(
            "payload with a trailing byte",
            eth69FrameReceipt(out -> out.writeBytes(Bytes.concatenate(PAYLOAD, Bytes.of(0))))),
        Arguments.of(
            "EIP-2718 encoding as the payload", eth69FrameReceipt(out -> out.writeBytes(TYPED))),
        Arguments.of(
            "fields of the other eth/69 receipts",
            eth69FrameReceipt(
                out -> {
                  out.writeLongScalar(1);
                  out.writeLongScalar(21_000L);
                  out.writeEmptyList();
                })));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("malformedEth69FrameReceipts")
  void malformedEth69FrameReceiptIsRejected(final String malformation, final Bytes receipt) {
    assertThatThrownBy(() -> syncDecoder.decode(receipt)).isInstanceOf(RLPException.class);
  }

  static Stream<Arguments> malformedTypedFrameReceipts() {
    return Stream.of(
        Arguments.of("no payload", Bytes.of(TransactionType.FRAME.getSerializedType())),
        Arguments.of("payload with a trailing byte", Bytes.concatenate(TYPED, Bytes.of(0))),
        Arguments.of("truncated payload", TYPED.slice(0, TYPED.size() - 1)),
        Arguments.of(
            "RLP payload",
            Bytes.concatenate(
                Bytes.of(TransactionType.FRAME.getSerializedType()),
                RLP.encode(
                    out -> {
                      out.startList();
                      out.writeLongScalar(21_000L);
                      out.writeBytes(PAYER.getBytes());
                      out.writeEmptyList();
                      out.endList();
                    }))),
        Arguments.of(
            "data after the RLP string",
            Bytes.concatenate(FrameTransactionReceiptVector.ETH68_ENTRY, Bytes.of(0))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("malformedTypedFrameReceipts")
  void malformedTypedFrameReceiptIsRejected(final String malformation, final Bytes receipt) {
    assertThatThrownBy(() -> syncDecoder.decode(receipt)).isInstanceOf(RLPException.class);
  }

  private static Bytes eth69FrameReceipt(final Consumer<RLPOutput> fieldsAfterType) {
    return RLP.encode(
        out -> {
          out.startList();
          out.writeLongScalar(TransactionType.FRAME.getEthSerializedType());
          fieldsAfterType.accept(out);
          out.endList();
        });
  }

  private static Bytes encode(
      final TransactionReceipt receipt,
      final TransactionReceiptEncodingConfiguration configuration) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    TransactionReceiptEncoder.writeTo(receipt, out, configuration);
    return out.encoded();
  }

  /**
   * The bytes of a receipt as {@code ReceiptsMessage} hands them to the decoder: a list as is, the
   * content of a string otherwise.
   */
  private static Bytes asReceivedFromPeer(final Bytes encodedReceipt) {
    final RLPInput input = RLP.input(encodedReceipt);
    return input.nextIsList() ? input.currentListAsBytes() : input.readBytes();
  }

  private Hash receiptsRoot(final List<SyncTransactionReceipt> receipts) {
    return Util.getRootFromListOfBytes(
        receipts.stream()
            .map(
                receipt ->
                    receipt.isFormattedForRootCalculation()
                        ? receipt.getRlpBytes()
                        : syncEncoder.encodeForRootCalculation(receipt))
            .toList());
  }
}
