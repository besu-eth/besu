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

import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.BASIC_SELECTOR;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.EXECUTION_ADDRESS;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_GAS_AMOUNTS;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PROGRESSIVE_BYTE_LIST;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.deserialize;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.gasAmounts;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.selectedValue;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint64;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint8;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.BYTES32_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.NONE_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.UINT64_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.UINT8_SCHEMA;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.ArrayList;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import tech.pegasys.teku.infrastructure.ssz.SszContainer;
import tech.pegasys.teku.infrastructure.ssz.SszData;
import tech.pegasys.teku.infrastructure.ssz.SszList;
import tech.pegasys.teku.infrastructure.ssz.SszUnion;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteList;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteVector;
import tech.pegasys.teku.infrastructure.ssz.impl.SszContainerImpl;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszBytes32;
import tech.pegasys.teku.infrastructure.ssz.schema.ProgressiveSchemaUtils;
import tech.pegasys.teku.infrastructure.ssz.schema.SszContainerSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszListSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszProgressiveListSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszUnionSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.impl.AbstractSszContainerSchema.NamedSchema;

/**
 * The SSZ form of an EIP-8141 frame transaction receipt:
 *
 * <pre>
 * Receipt: CompatibleUnion {0x01: FrameTransactionReceipt}
 * FrameTransactionReceipt: cumulative_gas_used uint64, payer ExecutionAddress,
 *     frame_receipts ProgressiveList[FrameReceipt]
 * FrameReceipt: CompatibleUnion {0x01: BasicFrameReceipt}
 * BasicFrameReceipt: status uint8, gas_used FrameGasAmounts, logs ProgressiveList[Log]
 * Log: address ExecutionAddress, topics List[Bytes32, 4], data ProgressiveByteList
 * </pre>
 *
 * <p>The EIP-2718 ReceiptPayload is {@code serialize(receipt)}, and the receipts trie holds {@code
 * 0x06 || hash_tree_root(receipt)}.
 */
public final class FrameTransactionReceiptSsz {

  private static final int MAX_TOPICS_PER_LOG = 4;

  private static final SszListSchema<SszBytes32, ?> TOPICS =
      SszListSchema.create(BYTES32_SCHEMA, MAX_TOPICS_PER_LOG);

  private static final SszContainerSchema<SszContainerImpl> LOG =
      SszContainerSchema.create(
          "Log",
          List.of(
              NamedSchema.of("address", EXECUTION_ADDRESS),
              NamedSchema.of("topics", TOPICS),
              NamedSchema.of("data", PROGRESSIVE_BYTE_LIST)),
          SszContainerImpl::new);

  private static final SszProgressiveListSchema<SszContainerImpl> LOGS =
      SszProgressiveListSchema.create(LOG);

  private static final SszContainerSchema<SszContainer> BASIC_FRAME_RECEIPT =
      SszContainerSchema.createProgressive(
          "BasicFrameReceipt",
          ProgressiveSchemaUtils.allActive(3),
          List.<NamedSchema<?>>of(
              NamedSchema.of("status", UINT8_SCHEMA),
              NamedSchema.of("gas_used", FRAME_GAS_AMOUNTS),
              NamedSchema.of("logs", LOGS)));

  private static final SszUnionSchema<SszUnion> FRAME_RECEIPT =
      SszUnionSchema.create(NONE_SCHEMA, BASIC_FRAME_RECEIPT);

  private static final SszProgressiveListSchema<SszUnion> FRAME_RECEIPTS =
      SszProgressiveListSchema.create(FRAME_RECEIPT);

  private static final SszContainerSchema<SszContainer> FRAME_TRANSACTION_RECEIPT =
      frameTransactionReceipt(FRAME_RECEIPTS);

  private static final SszUnionSchema<SszUnion> RECEIPT =
      SszUnionSchema.create(NONE_SCHEMA, FRAME_TRANSACTION_RECEIPT);

  /**
   * The {@code Receipt} schema the decoders read, with {@code frame_receipts} bounded at {@link
   * Frame#MAX_FRAMES} entries, one for each frame of a valid transaction. A longer list fails
   * before its elements are read. A list's max length is not part of its {@code hash_tree_root}, so
   * this schema gives the roots {@link #RECEIPT} does.
   */
  private static final SszUnionSchema<SszUnion> DECODED_RECEIPT =
      SszUnionSchema.create(
          NONE_SCHEMA,
          frameTransactionReceipt(
              SszProgressiveListSchema.create(FRAME_RECEIPT, Frame.MAX_FRAMES)));

  private static final int FRAME_RECEIPTS_FIELD = 2;

  private FrameTransactionReceiptSsz() {}

  private static SszContainerSchema<SszContainer> frameTransactionReceipt(
      final SszProgressiveListSchema<SszUnion> frameReceipts) {
    return SszContainerSchema.createProgressive(
        "FrameTransactionReceipt",
        ProgressiveSchemaUtils.allActive(3),
        List.<NamedSchema<?>>of(
            NamedSchema.of("cumulative_gas_used", UINT64_SCHEMA),
            NamedSchema.of("payer", EXECUTION_ADDRESS),
            NamedSchema.of("frame_receipts", frameReceipts)));
  }

  /**
   * Encodes a frame transaction receipt as its EIP-2718 ReceiptPayload, without the type byte.
   *
   * @param receipt the frame transaction receipt
   * @return {@code serialize(receipt)}
   */
  public static Bytes encode(final TransactionReceipt receipt) {
    return toSsz(receipt).sszSerialize();
  }

  /**
   * Decodes a frame transaction receipt from its EIP-2718 ReceiptPayload, the bytes after the type
   * byte. Only the canonical serialization of a receipt with at most {@link Frame#MAX_FRAMES} frame
   * receipts is accepted.
   *
   * @param payload the receipt payload
   * @return the frame transaction receipt
   * @throws RLPException if the payload is not the canonical serialization of a receipt, or holds
   *     more than {@link Frame#MAX_FRAMES} frame receipts
   */
  public static TransactionReceipt decode(final Bytes payload) {
    final SszContainer receipt = selectedValue(deserializeReceipt(payload), "frame receipt");
    final SszList<SszUnion> frameReceipts = receipt.getAny(FRAME_RECEIPTS_FIELD);
    final List<FrameReceipt> decoded = new ArrayList<>(frameReceipts.size());
    for (int i = 0; i < frameReceipts.size(); i++) {
      final SszContainer frameReceipt = selectedValue(frameReceipts.get(i), "frame receipt entry");
      final SszContainer gasUsed = frameReceipt.getAny(1);
      decoded.add(
          new FrameReceipt(
              uint8(frameReceipt.get(0)),
              uint64(gasUsed.get(0)),
              uint64(gasUsed.get(1)),
              logs(frameReceipt.getAny(2))));
    }
    return new TransactionReceipt(address(receipt.get(1)), uint64(receipt.get(0)), decoded);
  }

  /**
   * Checks a frame transaction receipt's EIP-2718 ReceiptPayload as {@link #decode} does, and gives
   * the value the receipt takes in a block's receipts trie, without building the receipt.
   *
   * @param payload the receipt payload
   * @return the receipts trie value, {@code 0x06 || hash_tree_root(receipt)}
   * @throws RLPException if the payload is not the canonical serialization of a receipt, or holds
   *     more than {@link Frame#MAX_FRAMES} frame receipts
   */
  public static Bytes decodeTrieValue(final Bytes payload) {
    return trieValue(deserializeReceipt(payload).hashTreeRoot());
  }

  /**
   * The value a frame transaction receipt takes in a block's receipts trie, {@code 0x06 ||
   * hash_tree_root(receipt)}.
   *
   * @param receipt the frame transaction receipt
   * @return the receipts trie value
   */
  public static Bytes trieValue(final TransactionReceipt receipt) {
    return trieValue(hashTreeRoot(receipt));
  }

  /**
   * The hash_tree_root of a frame transaction receipt.
   *
   * @param receipt the frame transaction receipt
   * @return the hash_tree_root of the receipt
   */
  public static Bytes32 hashTreeRoot(final TransactionReceipt receipt) {
    return toSsz(receipt).hashTreeRoot();
  }

  private static Bytes trieValue(final Bytes32 hashTreeRoot) {
    return Bytes.concatenate(Bytes.of(TransactionType.FRAME.getSerializedType()), hashTreeRoot);
  }

  /** Deserializes a receipt payload, requiring each of its unions to select its only option. */
  private static SszUnion deserializeReceipt(final Bytes payload) {
    final SszUnion receipt = deserialize(DECODED_RECEIPT, payload, "frame receipt");
    final SszContainer fields = selectedValue(receipt, "frame receipt");
    final SszList<SszUnion> frameReceipts = fields.getAny(FRAME_RECEIPTS_FIELD);
    for (int i = 0; i < frameReceipts.size(); i++) {
      selectedValue(frameReceipts.get(i), "frame receipt entry");
    }
    return receipt;
  }

  private static SszUnion toSsz(final TransactionReceipt receipt) {
    final List<FrameReceipt> frameReceipts = receipt.getFrameReceipts().orElseThrow();
    final List<SszUnion> encoded = new ArrayList<>(frameReceipts.size());
    for (final FrameReceipt frameReceipt : frameReceipts) {
      encoded.add(
          FRAME_RECEIPT.createFromValue(
              BASIC_SELECTOR,
              BASIC_FRAME_RECEIPT.createFromFieldValues(
                  List.of(
                      uint8(frameReceipt.status()),
                      gasAmounts(frameReceipt.executionGasUsed(), frameReceipt.stateGasUsed()),
                      LOGS.createFromElements(
                          frameReceipt.logs().stream()
                              .map(FrameTransactionReceiptSsz::log)
                              .toList())))));
    }
    return RECEIPT.createFromValue(
        BASIC_SELECTOR,
        FRAME_TRANSACTION_RECEIPT.createFromFieldValues(
            List.of(
                uint64(receipt.getCumulativeGasUsed()),
                EXECUTION_ADDRESS.fromBytes(receipt.getPayer().orElseThrow().getBytes()),
                FRAME_RECEIPTS.createFromElements(encoded))));
  }

  private static SszContainerImpl log(final Log log) {
    return LOG.createFromFieldValues(
        List.of(
            EXECUTION_ADDRESS.fromBytes(log.getLogger().getBytes()),
            TOPICS.createFromElements(
                log.getTopics().stream()
                    .map(topic -> SszBytes32.of(Bytes32.wrap(topic.getBytes())))
                    .toList()),
            PROGRESSIVE_BYTE_LIST.fromBytes(log.getData())));
  }

  private static List<Log> logs(final SszList<SszContainerImpl> logs) {
    final List<Log> decoded = new ArrayList<>(logs.size());
    for (int i = 0; i < logs.size(); i++) {
      final SszContainer log = logs.get(i);
      final SszList<SszBytes32> topics = log.getAny(1);
      final List<LogTopic> decodedTopics = new ArrayList<>(topics.size());
      for (int j = 0; j < topics.size(); j++) {
        decodedTopics.add(LogTopic.wrap(topics.get(j).get()));
      }
      decoded.add(
          new Log(address(log.get(0)), ((SszByteList) log.get(2)).getBytes(), decodedTopics));
    }
    return decoded;
  }

  private static Address address(final SszData executionAddress) {
    return Address.wrap(((SszByteVector) executionAddress).getBytes());
  }
}
