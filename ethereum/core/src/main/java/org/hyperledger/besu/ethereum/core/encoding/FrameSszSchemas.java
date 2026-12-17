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

import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.BYTES32_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.NONE_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.UINT256_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.UINT64_SCHEMA;
import static tech.pegasys.teku.infrastructure.ssz.schema.SszPrimitiveSchemas.UINT8_SCHEMA;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import tech.pegasys.teku.infrastructure.ssz.SszContainer;
import tech.pegasys.teku.infrastructure.ssz.SszData;
import tech.pegasys.teku.infrastructure.ssz.SszUnion;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteList;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteVector;
import tech.pegasys.teku.infrastructure.ssz.impl.SszContainerImpl;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszByte;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszBytes32;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszUInt256;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszUInt64;
import tech.pegasys.teku.infrastructure.ssz.schema.ProgressiveSchemaUtils;
import tech.pegasys.teku.infrastructure.ssz.schema.SszContainerSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszProgressiveByteListSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszProgressiveListSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.SszUnionSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.collections.SszByteVectorSchema;
import tech.pegasys.teku.infrastructure.ssz.schema.impl.AbstractSszContainerSchema.NamedSchema;
import tech.pegasys.teku.infrastructure.unsigned.UInt64;

/**
 * The SSZ types of EIP-8141 frame transactions, and the parts their receipts share with them.
 *
 * <p>Every union is an EIP-8016 {@code CompatibleUnion} with the single option {@link
 * #BASIC_SELECTOR}. Teku's unions number their options from 0 and allow {@code None} only there, so
 * each one here has {@code None} at 0, and {@link #selectedValue} rejects it after decoding.
 */
public final class FrameSszSchemas {

  /** The selector of the only option of each EIP-8141 union. */
  public static final int BASIC_SELECTOR = 1;

  /** An {@code ExecutionAddress}, a 20-byte vector. */
  public static final SszByteVectorSchema<SszByteVector> EXECUTION_ADDRESS =
      SszByteVectorSchema.create(Address.SIZE);

  /** An EIP-7916 {@code ProgressiveByteList}. */
  public static final SszProgressiveByteListSchema<SszByteList> PROGRESSIVE_BYTE_LIST =
      new SszProgressiveByteListSchema<>();

  /** {@code FrameGasAmounts}, the execution and state gas of a frame's limits or use. */
  public static final SszContainerSchema<SszContainer> FRAME_GAS_AMOUNTS =
      SszContainerSchema.createProgressive(
          "FrameGasAmounts",
          ProgressiveSchemaUtils.allActive(2),
          List.of(
              NamedSchema.of("execution", UINT64_SCHEMA), NamedSchema.of("state", UINT64_SCHEMA)));

  static final SszContainerSchema<SszContainer> BASIC_FRAME =
      SszContainerSchema.createProgressive(
          "BasicFrame",
          ProgressiveSchemaUtils.allActive(6),
          List.<NamedSchema<?>>of(
              NamedSchema.of("mode", UINT8_SCHEMA),
              NamedSchema.of("flags", UINT8_SCHEMA),
              NamedSchema.of("target", EXECUTION_ADDRESS),
              NamedSchema.of("limits", FRAME_GAS_AMOUNTS),
              NamedSchema.of("value", UINT256_SCHEMA),
              NamedSchema.of("data", PROGRESSIVE_BYTE_LIST)));

  static final SszUnionSchema<SszUnion> FRAME = SszUnionSchema.create(NONE_SCHEMA, BASIC_FRAME);

  static final SszContainerSchema<SszContainer> FRAME_TX_FEES =
      SszContainerSchema.createProgressive(
          "FrameTxFees",
          ProgressiveSchemaUtils.allActive(2),
          List.of(
              NamedSchema.of("max_fee", UINT256_SCHEMA),
              NamedSchema.of("max_priority_fee_per_gas", UINT256_SCHEMA)));

  static final SszProgressiveListSchema<SszUInt256> NONCE_KEYS =
      SszProgressiveListSchema.create(UINT256_SCHEMA);

  static final SszProgressiveListSchema<SszUnion> FRAMES = SszProgressiveListSchema.create(FRAME);

  static final SszProgressiveListSchema<SszBytes32> BLOB_VERSIONED_HASHES =
      SszProgressiveListSchema.create(BYTES32_SCHEMA);

  static final SszContainerSchema<SszContainer> BASIC_FRAME_TRANSACTION_PAYLOAD =
      basicFrameTransactionPayload(FRAMES);

  static final SszUnionSchema<SszUnion> TRANSACTION_PAYLOAD =
      SszUnionSchema.create(NONE_SCHEMA, BASIC_FRAME_TRANSACTION_PAYLOAD);

  static final SszProgressiveListSchema<SszByteList> PROOFS =
      SszProgressiveListSchema.create(PROGRESSIVE_BYTE_LIST);

  static final SszContainerSchema<SszContainerImpl> TRANSACTION =
      transaction(TRANSACTION_PAYLOAD, PROOFS);

  /**
   * The {@code Transaction} schema the decoder reads, with {@code frames} and {@code proofs}
   * bounded at {@link Frame#MAX_FRAMES} entries, which every valid transaction meets. A longer list
   * fails before its elements are read. A list's max length is not part of its {@code
   * hash_tree_root}, so this schema gives the roots {@link #TRANSACTION} does.
   */
  static final SszContainerSchema<SszContainerImpl> DECODED_TRANSACTION =
      transaction(
          SszUnionSchema.create(
              NONE_SCHEMA,
              basicFrameTransactionPayload(
                  SszProgressiveListSchema.create(FRAME, Frame.MAX_FRAMES))),
          SszProgressiveListSchema.create(PROGRESSIVE_BYTE_LIST, Frame.MAX_FRAMES));

  static final int TRANSACTION_PAYLOAD_FIELD = 0;
  static final int TRANSACTION_PROOFS_FIELD = 1;

  static final int PAYLOAD_CHAIN_ID_FIELD = 0;
  static final int PAYLOAD_NONCE_KEYS_FIELD = 1;
  static final int PAYLOAD_NONCE_FIELD = 2;
  static final int PAYLOAD_SENDER_FIELD = 3;
  static final int PAYLOAD_FRAMES_FIELD = 4;
  static final int PAYLOAD_FEES_FIELD = 5;
  static final int PAYLOAD_BLOB_VERSIONED_HASHES_FIELD = 6;

  static final int FRAME_MODE_FIELD = 0;
  static final int FRAME_FLAGS_FIELD = 1;
  static final int FRAME_TARGET_FIELD = 2;
  static final int FRAME_LIMITS_FIELD = 3;
  static final int FRAME_VALUE_FIELD = 4;
  static final int FRAME_DATA_FIELD = 5;

  private FrameSszSchemas() {}

  private static SszContainerSchema<SszContainer> basicFrameTransactionPayload(
      final SszProgressiveListSchema<SszUnion> frames) {
    return SszContainerSchema.createProgressive(
        "BasicFrameTransactionPayload",
        ProgressiveSchemaUtils.allActive(7),
        List.<NamedSchema<?>>of(
            NamedSchema.of("chain_id", UINT256_SCHEMA),
            NamedSchema.of("nonce_keys", NONCE_KEYS),
            NamedSchema.of("nonce", UINT64_SCHEMA),
            NamedSchema.of("sender", EXECUTION_ADDRESS),
            NamedSchema.of("frames", frames),
            NamedSchema.of("fees", FRAME_TX_FEES),
            NamedSchema.of("blob_versioned_hashes", BLOB_VERSIONED_HASHES)));
  }

  // A plain Container, unlike the others: its hash_tree_root is sha256(root(payload) ||
  // root(proofs)).
  private static SszContainerSchema<SszContainerImpl> transaction(
      final SszUnionSchema<SszUnion> payload, final SszProgressiveListSchema<SszByteList> proofs) {
    return SszContainerSchema.create(
        "Transaction",
        List.of(NamedSchema.of("payload", payload), NamedSchema.of("proofs", proofs)),
        SszContainerImpl::new);
  }

  /**
   * Deserializes an object, requiring its serialization to be exactly the input: EIP-8141 hashes an
   * object by its fields, not its bytes, so two encodings of one object would share its hashes.
   *
   * @param schema the object's schema
   * @param bytes the serialized object
   * @param description what the object is, for the error message
   * @param <T> the object's type
   * @return the object
   * @throws RLPException if the bytes are not the canonical serialization of an object
   */
  public static <T extends SszData> T deserialize(
      final SszSchema<T> schema, final Bytes bytes, final String description) {
    final T object;
    try {
      object = schema.sszDeserialize(bytes);
    } catch (final IllegalArgumentException e) {
      throw new RLPException("Invalid SSZ " + description + ": " + e.getMessage());
    }
    if (!object.sszSerialize().equals(bytes)) {
      throw new RLPException("Non-canonical SSZ " + description);
    }
    return object;
  }

  /**
   * The value of a union's {@link #BASIC_SELECTOR} option, which every EIP-8141 union selects.
   *
   * @param union the union
   * @param description what the union is, for the error message
   * @param <T> the option's type
   * @return the selected value
   * @throws RLPException if the union selects another option
   */
  @SuppressWarnings("unchecked")
  public static <T extends SszData> T selectedValue(
      final SszUnion union, final String description) {
    if (union.getSelector() != BASIC_SELECTOR) {
      throw new RLPException("Invalid " + description + " union selector " + union.getSelector());
    }
    return (T) union.getValue();
  }

  /**
   * A {@code FrameGasAmounts}.
   *
   * @param execution the execution gas, a uint64 in its two's complement bits
   * @param state the state gas, a uint64 in its two's complement bits
   * @return the gas amounts
   */
  public static SszContainer gasAmounts(final long execution, final long state) {
    return FRAME_GAS_AMOUNTS.createFromFieldValues(List.of(uint64(execution), uint64(state)));
  }

  /**
   * A uint64.
   *
   * @param value the value in its two's complement bits
   * @return the uint64
   */
  public static SszUInt64 uint64(final long value) {
    return SszUInt64.of(UInt64.fromLongBits(value));
  }

  /**
   * The value of a uint64.
   *
   * @param value the uint64
   * @return the value in its two's complement bits
   */
  public static long uint64(final SszData value) {
    return ((SszUInt64) value).longValue();
  }

  /**
   * The value of a uint8.
   *
   * @param value the uint8
   * @return the value, from 0 to 255
   */
  public static int uint8(final SszData value) {
    return Byte.toUnsignedInt(((SszByte) value).get());
  }

  /**
   * A uint8.
   *
   * @param value the value, from 0 to 255
   * @return the uint8
   */
  public static SszByte uint8(final int value) {
    return SszByte.asUInt8(value);
  }
}
