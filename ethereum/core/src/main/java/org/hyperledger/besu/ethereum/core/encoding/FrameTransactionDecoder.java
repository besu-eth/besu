/*
 * Copyright contributors to Hyperledger Besu.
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

import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.DECODED_TRANSACTION;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_DATA_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_FLAGS_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_LIMITS_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_MODE_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_TARGET_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_VALUE_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_BLOB_VERSIONED_HASHES_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_CHAIN_ID_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_FEES_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_FRAMES_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_NONCE_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_NONCE_KEYS_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PAYLOAD_SENDER_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.TRANSACTION_PAYLOAD_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.TRANSACTION_PROOFS_FIELD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.deserialize;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.selectedValue;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint64;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint8;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import tech.pegasys.teku.infrastructure.ssz.SszContainer;
import tech.pegasys.teku.infrastructure.ssz.SszData;
import tech.pegasys.teku.infrastructure.ssz.SszList;
import tech.pegasys.teku.infrastructure.ssz.SszUnion;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteList;
import tech.pegasys.teku.infrastructure.ssz.collections.SszByteVector;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszBytes32;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszUInt256;

/**
 * Decoder for EIP-8141 frame transactions, the inverse of {@link FrameTransactionEncoder}.
 *
 * <p>It accepts only the canonical serialization of a transaction: the hashes of a frame
 * transaction derive from its fields, not its bytes, so a second encoding of one transaction would
 * share its hash, its trie value and with them the block hash. It rejects non-empty {@code
 * nonce_keys} and an empty frame list, which a {@link Transaction} cannot hold, and more than
 * {@link Frame#MAX_FRAMES} frames or proofs, which no valid transaction has, before reading them.
 * It leaves the other static rules to the transaction validator.
 */
public final class FrameTransactionDecoder {

  private FrameTransactionDecoder() {}

  /**
   * Decodes a frame transaction from its opaque bytes (including the type byte).
   *
   * @param input the full transaction bytes
   * @return the decoded transaction
   * @throws RLPException if the payload is not the canonical serialization of a frame transaction,
   *     or is one this decoder rejects
   */
  public static Transaction decode(final Bytes input) {
    return decodePayload(input.slice(1))
        .sizeForBlockInclusion(input.size())
        .sizeForAnnouncement(input.size())
        .build();
  }

  /**
   * Decodes an EIP-2718 TransactionPayload, the bytes after the type byte, keeping them and the
   * hashes derived from them.
   *
   * @param payload the transaction payload
   * @return a builder holding the transaction, its payload bytes and its hashes
   */
  static Transaction.Builder decodePayload(final Bytes payload) {
    final SszContainer transaction = deserialize(DECODED_TRANSACTION, payload, "frame transaction");
    final SszUnion payloadUnion = transaction.getAny(TRANSACTION_PAYLOAD_FIELD);
    final SszContainer fields = selectedValue(payloadUnion, "frame transaction payload");
    final SszList<SszUInt256> nonceKeys = fields.getAny(PAYLOAD_NONCE_KEYS_FIELD);
    if (nonceKeys.size() != 0) {
      throw new RLPException("nonce keys must be empty");
    }
    final SszList<SszUnion> frames = fields.getAny(PAYLOAD_FRAMES_FIELD);
    if (frames.size() == 0) {
      throw new RLPException("Frame transaction must have at least one frame");
    }
    final SszContainer fees = fields.getAny(PAYLOAD_FEES_FIELD);
    final SszList<SszBytes32> versionedHashes = fields.getAny(PAYLOAD_BLOB_VERSIONED_HASHES_FIELD);
    final SszList<SszByteList> proofs = transaction.getAny(TRANSACTION_PROOFS_FIELD);

    final Bytes32 transactionRoot = transaction.hashTreeRoot();
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(((SszUInt256) fields.get(PAYLOAD_CHAIN_ID_FIELD)).get().toBigInteger())
        .nonce(uint64(fields.get(PAYLOAD_NONCE_FIELD)))
        .sender(address(fields.get(PAYLOAD_SENDER_FIELD)))
        .frames(frames(frames))
        .maxFee(Wei.of(((SszUInt256) fees.get(0)).get()))
        .maxPriorityFeePerGas(Wei.of(((SszUInt256) fees.get(1)).get()))
        .versionedHashes(versionedHashes(versionedHashes))
        .proofs(proofs(proofs))
        .rawRlp(payload)
        .frameSignatureHash(
            org.hyperledger.besu.datatypes.Hash.wrap(
                Hash.sha256(FrameTransactionEncoder.signingData(payloadUnion.hashTreeRoot()))))
        .frameTransactionRoot(transactionRoot)
        .hash(
            org.hyperledger.besu.datatypes.Hash.hash(
                Bytes.concatenate(
                    Bytes.of(TransactionType.FRAME.getSerializedType()), transactionRoot)));
  }

  private static List<Frame> frames(final SszList<SszUnion> frames) {
    final List<Frame> decoded = new ArrayList<>(frames.size());
    for (int i = 0; i < frames.size(); i++) {
      final SszContainer fields = selectedValue(frames.get(i), "frame");
      final SszContainer limits = fields.getAny(FRAME_LIMITS_FIELD);
      decoded.add(
          new Frame(
              uint8(fields.get(FRAME_MODE_FIELD)),
              uint8(fields.get(FRAME_FLAGS_FIELD)),
              Optional.of(address(fields.get(FRAME_TARGET_FIELD))),
              uint64(limits.get(0)),
              uint64(limits.get(1)),
              Wei.of(((SszUInt256) fields.get(FRAME_VALUE_FIELD)).get()),
              ((SszByteList) fields.get(FRAME_DATA_FIELD)).getBytes()));
    }
    return decoded;
  }

  private static List<VersionedHash> versionedHashes(final SszList<SszBytes32> versionedHashes) {
    final List<VersionedHash> decoded = new ArrayList<>(versionedHashes.size());
    for (int i = 0; i < versionedHashes.size(); i++) {
      try {
        decoded.add(new VersionedHash(versionedHashes.get(i).get()));
      } catch (final IllegalArgumentException e) {
        throw new RLPException("Invalid blob versioned hash: " + e.getMessage());
      }
    }
    return decoded;
  }

  private static List<Bytes> proofs(final SszList<SszByteList> proofs) {
    final List<Bytes> decoded = new ArrayList<>(proofs.size());
    for (int i = 0; i < proofs.size(); i++) {
      decoded.add(proofs.get(i).getBytes());
    }
    return decoded;
  }

  private static Address address(final SszData executionAddress) {
    return Address.wrap(((SszByteVector) executionAddress).getBytes());
  }
}
