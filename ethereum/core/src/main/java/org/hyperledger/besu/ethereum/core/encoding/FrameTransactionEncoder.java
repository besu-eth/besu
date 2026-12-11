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

import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.BASIC_FRAME;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.BASIC_FRAME_TRANSACTION_PAYLOAD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.BASIC_SELECTOR;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.BLOB_VERSIONED_HASHES;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.EXECUTION_ADDRESS;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAMES;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.FRAME_TX_FEES;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.NONCE_KEYS;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PROGRESSIVE_BYTE_LIST;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.PROOFS;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.TRANSACTION;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.TRANSACTION_PAYLOAD;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.gasAmounts;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint64;
import static org.hyperledger.besu.ethereum.core.encoding.FrameSszSchemas.uint8;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import tech.pegasys.teku.infrastructure.ssz.SszContainer;
import tech.pegasys.teku.infrastructure.ssz.SszUnion;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszBytes32;
import tech.pegasys.teku.infrastructure.ssz.primitive.SszUInt256;

/**
 * Encoder for EIP-8141 frame transactions, which are SSZ objects:
 *
 * <pre>
 * Transaction: payload TransactionPayload, proofs ProgressiveList[ProgressiveByteList]
 * TransactionPayload: CompatibleUnion {0x01: BasicFrameTransactionPayload}
 * BasicFrameTransactionPayload: chain_id uint256, nonce_keys ProgressiveList[uint256], nonce uint64,
 *     sender ExecutionAddress, frames ProgressiveList[Frame], fees FrameTxFees,
 *     blob_versioned_hashes ProgressiveList[Bytes32]
 * Frame: CompatibleUnion {0x01: BasicFrame}
 * BasicFrame: mode uint8, flags uint8, target ExecutionAddress, limits FrameGasAmounts, value uint256,
 *     data ProgressiveByteList
 * FrameTxFees: max_fee uint256, max_priority_fee_per_gas uint256
 * </pre>
 *
 * <p>{@code nonce_keys} is reserved and empty, and a frame without a target has the zero address.
 * The EIP-2718 TransactionPayload is {@code serialize(tx)}, and every hash of the transaction
 * derives from a hash_tree_root.
 */
public final class FrameTransactionEncoder {

  /** The EIP-6493 signature domain of a frame transaction: DomainType 0x06000008, zero-padded. */
  private static final Bytes DOMAIN_FRAME_TX =
      Bytes.concatenate(Bytes.fromHexString("0x06000008"), Bytes.wrap(new byte[28]));

  private FrameTransactionEncoder() {}

  /**
   * Encodes a frame transaction as its EIP-2718 TransactionPayload, without the type byte.
   *
   * @param transaction the frame transaction
   * @return {@code serialize(tx)}
   */
  public static Bytes encode(final Transaction transaction) {
    return toSsz(transaction).sszSerialize();
  }

  /**
   * The hash_tree_root of a frame transaction, {@code sha256(hash_tree_root(tx.payload) ||
   * hash_tree_root(tx.proofs))}. The transactions trie holds it after the type byte, and the
   * transaction hash is the Keccak-256 hash of that value.
   *
   * @param transaction the frame transaction
   * @return the hash_tree_root of the transaction
   */
  public static Bytes32 hashTreeRoot(final Transaction transaction) {
    return toSsz(transaction).hashTreeRoot();
  }

  /**
   * The EIP-6493 signing data of a frame transaction, {@code hash_tree_root(tx.payload) ||
   * DOMAIN_FRAME_TX}, whose SHA-256 hash is the canonical signature hash. The payload holds the
   * length of each proof, not the proof.
   *
   * @param transaction the frame transaction
   * @return the 64 bytes of signing data
   */
  public static Bytes signingData(final Transaction transaction) {
    return signingData(payload(transaction).hashTreeRoot());
  }

  static Bytes signingData(final Bytes32 payloadRoot) {
    return Bytes.concatenate(payloadRoot, DOMAIN_FRAME_TX);
  }

  private static SszContainer toSsz(final Transaction transaction) {
    return TRANSACTION.createFromFieldValues(
        List.of(
            payload(transaction),
            PROOFS.createFromElements(
                transaction.getProofs().orElseThrow().stream()
                    .map(PROGRESSIVE_BYTE_LIST::fromBytes)
                    .toList())));
  }

  private static SszUnion payload(final Transaction transaction) {
    final SszContainer payload =
        BASIC_FRAME_TRANSACTION_PAYLOAD.createFromFieldValues(
            List.of(
                SszUInt256.of(UInt256.valueOf(transaction.getChainId().orElseThrow())),
                NONCE_KEYS.getDefault(),
                uint64(transaction.getNonce()),
                EXECUTION_ADDRESS.fromBytes(transaction.getSender().getBytes()),
                FRAMES.createFromElements(
                    transaction.getFrames().orElseThrow().stream()
                        .map(FrameTransactionEncoder::frame)
                        .toList()),
                FRAME_TX_FEES.createFromFieldValues(
                    List.of(
                        SszUInt256.of(transaction.getMaxFee().orElseThrow().toUInt256()),
                        SszUInt256.of(
                            transaction.getMaxPriorityFeePerGas().orElseThrow().toUInt256()))),
                BLOB_VERSIONED_HASHES.createFromElements(
                    transaction.getVersionedHashes().orElse(List.of()).stream()
                        .map(VersionedHash::getBytes)
                        .map(Bytes32::wrap)
                        .map(SszBytes32::of)
                        .toList())));
    return TRANSACTION_PAYLOAD.createFromValue(BASIC_SELECTOR, payload);
  }

  private static SszUnion frame(final Frame frame) {
    final SszContainer basicFrame =
        BASIC_FRAME.createFromFieldValues(
            List.of(
                uint8(frame.mode()),
                uint8(frame.flags()),
                EXECUTION_ADDRESS.fromBytes(frame.target().orElse(Address.ZERO).getBytes()),
                gasAmounts(frame.executionGasLimit(), frame.stateGasLimit()),
                SszUInt256.of(frame.value().toUInt256()),
                PROGRESSIVE_BYTE_LIST.fromBytes(frame.data())));
    return FRAME.createFromValue(BASIC_SELECTOR, basicFrame);
  }
}
