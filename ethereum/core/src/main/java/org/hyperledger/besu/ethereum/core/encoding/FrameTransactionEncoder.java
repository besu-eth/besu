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

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;
import org.hyperledger.besu.evm.frame.KeyedNonces;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;

/**
 * Encoder for EIP-8141 frame transactions.
 *
 * <p>Payload: {@code [chain_id, nonce_keys, nonce_seq, sender, frames, fees,
 * blob_versioned_hashes]} with {@code frames = [[mode, flags, target, [execution, state], value,
 * data], ...]} and {@code fees = [max_fee, max_priority_fee_per_gas]}.
 */
public class FrameTransactionEncoder {

  private FrameTransactionEncoder() {}

  /**
   * Encodes the canonical frame transaction payload (without the type byte).
   *
   * @param transaction the frame transaction
   * @param out the RLP output
   */
  public static void encode(final Transaction transaction, final RLPOutput out) {
    encode(transaction, out, false);
  }

  /**
   * Encodes the signing payload of a frame transaction (without the type byte): the data of each
   * proof frame becomes the list {@code [claim, len(proof)]}, with {@code keccak(proof)} appended
   * when the frame sets {@code PROOF_COMMIT_FLAG}.
   *
   * @param transaction the frame transaction
   * @param out the RLP output
   */
  public static void encodeForSigning(final Transaction transaction, final RLPOutput out) {
    encode(transaction, out, true);
  }

  private static void encode(
      final Transaction transaction, final RLPOutput out, final boolean forSigning) {
    final List<Frame> frames = transaction.getFrames().orElse(List.of());
    out.startList();
    out.writeBigIntegerScalar(transaction.getChainId().orElseThrow());
    out.writeList(
        transaction.getNonceKeys().orElse(KeyedNonces.LEGACY_NONCE_KEYS),
        (key, rlpOutput) -> rlpOutput.writeUInt256Scalar(key));
    out.writeLongScalar(transaction.getNonce());
    out.writeBytes(transaction.getSender().getBytes());
    out.writeList(frames, (frame, rlpOutput) -> encodeFrame(frame, rlpOutput, forSigning));
    out.startList();
    out.writeUInt256Scalar(transaction.getMaxFee().orElseThrow());
    out.writeUInt256Scalar(transaction.getMaxPriorityFeePerGas().orElseThrow());
    out.endList();
    BlobTransactionEncoder.writeBlobVersionedHashes(
        out, transaction.getVersionedHashes().orElse(List.of()));
    out.endList();
  }

  private static void encodeFrame(
      final Frame frame, final RLPOutput out, final boolean forSigning) {
    out.startList();
    out.writeIntScalar(frame.mode());
    out.writeIntScalar(frame.flags());
    out.writeBytes(frame.target().map(Address::getBytes).orElse(Bytes.EMPTY));
    out.startList();
    out.writeLongScalar(frame.executionGasLimit());
    out.writeLongScalar(frame.stateGasLimit());
    out.endList();
    out.writeUInt256Scalar(frame.value());
    if (forSigning && frame.isProof()) {
      writeElidedProofData(frame, out);
    } else {
      out.writeBytes(frame.data());
    }
    out.endList();
  }

  // A proof over the signature hash cannot commit to itself, so the hash commits to its length,
  // which fixes what the payer is charged for it, and to its digest only when the frame asks.
  private static void writeElidedProofData(final Frame frame, final RLPOutput out) {
    final Bytes proof = frame.proof();
    out.startList();
    out.writeBytes(frame.claim());
    out.writeLongScalar(proof.size());
    if ((frame.flags() & Frame.PROOF_COMMIT_FLAG) != 0) {
      out.writeBytes(Hash.keccak256(proof));
    }
    out.endList();
  }
}
