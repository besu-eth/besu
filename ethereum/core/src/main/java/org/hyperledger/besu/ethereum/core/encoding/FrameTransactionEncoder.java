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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;

/**
 * Encoder for EIP-8141 frame transactions.
 *
 * <p>Payload: {@code [chain_id, nonce_keys, nonce, sender, frames, fees, blob_versioned_hashes]}
 * with {@code nonce_keys} reserved and empty, {@code frames = [[mode, flags, target, [execution,
 * state], value, data], ...]} and {@code fees = [max_fee, max_priority_fee_per_gas]}.
 */
public class FrameTransactionEncoder {

  /** Marks a proof frame whose proof is elided, in the signing payload only. */
  private static final int ELIDED_FLAG = 0x40;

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
   * Encodes the signing payload of a frame transaction (without the type byte), where each proof
   * frame's data becomes {@code claim || uint32(len(proof))} and its flags gain the elided flag.
   *
   * @param transaction the frame transaction
   * @param out the RLP output
   */
  public static void encodeForSigning(final Transaction transaction, final RLPOutput out) {
    encode(transaction, out, true);
  }

  /**
   * Returns the size of a frame's encoding in the canonical transaction payload.
   *
   * @param frame the frame
   * @return the encoded size in bytes
   */
  public static int encodedSize(final Frame frame) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    encodeFrame(frame, out, false);
    return out.encodedSize();
  }

  private static void encode(
      final Transaction transaction, final RLPOutput out, final boolean forSigning) {
    final List<Frame> frames = transaction.getFrames().orElse(List.of());
    out.startList();
    out.writeBigIntegerScalar(transaction.getChainId().orElseThrow());
    out.writeEmptyList(); // nonce_keys, reserved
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
    // A proof frame that already carries the flag is already elided, and is hashed unchanged.
    final boolean elided = forSigning && frame.isProof() && (frame.flags() & ELIDED_FLAG) == 0;
    out.writeIntScalar(elided ? frame.flags() | ELIDED_FLAG : frame.flags());
    out.writeBytes(frame.target().map(Address::getBytes).orElse(Bytes.EMPTY));
    out.startList();
    out.writeLongScalar(frame.executionGasLimit());
    out.writeLongScalar(frame.stateGasLimit());
    out.endList();
    out.writeUInt256Scalar(frame.value());
    if (elided) {
      writeElidedProofData(frame, out);
    } else {
      out.writeBytes(frame.data());
    }
    out.endList();
  }

  /** Writes a proof frame's data as {@code claim || uint32(len(proof))}. */
  private static void writeElidedProofData(final Frame frame, final RLPOutput out) {
    out.writeBytes(Bytes.concatenate(frame.claim(), Bytes.ofUnsignedInt(frame.proof().size())));
  }
}
