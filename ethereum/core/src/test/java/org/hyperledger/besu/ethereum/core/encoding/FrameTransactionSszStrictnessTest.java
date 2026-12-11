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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.encoding.FrameTransactionHashVectors.MIXED;

import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.evm.account.Account;

import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Frame transactions whose SSZ a decoder must reject, each an edit of a vector of {@link
 * FrameTransactionHashVectors}. Every encoding context decodes the SSZ of a frame transaction, so
 * each must reject it with an {@link RLPException}.
 */
class FrameTransactionSszStrictnessTest {

  private static final Bytes TYPE = Bytes.of(TransactionType.FRAME.getSerializedType());

  // serialize(tx) of a Transaction: the payload offset, the proofs offset, then the payload, the
  // selector of its union and the selected BasicFrameTransactionPayload, whose offsets are
  // relative to where it starts.
  private static final int PAYLOAD_OFFSET = 0;
  private static final int PROOFS_OFFSET = 4;
  private static final int PAYLOAD_SELECTOR = 8;
  private static final int PAYLOAD = 9;
  // The fixed part of a BasicFrameTransactionPayload: chain_id, the nonce_keys offset, nonce,
  // sender, the frames offset, fees and the blob_versioned_hashes offset.
  private static final int NONCE_KEYS_OFFSET = PAYLOAD + 32;
  private static final int NONCE = PAYLOAD + 36;
  private static final int FRAMES_OFFSET = PAYLOAD + 64;
  private static final int BLOB_VERSIONED_HASHES_OFFSET = PAYLOAD + 132;

  private static final String INVALID_SSZ = "Invalid SSZ frame transaction: ";

  /** The serialization of a transaction, and the edits that make a malformed one of it. */
  private record Ssz(Bytes bytes) {

    static Ssz of(final String vector) {
      return new Ssz(FrameTransactionHashVectors.named(vector).rawTransaction().slice(1));
    }

    static Ssz of(final Transaction transaction) {
      return new Ssz(FrameTransactionEncoder.encode(transaction));
    }

    int offset(final int position) {
      return bytes.slice(position, 4).toInt(ByteOrder.LITTLE_ENDIAN);
    }

    Ssz set(final int position, final Bytes value) {
      final MutableBytes edited = bytes.mutableCopy();
      edited.set(position, value);
      return new Ssz(edited);
    }

    Ssz setOffset(final int position, final int offset) {
      return set(position, Bytes.ofUnsignedInt(offset, ByteOrder.LITTLE_ENDIAN));
    }

    Ssz shiftOffset(final int position, final int delta) {
      return setOffset(position, offset(position) + delta);
    }

    Ssz insert(final int position, final Bytes inserted) {
      return new Ssz(Bytes.concatenate(bytes.slice(0, position), inserted, bytes.slice(position)));
    }

    Ssz delete(final int position, final int length) {
      return new Ssz(Bytes.concatenate(bytes.slice(0, position), bytes.slice(position + length)));
    }

    Bytes rawTransaction() {
      return Bytes.concatenate(TYPE, bytes);
    }
  }

  /** A malformed transaction and the start of the message that rejects it. */
  private record Malformed(String description, Ssz ssz, String error) {
    @Override
    public String toString() {
      return description;
    }
  }

  static Stream<Arguments> malformedInEveryContext() {
    return malformed()
        .flatMap(
            malformed ->
                Arrays.stream(EncodingContext.values())
                    .map(context -> Arguments.of(malformed, context)));
  }

  private static Stream<Malformed> malformed() {
    final Ssz noProofs = Ssz.of("no-proofs");
    final int proofs = noProofs.offset(PROOFS_OFFSET);
    final int frames = PAYLOAD + noProofs.offset(FRAMES_OFFSET);
    final int framesSize =
        noProofs.offset(BLOB_VERSIONED_HASHES_OFFSET) - noProofs.offset(FRAMES_OFFSET);
    // The frames list starts with the offset of each frame, relative to the list.
    final int secondFrameOffset = frames + 4;
    final int firstFrame = frames + noProofs.offset(frames);
    final int firstFrameSize = noProofs.offset(secondFrameOffset) - noProofs.offset(frames);
    final Ssz mixed = Ssz.of(MIXED);
    final Transaction noProofsTransaction =
        FrameTransactionDecoder.decode(noProofs.rawTransaction());
    final Frame frame = noProofsTransaction.getFrames().orElseThrow().getFirst();

    return Stream.of(
        // The proofs list ends the transaction, so it takes the byte: too few for a proof offset.
        new Malformed(
            "a trailing byte", noProofs.insert(noProofs.bytes().size(), Bytes.of(0)), INVALID_SSZ),
        // The proofs start a byte later, so the payload's last field, the blob versioned hashes,
        // takes the byte: too few for a hash.
        new Malformed(
            "a byte between the payload and the proofs",
            noProofs.insert(proofs, Bytes.of(0)).shiftOffset(PROOFS_OFFSET, 1),
            INVALID_SSZ),
        // The offset of the second frame is one less than that of the first.
        new Malformed(
            "a frame starting before the one ahead of it",
            noProofs.setOffset(secondFrameOffset, noProofs.offset(frames) - 1),
            INVALID_SSZ),
        // tests.py of the specification: the payload a byte later, past a padding byte, with
        // the proofs offset left as it was.
        new Malformed(
            "a padding byte before the payload",
            mixed.shiftOffset(PAYLOAD_OFFSET, 1).insert(PAYLOAD_SELECTOR, Bytes.of(0)),
            INVALID_SSZ),
        new Malformed(
            "payload selector 0 with a value",
            noProofs.set(PAYLOAD_SELECTOR, Bytes.of(0)),
            INVALID_SSZ),
        new Malformed(
            "payload selector 2", noProofs.set(PAYLOAD_SELECTOR, Bytes.of(2)), INVALID_SSZ),
        // The payload union's None: selector 0 alone, which SSZ allows and EIP-8141 does not.
        new Malformed(
            "payload selector 0 alone",
            noProofs
                .delete(PAYLOAD, proofs - PAYLOAD)
                .set(PAYLOAD_SELECTOR, Bytes.of(0))
                .setOffset(PROOFS_OFFSET, PAYLOAD),
            "Invalid frame transaction payload union selector 0"),
        new Malformed(
            "frame selector 0 with a value", noProofs.set(firstFrame, Bytes.of(0)), INVALID_SSZ),
        new Malformed("frame selector 2", noProofs.set(firstFrame, Bytes.of(2)), INVALID_SSZ),
        // The first frame becomes the frame union's None: its selector 0 alone.
        new Malformed(
            "frame selector 0 alone",
            noProofs
                .delete(firstFrame + 1, firstFrameSize - 1)
                .set(firstFrame, Bytes.of(0))
                .shiftOffset(secondFrameOffset, 1 - firstFrameSize)
                .shiftOffset(BLOB_VERSIONED_HASHES_OFFSET, 1 - firstFrameSize)
                .shiftOffset(PROOFS_OFFSET, 1 - firstFrameSize),
            "Invalid frame union selector 0"),
        new Malformed(
            "the last byte missing", noProofs.delete(noProofs.bytes().size() - 1, 1), INVALID_SSZ),
        new Malformed("no bytes", noProofs.delete(0, noProofs.bytes().size()), INVALID_SSZ),
        // nonce_keys holds the uint256 1, the frames and everything after them 32 bytes later.
        new Malformed(
            "a nonce key",
            noProofs
                .insert(
                    PAYLOAD + noProofs.offset(NONCE_KEYS_OFFSET),
                    Bytes32.leftPad(Bytes.of(1)).reverse())
                .shiftOffset(FRAMES_OFFSET, Bytes32.SIZE)
                .shiftOffset(BLOB_VERSIONED_HASHES_OFFSET, Bytes32.SIZE)
                .shiftOffset(PROOFS_OFFSET, Bytes32.SIZE),
            "nonce keys must be empty"),
        // The version byte of the blob versioned hash, VERSIONED_HASH_VERSION_KZG, becomes 2.
        new Malformed(
            "a blob versioned hash of version 2",
            mixed.set(PAYLOAD + mixed.offset(BLOB_VERSIONED_HASHES_OFFSET), Bytes.of(2)),
            "Invalid blob versioned hash: "),
        // The frames list removed, so the blob versioned hashes start where the frames did.
        new Malformed(
            "no frames",
            noProofs
                .delete(frames, framesSize)
                .setOffset(BLOB_VERSIONED_HASHES_OFFSET, noProofs.offset(FRAMES_OFFSET))
                .shiftOffset(PROOFS_OFFSET, -framesSize),
            "Frame transaction must have at least one frame"),
        new Malformed(
            "MAX_FRAMES + 1 frames",
            Ssz.of(
                Transaction.builder()
                    .copiedFrom(noProofsTransaction)
                    .frames(Collections.nCopies(Frame.MAX_FRAMES + 1, frame))
                    .build()),
            INVALID_SSZ + "List length 65 exceeds max length 64"),
        new Malformed(
            "MAX_FRAMES + 1 proofs",
            Ssz.of(
                Transaction.builder()
                    .copiedFrom(noProofsTransaction)
                    .proofs(Collections.nCopies(Frame.MAX_FRAMES + 1, Bytes.EMPTY))
                    .build()),
            INVALID_SSZ + "List length 65 exceeds max length 64"));
  }

  @ParameterizedTest(name = "{0} in {1}")
  @MethodSource("malformedInEveryContext")
  void rejectsMalformedSsz(final Malformed malformed, final EncodingContext context) {
    final Bytes rawTransaction = malformed.ssz().rawTransaction();

    assertThatThrownBy(() -> TransactionDecoder.decodeOpaqueBytes(rawTransaction, context))
        .isInstanceOf(RLPException.class)
        .hasMessageStartingWith(malformed.error());
  }

  /**
   * {@link Frame#MAX_FRAMES} frames and as many proofs, the most the decoder reads. The decoder's
   * bounds on the two lists leave their hash_tree_roots, and so the transaction's hashes,
   * unchanged.
   */
  @ParameterizedTest
  @EnumSource(EncodingContext.class)
  void decodesMaxFramesFramesAndProofs(final EncodingContext context) {
    final Transaction noProofs =
        FrameTransactionDecoder.decode(Ssz.of("no-proofs").rawTransaction());
    final Transaction transaction =
        Transaction.builder()
            .copiedFrom(noProofs)
            .frames(
                Collections.nCopies(
                    Frame.MAX_FRAMES, noProofs.getFrames().orElseThrow().getFirst()))
            .proofs(Collections.nCopies(Frame.MAX_FRAMES, Bytes.of(1, 2, 3)))
            .build();
    final Bytes rawTransaction = TransactionEncoder.encodeOpaqueBytes(transaction, context);

    final Transaction decoded = TransactionDecoder.decodeOpaqueBytes(rawTransaction, context);

    assertThat(decoded.getFrames().orElseThrow()).hasSize(Frame.MAX_FRAMES);
    assertThat(decoded.getProofs().orElseThrow()).hasSize(Frame.MAX_FRAMES);
    assertThat(decoded.getFrameSignatureHash()).isEqualTo(transaction.getFrameSignatureHash());
    assertThat(decoded.getFrameTransactionRoot()).isEqualTo(transaction.getFrameTransactionRoot());
    assertThat(decoded.getHash()).isEqualTo(transaction.getHash());
    assertThat(
            TransactionEncoder.encodeOpaqueBytes(
                Transaction.builder().copiedFrom(decoded).build(), context))
        .isEqualTo(rawTransaction);
  }

  /** A uint64 nonce of 2^64-1, which a long holds as -1. */
  @ParameterizedTest
  @EnumSource(EncodingContext.class)
  void decodesTheLargestNonce(final EncodingContext context) {
    final Ssz ssz = Ssz.of("no-proofs").set(NONCE, Bytes.repeat((byte) 0xff, 8));

    final Transaction decoded = TransactionDecoder.decodeOpaqueBytes(ssz.rawTransaction(), context);

    assertThat(decoded.getNonce()).isEqualTo(Account.MAX_NONCE);
    assertThat(FrameTransactionEncoder.encode(decoded)).isEqualTo(ssz.bytes());
    assertThat(
            TransactionEncoder.encodeOpaqueBytes(
                Transaction.builder().copiedFrom(decoded).build(), context))
        .isEqualTo(ssz.rawTransaction());
  }

  /**
   * SSZ has no end marker, so a byte after the last proof is part of it. The transaction validator
   * then rejects the proof, whose length is not the one its frame declares.
   */
  @ParameterizedTest
  @EnumSource(EncodingContext.class)
  void theLastProofTakesATrailingByte(final EncodingContext context) {
    final Ssz ssz = Ssz.of("empty-proof");

    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(
            Bytes.concatenate(ssz.rawTransaction(), Bytes.of(0)), context);

    assertThat(decoded.getProofs().orElseThrow()).containsExactly(Bytes.of(0));
    assertThat(decoded.getFrames().orElseThrow().getFirst().proofLength()).isZero();
  }
}
