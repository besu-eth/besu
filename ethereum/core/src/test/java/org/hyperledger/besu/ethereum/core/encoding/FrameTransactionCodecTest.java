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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.FrameSignature;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptDecoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.mainnet.FrameTransactionSignatureValidator;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class FrameTransactionCodecTest {

  private static final Address SENDER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");
  private static final Address TARGET =
      Address.fromHexString("0x2222222222222222222222222222222222222222");

  private Transaction sampleTransaction() {
    final Frame verifyFrame =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            50_000L,
            100_000L,
            Wei.ZERO,
            Bytes.EMPTY);
    final Frame senderFrame =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.of(TARGET),
            75_000L,
            0L,
            Wei.of(42),
            Bytes.fromHexString("0xdeadbeef"));
    final FrameSignature canonicalSignature =
        new FrameSignature(
            FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, Bytes.repeat((byte) 7, 65));
    final FrameSignature explicitDigestSignature =
        new FrameSignature(
            FrameSignature.SCHEME_ARBITRARY,
            Bytes.EMPTY,
            Bytes32.leftPad(Bytes.of(9)),
            Bytes.fromHexString("0x0102030405"));
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(3)
        .sender(SENDER)
        .frames(List.of(verifyFrame, senderFrame))
        .frameSignatures(List.of(canonicalSignature, explicitDigestSignature))
        .maxPriorityFeePerGas(Wei.of(2))
        .maxFee(Wei.of(1_000_000))
        .build();
  }

  @Test
  void roundTripsThroughOpaqueBytes() {
    final Transaction transaction = sampleTransaction();
    final Bytes encoded =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY);
    assertThat(encoded.get(0)).isEqualTo((byte) 0x06);

    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY);
    assertThat(decoded.getType()).isEqualTo(TransactionType.FRAME);
    assertThat(decoded.getSender().getBytes()).isEqualTo(SENDER.getBytes());
    assertThat(decoded.getNonce()).isEqualTo(3);
    assertThat(decoded.getChainId()).contains(BigInteger.ONE);
    assertThat(decoded.getFrames().orElseThrow()).isEqualTo(transaction.getFrames().orElseThrow());
    assertThat(decoded.getFrameSignatures().orElseThrow())
        .isEqualTo(transaction.getFrameSignatures().orElseThrow());
    assertThat(decoded.getMaxFee()).contains(Wei.of(1_000_000));
    assertThat(decoded.getMaxPriorityFeePerGas()).contains(Wei.of(2));

    // Re-encoding is byte-identical, and so is the hash.
    final Bytes reEncoded =
        TransactionEncoder.encodeOpaqueBytes(decoded, EncodingContext.BLOCK_BODY);
    assertThat(reEncoded).isEqualTo(encoded);
    assertThat(decoded.getHash()).isEqualTo(transaction.getHash());
  }

  @Test
  void nonceIsPartOfTheSignedPayload() {
    final Transaction otherNonce =
        Transaction.builder().copiedFrom(sampleTransaction()).nonce(4).build();
    assertThat(otherNonce.getFrameSignatureHash())
        .isNotEqualTo(sampleTransaction().getFrameSignatureHash());
  }

  @Test
  void signatureHashElidesOnlyCanonicalHashEntries() {
    final Transaction transaction = sampleTransaction();
    // Same transaction with different raw bytes in the canonical-hash entry: same signing hash.
    final Transaction differentCanonicalSig =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(3)
            .sender(SENDER)
            .frames(transaction.getFrames().orElseThrow())
            .frameSignatures(
                List.of(
                    new FrameSignature(
                        FrameSignature.SCHEME_SECP256K1,
                        Bytes.EMPTY,
                        Bytes.EMPTY,
                        Bytes.repeat((byte) 1, 65)),
                    transaction.getFrameSignatures().orElseThrow().get(1)))
            .maxPriorityFeePerGas(Wei.of(2))
            .maxFee(Wei.of(1_000_000))
            .build();
    assertThat(differentCanonicalSig.getFrameSignatureHash())
        .isEqualTo(transaction.getFrameSignatureHash());

    // But changing the explicit-digest entry's raw bytes changes the signing hash.
    final Transaction differentArbitrarySig =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(3)
            .sender(SENDER)
            .frames(transaction.getFrames().orElseThrow())
            .frameSignatures(
                List.of(
                    transaction.getFrameSignatures().orElseThrow().get(0),
                    new FrameSignature(
                        FrameSignature.SCHEME_ARBITRARY,
                        Bytes.EMPTY,
                        Bytes32.leftPad(Bytes.of(9)),
                        Bytes.fromHexString("0x99"))))
            .maxPriorityFeePerGas(Wei.of(2))
            .maxFee(Wei.of(1_000_000))
            .build();
    assertThat(differentArbitrarySig.getFrameSignatureHash())
        .isNotEqualTo(transaction.getFrameSignatureHash());
  }

  /**
   * The transaction of tests-bogota-devnet@v2.0.0 test_elided_signatures.py::
   * test_sig_hash_commits_to_elided_length[empty], an ARBITRARY entry with an empty msg and an
   * empty signature, re-encoded in the EIP-8141 payload.
   */
  private static final Bytes ELIDED_LENGTH_TX =
      Bytes.fromHexString(
          "0x06f85c0101942129976602d58c0b4bd97278eb25aeeec63a7e17f2ce010380c8830186a083061a808080"
              + "e280809472827d242864de08c238b847f4559b6677c21622c8830186a083061a808080c5c480808080ca"
              + "880de0b6b3a764000080c0");

  /**
   * The canonical signature hash commits to the length of an empty-msg entry's signature, encoded
   * as an RLP scalar, and not to its bytes. The rows are the test_sig_hash_commits_to_elided_length
   * cases. No fixture exists for an EIP-8141-only fork, so each expected hash was computed outside
   * Besu, with an independent RLP and keccak-256 implementation, as {@code keccak256(0x06 ||
   * rlp(tx))} with the signature replaced by its length per the EIP-8141 compute_sig_hash. The same
   * computation over the fixture's own payload reproduces the fixture's hashes.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "empty, 0, 0x54, 0x8969f1ef601b341450801c6e49052cd9b597a0fc877a2ec8b2cd7413e64edd5e",
    "zero_bytes, 5, 0xff, 0xeff5891eb1210c79d3384c500f1c88a3ec908a75523a05b2d562acb3cceb383c",
    "nonzero_bytes, 5, 0x54, 0xeff5891eb1210c79d3384c500f1c88a3ec908a75523a05b2d562acb3cceb383c",
    "two_byte_length, 256, 0x54, 0x9c3338e6eb372abd7e51188aa116c9b8a40458bbdd8f19d5cf4b13a81f158a0f"
  })
  void signatureHashCommitsToTheElidedSignatureLength(
      final String name, final int length, final String fill, final String expectedHash) {
    final Transaction base =
        TransactionDecoder.decodeOpaqueBytes(ELIDED_LENGTH_TX, EncodingContext.BLOCK_BODY);
    final FrameSignature entry = base.getFrameSignatures().orElseThrow().getFirst();
    final Transaction carrying =
        Transaction.builder()
            .copiedFrom(base)
            .frameSignatures(
                List.of(
                    new FrameSignature(
                        entry.scheme(),
                        entry.signer(),
                        entry.msg(),
                        Bytes.repeat(Bytes.fromHexString(fill).get(0), length))))
            .build();

    assertThat(carrying.getFrameSignatureHash().getBytes())
        .isEqualTo(Bytes32.fromHexString(expectedHash));
  }

  @Test
  void gasLimitIsDerivedAsMaxGas() {
    final Transaction transaction = sampleTransaction();
    final long expected =
        FrameTransactionGas.maxGas(
            transaction.getFrames().orElseThrow(),
            transaction.getFrameSignatures().orElseThrow(),
            SENDER);
    assertThat(transaction.getGasLimit()).isEqualTo(expected);
    assertThat(transaction.isContractCreation()).isFalse();
  }

  @Test
  void blobCarryingFrameTransactionRoundTrips() {
    final VersionedHash versionedHash =
        new VersionedHash(Bytes32.wrap(Bytes.concatenate(Bytes.of(1), Bytes.repeat((byte) 5, 31))));
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(0)
            .sender(SENDER)
            .frames(
                List.of(
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK,
                        Optional.empty(),
                        50_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.EMPTY)))
            .frameSignatures(List.of())
            .maxPriorityFeePerGas(Wei.of(2))
            .maxFee(Wei.of(1_000_000))
            .versionedHashes(List.of(versionedHash))
            .build();
    final Bytes encoded =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY);
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY);
    assertThat(decoded.getVersionedHashes().orElseThrow()).containsExactly(versionedHash);
    // The fee budget covers the blob gas too; there is no separate blob fee cap.
    assertThat(decoded.getMaxFee()).contains(Wei.of(1_000_000));
    assertThat(decoded.getMaxFeePerBlobGas()).isEmpty();
  }

  /**
   * The shape of tests-bogota-devnet@v2.0.0 test_fee_budget.py::test_tip_settlement[full_tip],
   * {@code fees = [max_fee, max_priority_fee_per_gas]} = [0x04a3e8, 5], in the EIP-8141 payload. No
   * fixture exists for an EIP-8141-only fork, so it was encoded and signed outside Besu, with an
   * independent RLP, keccak-256 and secp256k1 implementation, by the well-known test key {@code
   * 0x45a915e4d060149eb4365960e6a7a45f334393093061116b197e3240065ff2d8} (address
   * 0xa94f5374fce5edbc8e2a8697c15331677e6ebf0b) over the canonical signature hash
   * 0x92a3fb62682c584e247d320284d110280a7481e8525fec7daa0799172ef1a8cf.
   */
  private static final Bytes FULL_TIP_TX =
      Bytes.fromHexString(
          "0x06f8a5018094a94f5374fce5edbc8e2a8697c15331677e6ebf0be8c8010380c264808080de808094aa76e3"
              + "8b5dfe88030eb7336cec9941d9681a81a6c4821fa4808080f85cf85a0194a94f5374fce5edbc8e2a8697"
              + "c15331677e6ebf0b80b841007f4089c5428ebc36b092fc0975247c9d6fe00071e55e5c4e5e9a40285b19"
              + "5ef32bf454902cf3e39e1f2498c56000926129959566ccbf8e08d4ee6cb6a6adbc6cc58304a3e805c0");

  @Test
  void decodesTheFeesListAsMaxFeeThenPriorityFee() {
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(FULL_TIP_TX, EncodingContext.BLOCK_BODY);

    assertThat(decoded.getMaxFee()).contains(Wei.of(0x04a3e8));
    assertThat(decoded.getMaxPriorityFeePerGas()).contains(Wei.of(5));
    assertThat(decoded.getMaxFeePerGas()).isEmpty();
    assertThat(TransactionEncoder.encodeOpaqueBytes(decoded, EncodingContext.BLOCK_BODY))
        .isEqualTo(FULL_TIP_TX);
  }

  /**
   * The fixture's SECP256K1 entry signs the canonical hash, which commits to its 65-byte length.
   */
  @Test
  void secp256k1EntryRecoversOverTheCanonicalSignatureHash() {
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(FULL_TIP_TX, EncodingContext.BLOCK_BODY);
    final FrameSignature entry = decoded.getFrameSignatures().orElseThrow().getFirst();

    assertThat(entry.signsCanonicalHash()).isTrue();
    assertThat(
            FrameTransactionSignatureValidator.validate(
                entry,
                decoded.getSender(),
                Bytes32.wrap(decoded.getFrameSignatureHash().getBytes())))
        .isEmpty();
  }

  @Test
  void rejectsAMaxFeeAbove256Bits() {
    final Bytes encoded =
        frameTransactionWithFees(
            out -> {
              out.writeBytes(Bytes.concatenate(Bytes.of(1), Bytes.wrap(new byte[32])));
              out.writeUInt256Scalar(UInt256.ONE);
            });

    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(RLPException.class)
        .hasMessage("max fee exceeds 2^256-1");
  }

  @Test
  void rejectsTheDevnet1ThreeFieldFeesList() {
    final Bytes encoded =
        frameTransactionWithFees(
            out -> {
              out.writeUInt256Scalar(UInt256.ONE);
              out.writeUInt256Scalar(UInt256.valueOf(100));
              out.writeUInt256Scalar(UInt256.ZERO);
            });

    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(RLPException.class);
  }

  @Test
  void blockBodyAndPooledEncodingsAreTheSame() {
    final Transaction transaction = sampleTransaction();
    final Bytes blockBody =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY);
    assertThat(
            TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.POOLED_TRANSACTION))
        .isEqualTo(blockBody);
    assertThat(transaction.getSizeForBlockInclusion()).isEqualTo(blockBody.size());
    assertThat(transaction.getSizeForAnnouncement()).isEqualTo(blockBody.size());
  }

  @Test
  void hashIsStableAndCoversTheWholePayload() {
    final Transaction transaction = sampleTransaction();
    assertThat(transaction.getHash()).isEqualTo(sampleTransaction().getHash());

    final Transaction otherFee =
        Transaction.builder().copiedFrom(sampleTransaction()).maxFee(Wei.of(1_000_001)).build();
    assertThat(otherFee.getHash()).isNotEqualTo(transaction.getHash());

    // Unlike the signature hash, the transaction hash covers canonical-hash signature bytes.
    final Transaction otherSignatureBytes =
        Transaction.builder()
            .copiedFrom(transaction)
            .frameSignatures(
                List.of(
                    new FrameSignature(
                        FrameSignature.SCHEME_SECP256K1,
                        Bytes.EMPTY,
                        Bytes.EMPTY,
                        Bytes.repeat((byte) 1, 65)),
                    transaction.getFrameSignatures().orElseThrow().get(1)))
            .build();
    assertThat(otherSignatureBytes.getHash()).isNotEqualTo(transaction.getHash());
    assertThat(otherSignatureBytes.getFrameSignatureHash())
        .isEqualTo(transaction.getFrameSignatureHash());
  }

  @Test
  void signatureHashIsOnlyDefinedForFrameTransactions() {
    final Transaction eip1559 =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(BigInteger.ONE)
            .nonce(0)
            .gasLimit(21_000)
            .maxPriorityFeePerGas(Wei.of(1))
            .maxFeePerGas(Wei.of(2))
            .to(TARGET)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .sender(SENDER)
            .build();
    assertThatThrownBy(eip1559::getFrameSignatureHash)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Signature hash only defined for frame transactions");
  }

  @Test
  void decodedBlobLessFrameTransactionCarriesAnEmptyVersionedHashList() {
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(
            TransactionEncoder.encodeOpaqueBytes(sampleTransaction(), EncodingContext.BLOCK_BODY),
            EncodingContext.BLOCK_BODY);
    assertThat(decoded.getVersionedHashes()).contains(List.of());
    assertThat(decoded.getBlobCount()).isZero();
  }

  static Stream<Arguments> malformedFields() {
    final Consumer<RLPOutput> nonce = out -> out.writeLongScalar(3);
    final Consumer<RLPOutput> sender = out -> out.writeBytes(SENDER.getBytes());
    final Consumer<RLPOutput> frames =
        out -> {
          out.startList();
          writeFrame(out, TARGET.getBytes(), Bytes.of(1), Bytes.EMPTY, Bytes.EMPTY);
          out.endList();
        };
    return Stream.of(
        Arguments.of(
            "nonce exceeds 2^64-1",
            encode(out -> out.writeBytes(Bytes.repeat((byte) 1, 9)), sender, frames)),
        Arguments.of(
            "Frame transaction sender must be a 20-byte address",
            encode(nonce, out -> out.writeBytes(Bytes.repeat((byte) 1, 19)), frames)),
        Arguments.of(
            "Frame target must be empty or a 20-byte address",
            encode(
                nonce,
                sender,
                out -> {
                  out.startList();
                  writeFrame(
                      out, Bytes.repeat((byte) 2, 21), Bytes.of(1), Bytes.EMPTY, Bytes.EMPTY);
                  out.endList();
                })),
        Arguments.of(
            "frame execution gas limit exceeds 2^64-1",
            encode(
                nonce,
                sender,
                out -> {
                  out.startList();
                  writeFrame(
                      out, TARGET.getBytes(), Bytes.repeat((byte) 1, 9), Bytes.EMPTY, Bytes.EMPTY);
                  out.endList();
                })),
        Arguments.of(
            "frame state gas limit exceeds 2^64-1",
            encode(
                nonce,
                sender,
                out -> {
                  out.startList();
                  writeFrame(
                      out, TARGET.getBytes(), Bytes.of(1), Bytes.repeat((byte) 1, 9), Bytes.EMPTY);
                  out.endList();
                })),
        Arguments.of(
            "frame value exceeds 2^256-1",
            encode(
                nonce,
                sender,
                out -> {
                  out.startList();
                  writeFrame(
                      out, TARGET.getBytes(), Bytes.of(1), Bytes.EMPTY, Bytes.repeat((byte) 1, 33));
                  out.endList();
                })));
  }

  /** Each field the EIP bounds is rejected with a message naming it. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("malformedFields")
  void rejectsAMalformedField(final String expectedMessage, final Bytes encoded) {
    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(RLPException.class)
        .hasMessage(expectedMessage);
  }

  @Test
  void rejectsAFrameTransactionWithoutFrames() {
    final Bytes encoded =
        encode(
            out -> out.writeLongScalar(3),
            out -> out.writeBytes(SENDER.getBytes()),
            RLPOutput::writeEmptyList);
    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Frame transaction must have at least one frame");
  }

  /**
   * A frame transaction with the given nonce, sender and frames, no signature entries, fees {@code
   * [1_000_000, 2]} and no blobs.
   */
  private static Bytes encode(
      final Consumer<RLPOutput> nonceWriter,
      final Consumer<RLPOutput> senderWriter,
      final Consumer<RLPOutput> framesWriter) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBigIntegerScalar(BigInteger.ONE);
    nonceWriter.accept(out);
    senderWriter.accept(out);
    framesWriter.accept(out);
    out.writeEmptyList();
    out.startList();
    out.writeUInt256Scalar(Wei.of(1_000_000));
    out.writeUInt256Scalar(Wei.of(2));
    out.endList();
    out.writeEmptyList();
    out.endList();
    return Bytes.concatenate(Bytes.of(TransactionType.FRAME.getSerializedType()), out.encoded());
  }

  /**
   * A SENDER frame with the given raw target, gas limit and value bytes, so that each can be made
   * malformed.
   */
  private static void writeFrame(
      final RLPOutput out,
      final Bytes target,
      final Bytes executionGasLimit,
      final Bytes stateGasLimit,
      final Bytes value) {
    out.startList();
    out.writeIntScalar(Frame.MODE_SENDER);
    out.writeIntScalar(0);
    out.writeBytes(target);
    out.startList();
    out.writeBytes(executionGasLimit);
    out.writeBytes(stateGasLimit);
    out.endList();
    out.writeBytes(value);
    out.writeBytes(Bytes.EMPTY);
    out.endList();
  }

  /** A frame transaction payload with no frames or signatures and the given fees list items. */
  private static Bytes frameTransactionWithFees(final Consumer<RLPOutput> fees) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBigIntegerScalar(BigInteger.ONE);
    out.writeLongScalar(0L);
    out.writeBytes(SENDER.getBytes());
    out.writeEmptyList();
    out.writeEmptyList();
    out.startList();
    fees.accept(out);
    out.endList();
    out.writeEmptyList();
    out.endList();
    return Bytes.concatenate(Bytes.of(TransactionType.FRAME.getSerializedType()), out.encoded());
  }

  @Test
  void frameReceiptRoundTrips() {
    final Log log =
        new Log(
            TARGET,
            Bytes.fromHexString("0x0badf00d"),
            List.of(LogTopic.wrap(Bytes32.leftPad(Bytes.of(1)))));
    final TransactionReceipt receipt =
        new TransactionReceipt(
            SENDER,
            123_456L,
            List.of(
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 100L, 0L, List.of()),
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 3_000L, 183_600L, List.of(log)),
                new FrameReceipt(FrameReceipt.STATUS_SKIPPED, 0L, 0L, List.of())));

    // The opaque (wire/storage) encodings must round-trip through the decoder.
    for (final TransactionReceiptEncodingConfiguration configuration :
        List.of(
            TransactionReceiptEncodingConfiguration.DEFAULT,
            TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION,
            TransactionReceiptEncodingConfiguration.STORAGE_WITH_COMPACTION)) {
      final BytesValueRLPOutput out = new BytesValueRLPOutput();
      TransactionReceiptEncoder.writeTo(receipt, out, configuration);
      final TransactionReceipt decoded =
          TransactionReceiptDecoder.readFrom(RLP.input(out.encoded()), true);
      assertThat(decoded.getTransactionType()).isEqualTo(TransactionType.FRAME);
      assertThat(decoded.getPayer().orElseThrow().getBytes()).isEqualTo(SENDER.getBytes());
      assertThat(decoded.getCumulativeGasUsed()).isEqualTo(123_456L);
      assertThat(decoded.getFrameReceipts().orElseThrow())
          .isEqualTo(receipt.getFrameReceipts().orElseThrow());
      assertThat(decoded.getLogsList()).containsExactly(log);
      assertThat(decoded).isEqualTo(receipt);
    }

    // The trie-root form (used only for hashing, like other typed receipts) is the typed
    // envelope: type byte followed by the frame receipt payload.
    final BytesValueRLPOutput trieRootOut = new BytesValueRLPOutput();
    TransactionReceiptEncoder.writeTo(
        receipt, trieRootOut, TransactionReceiptEncodingConfiguration.TRIE_ROOT);
    assertThat(trieRootOut.encoded().get(0)).isEqualTo((byte) 0x06);
  }

  @Test
  void flatEth69ReceiptWithTheFrameTypeIsRejected() {
    // The eth/69 shape of the other types, [type, status, cumulative gas used, logs]. With the
    // frame type it is read as a frame receipt, so the 2-byte cumulative gas used is its payer.
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(Bytes.of(TransactionType.FRAME.getEthSerializedType()));
    out.writeLongScalar(1L);
    out.writeLongScalar(21_000L);
    out.startList();
    out.endList();
    out.endList();

    assertThatThrownBy(() -> TransactionReceiptDecoder.readFrom(RLP.input(out.encoded()), true))
        .isInstanceOf(RLPException.class)
        .hasMessage("Address unexpected size of 2 (needs 20)");
  }

  @Test
  void frameReceiptDerivesItsStatusAndLogsFromItsFrames() {
    final Log first = new Log(TARGET, Bytes.of(1), List.of());
    final Log second = new Log(SENDER, Bytes.of(2), List.of());
    final TransactionReceipt allSucceeded =
        new TransactionReceipt(
            SENDER,
            1L,
            List.of(
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 1L, 0L, List.of(first)),
                new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 1L, 0L, List.of(second))));
    assertThat(allSucceeded.getStatus()).isEqualTo(1);
    assertThat(allSucceeded.getLogsList()).containsExactly(first, second);
    assertThat(allSucceeded.getStateRoot()).isNull();
    assertThat(allSucceeded.getRevertReason()).isEmpty();

    for (final int status : List.of(FrameReceipt.STATUS_FAILURE, FrameReceipt.STATUS_SKIPPED)) {
      final TransactionReceipt notAllSucceeded =
          new TransactionReceipt(
              SENDER,
              1L,
              List.of(
                  new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 1L, 0L, List.of()),
                  new FrameReceipt(status, 1L, 0L, List.of())));
      assertThat(notAllSucceeded.getStatus()).isZero();
    }
  }

  @Test
  void frameReceiptEqualityCoversPayerAndFrameReceipts() {
    final List<FrameReceipt> frameReceipts =
        List.of(new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 100L, 0L, List.of()));
    final TransactionReceipt receipt = new TransactionReceipt(SENDER, 1L, frameReceipts);

    assertThat(receipt).isEqualTo(new TransactionReceipt(SENDER, 1L, frameReceipts));
    assertThat(receipt).isNotEqualTo(new TransactionReceipt(TARGET, 1L, frameReceipts));
    assertThat(receipt)
        .isNotEqualTo(
            new TransactionReceipt(
                SENDER,
                1L,
                List.of(new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 101L, 0L, List.of()))));
    // A standard receipt with the same status, gas and logs is not a frame receipt.
    assertThat(receipt)
        .isNotEqualTo(
            new TransactionReceipt(TransactionType.EIP1559, 1, 1L, List.of(), Optional.empty()));
  }

  @Test
  void rejectsAFrameReceiptWithAMalformedPayer() {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.writeByte(TransactionType.FRAME.getSerializedType());
    out.startList();
    out.writeLongScalar(1L);
    out.writeBytes(Bytes.repeat((byte) 1, 19));
    out.writeEmptyList();
    out.endList();
    final Bytes wrapped = RLP.encode(o -> o.writeBytes(out.encoded()));

    assertThatThrownBy(() -> TransactionReceiptDecoder.readFrom(RLP.input(wrapped), true))
        .isInstanceOf(RLPException.class)
        .hasMessage("Address unexpected size of 19 (needs 20)");
  }
}
