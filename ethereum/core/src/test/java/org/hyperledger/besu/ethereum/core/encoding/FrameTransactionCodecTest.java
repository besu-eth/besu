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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptDecoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvFileSource;
import org.junit.jupiter.params.provider.CsvSource;

class FrameTransactionCodecTest {

  private static final Address SENDER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");
  private static final Address TARGET =
      Address.fromHexString("0x2222222222222222222222222222222222222222");

  private static final Address APP_VERIFIER =
      Address.fromHexString("0x3333333333333333333333333333333333333333");

  /** A proof frame with flags, a key, an explicit msg (zero for the signature hash) and a proof. */
  private static Frame proofFrame(
      final Address verifier, final int flags, final Bytes msg, final Bytes proof) {
    return new Frame(
        Frame.MODE_PROOF,
        flags,
        Optional.of(verifier),
        20_000L,
        0L,
        Wei.ZERO,
        Bytes.concatenate(
            ProofClaim.encode(Bytes32.leftPad(SENDER.getBytes()), Bytes32.leftPad(msg)), proof));
  }

  private Transaction sampleTransaction() {
    return frameTransaction(
        List.of(
            proofFrame(Address.SECP256K1_VERIFIER, 0, Bytes.EMPTY, Bytes.repeat((byte) 7, 65)),
            proofFrame(APP_VERIFIER, 0, Bytes.of(9), Bytes.fromHexString("0x0102030405")),
            new Frame(
                Frame.MODE_VERIFY,
                Frame.APPROVE_SCOPE_MASK,
                Optional.empty(),
                50_000L,
                100_000L,
                Wei.ZERO,
                Bytes.of(0)),
            new Frame(
                Frame.MODE_SENDER,
                0,
                Optional.of(TARGET),
                75_000L,
                0L,
                Wei.of(42),
                Bytes.fromHexString("0xdeadbeef"))));
  }

  private static Transaction frameTransaction(final List<Frame> frames) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(3)
        .sender(SENDER)
        .frames(frames)
        .maxPriorityFeePerGas(Wei.of(2))
        .maxFee(Wei.of(1_000_000))
        .build();
  }

  /** The sample transaction with frame {@code index} replaced. */
  private Transaction withFrame(final int index, final Frame frame) {
    final List<Frame> frames = new ArrayList<>(sampleTransaction().getFrames().orElseThrow());
    frames.set(index, frame);
    return frameTransaction(frames);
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
    assertThat(decoded.getMaxFee()).contains(Wei.of(1_000_000));
    assertThat(decoded.getMaxPriorityFeePerGas()).contains(Wei.of(2));

    // Re-encoding is byte-identical, and so is the hash.
    final Bytes reEncoded =
        TransactionEncoder.encodeOpaqueBytes(decoded, EncodingContext.BLOCK_BODY);
    assertThat(reEncoded).isEqualTo(encoded);
    assertThat(decoded.getHash()).isEqualTo(transaction.getHash());
  }

  @Test
  void encodesEmptyNonceKeysAfterTheChainId() {
    final RLPInput payload =
        RLP.input(
            TransactionEncoder.encodeOpaqueBytes(sampleTransaction(), EncodingContext.BLOCK_BODY)
                .slice(1));
    payload.enterList();

    assertThat(payload.readBigIntegerScalar()).isEqualTo(BigInteger.ONE);
    assertThat(payload.enterList()).isZero();
  }

  @Test
  void nonceIsPartOfTheSignedPayload() {
    final Transaction otherNonce =
        Transaction.builder().copiedFrom(sampleTransaction()).nonce(4).build();
    assertThat(otherNonce.getFrameSignatureHash())
        .isNotEqualTo(sampleTransaction().getFrameSignatureHash());
  }

  @Test
  void signatureHashElidesEveryProofToItsLength() {
    final Bytes signatureHash = sampleTransaction().getFrameSignatureHash().getBytes();

    // Another proof of the same length over the signature hash: same hash.
    assertThat(
            withFrame(
                    0,
                    proofFrame(
                        Address.SECP256K1_VERIFIER, 0, Bytes.EMPTY, Bytes.repeat((byte) 1, 65)))
                .getFrameSignatureHash()
                .getBytes())
        .isEqualTo(signatureHash);
    // A proof of another length: another hash.
    assertThat(
            withFrame(
                    0,
                    proofFrame(
                        Address.SECP256K1_VERIFIER, 0, Bytes.EMPTY, Bytes.repeat((byte) 7, 66)))
                .getFrameSignatureHash()
                .getBytes())
        .isNotEqualTo(signatureHash);
    // Other bytes for a proof over an explicit msg: same hash.
    assertThat(
            withFrame(
                    1,
                    proofFrame(APP_VERIFIER, 0, Bytes.of(9), Bytes.fromHexString("0x0102030499")))
                .getFrameSignatureHash()
                .getBytes())
        .isEqualTo(signatureHash);
    // Another msg: another hash, since the claim is signed.
    assertThat(
            withFrame(
                    1,
                    proofFrame(APP_VERIFIER, 0, Bytes.of(8), Bytes.fromHexString("0x0102030405")))
                .getFrameSignatureHash()
                .getBytes())
        .isNotEqualTo(signatureHash);
  }

  /**
   * The signing payload carries {@code claim || uint32(len(proof))} in place of a proof frame's
   * data, and sets the elided flag, 0x40, on the frame. The expected preimage is written out here
   * field by field.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource({"empty, 0", "one_byte_length, 65", "two_byte_length, 256"})
  void signingPayloadReplacesTheProofWithItsLength(final String name, final int length) {
    final Frame proof = proofFrame(APP_VERIFIER, 0, Bytes.of(9), Bytes.repeat((byte) 0x54, length));
    final Transaction transaction = frameTransaction(List.of(proof));

    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBigIntegerScalar(BigInteger.ONE);
    out.writeEmptyList();
    out.writeLongScalar(3L);
    out.writeBytes(SENDER.getBytes());
    out.startList();
    out.startList();
    out.writeIntScalar(Frame.MODE_PROOF);
    out.writeIntScalar(0x40);
    out.writeBytes(APP_VERIFIER.getBytes());
    out.startList();
    out.writeLongScalar(20_000L);
    out.writeLongScalar(0L);
    out.endList();
    out.writeUInt256Scalar(Wei.ZERO);
    out.writeBytes(Bytes.concatenate(proof.claim(), Bytes.ofUnsignedInt(length)));
    out.endList();
    out.endList();
    out.startList();
    out.writeUInt256Scalar(Wei.of(1_000_000));
    out.writeUInt256Scalar(Wei.of(2));
    out.endList();
    out.writeEmptyList();
    out.endList();

    final Bytes expected =
        Hash.shake256(
            Bytes.concatenate(Bytes.of(0x06), out.encoded()), ProofClaim.SIGNATURE_HASH_SIZE);
    assertThat(transaction.getFrameWideSignatureHash()).isEqualTo(expected);
    assertThat(transaction.getFrameSignatureHash().getBytes()).isEqualTo(expected.slice(0, 32));
  }

  /**
   * The EIP's vectors: the signing preimage, the 40-byte signature hash, its 32-byte prefix, the
   * transaction hash, the payload hash and, where given, the resolved claim of the single proof
   * frame.
   */
  @ParameterizedTest(name = "{0}")
  @CsvFileSource(
      resources = "/org/hyperledger/besu/ethereum/core/encoding/eip8141-signature-hashes.csv",
      numLinesToSkip = 1)
  void matchesTheEipTransactionHashVectors(
      final String name,
      final String rawTransaction,
      final String signingPreimage,
      final String sigHash,
      final String wideSigHash,
      final String txHash,
      final String payloadHash,
      final String resolvedClaim) {
    final Transaction transaction =
        TransactionDecoder.decodeOpaqueBytes(
            Bytes.fromHexString(rawTransaction), EncodingContext.BLOCK_BODY);

    // The two entries that are not valid transactions give only some of the values: mixed-stripped
    // no payload hash, elided-flag-set nothing but its payload hash.
    if (signingPreimage != null) {
      assertThat(transaction.encodedPreimage()).isEqualTo(Bytes.fromHexString(signingPreimage));
      assertThat(transaction.getFrameWideSignatureHash())
          .isEqualTo(Bytes.fromHexString(wideSigHash));
      assertThat(transaction.getFrameSignatureHash().getBytes())
          .isEqualTo(Bytes.fromHexString(sigHash));
      assertThat(transaction.getHash().getBytes()).isEqualTo(Bytes.fromHexString(txHash));
    }
    if (payloadHash != null) {
      assertThat(transaction.getPayloadHash().getBytes())
          .isEqualTo(Bytes.fromHexString(payloadHash));
    }
    if (resolvedClaim != null) {
      assertThat(
              ProofClaim.resolve(
                  transaction.getFrames().orElseThrow().getFirst().data(),
                  transaction.getFrameWideSignatureHash()))
          .isEqualTo(Bytes.fromHexString(resolvedClaim));
    }
  }

  @Test
  void transactionHashIsTheSignatureHashAndPayloadHashCoversTheProofs() {
    final Transaction transaction = sampleTransaction();
    final Bytes encoded =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY);
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY);

    assertThat(transaction.getHash()).isEqualTo(transaction.getFrameSignatureHash());
    assertThat(transaction.getPayloadHash().getBytes()).isEqualTo(Hash.keccak256(encoded));
    assertThat(decoded.getHash()).isEqualTo(transaction.getHash());
    assertThat(decoded.getPayloadHash()).isEqualTo(transaction.getPayloadHash());
  }

  @Test
  void replacingAProofChangesOnlyThePayloadHash() {
    final Transaction transaction = sampleTransaction();
    final Transaction replaced =
        withFrame(
            0, proofFrame(Address.SECP256K1_VERIFIER, 0, Bytes.EMPTY, Bytes.repeat((byte) 1, 65)));

    assertThat(replaced.getHash()).isEqualTo(transaction.getHash());
    assertThat(replaced.getPayloadHash()).isNotEqualTo(transaction.getPayloadHash());
  }

  @Test
  void equalityIsByPayloadSoProofVariantsAndOtherSendersDiffer() {
    final Transaction transaction = sampleTransaction();
    final List<Frame> frames = transaction.getFrames().orElseThrow();

    // The same bytes: equal, with the same hash code.
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(
            TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY),
            EncodingContext.BLOCK_BODY);
    assertThat(decoded).isEqualTo(transaction).hasSameHashCodeAs(transaction);

    // Another proof of the same length: the same transaction hash, but not equal.
    final Transaction variant =
        withFrame(
            0, proofFrame(Address.SECP256K1_VERIFIER, 0, Bytes.EMPTY, Bytes.repeat((byte) 1, 65)));
    assertThat(variant.getHash()).isEqualTo(transaction.getHash());
    assertThat(variant).isNotEqualTo(transaction);

    // Another sender with the same frames, nonce, fees and gas limit: not equal.
    final Transaction otherSender =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(transaction.getNonce())
            .sender(TARGET)
            .frames(frames)
            .gasLimit(transaction.getGasLimit())
            .maxPriorityFeePerGas(transaction.getMaxPriorityFeePerGas().orElseThrow())
            .maxFee(transaction.getMaxFee().orElseThrow())
            .build();
    assertThat(otherSender).isNotEqualTo(transaction);
    assertThat(new java.util.HashSet<>(List.of(transaction, variant, otherSender))).hasSize(3);
  }

  @Test
  void gasLimitIsDerivedAsMaxGas() {
    final Transaction transaction = sampleTransaction();
    final long expected =
        org.hyperledger.besu.ethereum.core.FrameTransactionGas.maxGas(
            transaction.getFrames().orElseThrow(), SENDER);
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

  /** The fees list is {@code [max_fee, max_priority_fee_per_gas]}, here [0x04a3e8, 5]. */
  @Test
  void decodesTheFeesListAsMaxFeeThenPriorityFee() {
    final Bytes encoded =
        frameTransactionWithFees(
            out -> {
              out.writeUInt256Scalar(UInt256.valueOf(0x04a3e8));
              out.writeUInt256Scalar(UInt256.valueOf(5));
            });
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY);

    assertThat(decoded.getMaxFee()).contains(Wei.of(0x04a3e8));
    assertThat(decoded.getMaxPriorityFeePerGas()).contains(Wei.of(5));
    assertThat(decoded.getMaxFeePerGas()).isEmpty();
    assertThat(TransactionEncoder.encodeOpaqueBytes(decoded, EncodingContext.BLOCK_BODY))
        .isEqualTo(encoded);
  }

  /** A proof signed over the signature hash holds at the secp256k1 verifier, and only that one. */
  @Test
  void signedSecp256k1ProofHoldsAtTheVerifierOverTheSignatureHash() {
    final var algorithm = SignatureAlgorithmFactory.getInstance();
    final KeyPair keys =
        algorithm.createKeyPair(algorithm.createPrivateKey(BigInteger.valueOf(0x8141)));
    final Address signer = Address.extract(keys.getPublicKey());
    final Transaction unsigned =
        Transaction.builder()
            .copiedFrom(sampleTransaction())
            .sender(signer)
            .frames(List.of(ProofFrames.secp256k1(signer)))
            .build();
    final Transaction signed = ProofFrames.sign(unsigned, 0, keys);
    final Bytes signatureHash = signed.getFrameWideSignatureHash();
    final Frame proof = signed.getFrames().orElseThrow().getFirst();
    final Secp256k1ProtocolVerifier verifier =
        new Secp256k1ProtocolVerifier(new AmsterdamGasCalculator());

    assertThat(signatureHash).isEqualTo(unsigned.getFrameWideSignatureHash());
    assertThat(verifier.verify(proof.verifierInput(signatureHash))).isTrue();
    assertThat(verifier.verify(proof.verifierInput(Bytes.wrap(new byte[40])))).isFalse();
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
  void rejectsNonEmptyNonceKeys() {
    final Bytes encoded =
        encodedFrameTransaction(
            nonceKeys -> {
              nonceKeys.startList();
              nonceKeys.writeLongScalar(1L);
              nonceKeys.endList();
            },
            FrameTransactionCodecTest::writeFees);

    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(RLPException.class)
        .hasMessage("nonce keys must be empty");
  }

  @Test
  void rejectsThePayloadWithoutNonceKeys() {
    final Bytes encoded =
        encodedFrameTransaction(nonceKeys -> {}, FrameTransactionCodecTest::writeFees);

    assertThatThrownBy(
            () -> TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY))
        .isInstanceOf(RLPException.class)
        .hasMessageContaining("Expected current item to be a list");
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

  /** A frame transaction payload with one empty DEFAULT frame and the given fees list items. */
  private static Bytes frameTransactionWithFees(final Consumer<RLPOutput> fees) {
    return encodedFrameTransaction(
        RLPOutput::writeEmptyList,
        out -> {
          out.startList();
          fees.accept(out);
          out.endList();
        });
  }

  /** Writes a valid fees list. */
  private static void writeFees(final RLPOutput out) {
    out.startList();
    out.writeUInt256Scalar(UInt256.valueOf(1_000_000));
    out.writeUInt256Scalar(UInt256.valueOf(2));
    out.endList();
  }

  /** A frame transaction payload with one empty DEFAULT frame, the given nonce keys and fees. */
  private static Bytes encodedFrameTransaction(
      final Consumer<RLPOutput> nonceKeys, final Consumer<RLPOutput> fees) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBigIntegerScalar(BigInteger.ONE);
    nonceKeys.accept(out);
    out.writeLongScalar(0L);
    out.writeBytes(SENDER.getBytes());
    out.startList();
    out.startList();
    out.writeIntScalar(Frame.MODE_DEFAULT);
    out.writeIntScalar(0);
    out.writeBytes(Bytes.EMPTY);
    out.startList();
    out.writeLongScalar(0L);
    out.writeLongScalar(0L);
    out.endList();
    out.writeUInt256Scalar(Wei.ZERO);
    out.writeBytes(Bytes.EMPTY);
    out.endList();
    out.endList();
    fees.accept(out);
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
}
