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
import static org.hyperledger.besu.ethereum.core.encoding.FrameTransactionHashVectors.MIXED;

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
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionHashVectors.Vector;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptDecoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8141 frame transactions in their SSZ form. The vectors are those of the specification, see
 * {@link FrameTransactionHashVectors}.
 */
class FrameTransactionCodecTest {

  private static final Address SENDER =
      Address.fromHexString("0x1111111111111111111111111111111111111111");
  private static final Address TARGET =
      Address.fromHexString("0x2222222222222222222222222222222222222222");

  private static final Address APP_VERIFIER =
      Address.fromHexString("0x3333333333333333333333333333333333333333");

  // The scenarios of vectors.py: VERIFIER_ADDRESS, RECIPIENT_ADDRESS and BLOB_VERSIONED_HASH.
  private static final Address VECTOR_VERIFIER =
      Address.fromHexString("0x2222222222222222222222222222222222222222");
  private static final Address VECTOR_RECIPIENT =
      Address.fromHexString("0x3333333333333333333333333333333333333333");
  private static final VersionedHash VECTOR_BLOB_VERSIONED_HASH =
      new VersionedHash(
          Bytes32.fromHexString(
              "0x010657f37554c781402a22917dee2f75def7ab966d7b770905398eba3c444014"));

  /**
   * The scenarios of vectors.py without blob versioned hashes. The network form of the others
   * carries a blob sidecar, which the vectors don't have.
   */
  private static final Set<String> WITHOUT_BLOBS = Set.of("no-proofs", "empty-proof");

  /** The claim of a proof frame and its proof, a {@code (key, msg, proof)} of vectors.py. */
  private record Claim(int key, int msg, Bytes proof) {}

  private static final Claim SIGHASH_PROOF = new Claim(1, 0, Bytes.fromHexString("0x0001"));
  private static final Claim EXPLICIT_PROOF = new Claim(2, 3, Bytes.fromHexString("0x0002"));

  /** A proof frame with a key, an explicit msg (zero for the signature hash) and a proof length. */
  private static Frame proofFrame(final Address verifier, final Bytes msg, final int proofLength) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(verifier),
        20_000L,
        0L,
        Wei.ZERO,
        ProofFrames.proofData(
            Bytes32.leftPad(SENDER.getBytes()), Bytes32.leftPad(msg), proofLength));
  }

  private Transaction sampleTransaction() {
    return frameTransaction(
        List.of(
            proofFrame(Address.SECP256K1_VERIFIER, Bytes.EMPTY, 65),
            proofFrame(APP_VERIFIER, Bytes.of(9), 5),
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
                Bytes.fromHexString("0xdeadbeef"))),
        List.of(Bytes.repeat((byte) 7, 65), Bytes.fromHexString("0x0102030405")));
  }

  private static Transaction frameTransaction(final List<Frame> frames, final List<Bytes> proofs) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(3)
        .sender(SENDER)
        .frames(frames)
        .proofs(proofs)
        .maxPriorityFeePerGas(Wei.of(2))
        .maxFee(Wei.of(1_000_000))
        .build();
  }

  /** The sample transaction with frame {@code index} replaced. */
  private Transaction withFrame(final int index, final Frame frame) {
    final Transaction sample = sampleTransaction();
    final List<Frame> frames = new ArrayList<>(sample.getFrames().orElseThrow());
    frames.set(index, frame);
    return frameTransaction(frames, sample.getProofs().orElseThrow());
  }

  @Test
  void roundTripsThroughOpaqueBytes() {
    final Transaction transaction = sampleTransaction();
    final Bytes encoded =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY);
    // The type, then the offset of the payload: the fixed part of a transaction is two offsets.
    assertThat(encoded.slice(0, 5)).isEqualTo(Bytes.fromHexString("0x0608000000"));

    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(encoded, EncodingContext.BLOCK_BODY);
    assertThat(decoded.getType()).isEqualTo(TransactionType.FRAME);
    assertThat(decoded.getSender().getBytes()).isEqualTo(SENDER.getBytes());
    assertThat(decoded.getNonce()).isEqualTo(3);
    assertThat(decoded.getChainId()).contains(BigInteger.ONE);
    assertThat(decoded.getFrames().orElseThrow()).isEqualTo(transaction.getFrames().orElseThrow());
    assertThat(decoded.getProofs().orElseThrow()).isEqualTo(transaction.getProofs().orElseThrow());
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
  void signatureHashElidesEveryProofToItsLength() {
    final Transaction sample = sampleTransaction();
    final Bytes signatureHash = sample.getFrameSignatureHash().getBytes();

    // Another proof of the same length over the signature hash: same hash.
    assertThat(
            ProofFrames.withProof(sample, 0, Bytes.repeat((byte) 1, 65))
                .getFrameSignatureHash()
                .getBytes())
        .isEqualTo(signatureHash);
    // A proof of another length, which its frame declares: another hash.
    assertThat(
            ProofFrames.withProof(sample, 0, Bytes.repeat((byte) 7, 66))
                .getFrameSignatureHash()
                .getBytes())
        .isNotEqualTo(signatureHash);
    // Other bytes for a proof over an explicit msg: same hash.
    assertThat(
            ProofFrames.withProof(sample, 1, Bytes.fromHexString("0x0102030499"))
                .getFrameSignatureHash()
                .getBytes())
        .isEqualTo(signatureHash);
    // Another msg: another hash, since the claim is signed.
    assertThat(
            withFrame(1, proofFrame(APP_VERIFIER, Bytes.of(8), 5))
                .getFrameSignatureHash()
                .getBytes())
        .isNotEqualTo(signatureHash);
  }

  @Test
  void replacingAProofChangesOnlyTheTransactionHash() {
    final Transaction transaction = sampleTransaction();
    final Transaction replaced = ProofFrames.withProof(transaction, 0, Bytes.repeat((byte) 1, 65));

    assertThat(replaced.getFrameSignatureHash()).isEqualTo(transaction.getFrameSignatureHash());
    assertThat(replaced.getHash()).isNotEqualTo(transaction.getHash());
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

  /** A proof signed over the signature hash holds at the secp256k1 verifier, and only that one. */
  @Test
  void signedSecp256k1ProofHoldsAtTheVerifierOverTheSignatureHash() {
    final var algorithm = SignatureAlgorithmFactory.getInstance();
    final KeyPair keys =
        algorithm.createKeyPair(algorithm.createPrivateKey(BigInteger.valueOf(0x8141)));
    final Address signer = Address.extract(keys.getPublicKey());
    final List<Frame> frames = List.of(ProofFrames.secp256k1(signer));
    final Transaction unsigned =
        Transaction.builder()
            .copiedFrom(sampleTransaction())
            .sender(signer)
            .frames(frames)
            .proofs(ProofFrames.placeholderProofs(frames))
            .build();
    final Transaction signed = ProofFrames.sign(unsigned, 0, keys);
    final Bytes32 signatureHash = Bytes32.wrap(signed.getFrameSignatureHash().getBytes());
    final Frame proof = signed.getFrames().orElseThrow().getFirst();
    final Secp256k1ProtocolVerifier verifier =
        new Secp256k1ProtocolVerifier(new AmsterdamGasCalculator());

    assertThat(signatureHash.toArrayUnsafe())
        .isEqualTo(unsigned.getFrameSignatureHash().getBytes().toArrayUnsafe());
    final Bytes signature = signed.getProofs().orElseThrow().getFirst();
    assertThat(verifier.verify(proof.verifierInput(signatureHash, signature))).isTrue();
    assertThat(verifier.verify(proof.verifierInput(Bytes32.ZERO, signature))).isFalse();
  }

  static Stream<Vector> vectors() {
    return FrameTransactionHashVectors.all().stream();
  }

  static Stream<Arguments> vectorsInTheirContexts() {
    return vectors()
        .flatMap(
            vector ->
                WITHOUT_BLOBS.contains(vector.name())
                    ? Stream.of(
                        Arguments.of(vector, EncodingContext.BLOCK_BODY),
                        Arguments.of(vector, EncodingContext.POOLED_TRANSACTION))
                    : Stream.of(Arguments.of(vector, EncodingContext.BLOCK_BODY)));
  }

  @ParameterizedTest(name = "{0} in {1}")
  @MethodSource("vectorsInTheirContexts")
  void decodesToTheValuesOfTheVector(final Vector vector, final EncodingContext context) {
    final Bytes encoded = vector.rawTransaction();
    final Transaction decoded = TransactionDecoder.decodeOpaqueBytes(encoded, context);

    assertDerivesTheValuesOf(decoded, vector);
    assertThat(TransactionEncoder.encodeOpaqueBytes(decoded, context)).isEqualTo(encoded);
    assertThat(FrameTransactionEncoder.encode(decoded)).isEqualTo(encoded.slice(1));
    assertThat(decoded.getSizeForBlockInclusion()).isEqualTo(encoded.size());
    assertThat(decoded.getSizeForAnnouncement()).isEqualTo(encoded.size());

    // A copy has neither the decoded bytes nor the hashes the decoder derived from them.
    final Transaction copy = Transaction.builder().copiedFrom(decoded).build();
    assertThat(copy.getRawRlp()).isEmpty();
    assertThat(TransactionEncoder.encodeOpaqueBytes(copy, context)).isEqualTo(encoded);
    assertDerivesTheValuesOf(copy, vector);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("vectors")
  void theScenarioOfTheVectorEncodesToIt(final Vector vector) {
    final Transaction scenario = scenario(vector.name());

    assertThat(TransactionEncoder.encodeOpaqueBytes(scenario, EncodingContext.BLOCK_BODY))
        .isEqualTo(vector.rawTransaction());
    assertDerivesTheValuesOf(scenario, vector);

    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(vector.rawTransaction(), EncodingContext.BLOCK_BODY);
    assertThat(decoded.getChainId()).isEqualTo(scenario.getChainId());
    assertThat(decoded.getNonce()).isEqualTo(scenario.getNonce());
    assertThat(decoded.getSender()).isEqualTo(scenario.getSender());
    assertThat(decoded.getFrames()).isEqualTo(scenario.getFrames());
    assertThat(decoded.getProofs()).isEqualTo(scenario.getProofs());
    assertThat(decoded.getMaxFee()).isEqualTo(scenario.getMaxFee());
    assertThat(decoded.getMaxPriorityFeePerGas()).isEqualTo(scenario.getMaxPriorityFeePerGas());
    assertThat(decoded.getVersionedHashes()).isEqualTo(scenario.getVersionedHashes());
  }

  @Test
  void theSigningDataOfTheMixedVectorIsItsSigningPreimage() {
    final Vector mixed = FrameTransactionHashVectors.named(MIXED);

    assertThat(
            TransactionDecoder.decodeOpaqueBytes(mixed.rawTransaction(), EncodingContext.BLOCK_BODY)
                .encodedPreimage())
        .isEqualTo(mixed.signingPreimage().orElseThrow());
  }

  @Test
  void aDetachedCopySharesNoBytesWithTheInput() {
    final Vector mixed = FrameTransactionHashVectors.named(MIXED);
    final MutableBytes input = mixed.rawTransaction().mutableCopy();
    final Transaction detached =
        TransactionDecoder.decodeOpaqueBytes(input, EncodingContext.BLOCK_BODY).detachedCopy();

    input.fill((byte) 0);

    assertThat(detached.getRawRlp()).isEmpty();
    assertThat(TransactionEncoder.encodeOpaqueBytes(detached, EncodingContext.BLOCK_BODY))
        .isEqualTo(mixed.rawTransaction());
    assertDerivesTheValuesOf(detached, mixed);
  }

  /** Asserts the roots and hashes the specification derives from the transaction of a vector. */
  private static void assertDerivesTheValuesOf(final Transaction transaction, final Vector vector) {
    // The signing data is hash_tree_root(tx.payload) || DOMAIN_FRAME_TX.
    final Bytes payloadRoot = transaction.encodedPreimage().slice(0, Bytes32.SIZE);
    assertThat(payloadRoot).isEqualTo(vector.payloadRoot());
    assertThat(transaction.getFrameSignatureHash().getBytes()).isEqualTo(vector.sigHash());
    assertThat(transaction.getFrameTransactionRoot())
        .isEqualTo(vector.txRoot())
        .isEqualTo(Hash.sha256(Bytes.concatenate(payloadRoot, vector.proofsRoot())));
    assertThat(TransactionEncoder.encodeTrieValue(transaction))
        .isEqualTo(Bytes.concatenate(Bytes.of(0x06), vector.txRoot()));
    assertThat(transaction.getHash().getBytes()).isEqualTo(vector.txHash());
  }

  /** The transaction of a scenario of vectors.py. */
  private static Transaction scenario(final String name) {
    final List<VersionedHash> blob = List.of(VECTOR_BLOB_VERSIONED_HASH);
    return switch (name) {
      case "no-proofs" -> vectorTransaction(List.of(), List.of());
      case "empty-proof" -> vectorTransaction(List.of(new Claim(1, 0, Bytes.EMPTY)), List.of());
      case MIXED -> vectorTransaction(List.of(SIGHASH_PROOF, EXPLICIT_PROOF), blob);
      case "replace-sighash-proof" ->
          vectorTransaction(
              List.of(new Claim(1, 0, Bytes.fromHexString("0x0002")), EXPLICIT_PROOF), blob);
      case "replace-explicit-proof" ->
          vectorTransaction(
              List.of(SIGHASH_PROOF, new Claim(2, 3, Bytes.fromHexString("0x0001"))), blob);
      default -> throw new IllegalArgumentException("No scenario " + name);
    };
  }

  /** {@code frame_transaction} of vectors.py: a proof frame per claim, then VERIFY and SENDER. */
  private static Transaction vectorTransaction(
      final List<Claim> claims, final List<VersionedHash> versionedHashes) {
    final List<Frame> frames = new ArrayList<>();
    for (final Claim claim : claims) {
      frames.add(
          new Frame(
              Frame.MODE_PROOF,
              0,
              Optional.of(VECTOR_VERIFIER),
              8_000L,
              0L,
              Wei.ZERO,
              ProofFrames.proofData(
                  Bytes32.leftPad(Bytes.ofUnsignedInt(claim.key())),
                  Bytes32.leftPad(Bytes.ofUnsignedInt(claim.msg())),
                  claim.proof().size())));
    }
    frames.add(
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            80_000L,
            0L,
            Wei.ZERO,
            Bytes.fromHexString("0x12345678")));
    frames.add(
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.of(VECTOR_RECIPIENT),
            30_000L,
            0L,
            Wei.ZERO,
            Bytes.fromHexString("0x0080ff")));
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(7)
        .sender(SENDER)
        .frames(frames)
        .proofs(claims.stream().map(Claim::proof).toList())
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.of(1_000_000_000L))
        .versionedHashes(versionedHashes)
        .build();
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

    // The TRIE_ROOT form is the EIP-2718 encoding: the type byte followed by the SSZ receipt
    // payload. The receipts trie holds 0x06 || hash_tree_root(receipt) instead.
    final BytesValueRLPOutput trieRootOut = new BytesValueRLPOutput();
    TransactionReceiptEncoder.writeTo(
        receipt, trieRootOut, TransactionReceiptEncodingConfiguration.TRIE_ROOT);
    assertThat(trieRootOut.encoded().get(0)).isEqualTo((byte) 0x06);
  }
}
