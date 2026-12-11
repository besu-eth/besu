/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.core;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.precompile.LeanSphincsProtocolVerifier;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.ethereum.leanpq.SphincsSecretKey;

/** Test support for EIP-8141 proof frames proving a secp256k1 or a leanSPHINCS signature. */
public final class ProofFrames {

  /** Size of a secp256k1 proof, {@code v || r || s}. */
  public static final int SECP256K1_PROOF_SIZE = 65;

  /** Execution limit of a secp256k1 proof frame: the warm verifier access and the verifier gas. */
  public static final long SECP256K1_PROOF_GAS = 100L + Secp256k1ProtocolVerifier.GAS_COST;

  /**
   * Execution limit of a leanSPHINCS proof frame: the warm verifier access and the verifier gas.
   */
  public static final long LEANSPHINCS_PROOF_GAS = 100L + LeanSphincsProtocolVerifier.GAS_COST;

  // lean-pq signing is deterministic, so a fixed seed gives the same key and signatures every run.
  private static final Bytes32 LEANSPHINCS_SEED = Bytes32.fromHexString("0x" + "07".repeat(32));

  private static final SignatureAlgorithm ALGORITHM = SignatureAlgorithmFactory.getInstance();

  private ProofFrames() {}

  /**
   * A proof frame for a secp256k1 signature by an account over the canonical signature hash. Its
   * proof, which {@link #sign} fills, goes in the transaction's proofs: see {@link
   * #placeholderProofs}.
   *
   * @param account the signing account
   * @return the proof frame
   */
  public static Frame secp256k1(final Address account) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(Address.SECP256K1_VERIFIER),
        SECP256K1_PROOF_GAS,
        0L,
        Wei.ZERO,
        proofData(Bytes32.leftPad(account.getBytes()), Bytes32.ZERO, SECP256K1_PROOF_SIZE));
  }

  /**
   * The data of a proof frame: its claim, {@code key || msg}, and the length of its proof as a
   * 4-byte big-endian integer.
   *
   * @param key the claim's key
   * @param msg the claim's msg, zero for the canonical signature hash
   * @param proofLength the length of the frame's proof
   * @return the proof frame data
   */
  public static Bytes proofData(final Bytes32 key, final Bytes32 msg, final long proofLength) {
    return Bytes.concatenate(key, msg, Bytes.ofUnsignedInt(proofLength));
  }

  /**
   * Zero proofs of the lengths the proof frames declare, in frame order: the proofs of a
   * transaction until {@link #sign}, {@link #signLeanSphincs} or {@link #withProof} fill them.
   *
   * @param frames the transaction's frames
   * @return a zero proof for each proof frame
   */
  public static List<Bytes> placeholderProofs(final List<Frame> frames) {
    return frames.stream()
        .filter(Frame::isProof)
        .map(frame -> Bytes.wrap(new byte[Math.toIntExact(frame.proofLength())]))
        .toList();
  }

  /**
   * Signs the canonical signature hash and puts the signature in a proof frame. The hash commits
   * only to the proof's length, so it is the same before and after.
   *
   * @param transaction the frame transaction
   * @param proofIndex the index of the proof frame to fill
   * @param keys the signing keys
   * @return the transaction with the signed proof
   */
  public static Transaction sign(
      final Transaction transaction, final int proofIndex, final KeyPair keys) {
    final SECPSignature signature =
        ALGORITHM.sign(Bytes32.wrap(transaction.getFrameSignatureHash().getBytes()), keys);
    return withProof(
        transaction,
        proofIndex,
        Bytes.concatenate(
            Bytes.of(signature.getRecId()),
            UInt256.valueOf(signature.getR()),
            UInt256.valueOf(signature.getS())));
  }

  /**
   * A leanSPHINCS key from a fixed seed, so tests are deterministic. The caller closes it.
   *
   * @return the secret key
   */
  public static SphincsSecretKey leanSphincsKey() {
    return SphincsSecretKey.fromSeed(LEANSPHINCS_SEED.toArrayUnsafe());
  }

  /**
   * A proof frame for a leanSPHINCS signature by a key over the canonical signature hash, claiming
   * the hash of the public key. Its proof, the public key and the signature, which {@link
   * #signLeanSphincs} fills, goes in the transaction's proofs: see {@link #placeholderProofs}.
   *
   * @param publicKey the leanSPHINCS public key
   * @return the proof frame
   */
  public static Frame leanSphincs(final Bytes publicKey) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(Address.LEANSPHINCS_VERIFIER),
        LEANSPHINCS_PROOF_GAS,
        0L,
        Wei.ZERO,
        proofData(
            Hash.keccak256(publicKey),
            Bytes32.ZERO,
            LeanSphincsVerifier.PUBLIC_KEY_SIZE + LeanSphincsVerifier.SIGNATURE_SIZE));
  }

  /**
   * Signs the canonical signature hash, followed by four zero bytes, with a leanSPHINCS key and
   * puts the public key and the signature in a proof frame.
   *
   * @param transaction the frame transaction
   * @param proofIndex the index of the proof frame to fill
   * @param key the leanSPHINCS secret key
   * @return the transaction with the signed proof
   */
  public static Transaction signLeanSphincs(
      final Transaction transaction, final int proofIndex, final SphincsSecretKey key) {
    final Bytes message =
        Bytes.concatenate(
            transaction.getFrameSignatureHash().getBytes(),
            Bytes.wrap(new byte[LeanSphincsVerifier.MESSAGE_SIZE - Bytes32.SIZE]));
    return withProof(
        transaction,
        proofIndex,
        Bytes.concatenate(
            Bytes.wrap(key.publicKey()), Bytes.wrap(key.sign(message.toArrayUnsafe()))));
  }

  /**
   * Code of a leanSPHINCS account: approves the sender and the payment when the transaction proves
   * {@code HASCLAIM(LEANSPHINCS_VERIFIER, keccak256(publicKey), TXPARAM(0x08))}; reverts otherwise.
   *
   * @param publicKey the account's leanSPHINCS public key
   * @return the account code
   */
  public static Bytes leanSphincsAccountCode(final Bytes publicKey) {
    return Bytes.concatenate(
        // msg: TXPARAM(0x08), the canonical signature hash; key: PUSH32 keccak256(publicKey)
        Bytes.fromHexString("0x6008b07f"),
        Hash.keccak256(publicKey),
        // verifier: PUSH20 LEANSPHINCS_VERIFIER; HASCLAIM
        Bytes.of(0x73),
        Address.LEANSPHINCS_VERIFIER.getBytes(),
        Bytes.of(0xb4),
        // JUMPI to 0x40; REVERT(0, 0); 0x40: JUMPDEST APPROVE(0, 0, sender and payment)
        Bytes.fromHexString("0x604057" + "5f5ffd" + "5b60035f5faa"));
  }

  /**
   * Replaces the proof of a proof frame, keeping its claim. A proof of another length also changes
   * the length the frame declares, and with it the canonical signature hash and, if the transaction
   * has the gas limit {@link Transaction.Builder#build} derives, the gas limit.
   *
   * @param transaction the frame transaction
   * @param proofIndex the index of the proof frame, which is also the index of its proof
   * @param proof the new proof
   * @return the transaction with the new proof
   */
  public static Transaction withProof(
      final Transaction transaction, final int proofIndex, final Bytes proof) {
    final boolean derivedGasLimit =
        transaction.getGasLimit()
            == FrameTransactionGas.maxGas(
                transaction.getFrames().orElseThrow(), transaction.getSender());
    final List<Frame> frames = new ArrayList<>(transaction.getFrames().orElseThrow());
    final Frame unsigned = frames.get(proofIndex);
    frames.set(
        proofIndex,
        new Frame(
            unsigned.mode(),
            unsigned.flags(),
            unsigned.target(),
            unsigned.executionGasLimit(),
            unsigned.stateGasLimit(),
            unsigned.value(),
            Bytes.concatenate(unsigned.claim(), Bytes.ofUnsignedInt(proof.size()))));
    final List<Bytes> proofs = new ArrayList<>(transaction.getProofs().orElseThrow());
    proofs.set(proofIndex, proof);
    final Transaction.Builder builder =
        Transaction.builder().copiedFrom(transaction).frames(frames).proofs(proofs);
    if (derivedGasLimit) {
      // The gas limit prices the declared proof lengths, so build derives it again.
      builder.gasLimit(-1L);
    }
    return builder.build();
  }
}
