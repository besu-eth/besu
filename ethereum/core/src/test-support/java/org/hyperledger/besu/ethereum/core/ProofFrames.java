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

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.precompile.LeanSphincsProtocolVerifier;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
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
   * A proof frame for a secp256k1 signature by an account over the canonical signature hash, with a
   * zero proof of the right size until {@link #sign} fills it.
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
        Bytes.concatenate(
            ProofClaim.encode(Bytes32.leftPad(account.getBytes()), Bytes32.ZERO),
            Bytes.wrap(new byte[SECP256K1_PROOF_SIZE])));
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
   * A proof frame for a leanSPHINCS signature by a key over the 40-byte signature hash, claiming
   * the public key and a 40-byte zero message, with a zero signature until {@link #signLeanSphincs}
   * fills it.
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
        Bytes.concatenate(
            ProofClaim.encode(publicKey, Bytes.wrap(new byte[LeanSphincsVerifier.MESSAGE_SIZE])),
            Bytes.wrap(new byte[LeanSphincsVerifier.SIGNATURE_SIZE])));
  }

  /**
   * Signs the 40-byte signature hash with a leanSPHINCS key and puts the signature in a proof
   * frame.
   *
   * @param transaction the frame transaction
   * @param proofIndex the index of the proof frame to fill
   * @param key the leanSPHINCS secret key
   * @return the transaction with the signed proof
   */
  public static Transaction signLeanSphincs(
      final Transaction transaction, final int proofIndex, final SphincsSecretKey key) {
    final Bytes message = transaction.getFrameWideSignatureHash();
    return withProof(transaction, proofIndex, Bytes.wrap(key.sign(message.toArrayUnsafe())));
  }

  /**
   * Code of a leanSPHINCS account: approves the sender and the payment when the transaction proves
   * the claim {@code 0x2828 || publicKey || the 40-byte signature hash} under {@code
   * LEANSPHINCS_VERIFIER}; reverts otherwise.
   *
   * @param publicKey the account's leanSPHINCS public key
   * @return the account code
   */
  public static Bytes leanSphincsAccountCode(final Bytes publicKey) {
    final Bytes claimStart =
        Bytes.concatenate(
            Bytes.of(LeanSphincsVerifier.PUBLIC_KEY_SIZE, LeanSphincsVerifier.MESSAGE_SIZE),
            publicKey);
    final Bytes check =
        Bytes.concatenate(
            // memory[0:42] = k || m || publicKey: MSTORE(0, word 0) and MSTORE(32, word 1)
            Bytes.of(0x7f),
            claimStart.slice(0, Bytes32.SIZE),
            Bytes.fromHexString("0x5f52"),
            Bytes.of(0x7f),
            Bytes32.rightPad(claimStart.slice(Bytes32.SIZE)),
            Bytes.fromHexString("0x602052"),
            // HASCLAIM(LEANSPHINCS_VERIFIER, 0, 82): memory[42:82] stays zero, which stands for
            // the 40-byte signature hash
            Bytes.fromHexString("0x60525f73"),
            Address.LEANSPHINCS_VERIFIER.getBytes(),
            Bytes.of(0xb4));
    // JUMPI to the approval; REVERT(0, 0)
    final Bytes branch = Bytes.of(0x60, check.size() + 6, 0x57, 0x5f, 0x5f, 0xfd);
    // JUMPDEST APPROVE(0, 0, sender and payment)
    return Bytes.concatenate(check, branch, Bytes.fromHexString("0x5b60035f5faa"));
  }

  /**
   * Precompiles whose secp256k1 and leanSPHINCS verifiers find every claim to hold.
   *
   * @return the precompiles
   */
  public static PrecompileContractRegistry acceptingVerifiers() {
    final ProtocolVerifier accepting =
        new ProtocolVerifier("ACCEPTING_VERIFIER", new BogotaGasCalculator(), 0L) {
          @Override
          public boolean verify(final Bytes input) {
            return true;
          }
        };
    final PrecompileContractRegistry precompiles = new PrecompileContractRegistry();
    precompiles.put(Address.SECP256K1_VERIFIER, accepting);
    precompiles.put(Address.LEANSPHINCS_VERIFIER, accepting);
    return precompiles;
  }

  /**
   * Replaces the proof of a proof frame, keeping its claim.
   *
   * @param transaction the frame transaction
   * @param proofIndex the index of the proof frame
   * @param proof the new proof
   * @return the transaction with the new proof
   */
  public static Transaction withProof(
      final Transaction transaction, final int proofIndex, final Bytes proof) {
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
            Bytes.concatenate(unsigned.claim(), proof)));
    return Transaction.builder().copiedFrom(transaction).frames(frames).build();
  }
}
