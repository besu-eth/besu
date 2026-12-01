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
package org.hyperledger.besu.ethereum.mainnet.inclusionlist;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameSignature;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.FrameTransactionSignatureValidator;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;

import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The EIP-7805 Profile 2 candidates of the inclusion lists: the self-paid EIP-8141 frame
 * transactions a payload can be required to include, and the per-position VERIFY budget fill that
 * admits them.
 *
 * <p>For focil-frames-devnet-0 a frame transaction is a candidate only when it is self-paid: after
 * an optional expiry verifier frame, a {@code self_verify} frame of the sender approves execution
 * and payment. A transaction paid by a separate {@code pay} frame is not a candidate, so its
 * omission is excused, even though it is valid in a block.
 */
public final class Profile2Candidates {

  private static final Logger LOG = LoggerFactory.getLogger(Profile2Candidates.class);

  private Profile2Candidates() {}

  /**
   * Whether the transaction is a Profile 2 candidate: a self-paid frame transaction without blobs
   * whose VERIFY cost fits the per-transaction budget. Only candidates participate in the VERIFY
   * budget fill, and only their omission claims are applied.
   *
   * @param tx the inclusion list transaction
   * @return whether the transaction is a Profile 2 candidate
   */
  public static boolean isCandidate(final Transaction tx) {
    return tx.getType().supportsFrames()
        && tx.getBlobCount() == 0
        && isSelfPaid(tx)
        && Long.compareUnsigned(verifyCost(tx), InclusionListLimits.MAX_VERIFY_GAS_PER_TX) <= 0;
  }

  /**
   * The VERIFY cost of a candidate: its signature verification gas plus the execution limits of its
   * VERIFY frames, which form its validation prefix.
   *
   * @param tx the frame transaction
   * @return the VERIFY cost of the transaction
   */
  public static long verifyCost(final Transaction tx) {
    final long signatureGas =
        tx.getFrameSignatures().orElse(List.of()).stream()
            .mapToLong(signature -> FrameTransactionGas.signatureGas(signature.scheme()))
            .sum();
    final long prefixExecutionGas =
        tx.getFrames().orElse(List.of()).stream()
            .filter(frame -> frame.mode() == Frame.MODE_VERIFY)
            .mapToLong(Frame::executionGasLimit)
            .sum();
    return signatureGas + prefixExecutionGas;
  }

  /**
   * Runs EIP-7805's VERIFY budget fill over every committee position and returns the candidates
   * some position admits. Each position starts with {@code MAX_VERIFY_GAS_PER_IL} and fills its
   * deduplicated, hash-sorted transactions in order: a candidate whose cost exceeds the remaining
   * budget is skipped without a debit; one whose signature does not verify keeps the signature
   * debit and is not admitted. Transactions that are not candidates consume no budget. The omission
   * of a candidate no position admits is excused.
   *
   * @param inclusionLists the inclusion lists of the payload, one list per committee position
   * @return the hashes of the candidates admitted by at least one position
   */
  public static Set<Hash> admittedCandidates(final InclusionListTransactions inclusionLists) {
    final Set<Hash> admitted = new HashSet<>();
    final Set<Hash> signatureFailures = new HashSet<>();
    for (final NavigableSet<Transaction> position : inclusionLists.getTransactionsByPosition()) {
      long remainingVerifyGas = InclusionListLimits.MAX_VERIFY_GAS_PER_IL;
      for (final Transaction tx : position) {
        if (!isCandidate(tx) || admitted.contains(tx.getHash())) {
          // a non-candidate consumes no budget, and an admitted candidate needs no other position
          continue;
        }
        final long signatureGas = signatureGas(tx);
        final long prefixExecutionGas = verifyCost(tx) - signatureGas;
        if (Long.compareUnsigned(signatureGas + prefixExecutionGas, remainingVerifyGas) > 0) {
          continue;
        }
        remainingVerifyGas -= signatureGas;
        if (!signaturesVerify(tx, signatureFailures)) {
          // the signature debit is kept: an invalid-signature entry can exhaust its own list's
          // budget, but never another list's
          continue;
        }
        remainingVerifyGas -= prefixExecutionGas;
        admitted.add(tx.getHash());
      }
    }
    return admitted;
  }

  /**
   * The omission claims of a payload the builder creates (EIP-7805): one claim per omitted Profile
   * 2 candidate that the VERIFY budget fill of some committee position admits, evaluated at the end
   * of the payload, where the builder found it could not be included. Unadmitted candidates and
   * Profile 1 transactions are left unclaimed: a claim binds the builder, and only applies to a
   * candidate.
   *
   * @param inclusionLists the inclusion lists the payload was built with
   * @param payloadTransactions the transactions of the built payload
   * @return the omission claims of the payload
   */
  public static List<OmissionClaim> omissionClaims(
      final InclusionListTransactions inclusionLists, final List<Transaction> payloadTransactions) {
    if (inclusionLists.isEmpty()) {
      return List.of();
    }
    final Set<Hash> admitted = admittedCandidates(inclusionLists);
    return inclusionLists.notIncludedIn(payloadTransactions).stream()
        .filter(omitted -> admitted.contains(omitted.getHash()))
        .map(omitted -> new OmissionClaim(omitted.getHash(), payloadTransactions.size()))
        .toList();
  }

  private static long signatureGas(final Transaction tx) {
    return tx.getFrameSignatures().orElse(List.of()).stream()
        .mapToLong(signature -> FrameTransactionGas.signatureGas(signature.scheme()))
        .sum();
  }

  /** Whether the transaction's protocol signatures verify, caching failures by hash. */
  private static boolean signaturesVerify(final Transaction tx, final Set<Hash> knownFailures) {
    if (knownFailures.contains(tx.getHash())) {
      return false;
    }
    final Bytes32 signatureHash = Bytes32.wrap(tx.getFrameSignatureHash().getBytes());
    for (final FrameSignature signature : tx.getFrameSignatures().orElse(List.of())) {
      final var invalidity =
          FrameTransactionSignatureValidator.validate(signature, tx.getSender(), signatureHash);
      if (invalidity.isPresent()) {
        LOG.atDebug()
            .setMessage("IL candidate {} has an invalid signature: {}")
            .addArgument(tx::getHash)
            .addArgument(() -> invalidity.get().message())
            .log();
        knownFailures.add(tx.getHash());
        return false;
      }
    }
    return true;
  }

  /**
   * Whether the frame transaction pays for itself: after an optional expiry verifier frame, its
   * first frame is a {@code self_verify} frame of the sender, approving execution and payment.
   *
   * @param tx the frame transaction
   * @return whether the transaction is self-paid
   */
  public static boolean isSelfPaid(final Transaction tx) {
    final List<Frame> frames = tx.getFrames().orElse(List.of());
    final int selfVerifyIndex = !frames.isEmpty() && isExpiryVerifier(frames.getFirst()) ? 1 : 0;
    if (frames.size() <= selfVerifyIndex) {
      return false;
    }
    final Frame selfVerify = frames.get(selfVerifyIndex);
    if (selfVerify.mode() != Frame.MODE_VERIFY || selfVerify.flags() != Frame.APPROVE_SCOPE_MASK) {
      return false;
    }
    // a frame transaction declares its sender in its payload; the signatures that bind the sender
    // are checked by the budget fill
    return selfVerify.resolvedTarget(tx.getSender()).equals(tx.getSender());
  }

  private static boolean isExpiryVerifier(final Frame frame) {
    // EIP-8141 identifies the frame by its explicit target; a null target resolves to the sender
    return frame.mode() == Frame.MODE_VERIFY
        && frame.target().filter(MainnetTransactionValidator.EXPIRY_VERIFIER::equals).isPresent();
  }
}
