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
package org.hyperledger.besu.ethereum.eth.transactions;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;

/**
 * Bounds the proof verification of the frame transactions a peer sends with the {@link
 * ProofGasBudget}, and finds whether one has a claim that does not hold.
 */
public final class FrameClaimCheck {

  private final TransactionPool transactionPool;
  private final PeerTransactionTracker transactionTracker;
  private final ProofGasBudget budget;

  /**
   * Creates a check over the pool's chain head.
   *
   * @param transactionPool the pool that verifies the proofs
   * @param transactionTracker the tracker of the transactions already seen
   * @param budget the verifier gas budget shared by every peer
   */
  public FrameClaimCheck(
      final TransactionPool transactionPool,
      final PeerTransactionTracker transactionTracker,
      final ProofGasBudget budget) {
    this.transactionPool = transactionPool;
    this.transactionTracker = transactionTracker;
    this.budget = budget;
  }

  /**
   * Hands the transactions to the pool. A frame transaction not seen yet that does not fit the
   * budget, or is already being verified, is dropped unverified and is not handed over.
   *
   * @param peer the peer that sent the transactions
   * @param transactions the transactions, before they are marked as seen
   * @param addToPool marks the transactions it gets as seen and adds them to the pool
   * @return false if the pool found a claim that does not hold, for which the peer is disconnected
   */
  public boolean admit(
      final EthPeer peer,
      final List<Transaction> transactions,
      final Function<List<Transaction>, Map<Hash, ValidationResult<TransactionInvalidReason>>>
          addToPool) {
    final Bytes peerId = peer.getId();
    final List<Transaction> admitted = new ArrayList<>(transactions.size());
    final List<Transaction> reserved = new ArrayList<>();
    for (final Transaction transaction : transactions) {
      if (!transaction.getType().supportsFrames()
          || transactionTracker.alreadySeenTransaction(transaction.getHash())) {
        admitted.add(transaction);
      } else if (budget.reserve(
          peerId, transaction.getHash(), FrameTransactionPoolPolicy.proofGas(transaction))) {
        admitted.add(transaction);
        reserved.add(transaction);
      }
    }

    final boolean hasFalseClaim;
    Map<Hash, ValidationResult<TransactionInvalidReason>> results = Map.of();
    try {
      results = addToPool.apply(admitted);
    } finally {
      hasFalseClaim = settle(peerId, reserved, results);
    }
    return !hasFalseClaim;
  }

  // Charges the verified proofs of transactions the pool did not add; true if a claim failed.
  private boolean settle(
      final Bytes peerId,
      final List<Transaction> reserved,
      final Map<Hash, ValidationResult<TransactionInvalidReason>> results) {
    boolean hasFalseClaim = false;
    for (final Transaction transaction : reserved) {
      final ValidationResult<TransactionInvalidReason> result = results.get(transaction.getHash());
      final boolean added = result != null && result.isValid();
      final boolean proofsHold = !added && transactionPool.proofsHold(transaction);
      // A VERIFY frame can also fail on state, but only once the claims held.
      final boolean falseClaim = !added && !proofsHold && failedVerification(result);
      budget.settle(
          peerId,
          transaction.getHash(),
          FrameTransactionPoolPolicy.proofGas(transaction),
          proofsHold || falseClaim);
      hasFalseClaim |= falseClaim;
    }
    return hasFalseClaim;
  }

  private static boolean failedVerification(
      final ValidationResult<TransactionInvalidReason> result) {
    return result != null
        && !result.isValid()
        && result.getInvalidReason() == TransactionInvalidReason.FRAME_VERIFICATION_FAILED;
  }
}
