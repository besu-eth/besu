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

/**
 * Verifies the proofs of the frame transactions a peer sends, within a budget of verifier gas per
 * peer and chain head, before they reach the pool.
 */
public final class FrameClaimCheck {

  /**
   * What a check found.
   *
   * @param hasFalseClaim whether a proof's claim does not hold, for which the peer is disconnected
   * @param admitted the transactions to hand to the pool, without the frame transactions over
   *     budget
   * @param reserved the frame transactions whose proof gas was reserved, charged until settled
   */
  public record Outcome(
      boolean hasFalseClaim, List<Transaction> admitted, List<Transaction> reserved) {}

  private final TransactionPool transactionPool;
  private final PeerTransactionTracker transactionTracker;

  /**
   * Creates a check over the pool's chain head and the tracker's budgets.
   *
   * @param transactionPool the pool that verifies the proofs
   * @param transactionTracker the tracker that holds the peers' budgets
   */
  public FrameClaimCheck(
      final TransactionPool transactionPool, final PeerTransactionTracker transactionTracker) {
    this.transactionPool = transactionPool;
    this.transactionTracker = transactionTracker;
  }

  /**
   * Reserves the proof gas of the frame transactions not seen yet and verifies their proofs.
   *
   * @param peer the peer that sent the transactions
   * @param transactions the transactions, before they are marked as seen
   * @return the outcome, to settle once the pool has added the admitted transactions
   */
  public Outcome check(final EthPeer peer, final List<Transaction> transactions) {
    final List<Transaction> admitted = new ArrayList<>(transactions.size());
    final List<Transaction> reserved = new ArrayList<>();
    for (final Transaction transaction : transactions) {
      if (!transaction.getType().supportsFrames()
          || transactionTracker.alreadySeenTransaction(transaction.getHash())) {
        admitted.add(transaction);
      } else if (transactionTracker.reserveProofGas(
          peer, FrameTransactionPoolPolicy.proofGas(transaction))) {
        admitted.add(transaction);
        reserved.add(transaction);
      }
    }
    final boolean hasFalseClaim = !reserved.isEmpty() && transactionPool.hasFalseClaim(reserved);
    return new Outcome(hasFalseClaim, admitted, reserved);
  }

  /**
   * Gives back the reserved proof gas, except for the verified proofs of rejected transactions.
   *
   * @param peer the peer that sent the transactions
   * @param outcome the outcome of {@link #check}
   * @param results what the pool returned when it added the admitted transactions
   */
  public void settle(
      final EthPeer peer,
      final Outcome outcome,
      final Map<Hash, ValidationResult<TransactionInvalidReason>> results) {
    for (final Transaction transaction : outcome.reserved()) {
      final ValidationResult<TransactionInvalidReason> result = results.get(transaction.getHash());
      final long charged =
          result != null && !result.isValid() ? transactionPool.verifiedProofGas(transaction) : 0;
      final long released = FrameTransactionPoolPolicy.proofGas(transaction) - charged;
      if (released > 0) {
        transactionTracker.releaseProofGas(peer, released);
      }
    }
  }
}
