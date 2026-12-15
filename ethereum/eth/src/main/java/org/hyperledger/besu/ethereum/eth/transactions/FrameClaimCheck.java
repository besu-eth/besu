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
import java.util.Optional;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;

/**
 * Verifies the proofs of the frame transactions a peer sends, within the {@link ProofGasBudget},
 * before they reach the pool.
 */
public final class FrameClaimCheck {

  private final TransactionPool transactionPool;
  private final PeerTransactionTracker transactionTracker;
  private final ProofGasBudget budget;
  private final TransactionPoolMetrics metrics;

  /**
   * Creates a check over the pool's chain head.
   *
   * @param transactionPool the pool that verifies the proofs
   * @param transactionTracker the tracker of the transactions already seen
   * @param budget the verifier gas budget shared by every peer
   * @param metrics the metrics that count the frame transactions dropped unverified
   */
  public FrameClaimCheck(
      final TransactionPool transactionPool,
      final PeerTransactionTracker transactionTracker,
      final ProofGasBudget budget,
      final TransactionPoolMetrics metrics) {
    this.transactionPool = transactionPool;
    this.transactionTracker = transactionTracker;
    this.budget = budget;
    this.metrics = metrics;
  }

  /**
   * Verifies the proofs of the frame transactions not seen yet, then hands the transactions to the
   * pool unless a claim does not hold. A frame transaction over the budget, or already being
   * verified, is dropped unverified and is not handed over.
   *
   * @param peer the peer that sent the transactions
   * @param transactions the transactions, before they are marked as seen
   * @param addToPool marks the transactions it gets as seen and adds them to the pool
   * @return false if a claim does not hold, for which the peer is disconnected
   */
  public boolean admit(
      final EthPeer peer,
      final List<Transaction> transactions,
      final Function<List<Transaction>, Map<Hash, ValidationResult<TransactionInvalidReason>>>
          addToPool) {
    final Bytes peerId = peer.getId();
    final List<Transaction> admitted = new ArrayList<>(transactions.size());
    final List<Transaction> reserved = new ArrayList<>();
    final List<Transaction> dropped = new ArrayList<>();
    for (final Transaction transaction : transactions) {
      if (!transaction.getType().supportsFrames()
          || transactionTracker.alreadySeenTransaction(transaction.getHash())) {
        admitted.add(transaction);
      } else if (budget.reserve(
          peerId, transaction.getHash(), FrameTransactionPoolPolicy.proofGas(transaction))) {
        admitted.add(transaction);
        reserved.add(transaction);
      } else {
        dropped.add(transaction);
      }
    }
    if (!dropped.isEmpty()) {
      // The peer has them, so they are not sent back to it.
      transactionTracker.markAnnouncementsAsSeenByTransaction(peer, dropped);
      metrics.incrementUnverifiedFrameTransactions(dropped.size());
    }

    Optional<Transaction> falseClaim = Optional.empty();
    Map<Hash, ValidationResult<TransactionInvalidReason>> results = Map.of();
    try {
      falseClaim =
          reserved.isEmpty() ? Optional.empty() : transactionPool.firstFalseClaim(reserved);
      if (falseClaim.isEmpty()) {
        results = addToPool.apply(admitted);
      }
      return falseClaim.isEmpty();
    } finally {
      settle(peerId, reserved, falseClaim, results);
    }
  }

  // Verified proofs stay charged unless the pool added their transaction.
  private void settle(
      final Bytes peerId,
      final List<Transaction> reserved,
      final Optional<Transaction> falseClaim,
      final Map<Hash, ValidationResult<TransactionInvalidReason>> results) {
    for (final Transaction transaction : reserved) {
      final ValidationResult<TransactionInvalidReason> result = results.get(transaction.getHash());
      final boolean added = result != null && result.isValid();
      final boolean charge =
          !added
              && (falseClaim.filter(transaction::equals).isPresent()
                  || transactionPool.proofsHold(transaction));
      budget.settle(
          peerId, transaction.getHash(), FrameTransactionPoolPolicy.proofGas(transaction), charge);
    }
  }
}
