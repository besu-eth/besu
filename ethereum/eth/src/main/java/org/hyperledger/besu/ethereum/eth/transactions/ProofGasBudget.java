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
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.chain.BlockAddedObserver;
import org.hyperledger.besu.plugin.data.AddedBlockContext.EventType;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;

/**
 * Bounds the protocol verifier gas spent on the proofs of remote frame transactions, per peer node
 * and for all peers together. Gas is reserved before the proofs are verified and settled after:
 * in-flight gas counts until it is settled, charged gas until the chain head moves. The peers
 * connected when the head moved are bound only by their own budget.
 */
public final class ProofGasBudget implements BlockAddedObserver {

  /** The verifier gas of one peer node, about 300 leanSPHINCS verifications. */
  static final long PEER_GAS = 64 * FrameTransactionPoolPolicy.MAX_VERIFY_GAS;

  private final long totalGas;
  private final Supplier<Set<Bytes>> connectedPeers;
  private Set<Bytes> establishedPeers = Set.of();
  private final Map<Bytes, Long> inFlightByPeer = new HashMap<>();
  private final Map<Bytes, Long> chargedByPeer = new HashMap<>();
  private final Set<Hash> inFlightTransactions = new HashSet<>();
  private long inFlight;
  private long charged;

  /**
   * Creates a budget whose total is {@link #PEER_GAS} times the maximum number of peers, or one
   * peer's budget if that is 0.
   *
   * @param maxPeers the maximum number of peers
   * @param connectedPeers supplies the node ids of the connected peers
   */
  public ProofGasBudget(final int maxPeers, final Supplier<Set<Bytes>> connectedPeers) {
    this.totalGas = Math.max(1, maxPeers) * PEER_GAS;
    this.connectedPeers = connectedPeers;
  }

  /**
   * Reserves verifier gas for the proofs of a transaction.
   *
   * @param peerId the node id of the peer that sent the transaction
   * @param transaction the payload hash of the transaction
   * @param gas the verifier gas of its proofs
   * @return false, reserving nothing, if the transaction is already in flight, the gas does not fit
   *     the peer's budget, or the peer connected after the head moved and the gas does not fit the
   *     total
   */
  synchronized boolean reserve(final Bytes peerId, final Hash transaction, final long gas) {
    final long peerUsed =
        inFlightByPeer.getOrDefault(peerId, 0L) + chargedByPeer.getOrDefault(peerId, 0L);
    if (inFlightTransactions.contains(transaction)
        || peerUsed + gas > PEER_GAS
        || (inFlight + charged + gas > totalGas && !establishedPeers.contains(peerId))) {
      return false;
    }
    inFlightTransactions.add(transaction);
    inFlightByPeer.merge(peerId, gas, Long::sum);
    inFlight += gas;
    return true;
  }

  /**
   * Ends a reservation, charging its gas until the chain head moves or giving it back.
   *
   * @param peerId the node id of the peer the gas was reserved for
   * @param transaction the payload hash of the transaction
   * @param gas the reserved gas
   * @param charge whether the peer is charged for it
   */
  synchronized void settle(
      final Bytes peerId, final Hash transaction, final long gas, final boolean charge) {
    inFlightTransactions.remove(transaction);
    inFlightByPeer.computeIfPresent(peerId, (unused, held) -> held > gas ? held - gas : null);
    inFlight -= gas;
    if (charge) {
      chargedByPeer.merge(peerId, gas, Long::sum);
      charged += gas;
    }
  }

  @Override
  public void onBlockAdded(final BlockAddedEvent event) {
    if (event.getEventType() == EventType.HEAD_ADVANCED
        || event.getEventType() == EventType.CHAIN_REORG) {
      startHead(connectedPeers.get());
    }
  }

  // Peers connected at the head keep their own budget, whatever newer peers spent.
  private synchronized void startHead(final Set<Bytes> connected) {
    chargedByPeer.clear();
    charged = 0;
    establishedPeers = connected;
  }
}
