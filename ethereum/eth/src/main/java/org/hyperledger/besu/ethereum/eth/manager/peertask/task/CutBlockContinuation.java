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
package org.hyperledger.besu.ethereum.eth.manager.peertask.task;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask.Response;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The eth/70 continuation of the first block of a receipts download, once a peer cut it: the
 * receipts that peer sent, the peer the rest is asked of, and the peers a restart of the block
 * leaves out. The caller decides when the block restarts and whether its peer is left out.
 *
 * <p>Not thread-safe: one download uses it at a time.
 */
public final class CutBlockContinuation {

  private List<SyncTransactionReceipt> partialReceipts = List.of();
  private Optional<EthPeer> peer = Optional.empty();
  // the requests for the rest of the block, and those of them that only waited for a busy peer
  private int continuations;
  private int busyWaits;
  // the peers that failed to complete the first block, until a peer completes a block
  private final Set<EthPeer> excludedPeers = new HashSet<>();

  /** Returns the receipts of the first block that its peer already sent. */
  public List<SyncTransactionReceipt> partialReceipts() {
    return partialReceipts;
  }

  /** Returns the peer the rest of the first block is asked of, while that block is cut. */
  public Optional<EthPeer> peer() {
    return peer;
  }

  /** Returns the peers that failed to complete the first block. */
  public Set<EthPeer> excludedPeers() {
    return Set.copyOf(excludedPeers);
  }

  /**
   * Restarts the first block, leaving out its peer, once that peer was asked for the rest {@link
   * GetSyncReceiptsFromPeerTask#maxContinuations} times. The peer is blamed unless it was only ever
   * busy.
   *
   * @param cutBlock the header of the first block
   */
  public void restartAtLimit(final BlockHeader cutBlock) {
    if (peer.isEmpty() || continuations < GetSyncReceiptsFromPeerTask.maxContinuations(cutBlock)) {
      return;
    }
    if (continuations > busyWaits) {
      peer.get().recordUselessResponse(GetSyncReceiptsFromPeerTask.class.getSimpleName());
    }
    restartWithoutPeer();
  }

  /**
   * Records a valid answer: the receipts of a block it cut are carried over, and the rest of that
   * block asked of the peer that answered. Only a page that completes no block counts toward the
   * limit.
   *
   * @param response the answer
   * @param answeredBy the peer that answered, the block restarting when unknown
   */
  public void onAnswer(final Response response, final Optional<EthPeer> answeredBy) {
    if (response.completeCount() > 0) {
      excludedPeers.clear();
    }
    if (peer.isPresent() && response.completeCount() == 0) {
      ++continuations;
    } else {
      continuations = 0;
      busyWaits = 0;
    }
    if (response.lastBlockPartialReceipts().isEmpty() || answeredBy.isEmpty()) {
      restart();
    } else {
      partialReceipts = response.lastBlockPartialReceipts();
      peer = answeredBy;
    }
  }

  /** Counts a wait for the peer of the first block, busy rather than gone, toward the limit. */
  public void onBusyPeer() {
    if (peer.isPresent()) {
      ++continuations;
      ++busyWaits;
    }
  }

  /** Asks for the first block again from its first receipt, of any peer but its peer. */
  public void restartWithoutPeer() {
    peer.ifPresent(excludedPeers::add);
    restart();
  }

  /** Asks for the first block again from its first receipt. */
  public void restart() {
    partialReceipts = List.of();
    peer = Optional.empty();
    continuations = 0;
    busyWaits = 0;
  }

  /** Lets the peers that failed the first block serve it again, once only they are left. */
  public void clearExcludedPeers() {
    excludedPeers.clear();
  }
}
