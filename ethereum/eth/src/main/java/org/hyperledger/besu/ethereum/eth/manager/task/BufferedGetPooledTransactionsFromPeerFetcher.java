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
package org.hyperledger.besu.ethereum.eth.manager.task;

import static org.hyperledger.besu.ethereum.core.Transaction.toPayloadHashList;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResult;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetPooledTransactionsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.transactions.FrameClaimCheck;
import org.hyperledger.besu.ethereum.eth.transactions.PeerTransactionTracker;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAnnouncement;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BufferedGetPooledTransactionsFromPeerFetcher {
  private static final Logger LOG =
      LoggerFactory.getLogger(BufferedGetPooledTransactionsFromPeerFetcher.class);
  private static final AtomicInteger TASK_ID_GENERATOR = new AtomicInteger(0);
  @VisibleForTesting static final int MAX_HASHES = 256;

  private final TransactionPool transactionPool;
  private final PeerTransactionTracker transactionTracker;
  private final FrameClaimCheck frameClaimCheck;
  private final EthContext ethContext;
  private final EthPeer peer;
  private final int maxTransactionsMessageSize;

  public BufferedGetPooledTransactionsFromPeerFetcher(
      final EthContext ethContext,
      final EthPeer peer,
      final TransactionPool transactionPool,
      final PeerTransactionTracker transactionTracker,
      final FrameClaimCheck frameClaimCheck,
      final int maxTransactionsMessageSize) {
    this.ethContext = ethContext;
    this.peer = peer;
    this.transactionPool = transactionPool;
    this.transactionTracker = transactionTracker;
    this.frameClaimCheck = frameClaimCheck;
    this.maxTransactionsMessageSize = maxTransactionsMessageSize;
  }

  public void requestTransactions() {
    final int taskId = TASK_ID_GENERATOR.incrementAndGet();
    int batch = 0;
    List<TransactionAnnouncement> announcementBatch =
        transactionTracker.claimAnnouncementsToRequestFromPeer(
            peer, MAX_HASHES, maxTransactionsMessageSize);
    List<Hash> batchToRequest = toModifiableHashList(announcementBatch);
    while (!batchToRequest.isEmpty()) {
      ++batch;
      final List<Hash> initialBatchContent = List.copyOf(batchToRequest);
      try {
        // retry until this batch is complete, in a best effort way,
        // since loop can be interrupted by a failure or an empty response.
        retryUntilBatchCompleteOrFailure(batchToRequest, announcementBatch, taskId, batch);
      } catch (final Throwable t) {
        LOG.atTrace()
            .setMessage(
                "[{}:{}] Failed to retrieve transactions by hash from peer={}, requested hashes={}")
            .addArgument(taskId)
            .addArgument(batch)
            .addArgument(peer)
            .addArgument(batchToRequest)
            .setCause(t)
            .log();
      } finally {
        transactionTracker.consumedAnnouncements(initialBatchContent);
      }
      announcementBatch =
          transactionTracker.claimAnnouncementsToRequestFromPeer(
              peer, MAX_HASHES, maxTransactionsMessageSize);
      batchToRequest = toModifiableHashList(announcementBatch);
    }
  }

  private void retryUntilBatchCompleteOrFailure(
      final List<Hash> batchToRequest,
      final List<TransactionAnnouncement> announcements,
      final int taskId,
      final int batch) {
    int iteration = 0;
    while (!batchToRequest.isEmpty()) {
      ++iteration;
      LOG.atTrace()
          .setMessage("[{}:{}:{}] Transaction hashes to request from peer={}, requesting hashes={}")
          .addArgument(taskId)
          .addArgument(batch)
          .addArgument(iteration)
          .addArgument(peer::getLoggableId)
          .addArgument(batchToRequest)
          .log();

      final Set<Hash> remaining = new HashSet<>(batchToRequest);
      final GetPooledTransactionsFromPeerTask task =
          GetPooledTransactionsFromPeerTask.fromAnnouncements(
              announcements.stream().filter(a -> remaining.contains(a.hash())).toList(),
              transactionPool.codeDelegationListLimit());

      final PeerTaskExecutorResult<List<Transaction>> taskResult =
          ethContext.getPeerTaskExecutor().executeAgainstPeer(task, peer);

      // if failure or no results then stop iterating
      if (taskResult.responseCode() != PeerTaskExecutorResponseCode.SUCCESS
          || taskResult.result().map(List::isEmpty).orElse(true)) {

        LOG.atTrace()
            .setMessage(
                "[{}:{}:{}] Aborting task, failed to retrieve transactions by hash from peer={}, requested hashes={}, result={}")
            .addArgument(taskId)
            .addArgument(batch)
            .addArgument(iteration)
            .addArgument(peer::getLoggableId)
            .addArgument(batchToRequest)
            .addArgument(
                () ->
                    taskResult.responseCode() == PeerTaskExecutorResponseCode.SUCCESS
                        ? "empty response"
                        : taskResult.responseCode())
            .log();

        // in case of failure or no progress, stop iterating for this batch
        // so other peers can try to download
        break;

      } else {
        final List<Transaction> retrievedTransactions = taskResult.result().get();
        if (!frameClaimCheck.admit(peer, retrievedTransactions, this::addUnseenTransactions)) {
          LOG.debug("Proof whose claim does not hold received, disconnecting: {}", peer);
          peer.disconnect(DisconnectReason.SUBPROTOCOL_TRIGGERED_INVALID_PROOF);
          break;
        }
        final List<Hash> retrievedHashes = toPayloadHashList(retrievedTransactions);

        // From the specification:
        // The transactions must be in same order as in the request, but it is OK to
        // skip transactions which are not available. This way, if the response size limit is
        // reached, requesters will know which hashes to request again (everything starting from
        // the last returned transaction) and which to assume unavailable (all gaps before the
        // last returned transaction).

        final Hash lastRetrievedHash = retrievedHashes.getLast();

        // do the search backward, for efficiency,
        // since in the normal case we should receive almost all txs
        boolean found = false;
        for (int i = batchToRequest.size() - 1; i >= 0; i--) {
          if (lastRetrievedHash.equals(batchToRequest.get(i))) {
            batchToRequest.subList(0, i + 1).clear();
            found = true;
            break;
          }
        }

        if (!found) {
          // defensive check: peer returned something that we did not request,
          // clear the batch to avoid infinite cycle
          batchToRequest.clear();
        }

        LOG.atTrace()
            .setMessage(
                "[{}:{}:{}] Got {} transactions (missing {}) from peer={}, retrieved hashes={}, missed hashes={}")
            .addArgument(taskId)
            .addArgument(batch)
            .addArgument(iteration)
            .addArgument(retrievedHashes::size)
            .addArgument(batchToRequest::size)
            .addArgument(peer::getLoggableId)
            .addArgument(retrievedHashes)
            .addArgument(batchToRequest)
            .log();
      }
    }
  }

  // Adds the transactions not seen yet, also once the peer has disconnected.
  private Map<Hash, ValidationResult<TransactionInvalidReason>> addUnseenTransactions(
      final List<Transaction> transactions) {
    final List<Transaction> unseen =
        transactions.stream()
            .filter(
                transaction ->
                    !transactionTracker.alreadySeenTransaction(transaction.getPayloadHash()))
            .toList();
    transactionTracker.markTransactionsAsSeen(peer, toPayloadHashList(transactions));
    return transactionPool.addRemoteTransactions(unseen);
  }

  private static List<Hash> toModifiableHashList(
      final List<TransactionAnnouncement> announcements) {
    return announcements.stream()
        .map(TransactionAnnouncement::hash)
        .collect(Collectors.toCollection(ArrayList::new));
  }
}
