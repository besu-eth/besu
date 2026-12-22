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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.CodeDelegationListLimit;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.peertask.InvalidPeerTaskResponseException;
import org.hyperledger.besu.ethereum.eth.manager.peertask.MalformedRlpFromPeerException;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskValidationResponse;
import org.hyperledger.besu.ethereum.eth.messages.GetPooledTransactionsMessage;
import org.hyperledger.besu.ethereum.eth.messages.PooledTransactionsMessage;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionAnnouncement;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.SubProtocol;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedSet;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;

public class GetPooledTransactionsFromPeerTask implements PeerTask<List<Transaction>> {

  private final SequencedSet<Hash> hashes;
  // Non-empty when announcements include type and size (eth/68+), used to validate received txs.
  private final Map<Hash, TransactionAnnouncement> announcementsByHash;
  private final CodeDelegationListLimit codeDelegationListLimit;

  /**
   * Constructor for use when only hashes are available (e.g. in tests). No type/size validation.
   */
  public GetPooledTransactionsFromPeerTask(final List<Hash> hashes) {
    this.hashes = new LinkedHashSet<>(hashes);
    this.announcementsByHash = Map.of();
    this.codeDelegationListLimit = CodeDelegationListLimit.UNLIMITED;
  }

  private GetPooledTransactionsFromPeerTask(
      final Map<Hash, TransactionAnnouncement> announcementsByHash,
      final CodeDelegationListLimit codeDelegationListLimit) {
    this.announcementsByHash = announcementsByHash;
    this.hashes = new LinkedHashSet<>(announcementsByHash.keySet());
    this.codeDelegationListLimit = codeDelegationListLimit;
  }

  /**
   * Validates that received txs match announced type and size, without bounding authorization
   * lists. Production code should pass the pool's limit to {@link #fromAnnouncements(List,
   * CodeDelegationListLimit)} instead.
   */
  @VisibleForTesting
  public static GetPooledTransactionsFromPeerTask fromAnnouncements(
      final List<TransactionAnnouncement> announcements) {
    return fromAnnouncements(announcements, CodeDelegationListLimit.UNLIMITED);
  }

  /**
   * Factory method for production use. Validates that received txs match announced type and size,
   * and refuses, before decoding it, any EIP-7702 authorization list longer than the limit.
   *
   * @param announcements the announcements to request
   * @param codeDelegationListLimit the longest authorization list a transaction may carry
   * @return the task
   */
  public static GetPooledTransactionsFromPeerTask fromAnnouncements(
      final List<TransactionAnnouncement> announcements,
      final CodeDelegationListLimit codeDelegationListLimit) {
    final Map<Hash, TransactionAnnouncement> announcementsByHash =
        announcements.stream()
            .collect(
                Collectors.toMap(
                    TransactionAnnouncement::hash,
                    Function.identity(),
                    (a, b) -> a,
                    LinkedHashMap::new));
    return new GetPooledTransactionsFromPeerTask(announcementsByHash, codeDelegationListLimit);
  }

  @Override
  public SubProtocol getSubProtocol() {
    return EthProtocol.get();
  }

  @Override
  public MessageData getRequestMessage(final Set<Capability> agreedCapabilities) {
    return GetPooledTransactionsMessage.create(hashes);
  }

  @Override
  public List<Transaction> processResponse(
      final MessageData messageData, final Set<Capability> agreedCapabilities)
      throws InvalidPeerTaskResponseException, MalformedRlpFromPeerException {
    final PooledTransactionsMessage pooledTransactionsMessage =
        PooledTransactionsMessage.readFrom(messageData);
    // Only an eth/72 peer may answer with the blob payloads elided, so the version negotiated with
    // this peer decides whether that form is even decodable: from any other peer it is a malformed
    // response.
    final boolean eth72 = agreedCapabilities.stream().anyMatch(EthProtocol::isEth72Compatible);
    final List<Transaction> responseTransactions;
    try {
      responseTransactions =
          pooledTransactionsMessage.transactions(
              hashes.size(),
              eth72
                  ? EncodingContext.POOLED_TRANSACTION_ETH_72
                  : EncodingContext.POOLED_TRANSACTION,
              codeDelegationListLimit);
    } catch (RLPException e) {
      throw new MalformedRlpFromPeerException(e, messageData.getData());
    }

    if (!announcementsByHash.isEmpty()) {
      // An eth/72 peer announces the size of the blob-elided form, which is what it just sent us.
      for (final Transaction tx : responseTransactions) {
        final TransactionAnnouncement ann = announcementsByHash.get(tx.getPayloadHash());
        if (ann == null) {
          continue;
        }
        if (!ann.type().equals(tx.getType())) {
          throw new MalformedRlpFromPeerException(
              "Transaction type mismatch for hash "
                  + tx.getPayloadHash()
                  + ": announced "
                  + ann.type()
                  + " but received "
                  + tx.getType(),
              messageData.getData());
        }
        final int receivedSize =
            eth72 ? tx.getSizeForEth72Announcement() : tx.getSizeForAnnouncement();
        if (ann.size() != receivedSize) {
          throw new MalformedRlpFromPeerException(
              "Transaction size mismatch for hash "
                  + tx.getPayloadHash()
                  + ": announced "
                  + ann.size()
                  + " but received "
                  + receivedSize,
              messageData.getData());
        }
      }
    }
    return responseTransactions;
  }

  @Override
  public Predicate<EthPeerImmutableAttributes> getPeerRequirementFilter() {
    return (peer) -> true;
  }

  @Override
  public PeerTaskValidationResponse validateResult(final List<Transaction> result) {
    // Unavailable transactions may be omitted, but responses must preserve request order.
    final List<Hash> responseHashes = result.stream().map(Transaction::getPayloadHash).toList();
    final Set<Hash> responseHashSet = Set.copyOf(responseHashes);
    final List<Hash> requestedHashesInResponse =
        hashes.stream().filter(responseHashSet::contains).toList();
    return requestedHashesInResponse.equals(responseHashes)
        ? PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD
        : PeerTaskValidationResponse.RESULTS_DO_NOT_MATCH_QUERY;
  }
}
