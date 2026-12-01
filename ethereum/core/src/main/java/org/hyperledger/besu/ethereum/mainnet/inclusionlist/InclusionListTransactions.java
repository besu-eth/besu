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

import static org.hyperledger.besu.crypto.Hash.keccak256;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Transaction;

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.SequencedMap;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The transactions of the inclusion lists of a payload (EIP-7805), one list per committee position,
 * with the payload's omission claims and a checksum that identifies them all.
 *
 * <p>The transactions have no particular order, and a transaction is identified by its exact bytes,
 * so each position's list is deduplicated and sorted by hash: {@link Transaction#equals} ignores
 * some fields, like the access list and the authorization list, and for both legacy and typed
 * transactions the hash is the keccak of the envelope bytes, so the hash order is the deterministic
 * fill order of EIP-7805's per-position VERIFY budget. The checksum is the hash of the per-position
 * hashes of the sorted transaction hashes, followed by the sorted omission claims, so it does not
 * depend on the order of the transactions or the claims within a position, and it cannot be steered
 * by grinding transaction hashes, as a sum of them could.
 *
 * <p>An omission claim names the index of the payload at which the omission of its transaction is
 * evaluated. Claims whose transaction hash appears in more than one claim are ignored, and a
 * transaction without a remaining claim is evaluated at the end of the payload. Claims only apply
 * to Profile 2 candidates, which the block processing decides.
 */
public final class InclusionListTransactions {
  /** Orders and deduplicates inclusion list transactions by hash. */
  public static final Comparator<Transaction> HASH_ORDER =
      Comparator.comparing((Transaction tx) -> tx.getHash().getBytes());

  /** An empty inclusion list. */
  public static final InclusionListTransactions EMPTY = new InclusionListTransactions(List.of());

  private final List<NavigableSet<Transaction>> transactionsByPosition;
  private final NavigableSet<Transaction> transactions;
  private final SequencedMap<Hash, Transaction> transactionsByHash;
  private final SortedMap<Hash, Long> evaluationIndexByHash;
  private final Bytes32 checksum;

  /**
   * Instantiates the inclusion lists with the transactions of a single position, deduplicating them
   * by hash, and no omission claims.
   *
   * @param transactions the transactions of the inclusion list, in any order
   */
  public InclusionListTransactions(final Collection<Transaction> transactions) {
    this(List.of(transactions), List.of());
  }

  /**
   * Instantiates the inclusion lists with the transactions of a single position, deduplicating them
   * by hash, and the given omission claims.
   *
   * @param transactions the transactions of the inclusion lists, in any order
   * @param omissionClaims the omission claims of the payload, in any order
   */
  public InclusionListTransactions(
      final Collection<Transaction> transactions, final Collection<OmissionClaim> omissionClaims) {
    this(List.of(transactions), omissionClaims);
  }

  /**
   * Instantiates the inclusion lists with one transaction list per committee position, each
   * deduplicated by hash, and the given omission claims, ignoring claims whose transaction hash
   * appears in more than one claim.
   *
   * @param inclusionLists the transactions of the inclusion lists, one list per committee position
   * @param omissionClaims the omission claims of the payload, in any order
   */
  public InclusionListTransactions(
      final List<? extends Collection<Transaction>> inclusionLists,
      final Collection<OmissionClaim> omissionClaims) {
    this.transactionsByPosition =
        inclusionLists.stream()
            .map(
                positionTransactions -> {
                  final NavigableSet<Transaction> sorted = new TreeSet<>(HASH_ORDER);
                  sorted.addAll(positionTransactions);
                  return Collections.unmodifiableNavigableSet(sorted);
                })
            .toList();
    final NavigableSet<Transaction> sortedTransactions = new TreeSet<>(HASH_ORDER);
    transactionsByPosition.forEach(sortedTransactions::addAll);
    this.transactions = Collections.unmodifiableNavigableSet(sortedTransactions);
    final SequencedMap<Hash, Transaction> byHash = new LinkedHashMap<>();
    sortedTransactions.forEach(tx -> byHash.put(tx.getHash(), tx));
    this.transactionsByHash = Collections.unmodifiableSequencedMap(byHash);
    // a transaction hash that appears in more than one claim invalidates all its claims
    final Map<Hash, Long> claimCountByHash = new LinkedHashMap<>();
    omissionClaims.forEach(claim -> claimCountByHash.merge(claim.transactionHash(), 1L, Long::sum));
    final SortedMap<Hash, Long> indexByHash = new TreeMap<>(Comparator.comparing(Hash::getBytes));
    omissionClaims.forEach(
        claim -> {
          if (claimCountByHash.get(claim.transactionHash()) == 1L) {
            indexByHash.put(claim.transactionHash(), claim.evaluationIndex());
          }
        });
    this.evaluationIndexByHash = Collections.unmodifiableSortedMap(indexByHash);
    this.checksum =
        keccak256(
            Bytes.concatenate(
                Bytes.concatenate(
                    transactionsByPosition.stream()
                        .map(
                            positionTransactions ->
                                (Bytes)
                                    keccak256(
                                        Bytes.concatenate(
                                            positionTransactions.stream()
                                                .map(tx -> tx.getHash().getBytes())
                                                .toList())))
                        .toList()),
                Bytes.concatenate(
                    indexByHash.entrySet().stream()
                        .map(
                            e ->
                                Bytes.concatenate(
                                    e.getKey().getBytes(), Bytes.ofUnsignedLong(e.getValue())))
                        .toList())));
  }

  /**
   * Returns the transactions of each committee position, deduplicated and sorted by hash within the
   * position: the deterministic fill order of the position's VERIFY budget.
   *
   * @return one sorted transaction set per committee position
   */
  public List<NavigableSet<Transaction>> getTransactionsByPosition() {
    return transactionsByPosition;
  }

  /**
   * Returns the transactions, deduplicated and sorted by hash.
   *
   * @return the transactions of the inclusion list
   */
  public Set<Transaction> getTransactions() {
    return transactions;
  }

  /**
   * Returns the transactions of the inclusion list that are not included in the block. A
   * transaction is included only if a block transaction has its exact bytes, so they are matched by
   * hash: {@link Transaction#equals} ignores some fields, like the access list and the
   * authorization list.
   *
   * <p>The block transactions are only looked at until all the inclusion list transactions are
   * found, which is the usual case.
   *
   * @param blockTransactions the transactions of the block
   * @return the inclusion list transactions that are not in the block, sorted by hash
   */
  public Collection<Transaction> notIncludedIn(final List<Transaction> blockTransactions) {
    if (transactionsByHash.isEmpty()) {
      return List.of();
    }
    final Map<Hash, Transaction> notIncluded = new LinkedHashMap<>(transactionsByHash);
    for (final Transaction blockTransaction : blockTransactions) {
      if (notIncluded.remove(blockTransaction.getHash()) != null && notIncluded.isEmpty()) {
        break;
      }
    }
    return notIncluded.values();
  }

  /**
   * The index of the payload at which the omission of the given transaction is evaluated: the index
   * of its first omission claim, bounded by the end of the payload, or the end of the payload for a
   * transaction without a claim.
   *
   * @param transactionHash the hash of the omitted inclusion list transaction
   * @param payloadTransactionCount the number of transactions of the payload
   * @return the index at which the omission is evaluated, between 0 and the transaction count
   */
  public long evaluationIndexOf(final Hash transactionHash, final int payloadTransactionCount) {
    final Long claimed = evaluationIndexByHash.get(transactionHash);
    // the index is an unsigned 64-bit quantity, so compare it unsigned
    return claimed == null || Long.compareUnsigned(claimed, payloadTransactionCount) > 0
        ? payloadTransactionCount
        : claimed;
  }

  /**
   * Returns the checksum that identifies the transactions of these inclusion lists and the omission
   * claims of their payload.
   *
   * @return the hash of the sorted transaction hashes and the sorted omission claims
   */
  public Bytes32 getChecksum() {
    return checksum;
  }

  /**
   * Whether the inclusion list has no transactions.
   *
   * @return true if the inclusion list is empty
   */
  public boolean isEmpty() {
    return transactions.isEmpty();
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof InclusionListTransactions that && checksum.equals(that.checksum);
  }

  @Override
  public int hashCode() {
    return checksum.hashCode();
  }

  @Override
  public String toString() {
    return "InclusionListTransactions{size=" + transactions.size() + ", checksum=" + checksum + "}";
  }
}
