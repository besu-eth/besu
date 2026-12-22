/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.eth.transactions.sorter;

import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactions;
import org.hyperledger.besu.evm.account.Account;

import java.util.List;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class PendingTransactionsForSender {
  private final NavigableMap<Long, PendingTransaction> pendingTransactions;
  private OptionalLong nextGap = OptionalLong.empty();

  private volatile Optional<Account> maybeSenderAccount;
  private volatile OptionalLong currentNonce = OptionalLong.empty();

  public PendingTransactionsForSender(final Optional<Account> maybeSenderAccount) {
    this.pendingTransactions = new TreeMap<>();
    updateSenderAccount(maybeSenderAccount);
  }

  public void trackPendingTransaction(final PendingTransaction pendingTransaction) {
    final long nonce = pendingTransaction.getNonce();
    synchronized (pendingTransactions) {
      if (!pendingTransactions.isEmpty()) {
        final long first = pendingTransactions.firstKey();
        final long expectedNext = pendingTransactions.lastKey() + 1;
        if (Long.compareUnsigned(nonce, first) < 0) {
          // new head: if not adjacent, the first gap is right after it
          if (nonce + 1 != first) {
            nextGap = OptionalLong.of(nonce + 1);
          }
        } else if (Long.compareUnsigned(nonce, expectedNext) > 0 && nextGap.isEmpty()) {
          nextGap = OptionalLong.of(expectedNext);
        }
      }
      pendingTransactions.put(nonce, pendingTransaction);
      if (nonce == nextGap.orElse(-1)) {
        findGap();
      }
    }
  }

  public void removeTrackedPendingTransaction(final PendingTransaction pendingTransaction) {
    final long nonce = pendingTransaction.getNonce();
    synchronized (pendingTransactions) {
      // checked before the removal, to avoid a rescan per confirmed tx
      final boolean wasFirst =
          !pendingTransactions.isEmpty() && pendingTransactions.firstKey() == nonce;
      // check the value when removing, because it could have been replaced
      if (pendingTransactions.remove(nonce, pendingTransaction)) {
        if (pendingTransactions.isEmpty()) {
          nextGap = OptionalLong.empty();
        } else if (!wasFirst
            || (nextGap.isPresent() && nextGap.getAsLong() <= pendingTransactions.firstKey())) {
          findGap();
        }
      }
    }
  }

  public void updateSenderAccount(final Optional<Account> maybeSenderAccount) {
    this.maybeSenderAccount = maybeSenderAccount;
    this.currentNonce =
        maybeSenderAccount
            .map(account -> OptionalLong.of(account.getNonce()))
            .orElse(OptionalLong.empty());
  }

  void updateCurrentNonce(final long nonce) {
    this.currentNonce = OptionalLong.of(nonce);
  }

  void advanceNoncePast(final long confirmedNonce) {
    if (confirmedNonce < Long.MAX_VALUE) {
      final long nextNonce = confirmedNonce + 1;
      final OptionalLong current = this.currentNonce;
      if (current.isEmpty() || nextNonce > current.getAsLong()) {
        this.currentNonce = OptionalLong.of(nextNonce);
      }
    }
  }

  void rewindNonceTo(final long reorgedNonce) {
    final OptionalLong current = this.currentNonce;
    if (current.isEmpty() || reorgedNonce < current.getAsLong()) {
      this.currentNonce = OptionalLong.of(reorgedNonce);
    }
  }

  PendingTransactions.Status getStatus() {
    synchronized (pendingTransactions) {
      if (nextGap.isPresent()) {
        final long gap = nextGap.getAsLong();
        final long accountNonce = currentNonce.orElse(0L);
        final long nonGapped = Math.max(0, gap - accountNonce);
        return new PendingTransactions.Status(nonGapped, transactionCount() - nonGapped);
      }
      return new PendingTransactions.Status(transactionCount(), 0);
    }
  }

  private void findGap() {
    // find first gap
    long expectedValue = pendingTransactions.firstKey();
    for (final Long nonce : pendingTransactions.keySet()) {
      if (expectedValue == nonce) {
        // no gap, keep moving
        expectedValue++;
      } else {
        nextGap = OptionalLong.of(expectedValue);
        return;
      }
    }
    nextGap = OptionalLong.empty();
  }

  public OptionalLong maybeNextNonce() {
    if (pendingTransactions.isEmpty()) {
      return OptionalLong.empty();
    } else {
      try {
        return nextGap.isEmpty() ? OptionalLong.of(pendingTransactions.lastKey() + 1) : nextGap;
      } catch (NoSuchElementException nse) {
        // There is a timing condition where isEmpty() returns false, then another thread removes
        // the last key before our call to lastKey(). There's no benefit to us adding a mutex to
        // prevent the other thread updating the map so we just catch the exception and treat the
        // map as empty.
        return OptionalLong.empty();
      }
    }
  }

  public OptionalLong maybeCurrentNonce() {
    return currentNonce;
  }

  public int transactionCount() {
    return pendingTransactions.size();
  }

  public List<PendingTransaction> getPendingTransactions(final long startingNonce) {
    return List.copyOf(pendingTransactions.tailMap(startingNonce).values());
  }

  public List<PendingTransaction> getPendingTransactions() {
    return List.copyOf(pendingTransactions.values());
  }

  public Stream<PendingTransaction> streamPendingTransactions() {
    return pendingTransactions.values().stream();
  }

  /**
   * Stream the pending txs before the first nonce gap, the ones after it cannot be included.
   *
   * @return the pending txs before the first nonce gap, ordered by nonce
   */
  public Stream<PendingTransaction> streamPendingTransactionsBeforeGap() {
    synchronized (pendingTransactions) {
      if (nextGap.isEmpty()
          || pendingTransactions.isEmpty()
          || nextGap.getAsLong() <= pendingTransactions.firstKey()) {
        return List.copyOf(pendingTransactions.values()).stream();
      }
      long gap = nextGap.getAsLong();
      final long accountNonce = currentNonce.orElse(0L);
      if (accountNonce > gap) {
        // the gap is among stale txs, so cut at the first gap from the account nonce
        gap = accountNonce;
        while (pendingTransactions.containsKey(gap)) {
          gap++;
        }
      }
      return List.copyOf(pendingTransactions.headMap(gap, false).values()).stream();
    }
  }

  public PendingTransaction getPendingTransactionForNonce(final long nonce) {
    return pendingTransactions.get(nonce);
  }

  public String toTraceLog() {
    return "{"
        + "senderAccount "
        + maybeSenderAccount
        + ", pendingTransactions "
        + pendingTransactions.entrySet().stream()
            .map(e -> "(" + e.getKey() + ")" + e.getValue().toTraceLog())
            .collect(Collectors.joining("; "))
        + ", nextGap "
        + nextGap
        + '}';
  }
}
