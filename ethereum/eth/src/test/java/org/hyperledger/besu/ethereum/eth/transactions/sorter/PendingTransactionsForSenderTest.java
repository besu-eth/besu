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
package org.hyperledger.besu.ethereum.eth.transactions.sorter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.evm.account.Account;

import java.util.Optional;

import org.junit.jupiter.api.Test;

public class PendingTransactionsForSenderTest {

  private static final KeyPair KEYS = SignatureAlgorithmFactory.getInstance().generateKeyPair();

  private static PendingTransaction pendingTx(final long nonce) {
    return new PendingTransaction.Remote(
        new TransactionTestFixture().nonce(nonce).createTransaction(KEYS));
  }

  @Test
  public void streamPendingTransactionsBeforeGapReturnsOnlyContiguousHead() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx0 = pendingTx(0);
    final PendingTransaction tx1 = pendingTx(1);
    final PendingTransaction tx3 = pendingTx(3);
    final PendingTransaction tx4 = pendingTx(4);

    sender.trackPendingTransaction(tx0);
    sender.trackPendingTransaction(tx1);
    sender.trackPendingTransaction(tx3);
    sender.trackPendingTransaction(tx4);

    assertThat(sender.maybeNextNonce()).hasValue(2L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx0, tx1);

    // Filling the gap makes all transactions contiguous
    final PendingTransaction tx2 = pendingTx(2);
    sender.trackPendingTransaction(tx2);
    assertThat(sender.maybeNextNonce()).hasValue(5L);
    assertThat(sender.streamPendingTransactionsBeforeGap())
        .containsExactly(tx0, tx1, tx2, tx3, tx4);
  }

  @Test
  public void removeHeadOfContiguousRunPreservesSubsequentGap() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx0 = pendingTx(0);
    final PendingTransaction tx1 = pendingTx(1);
    final PendingTransaction tx2 = pendingTx(2);
    final PendingTransaction tx5 = pendingTx(5);

    sender.trackPendingTransaction(tx0);
    sender.trackPendingTransaction(tx1);
    sender.trackPendingTransaction(tx2);
    sender.trackPendingTransaction(tx5);

    assertThat(sender.maybeNextNonce()).hasValue(3L);

    sender.removeTrackedPendingTransaction(tx0);
    assertThat(sender.maybeNextNonce()).hasValue(3L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx1, tx2);

    sender.removeTrackedPendingTransaction(tx1);
    assertThat(sender.maybeNextNonce()).hasValue(3L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx2);
  }

  @Test
  public void removeHeadPassingGapRecomputesNextGap() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx0 = pendingTx(0);
    final PendingTransaction tx3 = pendingTx(3);
    final PendingTransaction tx4 = pendingTx(4);
    final PendingTransaction tx6 = pendingTx(6);

    sender.trackPendingTransaction(tx0);
    sender.trackPendingTransaction(tx3);
    sender.trackPendingTransaction(tx4);
    sender.trackPendingTransaction(tx6);

    assertThat(sender.maybeNextNonce()).hasValue(1L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx0);

    // Removing tx0 moves firstKey past the gap at 1, so nextGap must be recomputed to 5
    sender.removeTrackedPendingTransaction(tx0);
    assertThat(sender.maybeNextNonce()).hasValue(5L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx3, tx4);
  }

  @Test
  public void removeMiddleTransactionCreatesGapAndFiltersFollowingTransactions() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx0 = pendingTx(0);
    final PendingTransaction tx1 = pendingTx(1);
    final PendingTransaction tx2 = pendingTx(2);

    sender.trackPendingTransaction(tx0);
    sender.trackPendingTransaction(tx1);
    sender.trackPendingTransaction(tx2);

    sender.removeTrackedPendingTransaction(tx1);
    assertThat(sender.maybeNextNonce()).hasValue(1L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx0);
  }

  @Test
  public void removeLastTransactionClearsGap() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx0 = pendingTx(0);

    sender.trackPendingTransaction(tx0);
    sender.removeTrackedPendingTransaction(tx0);

    assertThat(sender.maybeNextNonce()).isEmpty();
    assertThat(sender.streamPendingTransactionsBeforeGap()).isEmpty();
  }

  @Test
  public void addingNonAdjacentLowerNonceSetsGapAfterIt() {
    final PendingTransactionsForSender sender = new PendingTransactionsForSender(Optional.empty());
    final PendingTransaction tx2 = pendingTx(2);
    sender.trackPendingTransaction(pendingTx(5));
    sender.trackPendingTransaction(pendingTx(6));
    sender.trackPendingTransaction(tx2);

    assertThat(sender.maybeNextNonce()).hasValue(3L);
    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx2);
  }

  @Test
  public void staleTransactionsBeforeGapDoNotHideValidOnes() {
    final Account account = mock(Account.class);
    when(account.getNonce()).thenReturn(7L);
    final PendingTransactionsForSender sender =
        new PendingTransactionsForSender(Optional.of(account));
    final PendingTransaction tx5 = pendingTx(5);
    final PendingTransaction tx7 = pendingTx(7);
    final PendingTransaction tx8 = pendingTx(8);
    sender.trackPendingTransaction(tx5);
    sender.trackPendingTransaction(tx7);
    sender.trackPendingTransaction(tx8);
    sender.trackPendingTransaction(pendingTx(10));

    assertThat(sender.streamPendingTransactionsBeforeGap()).containsExactly(tx5, tx7, tx8);
  }
}
