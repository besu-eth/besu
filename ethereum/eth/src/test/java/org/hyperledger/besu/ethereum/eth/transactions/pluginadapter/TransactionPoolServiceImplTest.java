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
package org.hyperledger.besu.ethereum.eth.transactions.pluginadapter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionAddedListener;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransactionDroppedListener;
import org.hyperledger.besu.ethereum.eth.transactions.RemovalReason;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionEventNotifier.ListenerSubscription;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.plugin.services.AsyncSubscription;
import org.hyperledger.besu.plugin.services.OrderingGroup;
import org.hyperledger.besu.plugin.services.transactionpool.spi.TransactionAddedListener;

import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TransactionPoolServiceImplTest {

  @Mock private TransactionPool transactionPool;
  @Mock private OrderingGroup orderingGroup;
  private TransactionPoolServiceImpl service;

  @BeforeEach
  void setUp() {
    service = new TransactionPoolServiceImpl(transactionPool);
  }

  @Test
  void transactionAddedListenerIsSubscribedThroughTheTransactionPool() {
    final AtomicReference<Transaction> received = new AtomicReference<>();
    final TransactionAddedListener listener = received::set;
    final ListenerSubscription poolSubscription =
        new ListenerSubscription(7L, orderingGroup, () -> {});
    when(transactionPool.subscribePendingTransactionsAsync(any(), any()))
        .thenReturn(poolSubscription);

    final AsyncSubscription subscription = service.subscribeTransactionAdded(listener);

    assertThat(subscription).isSameAs(poolSubscription);
    final ArgumentCaptor<PendingTransactionAddedListener> captor =
        ArgumentCaptor.forClass(PendingTransactionAddedListener.class);
    verify(transactionPool)
        .subscribePendingTransactionsAsync(
            captor.capture(), eq(TransactionPoolServiceImplTest.class.getName()));
    final org.hyperledger.besu.ethereum.core.Transaction tx =
        mock(org.hyperledger.besu.ethereum.core.Transaction.class);
    captor.getValue().onTransactionAdded(tx);
    assertThat(received.get()).isSameAs(tx);
  }

  @Test
  void transactionDroppedListenerIsSubscribedThroughTheTransactionPoolWithTheReasonLabel() {
    final AtomicReference<Transaction> received = new AtomicReference<>();
    final AtomicReference<String> reason = new AtomicReference<>();
    final ListenerSubscription poolSubscription =
        new ListenerSubscription(3L, orderingGroup, () -> {});
    when(transactionPool.subscribeDroppedTransactionsAsync(any(), any()))
        .thenReturn(poolSubscription);

    final AsyncSubscription subscription =
        service.subscribeTransactionDropped(
            (tx, why) -> {
              received.set(tx);
              reason.set(why);
            });

    assertThat(subscription).isSameAs(poolSubscription);
    final ArgumentCaptor<PendingTransactionDroppedListener> captor =
        ArgumentCaptor.forClass(PendingTransactionDroppedListener.class);
    verify(transactionPool)
        .subscribeDroppedTransactionsAsync(
            captor.capture(), eq(TransactionPoolServiceImplTest.class.getName()));
    final org.hyperledger.besu.ethereum.core.Transaction tx =
        mock(org.hyperledger.besu.ethereum.core.Transaction.class);
    final RemovalReason removalReason = mock(RemovalReason.class);
    when(removalReason.label()).thenReturn("replaced");
    captor.getValue().onTransactionDropped(tx, removalReason);
    assertThat(received.get()).isSameAs(tx);
    assertThat(reason.get()).isEqualTo("replaced");
  }

  @Test
  void listenersJoiningAnOrderingGroupAreSubscribedToThatGroup() {
    final ListenerSubscription added = new ListenerSubscription(1L, orderingGroup, () -> {});
    final ListenerSubscription dropped = new ListenerSubscription(2L, orderingGroup, () -> {});
    when(transactionPool.subscribePendingTransactionsAsync(any(), any(), eq(orderingGroup)))
        .thenReturn(added);
    when(transactionPool.subscribeDroppedTransactionsAsync(any(), any(), eq(orderingGroup)))
        .thenReturn(dropped);

    assertThat(service.subscribeTransactionAdded(tx -> {}, orderingGroup)).isSameAs(added);
    assertThat(service.subscribeTransactionDropped((tx, why) -> {}, orderingGroup))
        .isSameAs(dropped);
  }
}
