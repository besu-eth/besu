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
package org.hyperledger.besu.plugin.services.transactionpool;

import org.hyperledger.besu.datatypes.PendingTransaction;
import org.hyperledger.besu.plugin.services.AsyncSubscription;
import org.hyperledger.besu.plugin.services.BesuService;
import org.hyperledger.besu.plugin.services.OrderingGroup;
import org.hyperledger.besu.plugin.services.transactionpool.spi.TransactionAddedListener;
import org.hyperledger.besu.plugin.services.transactionpool.spi.TransactionDroppedListener;

import java.util.Collection;

/**
 * Service to control and inspect the transaction pool: enable or disable the pool, query whether it
 * is currently enabled, and read the pending transactions.
 */
public interface TransactionPoolService extends BesuService {
  /** Disables the transaction pool. */
  void disableTransactionPool();

  /** Enables the transaction pool. */
  void enableTransactionPool();

  /**
   * Checks if the transaction pool is enabled.
   *
   * @return {@code true} if the transaction pool is enabled; otherwise {@code false}
   */
  boolean isTransactionPoolEnabled();

  /**
   * Returns the collection of pending transactions.
   *
   * @return a collection of pending transactions
   */
  Collection<? extends PendingTransaction> getPendingTransactions();

  /**
   * Subscribes to transactions added to the pool.
   *
   * <p>The listener is notified asynchronously, on a Besu thread different from the one that added
   * the transaction, so by the time it is invoked the transaction may no longer be in the pool. The
   * listener receives its events one at a time, in the order the transaction pool notifies them,
   * which is not always the order in which the changes happened, through a queue of its own: its
   * events are not ordered with those of the other listeners, including the dropped listeners of
   * the same plugin. The queue is the new {@link OrderingGroup} returned by {@link
   * AsyncSubscription#orderingGroup()}: to receive the events of another listener in order with
   * those of this one, subscribe it with that group, see {@link
   * #subscribeTransactionAdded(TransactionAddedListener, OrderingGroup)}. A slow listener delays
   * its following events, and those of the other listeners of its group, so long-running work
   * should be moved to a separate thread; a warning is logged when events waited more than one
   * second in the queue. When the transaction pool is disabled, the events not yet delivered are
   * discarded. Exceptions thrown by the listener are logged and do not prevent the delivery of the
   * following events. Since delivery is asynchronous, events already queued when the subscription
   * is closed could still be delivered.
   *
   * @param listener the listener that receives each added transaction
   * @return the subscription; close it to stop receiving events
   */
  AsyncSubscription subscribeTransactionAdded(TransactionAddedListener listener);

  /**
   * Subscribes to transactions added to the pool, in the ordering group of another subscription.
   *
   * <p>As {@link #subscribeTransactionAdded(TransactionAddedListener)}, except that the listener
   * shares the queue of the given ordering group with the other listeners of the group, so all of
   * them receive the transaction added and dropped events one at a time, in the order the
   * transaction pool notifies them, and a slow listener delays the events of the other listeners of
   * its group.
   *
   * @param listener the listener that receives each added transaction
   * @param orderingGroup the ordering group to join, returned by {@link
   *     AsyncSubscription#orderingGroup()} for a previous subscription to transaction pool events
   * @return the subscription, whose ordering group is {@code orderingGroup}; close it to stop
   *     receiving events
   * @throws IllegalArgumentException if the ordering group was not returned by this service, or all
   *     its subscriptions have been closed
   */
  AsyncSubscription subscribeTransactionAdded(
      TransactionAddedListener listener, OrderingGroup orderingGroup);

  /**
   * Subscribes to transactions dropped from the pool.
   *
   * <p>The listener is notified asynchronously, on a Besu thread different from the one that
   * dropped the transaction. The listener receives its events one at a time, in the order the
   * transaction pool notifies them, which is not always the order in which the changes happened,
   * through a queue of its own: its events are not ordered with those of the other listeners,
   * including the added listeners of the same plugin. The queue is the new {@link OrderingGroup}
   * returned by {@link AsyncSubscription#orderingGroup()}: to receive the events of another
   * listener in order with those of this one, subscribe it with that group, see {@link
   * #subscribeTransactionDropped(TransactionDroppedListener, OrderingGroup)}. A slow listener
   * delays its following events, and those of the other listeners of its group, so long-running
   * work should be moved to a separate thread; a warning is logged when events waited more than one
   * second in the queue. When the transaction pool is disabled, the events not yet delivered are
   * discarded. Exceptions thrown by the listener are logged and do not prevent the delivery of the
   * following events. Since delivery is asynchronous, events already queued when the subscription
   * is closed could still be delivered.
   *
   * @param listener the listener that receives each dropped transaction and the reason
   * @return the subscription; close it to stop receiving events
   */
  AsyncSubscription subscribeTransactionDropped(TransactionDroppedListener listener);

  /**
   * Subscribes to transactions dropped from the pool, in the ordering group of another
   * subscription.
   *
   * <p>As {@link #subscribeTransactionDropped(TransactionDroppedListener)}, except that the
   * listener shares the queue of the given ordering group with the other listeners of the group, so
   * all of them receive the transaction added and dropped events one at a time, in the order the
   * transaction pool notifies them, and a slow listener delays the events of the other listeners of
   * its group.
   *
   * @param listener the listener that receives each dropped transaction and the reason
   * @param orderingGroup the ordering group to join, returned by {@link
   *     AsyncSubscription#orderingGroup()} for a previous subscription to transaction pool events
   * @return the subscription, whose ordering group is {@code orderingGroup}; close it to stop
   *     receiving events
   * @throws IllegalArgumentException if the ordering group was not returned by this service, or all
   *     its subscriptions have been closed
   */
  AsyncSubscription subscribeTransactionDropped(
      TransactionDroppedListener listener, OrderingGroup orderingGroup);
}
