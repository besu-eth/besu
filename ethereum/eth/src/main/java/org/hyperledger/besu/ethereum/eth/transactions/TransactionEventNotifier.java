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

import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.AsyncSubscription;
import org.hyperledger.besu.plugin.services.OrderingGroup;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.util.Subscribers;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Notifies the listeners of the transactions added to and dropped from the pending transactions.
 * Listeners are notified synchronously on the caller thread, unless subscribed with the async
 * variants.
 *
 * <p>Async notifications go through the queues of ordering groups, each delivering its
 * notifications one at a time in the order they were submitted. A listener subscribed without a
 * group gets a new group of its own, so a slow listener only delays itself; the listeners
 * subscribed with the same group receive the events in the order they are notified. A notification
 * delivered more than {@link #DELAYED_NOTIFICATION_THRESHOLD} after it was queued is counted, and
 * reported by a warning, so slow listeners can be found.
 *
 * <p>Events are notified through an {@link Emitter}, created for each pending transactions
 * instance. When the pending transactions instance is discarded, {@link #invalidateEmitters()}
 * ensures that the events it could still notify, and the async notifications not yet delivered, are
 * ignored.
 */
public class TransactionEventNotifier {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionEventNotifier.class);

  /** How long a notification can wait in its queue before it is reported as delayed. */
  public static final Duration DELAYED_NOTIFICATION_THRESHOLD = Duration.ofSeconds(1);

  private static final long DELAYED_WARNING_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  private static final long NO_DELIVERY = Long.MIN_VALUE;

  private final Subscribers<AddedDispatcher> onAddedListeners = Subscribers.create(true);
  private final Subscribers<DroppedDispatcher> onDroppedListeners = Subscribers.create(true);
  private final EthScheduler ethScheduler;
  private final TransactionPoolMetrics metrics;
  private final long delayedNotificationThresholdNanos;
  private final ReadWriteLock generationLock = new ReentrantReadWriteLock();
  private final AtomicLong currentGeneration = new AtomicLong();

  // guarded by asyncQueuesLock
  private final Object asyncQueuesLock = new Object();
  private final AtomicLong nextOrderingGroupId = new AtomicLong();
  private final Map<Long, AsyncQueue> asyncQueuesById = new HashMap<>();
  private final Map<Long, AsyncQueue> asyncAddedQueues = new HashMap<>();
  private final Map<Long, AsyncQueue> asyncDroppedQueues = new HashMap<>();
  // the groups with listeners, by name, whose sizes the gauge of the name sums; read without the
  // lock
  private final Map<String, Set<AsyncQueue>> asyncQueuesByName = new ConcurrentHashMap<>();

  /**
   * Create a notifier that does not report metrics.
   *
   * @param ethScheduler the scheduler that runs the async notifications
   */
  @VisibleForTesting
  public TransactionEventNotifier(final EthScheduler ethScheduler) {
    this(ethScheduler, new TransactionPoolMetrics(new NoOpMetricsSystem()));
  }

  /**
   * Create a notifier.
   *
   * @param ethScheduler the scheduler that runs the async notifications
   * @param metrics the transaction pool metrics
   */
  public TransactionEventNotifier(
      final EthScheduler ethScheduler, final TransactionPoolMetrics metrics) {
    this(ethScheduler, metrics, DELAYED_NOTIFICATION_THRESHOLD);
  }

  @VisibleForTesting
  TransactionEventNotifier(
      final EthScheduler ethScheduler,
      final TransactionPoolMetrics metrics,
      final Duration delayedNotificationThreshold) {
    this.ethScheduler = ethScheduler;
    this.metrics = metrics;
    this.delayedNotificationThresholdNanos = delayedNotificationThreshold.toNanos();
  }

  /**
   * Create an emitter to notify the events of a pending transactions instance. The emitter is valid
   * until {@link #invalidateEmitters()} is called.
   *
   * @return a new emitter
   */
  public Emitter newEmitter() {
    return new Emitter(currentGeneration.get());
  }

  /**
   * Invalidate all the emitters created so far, so their events are no longer notified, including
   * the async notifications already queued but not yet delivered. This waits for the sync
   * notifications in progress to complete, but not for the async ones.
   */
  public void invalidateEmitters() {
    final Lock writeLock = generationLock.writeLock();
    writeLock.lock();
    try {
      currentGeneration.incrementAndGet();
    } finally {
      writeLock.unlock();
    }
  }

  /**
   * Subscribe a listener that is notified on the caller thread.
   *
   * @param listener the listener
   * @return the id to use to unsubscribe the listener
   */
  public long subscribePendingTransactionAdded(final PendingTransactionAddedListener listener) {
    return onAddedListeners.subscribe(
        (generation, transaction) -> listener.onTransactionAdded(transaction));
  }

  /**
   * Subscribe a listener that is notified on the caller thread.
   *
   * @param listener the listener
   * @return the id to use to unsubscribe the listener
   */
  public long subscribePendingTransactionDropped(final PendingTransactionDroppedListener listener) {
    return onDroppedListeners.subscribe(
        (generation, transaction, reason) -> listener.onTransactionDropped(transaction, reason));
  }

  /**
   * The name of a listener, used to name its ordering group in logs and metric labels: the name of
   * its class, or of the class that declares it for a lambda or a method reference, whose own class
   * name changes at every run.
   *
   * @param listener the listener
   * @return the name of the listener
   */
  public static String listenerName(final Object listener) {
    final String className = listener.getClass().getName();
    final int lambdaIndex = className.indexOf("$$Lambda");
    return lambdaIndex > 0 ? className.substring(0, lambdaIndex) : className;
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through a new ordering group of its own, so it receives its events in the order they are
   * notified.
   *
   * @param listener the listener
   * @return the subscription of the listener, with its new group
   */
  public ListenerSubscription subscribePendingTransactionAddedAsync(
      final PendingTransactionAddedListener listener) {
    return subscribePendingTransactionAddedAsync(listener, listenerName(listener));
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through a new ordering group of its own, so it receives its events in the order they are
   * notified.
   *
   * @param listener the listener
   * @param listenerName the name used to identify the listener, and its group, in the logs and
   *     metrics
   * @return the subscription of the listener, with its new group
   */
  public ListenerSubscription subscribePendingTransactionAddedAsync(
      final PendingTransactionAddedListener listener, final String listenerName) {
    synchronized (asyncQueuesLock) {
      return subscribeAddedAsync(listener, listenerName, newAsyncQueue(listenerName));
    }
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through the queue of an existing ordering group, so the listeners of the same group receive
   * their events in the order they are notified.
   *
   * @param listener the listener
   * @param listenerName the name used to identify the listener in the logs
   * @param orderingGroup the ordering group of a subscription that is still open
   * @return the subscription of the listener
   * @throws IllegalArgumentException if the ordering group was not created by this notifier, or all
   *     its subscriptions have been closed
   */
  public ListenerSubscription subscribePendingTransactionAddedAsync(
      final PendingTransactionAddedListener listener,
      final String listenerName,
      final OrderingGroup orderingGroup) {
    synchronized (asyncQueuesLock) {
      return subscribeAddedAsync(listener, listenerName, existingAsyncQueue(orderingGroup));
    }
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through a new ordering group of its own, so it receives its events in the order they are
   * notified.
   *
   * @param listener the listener
   * @return the subscription of the listener, with its new group
   */
  public ListenerSubscription subscribePendingTransactionDroppedAsync(
      final PendingTransactionDroppedListener listener) {
    return subscribePendingTransactionDroppedAsync(listener, listenerName(listener));
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through a new ordering group of its own, so it receives its events in the order they are
   * notified.
   *
   * @param listener the listener
   * @param listenerName the name used to identify the listener, and its group, in the logs and
   *     metrics
   * @return the subscription of the listener, with its new group
   */
  public ListenerSubscription subscribePendingTransactionDroppedAsync(
      final PendingTransactionDroppedListener listener, final String listenerName) {
    synchronized (asyncQueuesLock) {
      return subscribeDroppedAsync(listener, listenerName, newAsyncQueue(listenerName));
    }
  }

  /**
   * Subscribe a listener that is notified on a services thread instead of the caller thread,
   * through the queue of an existing ordering group, so the listeners of the same group receive
   * their events in the order they are notified.
   *
   * @param listener the listener
   * @param listenerName the name used to identify the listener in the logs
   * @param orderingGroup the ordering group of a subscription that is still open
   * @return the subscription of the listener
   * @throws IllegalArgumentException if the ordering group was not created by this notifier, or all
   *     its subscriptions have been closed
   */
  public ListenerSubscription subscribePendingTransactionDroppedAsync(
      final PendingTransactionDroppedListener listener,
      final String listenerName,
      final OrderingGroup orderingGroup) {
    synchronized (asyncQueuesLock) {
      return subscribeDroppedAsync(listener, listenerName, existingAsyncQueue(orderingGroup));
    }
  }

  /**
   * Unsubscribe a sync or async transaction added listener.
   *
   * @param id the id returned when the listener was subscribed
   */
  public void unsubscribePendingTransactionAdded(final long id) {
    synchronized (asyncQueuesLock) {
      onAddedListeners.unsubscribe(id);
      removeListener(asyncAddedQueues.remove(id));
    }
  }

  /**
   * Unsubscribe a sync or async transaction dropped listener.
   *
   * @param id the id returned when the listener was subscribed
   */
  public void unsubscribePendingTransactionDropped(final long id) {
    synchronized (asyncQueuesLock) {
      onDroppedListeners.unsubscribe(id);
      removeListener(asyncDroppedQueues.remove(id));
    }
  }

  /**
   * The number of notifications queued, or being delivered, by the ordering groups with this name
   * that have listeners.
   *
   * @param name the name of the ordering groups
   * @return the number of notifications
   */
  @VisibleForTesting
  int asyncQueueSize(final String name) {
    return asyncQueuesByName.getOrDefault(name, Set.of()).stream().mapToInt(AsyncQueue::size).sum();
  }

  private ListenerSubscription subscribeAddedAsync(
      final PendingTransactionAddedListener listener,
      final String listenerName,
      final AsyncQueue queue) {
    final long id =
        onAddedListeners.subscribe(
            (generation, transaction) ->
                queue.submit(
                    generation,
                    listenerName,
                    transaction,
                    () -> listener.onTransactionAdded(transaction)));
    asyncAddedQueues.put(id, queue);
    queue.listenerCount++;
    return new ListenerSubscription(id, queue, () -> unsubscribePendingTransactionAdded(id));
  }

  private ListenerSubscription subscribeDroppedAsync(
      final PendingTransactionDroppedListener listener,
      final String listenerName,
      final AsyncQueue queue) {
    final long id =
        onDroppedListeners.subscribe(
            (generation, transaction, reason) ->
                queue.submit(
                    generation,
                    listenerName,
                    transaction,
                    () -> listener.onTransactionDropped(transaction, reason)));
    asyncDroppedQueues.put(id, queue);
    queue.listenerCount++;
    return new ListenerSubscription(id, queue, () -> unsubscribePendingTransactionDropped(id));
  }

  private AsyncQueue newAsyncQueue(final String name) {
    final AsyncQueue queue =
        new AsyncQueue(
            nextOrderingGroupId.incrementAndGet(), name, metrics.asyncListenerDelayedCounter(name));
    asyncQueuesById.put(queue.id, queue);
    asyncQueuesByName
        .computeIfAbsent(
            name,
            unused -> {
              metrics.initAsyncListenerQueueSize(() -> asyncQueueSize(name), name);
              return ConcurrentHashMap.newKeySet();
            })
        .add(queue);
    return queue;
  }

  private AsyncQueue existingAsyncQueue(final OrderingGroup orderingGroup) {
    final AsyncQueue queue = asyncQueuesById.get(orderingGroup.id());
    // identity, so a group can only be joined through the object it was handed out as
    if (queue == null || queue != orderingGroup) {
      throw new IllegalArgumentException(
          "Unknown ordering group "
              + orderingGroup.id()
              + ": it was not created by this transaction pool, or all its subscriptions have been closed");
    }
    return queue;
  }

  private void removeListener(final AsyncQueue queue) {
    // the notifications already queued are still delivered, but once the group has no listeners
    // it can no longer be joined, and the gauge no longer counts them
    if (queue != null && --queue.listenerCount == 0) {
      asyncQueuesById.remove(queue.id);
      asyncQueuesByName.get(queue.name).remove(queue);
    }
  }

  /**
   * The subscription of an async listener: closing it unsubscribes the listener, once. The id can
   * also be used with the unsubscribe methods.
   */
  public static final class ListenerSubscription implements AsyncSubscription {
    private final long id;
    private final OrderingGroup orderingGroup;
    private final Runnable unsubscribe;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * Create a listener subscription.
     *
     * @param id the id of the listener
     * @param orderingGroup the ordering group of the listener
     * @param unsubscribe the action that unsubscribes the listener
     */
    public ListenerSubscription(
        final long id, final OrderingGroup orderingGroup, final Runnable unsubscribe) {
      this.id = id;
      this.orderingGroup = orderingGroup;
      this.unsubscribe = unsubscribe;
    }

    /**
     * The id of the listener, to use with the unsubscribe methods.
     *
     * @return the id of the listener
     */
    public long id() {
      return id;
    }

    @Override
    public OrderingGroup orderingGroup() {
      return orderingGroup;
    }

    @Override
    public void close() {
      if (closed.compareAndSet(false, true)) {
        unsubscribe.run();
      }
    }
  }

  /**
   * An ordering group: a queue that delivers its notifications one at a time, in submission order.
   */
  private final class AsyncQueue implements OrderingGroup {
    private final long id;
    private final String name;
    // guarded by asyncQueuesLock
    private int listenerCount;
    private final Counter delayedCounter;
    private final EthScheduler.OrderedProcessor<Runnable> processor =
        ethScheduler.createOrderedProcessor(Runnable::run);
    // notifications queued or being delivered
    private final AtomicInteger size = new AtomicInteger();
    // only used by the deliveries, which the processor runs one at a time
    private long delayedSinceLastWarning;
    private long maxDelayNanosSinceLastWarning;
    private long lastWarningNanos = System.nanoTime() - DELAYED_WARNING_INTERVAL_NANOS;
    // when the delivery in progress started, read by the submitters to report a stuck listener,
    // whose queued notifications never reach the delay check of the deliveries
    private volatile long deliveryStartedNanos = NO_DELIVERY;
    private final AtomicLong lastStuckWarningNanos =
        new AtomicLong(System.nanoTime() - DELAYED_WARNING_INTERVAL_NANOS);

    private AsyncQueue(final long id, final String name, final Counter delayedCounter) {
      this.id = id;
      this.name = name;
      this.delayedCounter = delayedCounter;
    }

    @Override
    public long id() {
      return id;
    }

    @Override
    public String toString() {
      return "OrderingGroup{id=" + id + ", name=" + name + "}";
    }

    private int size() {
      return size.get();
    }

    private void submit(
        final long generation,
        final String listenerName,
        final Transaction transaction,
        final Runnable notification) {
      final long queuedAt = System.nanoTime();
      final int queued = size.incrementAndGet();
      checkStuckDelivery(queuedAt, queued);
      processor.submit(
          () -> {
            try {
              final long startedAt = System.nanoTime();
              // the notifications of invalidated emitters are discarded, not delayed
              if (generation == currentGeneration.get()) {
                checkDelay(queuedAt, startedAt);
              }
              deliveryStartedNanos = startedAt;
              deliver(generation, listenerName, transaction, notification);
            } finally {
              deliveryStartedNanos = NO_DELIVERY;
              size.decrementAndGet();
            }
          });
    }

    private void checkStuckDelivery(final long now, final int queued) {
      final long startedAt = deliveryStartedNanos;
      if (startedAt != NO_DELIVERY && now - startedAt > delayedNotificationThresholdNanos) {
        final long lastWarning = lastStuckWarningNanos.get();
        if (now - lastWarning >= DELAYED_WARNING_INTERVAL_NANOS
            && lastStuckWarningNanos.compareAndSet(lastWarning, now)) {
          LOG.warn(
              "A listener of the async transaction listener ordering group {} ({}) has been processing one notification for {} ms, and {} notifications are queued. It is stuck or not keeping up with the transaction pool events.",
              id,
              name,
              TimeUnit.NANOSECONDS.toMillis(now - startedAt),
              queued);
        }
      }
    }

    private void checkDelay(final long queuedAt, final long now) {
      final long delay = now - queuedAt;
      if (delay > delayedNotificationThresholdNanos) {
        delayedCounter.inc();
        delayedSinceLastWarning++;
        maxDelayNanosSinceLastWarning = Math.max(maxDelayNanosSinceLastWarning, delay);
        if (now - lastWarningNanos >= DELAYED_WARNING_INTERVAL_NANOS) {
          LOG.warn(
              "{} notifications of the async transaction listener ordering group {} ({}) waited more than {} ms in its queue since the last warning, up to {} ms, and {} notifications are queued. Its listeners are not keeping up with the transaction pool events.",
              delayedSinceLastWarning,
              id,
              name,
              TimeUnit.NANOSECONDS.toMillis(delayedNotificationThresholdNanos),
              TimeUnit.NANOSECONDS.toMillis(maxDelayNanosSinceLastWarning),
              size.get());
          lastWarningNanos = now;
          delayedSinceLastWarning = 0;
          maxDelayNanosSinceLastWarning = 0;
        }
      }
    }
  }

  private void deliver(
      final long generation,
      final String listenerName,
      final Transaction transaction,
      final Runnable notification) {
    // skip the notification if its emitter has been invalidated in the meantime
    if (generation == currentGeneration.get()) {
      try {
        notification.run();
      } catch (final VirtualMachineError e) {
        throw e;
      } catch (final Throwable t) {
        LOG.warn(
            "Async transaction listener {} failed to process the notification for transaction {}: {}",
            listenerName,
            transaction.getHash(),
            t.toString());
        LOG.debug("Async transaction listener {} failure stack trace", listenerName, t);
      }
    }
  }

  /**
   * Notifies the events of a pending transactions instance, until {@link #invalidateEmitters()} is
   * called.
   */
  public final class Emitter {
    private final long generation;

    private Emitter(final long generation) {
      this.generation = generation;
    }

    /**
     * Notify the listeners that a transaction has been added.
     *
     * @param pendingTransaction the added transaction
     */
    public void notifyPendingTransactionAdded(final PendingTransaction pendingTransaction) {
      final Lock readLock = generationLock.readLock();
      readLock.lock();
      try {
        if (generation == currentGeneration.get()) {
          onAddedListeners.forEach(
              dispatcher -> dispatcher.dispatch(generation, pendingTransaction.getTransaction()));
        }
      } finally {
        readLock.unlock();
      }
    }

    /**
     * Notify the listeners that a transaction has been dropped.
     *
     * @param pendingTransaction the dropped transaction
     * @param reason the reason the transaction has been dropped
     */
    public void notifyPendingTransactionDropped(
        final PendingTransaction pendingTransaction, final RemovalReason reason) {
      final Lock readLock = generationLock.readLock();
      readLock.lock();
      try {
        if (generation == currentGeneration.get()) {
          onDroppedListeners.forEach(
              dispatcher ->
                  dispatcher.dispatch(generation, pendingTransaction.getTransaction(), reason));
        }
      } finally {
        readLock.unlock();
      }
    }
  }

  @FunctionalInterface
  private interface AddedDispatcher {
    void dispatch(long generation, Transaction transaction);
  }

  @FunctionalInterface
  private interface DroppedDispatcher {
    void dispatch(long generation, Transaction transaction, RemovalReason reason);
  }
}
