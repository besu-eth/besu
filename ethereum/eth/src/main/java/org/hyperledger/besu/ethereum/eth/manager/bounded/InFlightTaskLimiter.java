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
package org.hyperledger.besu.ethereum.eth.manager.bounded;

import static com.google.common.base.Preconditions.checkArgument;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;

import org.apache.commons.lang3.mutable.MutableBoolean;

/**
 * Caps how many tasks attributed to the same key may be queued or running on an executor at once,
 * so no single key can monopolize a shared, bounded worker queue.
 *
 * <p>The per-key cap is only enforced while the total number of in-flight tasks, across all keys,
 * is at or above the soft threshold. Below it any key may submit freely, so a legitimate burst from
 * one key is absorbed as long as the workers keep up; per-key counts are tracked throughout, so
 * when the threshold is crossed the keys that built up the backlog are throttled first, while keys
 * below the cap keep submitting. The total in flight can therefore never exceed the threshold plus
 * one cap per concurrently submitting key. With a threshold of 0 the cap is enforced
 * unconditionally.
 *
 * <p>The per-key cap bounds the total only as long as the number of keys holding tasks is bounded,
 * which churn through fresh keys defeats: a key can stop submitting while its queued tasks still
 * hold slots. The hard ceiling closes that off — once the total in flight reaches it, every
 * submission is refused regardless of key, so a ceiling no larger than the backing queue's capacity
 * guarantees the queue never overflows however many keys have tasks in flight.
 *
 * <p>A slot is taken when a task is submitted and released when the task completes, when the
 * executor rejects it, or — for executors backed by a {@link BoundedQueue} — when the queue evicts
 * it before it runs, via the {@link EvictableTask} callback. Keys are compared by {@link
 * Object#equals(Object)}; an entry only exists while its key has tasks in flight.
 *
 * @param <K> the type the tasks are attributed to, e.g. a peer
 */
public final class InFlightTaskLimiter<K> {
  private final int maxInFlightPerKey;
  private final int softTotalInFlightThreshold;
  private final int hardTotalInFlightCeiling;
  private final AtomicInteger totalInFlight = new AtomicInteger();
  // single instance, so the hot acquire path does not allocate a capturing lambda per call
  private final IntUnaryOperator incrementBelowCeiling;
  private final ConcurrentHashMap<K, Integer> inFlightByKey = new ConcurrentHashMap<>();

  /**
   * Creates a limiter with no hard ceiling, enforcing the per-key cap only while the total number
   * of in-flight tasks, across all keys, is at or above the soft threshold.
   *
   * @param maxInFlightPerKey the maximum number of tasks a single key may have in flight while the
   *     threshold is reached
   * @param softTotalInFlightThreshold the total number of in-flight tasks from which the per-key
   *     cap is enforced; 0 enforces it unconditionally
   */
  public InFlightTaskLimiter(final int maxInFlightPerKey, final int softTotalInFlightThreshold) {
    this(maxInFlightPerKey, softTotalInFlightThreshold, Integer.MAX_VALUE);
  }

  /**
   * Creates a limiter that enforces the per-key cap only while the total number of in-flight tasks,
   * across all keys, is at or above the soft threshold, and refuses every submission while the
   * total is at the hard ceiling.
   *
   * @param maxInFlightPerKey the maximum number of tasks a single key may have in flight while the
   *     threshold is reached
   * @param softTotalInFlightThreshold the total number of in-flight tasks from which the per-key
   *     cap is enforced; 0 enforces it unconditionally
   * @param hardTotalInFlightCeiling the total number of in-flight tasks at which every submission
   *     is refused, whatever its key
   */
  public InFlightTaskLimiter(
      final int maxInFlightPerKey,
      final int softTotalInFlightThreshold,
      final int hardTotalInFlightCeiling) {
    checkArgument(
        maxInFlightPerKey >= 1, "maxInFlightPerKey must be at least 1, got %s", maxInFlightPerKey);
    checkArgument(
        softTotalInFlightThreshold >= 0,
        "softTotalInFlightThreshold must be at least 0, got %s",
        softTotalInFlightThreshold);
    checkArgument(
        hardTotalInFlightCeiling >= 1,
        "hardTotalInFlightCeiling must be at least 1, got %s",
        hardTotalInFlightCeiling);
    checkArgument(
        hardTotalInFlightCeiling > softTotalInFlightThreshold,
        "hardTotalInFlightCeiling (%s) must be above softTotalInFlightThreshold (%s)",
        hardTotalInFlightCeiling,
        softTotalInFlightThreshold);
    this.maxInFlightPerKey = maxInFlightPerKey;
    this.softTotalInFlightThreshold = softTotalInFlightThreshold;
    this.hardTotalInFlightCeiling = hardTotalInFlightCeiling;
    this.incrementBelowCeiling = n -> n < hardTotalInFlightCeiling ? n + 1 : n;
  }

  /**
   * Submits the task to the executor if the total in flight is below the soft threshold or the key
   * is below its in-flight cap, taking a slot that is released when the task completes, is
   * rejected, or is evicted before running.
   *
   * @param key the key the task is attributed to
   * @param task the task to run
   * @param executor the executor to submit the task to
   * @return true if the task was submitted, false if the total is at the hard ceiling or the cap is
   *     being enforced and the key is at it
   */
  public boolean trySubmit(final K key, final Runnable task, final Executor executor) {
    if (!tryAcquireSlot(key)) {
      return false;
    }
    final SlotHoldingTask slotHoldingTask = new SlotHoldingTask(key, task);
    try {
      executor.execute(slotHoldingTask);
    } catch (final Throwable t) {
      // an executor that ran the task inline has already released the slot in run()
      slotHoldingTask.releaseSlotOnce();
      throw t;
    }
    return true;
  }

  private boolean tryAcquireSlot(final K key) {
    // reserve the total first, refusing at the hard ceiling: the per-key cap bounds the total only
    // as long as the number of keys is bounded, which churn through fresh keys defeats
    final int previousTotal = totalInFlight.getAndUpdate(incrementBelowCeiling);
    if (previousTotal >= hardTotalInFlightCeiling) {
      return false;
    }
    // reserving the total before the per-key check makes the threshold atomic: concurrent
    // submitters cannot all observe a below-threshold total and overshoot it together
    final boolean enforceKeyCap = previousTotal >= softTotalInFlightThreshold;
    final MutableBoolean acquired = new MutableBoolean(false);
    inFlightByKey.compute(
        key,
        (unused, inFlight) -> {
          if (inFlight == null) {
            acquired.setTrue();
            return 1;
          }
          if (!enforceKeyCap || inFlight < maxInFlightPerKey) {
            acquired.setTrue();
            return inFlight + 1;
          }
          return inFlight;
        });
    if (!acquired.booleanValue()) {
      totalInFlight.decrementAndGet();
    }
    return acquired.booleanValue();
  }

  private void releaseSlot(final K key) {
    inFlightByKey.computeIfPresent(key, (unused, inFlight) -> inFlight > 1 ? inFlight - 1 : null);
    totalInFlight.decrementAndGet();
  }

  private final class SlotHoldingTask implements Runnable, EvictableTask {
    private final K key;
    private final Runnable delegate;
    private final AtomicBoolean released = new AtomicBoolean(false);

    private SlotHoldingTask(final K key, final Runnable delegate) {
      this.key = key;
      this.delegate = delegate;
    }

    private void releaseSlotOnce() {
      if (released.compareAndSet(false, true)) {
        releaseSlot(key);
      }
    }

    @Override
    public void run() {
      try {
        delegate.run();
      } finally {
        releaseSlotOnce();
      }
    }

    @Override
    public void onEvicted() {
      releaseSlotOnce();
    }
  }
}
