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
package org.hyperledger.besu.ethereum.eth.manager;

import static org.hyperledger.besu.util.FutureUtils.propagateResult;

import org.hyperledger.besu.ethereum.eth.manager.bounded.InFlightTaskLimiter;
import org.hyperledger.besu.ethereum.eth.manager.task.EthTask;
import org.hyperledger.besu.evm.internal.EvmKillSwitch;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.services.pipeline.Pipeline;
import org.hyperledger.besu.util.ExceptionUtils;

import java.time.Duration;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EthScheduler {
  private static final Logger LOG = LoggerFactory.getLogger(EthScheduler.class);

  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private final CountDownLatch shutdown = new CountDownLatch(1);
  // When full, the bounded queue evicts the oldest task, so under a burst of small transactions
  // messages it drops the lower nonces of a sender and keeps the higher ones, leaving nonce gaps
  // in the pool. Experimental override of the capacity for high throughput private networks.
  public static final int TX_WORKER_CAPACITY =
      Integer.getInteger("besu.ethscheduler.txWorkerCapacity", 1_000);

  /**
   * Derives the per-peer in-flight tx worker task cap. The cap is only enforced while the total
   * number of in-flight tx worker tasks is at or above half of the queue capacity, so legitimate
   * bursts from a few peers — e.g. a peer relaying its whole transaction pool on connect — are
   * absorbed while the workers keep up. Once the threshold is reached, each peer is limited to this
   * cap, so the total in flight stays at most threshold + submitters * cap, which at a capacity of
   * at least twice the submitter bound never exceeds the queue capacity. Independently of how many
   * identities hold queued tasks — churn through fresh peer identities is not bounded by the
   * submitter count — a hard ceiling at the queue capacity refuses every submission once the total
   * in flight reaches it, so the queue's evict-oldest policy never fires and no peer's flood can
   * push out gossip that is already queued. Below that capacity the cap bottoms out at 1 task per
   * peer and the fairness guarantee degrades rather than starving peers entirely.
   *
   * @param txWorkerQueueCapacity the capacity of the tx worker queue
   * @param maxSubmitters the maximum number of peers that may concurrently submit tasks, including
   *     peers not yet admitted but already able to deliver gossip
   * @return the maximum number of tx worker tasks a single peer may have in flight, at least 1
   */
  public static int maxInFlightTxTasksPerPeer(
      final int txWorkerQueueCapacity, final int maxSubmitters) {
    // long arithmetic: 2 * maxSubmitters must not overflow into a tiny or negative divisor
    return Math.max(1, (int) (txWorkerQueueCapacity / Math.max(1L, 2L * maxSubmitters)));
  }

  protected final ExecutorService syncWorkerExecutor;
  protected final ScheduledExecutorService scheduler;
  protected final ExecutorService txWorkerExecutor;
  protected final ExecutorService servicesExecutor;
  protected final ExecutorService computationExecutor;
  protected final ExecutorService blockCreationExecutor;
  protected final ExecutorService snapServerExecutor;

  private final Collection<CompletableFuture<?>> pendingFutures = new ConcurrentLinkedDeque<>();
  private final InFlightTaskLimiter<EthPeer> txTaskLimiter;

  public EthScheduler(
      final int syncWorkerCount,
      final int txWorkerCount,
      final int computationWorkerCount,
      final MetricsSystem metricsSystem) {
    this(syncWorkerCount, txWorkerCount, TX_WORKER_CAPACITY, computationWorkerCount, metricsSystem);
  }

  public EthScheduler(
      final int syncWorkerCount,
      final int txWorkerCount,
      final int txWorkerQueueSize,
      final int computationWorkerCount,
      final MetricsSystem metricsSystem) {
    this(
        syncWorkerCount,
        txWorkerCount,
        txWorkerQueueSize,
        computationWorkerCount,
        1,
        metricsSystem);
  }

  /**
   * Creates a scheduler without peer context, deriving the per-peer tx task cap for a single
   * submitter; it backs tooling and tests that never schedule peer-attributed tx tasks.
   *
   * @param syncWorkerCount the sync worker threads
   * @param txWorkerCount the transaction worker threads
   * @param txWorkerQueueSize the transactions waiting for a worker
   * @param computationWorkerCount the computation threads
   * @param snapServerWorkerCount the threads answering snap requests, apart from the node's own
   * @param metricsSystem the metrics system
   */
  public EthScheduler(
      final int syncWorkerCount,
      final int txWorkerCount,
      final int txWorkerQueueSize,
      final int computationWorkerCount,
      final int snapServerWorkerCount,
      final MetricsSystem metricsSystem) {
    this(
        syncWorkerCount,
        txWorkerCount,
        txWorkerQueueSize,
        maxInFlightTxTasksPerPeer(txWorkerQueueSize, 1),
        computationWorkerCount,
        snapServerWorkerCount,
        metricsSystem);
  }

  /**
   * Creates the scheduler of the node.
   *
   * @param syncWorkerCount the sync worker threads
   * @param txWorkerCount the transaction worker threads
   * @param txWorkerQueueSize the transactions waiting for a worker
   * @param maxInFlightTxTasksPerPeer the per-peer in-flight tx task cap, see {@link
   *     #maxInFlightTxTasksPerPeer(int, int)}
   * @param computationWorkerCount the computation threads
   * @param snapServerWorkerCount the threads answering snap requests, apart from the node's own
   * @param metricsSystem the metrics system
   */
  public EthScheduler(
      final int syncWorkerCount,
      final int txWorkerCount,
      final int txWorkerQueueSize,
      final int maxInFlightTxTasksPerPeer,
      final int computationWorkerCount,
      final int snapServerWorkerCount,
      final MetricsSystem metricsSystem) {
    this(
        MonitoredExecutors.newFixedThreadPool(
            EthScheduler.class.getSimpleName() + "-Workers", syncWorkerCount, metricsSystem),
        MonitoredExecutors.newScheduledThreadPool(
            EthScheduler.class.getSimpleName() + "-Timer", 1, metricsSystem),
        MonitoredExecutors.newBoundedThreadPool(
            EthScheduler.class.getSimpleName() + "-Transactions",
            txWorkerCount,
            txWorkerQueueSize,
            metricsSystem),
        MonitoredExecutors.newCachedThreadPool(
            EthScheduler.class.getSimpleName() + "-Services", metricsSystem),
        MonitoredExecutors.newFixedThreadPool(
            EthScheduler.class.getSimpleName() + "-Computation",
            computationWorkerCount,
            metricsSystem),
        MonitoredExecutors.newCachedThreadPool(
            EthScheduler.class.getSimpleName() + "-BlockCreation", metricsSystem),
        MonitoredExecutors.newFixedThreadPool(
            EthScheduler.class.getSimpleName() + "-SnapServer",
            snapServerWorkerCount,
            metricsSystem),
        maxInFlightTxTasksPerPeer,
        txWorkerQueueSize / 2,
        txWorkerQueueSize);
  }

  protected EthScheduler(
      final ExecutorService syncWorkerExecutor,
      final ScheduledExecutorService scheduler,
      final ExecutorService txWorkerExecutor,
      final ExecutorService servicesExecutor,
      final ExecutorService computationExecutor,
      final ExecutorService blockCreationExecutor,
      final ExecutorService snapServerExecutor,
      final int maxInFlightTxTasksPerPeer,
      final int softInFlightTxTasksThreshold,
      final int hardInFlightTxTasksCeiling) {
    this.syncWorkerExecutor = syncWorkerExecutor;
    this.scheduler = scheduler;
    this.txWorkerExecutor = txWorkerExecutor;
    this.servicesExecutor = servicesExecutor;
    this.computationExecutor = computationExecutor;
    this.blockCreationExecutor = blockCreationExecutor;
    this.snapServerExecutor = snapServerExecutor;
    this.txTaskLimiter =
        new InFlightTaskLimiter<>(
            maxInFlightTxTasksPerPeer, softInFlightTxTasksThreshold, hardInFlightTxTasksCeiling);
  }

  public <T> CompletableFuture<T> scheduleSyncWorkerTask(
      final Supplier<CompletableFuture<T>> future) {
    final CompletableFuture<T> promise = new CompletableFuture<>();
    final Future<?> workerFuture =
        syncWorkerExecutor.submit(() -> propagateResult(future, promise));
    // If returned promise is cancelled, cancel the worker future
    promise.whenComplete(
        (r, t) -> {
          if (t instanceof CancellationException) {
            workerFuture.cancel(false);
          }
        });
    return promise;
  }

  public void scheduleSyncWorkerTask(final Runnable command) {
    syncWorkerExecutor.execute(command);
  }

  @SuppressWarnings("CollectionUndefinedEquality") // CompletableFuture uses identity equality
  public <T> CompletableFuture<T> scheduleSyncWorkerTask(final EthTask<T> task) {
    final CompletableFuture<T> syncFuture = task.runAsync(syncWorkerExecutor);
    pendingFutures.add(syncFuture);
    syncFuture.whenComplete((r, t) -> pendingFutures.remove(syncFuture));
    return syncFuture;
  }

  /**
   * Schedules a transaction gossip task attributed to a peer, enforcing a per-peer cap on tasks
   * queued or running at once (derived with {@link #maxInFlightTxTasksPerPeer(int, int)}) once the
   * total number of in-flight tasks reaches half of the worker queue capacity; below that, bursts
   * from a single peer are absorbed without limit. The slot is released when the task completes or
   * is evicted from the worker queue before running.
   *
   * @param peer the peer the task originates from
   * @param command the task to run
   * @return true if the task was scheduled, false if the total in flight is at the queue capacity
   *     or the queue is under pressure and the peer is at its in-flight cap
   */
  public boolean scheduleTxWorkerTask(final EthPeer peer, final Runnable command) {
    return txTaskLimiter.trySubmit(peer, command, txWorkerExecutor);
  }

  public void executeServiceTask(final Runnable command) {
    servicesExecutor.execute(command);
  }

  public CompletableFuture<Void> scheduleServiceTask(final Runnable task) {
    return CompletableFuture.runAsync(task, servicesExecutor);
  }

  /**
   * Runs a request of a snap peer on the threads of the snap server, so that peers never take the
   * threads of the node.
   *
   * @param task the request to answer
   * @return a future completed once the request is answered
   */
  public CompletableFuture<Void> scheduleSnapServerTask(final Runnable task) {
    return CompletableFuture.runAsync(task, snapServerExecutor);
  }

  @SuppressWarnings("CollectionUndefinedEquality") // CompletableFuture uses identity equality
  public <T> CompletableFuture<T> scheduleServiceTask(final EthTask<T> task) {
    final CompletableFuture<T> serviceFuture = task.runAsync(servicesExecutor);
    pendingFutures.add(serviceFuture);
    serviceFuture.whenComplete((r, t) -> pendingFutures.remove(serviceFuture));
    return serviceFuture;
  }

  public <T> CompletableFuture<T> scheduleServiceTask(final Supplier<CompletableFuture<T>> future) {
    final CompletableFuture<T> promise = new CompletableFuture<>();
    final Future<?> workerFuture = servicesExecutor.submit(() -> propagateResult(future, promise));
    // If returned promise is cancelled, cancel the worker future
    promise.whenComplete(
        (r, t) -> {
          if (t instanceof CancellationException) {
            workerFuture.cancel(false);
          }
        });
    return promise;
  }

  @SuppressWarnings("CollectionUndefinedEquality") // CompletableFuture uses identity equality
  public CompletableFuture<Void> startPipeline(final Pipeline<?> pipeline) {
    final CompletableFuture<Void> pipelineFuture = pipeline.start(servicesExecutor);
    pendingFutures.add(pipelineFuture);
    pipelineFuture.whenComplete((r, t) -> pendingFutures.remove(pipelineFuture));
    return pipelineFuture;
  }

  public <T> CompletableFuture<T> scheduleComputationTask(final Supplier<T> computation) {
    return CompletableFuture.supplyAsync(computation, computationExecutor);
  }

  public CompletableFuture<Void> scheduleFutureTask(
      final Runnable command, final Duration duration) {
    final CompletableFuture<Void> promise = new CompletableFuture<>();
    final ScheduledFuture<?> scheduledFuture =
        scheduler.schedule(
            () -> {
              try {
                command.run();
                promise.complete(null);
              } catch (final Throwable t) {
                promise.completeExceptionally(t);
              }
            },
            duration.toMillis(),
            TimeUnit.MILLISECONDS);
    // If returned promise is cancelled, cancel scheduled task
    promise.whenComplete(
        (r, t) -> {
          if (t instanceof CancellationException) {
            scheduledFuture.cancel(false);
          }
        });
    return promise;
  }

  public ScheduledFuture<?> scheduleFutureTaskWithFixedDelay(
      final Runnable command, final Duration initialDelay, final Duration duration) {
    return scheduler.scheduleWithFixedDelay(
        command, initialDelay.toMillis(), duration.toMillis(), TimeUnit.MILLISECONDS);
  }

  public <T> CompletableFuture<T> scheduleFutureTask(
      final Supplier<CompletableFuture<T>> future, final Duration duration) {
    final CompletableFuture<T> promise = new CompletableFuture<>();
    final ScheduledFuture<?> scheduledFuture =
        scheduler.schedule(
            () -> propagateResult(future, promise), duration.toMillis(), TimeUnit.MILLISECONDS);
    // If returned promise is cancelled, cancel scheduled task
    promise.whenComplete(
        (r, t) -> {
          if (t instanceof CancellationException) {
            scheduledFuture.cancel(false);
          }
        });
    return promise;
  }

  public CompletableFuture<Void> scheduleBlockCreationTask(
      final long blockNumber, final Runnable task) {
    return CompletableFuture.runAsync(
        () -> {
          final var originalName = Thread.currentThread().getName();
          Thread.currentThread().setName(originalName + "-" + blockNumber);
          try {
            task.run();
          } finally {
            Thread.currentThread().setName(originalName);
          }
        },
        blockCreationExecutor);
  }

  public <T> CompletableFuture<T> timeout(final EthTask<T> task, final Duration timeout) {
    final CompletableFuture<T> future = task.run();
    final CompletableFuture<T> result = timeout(future, timeout);
    result.whenComplete(
        (r, error) -> {
          if (errorIsTimeoutOrCancellation(error)) {
            task.cancel();
          }
        });
    return result;
  }

  private boolean errorIsTimeoutOrCancellation(final Throwable error) {
    final Throwable cause = ExceptionUtils.rootCause(error);
    return cause instanceof TimeoutException || cause instanceof CancellationException;
  }

  private <T> CompletableFuture<T> timeout(
      final CompletableFuture<T> future, final Duration delay) {
    final CompletableFuture<T> timeout = failAfterTimeout(delay);
    return future.applyToEither(timeout, Function.identity());
  }

  // the kill switch arm of stop(), published to awaitStop() by the shutdown latch
  private long shutdownKillToken;

  public void stop() {
    if (stopped.compareAndSet(false, true)) {
      LOG.atTrace().setMessage("Stopping {}").addArgument(getClass().getSimpleName()).log();
      // shutdownNow() interrupts every worker, also those executing EVM code without an
      // InterruptibleExecution to arm the kill switch for them, like a block being built on the
      // block creation executor, and the EVM ignores an interrupt the switch is not armed for.
      // Released once awaitStop() sees the executors terminated, or stale after its period.
      shutdownKillToken = EvmKillSwitch.armScoped();
      syncWorkerExecutor.shutdownNow();
      txWorkerExecutor.shutdownNow();
      scheduler.shutdownNow();
      servicesExecutor.shutdownNow();
      computationExecutor.shutdownNow();
      blockCreationExecutor.shutdownNow();
      snapServerExecutor.shutdownNow();
      shutdown.countDown();
    } else {
      LOG.atTrace()
          .setMessage("Attempted to stop already stopped {}")
          .addArgument(getClass().getSimpleName())
          .log();
    }
  }

  public void awaitStop() throws InterruptedException {
    shutdown.await();
    pendingFutures.forEach(future -> future.cancel(true));
    if (!syncWorkerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error("{} worker executor did not shutdown cleanly.", this.getClass().getSimpleName());
    }
    if (!txWorkerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error(
          "{} transaction worker executor did not shutdown cleanly.",
          this.getClass().getSimpleName());
    }
    if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error("{} scheduler did not shutdown cleanly.", this.getClass().getSimpleName());
      scheduler.shutdownNow();
    }
    if (!servicesExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error("{} services executor did not shutdown cleanly.", this.getClass().getSimpleName());
    }
    if (!computationExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error(
          "{} computation executor did not shutdown cleanly.", this.getClass().getSimpleName());
    }
    if (!blockCreationExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error(
          "{} block creation executor did not shutdown cleanly.", this.getClass().getSimpleName());
    }
    if (!snapServerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
      LOG.error(
          "{} snap server executor did not shutdown cleanly.", this.getClass().getSimpleName());
    }
    EvmKillSwitch.release(shutdownKillToken);
    LOG.trace("{} stopped.", this.getClass().getSimpleName());
  }

  private <T> CompletableFuture<T> failAfterTimeout(final Duration timeout) {
    final CompletableFuture<T> promise = new CompletableFuture<>();
    failAfterTimeout(promise, timeout);
    return promise;
  }

  public <T> void failAfterTimeout(final CompletableFuture<T> promise, final Duration timeout) {
    final long delay = timeout.toMillis();
    final TimeUnit unit = TimeUnit.MILLISECONDS;
    scheduler.schedule(
        () -> {
          final TimeoutException ex =
              new TimeoutException("Timeout after " + delay + " " + unit.name());
          return promise.completeExceptionally(ex);
        },
        delay,
        unit);
  }

  public <ITEM> OrderedProcessor<ITEM> createOrderedProcessor(final Consumer<ITEM> processor) {
    return new OrderedProcessor<>(processor);
  }

  /**
   * This class is a way to process a set of items, one by one, in a strict order, without blocking
   * the caller in case there are still previous items queued. To run tasks in order, create it with
   * {@code Runnable::run} as processor.
   *
   * @param <ITEM> the class of item to be processed
   */
  public class OrderedProcessor<ITEM> {
    private final Queue<ITEM> queue = new ConcurrentLinkedQueue<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Consumer<ITEM> processor;

    private OrderedProcessor(final Consumer<ITEM> processor) {
      this.processor = processor;
    }

    /**
     * Submits an item for processing. If no thread is already processing or waiting to process the
     * queue, a new thread is scheduled to handle the queued items. Processing errors for individual
     * items are logged and do not halt the processing of the following items.
     *
     * @param item the item to be processed
     */
    public void submit(final ITEM item) {
      // add the item to the processing queue
      queue.add(item);

      if (lock.hasQueuedThreads()) {
        // another thread is already waiting to process the queue with our item, there is no need to
        // schedule another thread
        LOG.trace(
            "Item queue is already being processed and an already queued thread is present, nothing to do");
      } else {
        servicesExecutor.submit(
            () -> {
              lock.lock();
              try {
                processQueuedItems();
              } finally {
                lock.unlock();
              }
            });
      }
    }

    private void processQueuedItems() {
      // now that we have the lock, process as many items as possible
      for (ITEM i = queue.poll(); i != null; i = queue.poll()) {
        try {
          processor.accept(i);
        } catch (final VirtualMachineError e) {
          throw e;
        } catch (final Throwable t) {
          // a failing item must not prevent the following ones from being processed
          LOG.warn("Error processing ordered item {}", i, t);
        }
      }
    }
  }
}
