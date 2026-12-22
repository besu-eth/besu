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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.ethereum.eth.manager.bounded.BoundedQueue;
import org.hyperledger.besu.evm.internal.EvmInterruptedException;
import org.hyperledger.besu.evm.internal.EvmKillSwitch;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;
import org.hyperledger.besu.testutil.MockExecutorService;
import org.hyperledger.besu.testutil.MockScheduledExecutor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class EthSchedulerTest {

  private DeterministicEthScheduler ethScheduler;
  private MockExecutorService syncWorkerExecutor;
  private MockScheduledExecutor scheduledExecutor;
  private AtomicBoolean shouldTimeout;

  @BeforeEach
  public void setup() {
    shouldTimeout = new AtomicBoolean(false);
    ethScheduler = new DeterministicEthScheduler(shouldTimeout::get);
    syncWorkerExecutor = ethScheduler.mockSyncWorkerExecutor();
    scheduledExecutor = ethScheduler.mockScheduledExecutor();
  }

  @Test
  public void scheduleWorkerTask_completesWhenScheduledTaskCompletes() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result = ethScheduler.scheduleSyncWorkerTask(() -> future);

    assertThat(result.isDone()).isFalse();
    future.complete("bla");
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isFalse();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void scheduleWorkerTask_completesWhenScheduledTaskFails() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result = ethScheduler.scheduleSyncWorkerTask(() -> future);

    assertThat(result.isDone()).isFalse();
    future.completeExceptionally(new RuntimeException("whoops"));
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void scheduleWorkerTask_completesWhenScheduledTaskIsCancelled() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result = ethScheduler.scheduleSyncWorkerTask(() -> future);

    assertThat(result.isDone()).isFalse();
    future.cancel(false);
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThat(result.isCancelled()).isTrue();
  }

  @Test
  public void scheduleWorkerTask_cancelsScheduledFutureWhenResultIsCancelled() {
    final CompletableFuture<Object> result =
        ethScheduler.scheduleSyncWorkerTask(() -> new CompletableFuture<>());

    assertThat(syncWorkerExecutor.getFutures().size()).isEqualTo(1);
    final Future<?> future = syncWorkerExecutor.getFutures().get(0);

    verify(future, times(0)).cancel(anyBoolean());
    result.cancel(true);
    verify(future, times(1)).cancel(eq(false));
  }

  @Test
  public void scheduleFutureTask_completesWhenScheduledTaskCompletes() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result =
        ethScheduler.scheduleFutureTask(() -> future, Duration.ofMillis(100));

    assertThat(result.isDone()).isFalse();
    future.complete("bla");
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isFalse();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void scheduleFutureTask_completesWhenScheduledTaskFails() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result =
        ethScheduler.scheduleFutureTask(() -> future, Duration.ofMillis(100));

    assertThat(result.isDone()).isFalse();
    future.completeExceptionally(new RuntimeException("whoops"));
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void scheduleFutureTask_completesWhenScheduledTaskIsCancelled() {
    final CompletableFuture<Object> future = new CompletableFuture<>();
    final CompletableFuture<Object> result =
        ethScheduler.scheduleFutureTask(() -> future, Duration.ofMillis(100));

    assertThat(result.isDone()).isFalse();
    future.cancel(false);
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThat(result.isCancelled()).isTrue();
  }

  @Test
  public void scheduleFutureTask_cancelsScheduledFutureWhenResultIsCancelled() {
    final CompletableFuture<Object> result =
        ethScheduler.scheduleFutureTask(() -> new CompletableFuture<>(), Duration.ofMillis(100));

    assertThat(scheduledExecutor.getFutures().size()).isEqualTo(1);
    final Future<?> future = scheduledExecutor.getFutures().get(0);

    verify(future, times(0)).cancel(anyBoolean());
    result.cancel(true);
    verify(future, times(1)).cancel(eq(false));
  }

  @Test
  public void timeout_resultCompletesWhenScheduledTaskCompletes() {
    final MockEthTask task = new MockEthTask();
    final CompletableFuture<Object> result = ethScheduler.timeout(task, Duration.ofSeconds(2));

    assertThat(task.hasBeenStarted()).isTrue();
    assertThat(task.isDone()).isFalse();
    assertThat(result.isDone()).isFalse();

    task.complete();
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isFalse();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void timeout_resultCompletesWhenScheduledTaskFails() {
    final MockEthTask task = new MockEthTask();
    final CompletableFuture<Object> result = ethScheduler.timeout(task, Duration.ofSeconds(2));

    assertThat(task.hasBeenStarted()).isTrue();
    assertThat(task.isDone()).isFalse();
    assertThat(result.isDone()).isFalse();

    task.fail();
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void timeout_resultCompletesOnTimeout() {
    shouldTimeout.set(true);
    final MockEthTask task = new MockEthTask();
    final CompletableFuture<Object> result = ethScheduler.timeout(task, Duration.ofSeconds(2));

    // Timeout fires immediately, so everything should be done
    assertThat(task.hasBeenStarted()).isTrue();
    assertThat(task.isDone()).isTrue();
    assertThat(result.isDone()).isTrue();
    assertThat(result.isCompletedExceptionally()).isTrue();
    assertThatThrownBy(result::get).hasCauseInstanceOf(TimeoutException.class);
    assertThat(result.isCancelled()).isFalse();
  }

  @Test
  public void timeout_cancelsTaskWhenResultIsCancelled() {
    final MockEthTask task = new MockEthTask();
    final CompletableFuture<Object> result = ethScheduler.timeout(task, Duration.ofSeconds(2));

    assertThat(task.hasBeenStarted()).isTrue();
    assertThat(task.isDone()).isFalse();
    assertThat(result.isDone()).isFalse();

    result.cancel(false);
    assertThat(task.isDone()).isTrue();
    assertThat(task.isFailed()).isTrue();
    assertThat(task.isCancelled()).isTrue();
  }

  /**
   * Stopping interrupts the block creation workers, also one executing EVM code outside an
   * InterruptibleExecution, like a block being built: the kill switch must be armed, so that it
   * stops at its next poll instead of running on until it exhausts its gas.
   */
  @Test
  public void stopStopsEvmCodeExecutingOnTheBlockCreationExecutor() throws Exception {
    final EthScheduler realEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    final CountDownLatch executing = new CountDownLatch(1);
    final CompletableFuture<Throwable> stopped = new CompletableFuture<>();
    realEthScheduler.scheduleBlockCreationTask(
        1,
        () -> {
          executing.countDown();
          // an EVM loop: only a poll of an armed kill switch stops it before its deadline
          final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
          try {
            while (System.nanoTime() - deadline < 0) {
              EvmKillSwitch.poll();
              Thread.onSpinWait();
            }
            stopped.complete(null);
          } catch (final Throwable t) {
            stopped.complete(t);
          }
        });
    assertThat(executing.await(5, TimeUnit.SECONDS)).isTrue();

    realEthScheduler.stop();

    assertThat(stopped.get(5, TimeUnit.SECONDS)).isInstanceOf(EvmInterruptedException.class);
    realEthScheduler.awaitStop();
  }

  @Test
  public void itemsSubmittedToOrderedProcessorAreProcessedInOrder() throws InterruptedException {
    final int numOfItems = 100;
    final Random random = new Random();
    final EthScheduler realEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());

    final List<String> processedStrings = new CopyOnWriteArrayList<>();

    final Consumer<String> stringProcessor =
        s -> {
          processedStrings.add(s);
          try {
            Thread.sleep(random.nextInt(20));
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        };

    final var orderProcessor = realEthScheduler.createOrderedProcessor(stringProcessor);
    IntStream.range(0, numOfItems)
        .mapToObj(String::valueOf)
        .forEach(
            s -> {
              orderProcessor.submit(s);
              try {
                Thread.sleep(random.nextInt(20));
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });

    final List<String> expectedStrings = new ArrayList<>(numOfItems);
    IntStream.range(0, numOfItems).mapToObj(String::valueOf).forEach(expectedStrings::add);

    Awaitility.await().until(() -> processedStrings.size() == numOfItems);

    assertThat(processedStrings).containsExactlyElementsOf(expectedStrings);
  }

  @Test
  public void tasksSubmittedToOrderedProcessorAreRunInOrder() throws InterruptedException {
    final int numOfTasks = 100;
    final Random random = new Random();
    final EthScheduler realEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    try {
      final List<Integer> executedTasks = new CopyOnWriteArrayList<>();

      final var orderedProcessor = realEthScheduler.createOrderedProcessor(Runnable::run);
      IntStream.range(0, numOfTasks)
          .forEach(
              i -> {
                orderedProcessor.submit(
                    () -> {
                      executedTasks.add(i);
                      sleep(random.nextInt(20));
                    });
                sleep(random.nextInt(20));
              });

      Awaitility.await().until(() -> executedTasks.size() == numOfTasks);

      assertThat(executedTasks)
          .containsExactlyElementsOf(IntStream.range(0, numOfTasks).boxed().toList());
    } finally {
      realEthScheduler.stop();
      realEthScheduler.awaitStop();
    }
  }

  @Test
  public void orderedProcessorRunsOneTaskAtATimeWithConcurrentSubmitters()
      throws InterruptedException {
    final int numOfSubmitters = 4;
    final int numOfTasksPerSubmitter = 100;
    final EthScheduler realEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    try {
      final AtomicInteger runningTasks = new AtomicInteger();
      final AtomicInteger maxRunningTasks = new AtomicInteger();
      final List<List<Integer>> executedTasksBySubmitter =
          IntStream.range(0, numOfSubmitters)
              .<List<Integer>>mapToObj(unused -> new CopyOnWriteArrayList<>())
              .toList();

      final var orderedProcessor = realEthScheduler.createOrderedProcessor(Runnable::run);
      final CountDownLatch start = new CountDownLatch(1);
      final List<Thread> submitters =
          IntStream.range(0, numOfSubmitters)
              .mapToObj(
                  s ->
                      new Thread(
                          () -> {
                            try {
                              start.await();
                            } catch (InterruptedException e) {
                              throw new RuntimeException(e);
                            }
                            for (int i = 0; i < numOfTasksPerSubmitter; i++) {
                              final int taskNum = i;
                              orderedProcessor.submit(
                                  () -> {
                                    maxRunningTasks.accumulateAndGet(
                                        runningTasks.incrementAndGet(), Math::max);
                                    executedTasksBySubmitter.get(s).add(taskNum);
                                    sleep(1);
                                    runningTasks.decrementAndGet();
                                  });
                            }
                          }))
              .toList();
      submitters.forEach(Thread::start);
      start.countDown();
      for (final Thread submitter : submitters) {
        submitter.join();
      }

      Awaitility.await()
          .until(
              () ->
                  executedTasksBySubmitter.stream().mapToInt(List::size).sum()
                      == numOfSubmitters * numOfTasksPerSubmitter);

      assertThat(maxRunningTasks.get()).isEqualTo(1);
      final List<Integer> expectedOrder =
          IntStream.range(0, numOfTasksPerSubmitter).boxed().toList();
      executedTasksBySubmitter.forEach(
          executedTasks -> assertThat(executedTasks).containsExactlyElementsOf(expectedOrder));
    } finally {
      realEthScheduler.stop();
      realEthScheduler.awaitStop();
    }
  }

  @Test
  public void orderedProcessorDoesNotRunTasksOnTheCallerThread() {
    ethScheduler.disableAutoRun();
    final List<Integer> executedTasks = new ArrayList<>();
    final var orderedProcessor = ethScheduler.createOrderedProcessor(Runnable::run);

    orderedProcessor.submit(() -> executedTasks.add(1));
    orderedProcessor.submit(() -> executedTasks.add(2));
    assertThat(executedTasks).isEmpty();

    ethScheduler.runPendingFutures();
    assertThat(executedTasks).containsExactly(1, 2);
  }

  private static void sleep(final long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void scheduleBlockCreationTask_restoresThreadNameOnSuccessAndFailure() throws Exception {
    final EthScheduler realEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    try {
      // Test success case
      final java.util.concurrent.atomic.AtomicReference<Thread> threadRef =
          new java.util.concurrent.atomic.AtomicReference<>();
      final java.util.concurrent.atomic.AtomicReference<String> threadNameDuringTask =
          new java.util.concurrent.atomic.AtomicReference<>();

      realEthScheduler
          .scheduleBlockCreationTask(
              123L,
              () -> {
                threadRef.set(Thread.currentThread());
                threadNameDuringTask.set(Thread.currentThread().getName());
              })
          .get();

      assertThat(threadNameDuringTask.get()).endsWith("-123");
      assertThat(threadRef.get().getName()).doesNotEndWith("-123");

      // Test exception case
      final java.util.concurrent.atomic.AtomicReference<Thread> exceptionThreadRef =
          new java.util.concurrent.atomic.AtomicReference<>();
      final java.util.concurrent.atomic.AtomicReference<String> exceptionThreadNameDuringTask =
          new java.util.concurrent.atomic.AtomicReference<>();

      assertThatThrownBy(
              () ->
                  realEthScheduler
                      .scheduleBlockCreationTask(
                          789L,
                          () -> {
                            exceptionThreadRef.set(Thread.currentThread());
                            exceptionThreadNameDuringTask.set(Thread.currentThread().getName());
                            throw new RuntimeException("test exception");
                          })
                      .get())
          .hasCauseInstanceOf(RuntimeException.class)
          .hasMessageContaining("test exception");

      assertThat(exceptionThreadNameDuringTask.get()).endsWith("-789");
      assertThat(exceptionThreadRef.get().getName()).doesNotEndWith("-789");
    } finally {
      realEthScheduler.stop();
    }
  }

  @Test
  public void scheduleTxWorkerTask_enforcesPerPeerInFlightCap() {
    ethScheduler.disableAutoRun();
    final EthPeer peer = mock(EthPeer.class);
    final EthPeer otherPeer = mock(EthPeer.class);

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER; i++) {
      assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    }
    assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isFalse();

    // the cap is per peer: another peer still gets slots
    assertThat(ethScheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isTrue();
  }

  @Test
  public void maxInFlightTxTasksPerPeer_boundsAFullFloodToHalfTheQueue() {
    // 1,000 queue slots, 25 submitters -> 20 tasks each, 500 slots at full saturation
    assertThat(EthScheduler.maxInFlightTxTasksPerPeer(1_000, 25)).isEqualTo(20);
    // defaults: 25 admitted peers plus up to 50 not-yet-admitted ones that can already gossip
    assertThat(EthScheduler.maxInFlightTxTasksPerPeer(1_000, 75)).isEqualTo(6);
    // never rounds down to zero, however many peers share the queue
    assertThat(EthScheduler.maxInFlightTxTasksPerPeer(1_000, 5_000)).isEqualTo(1);
    assertThat(EthScheduler.maxInFlightTxTasksPerPeer(1_000, 0)).isPositive();
  }

  @Test
  public void scheduleTxWorkerTask_honorsConfiguredPerPeerInFlightCap() {
    final int customCap = 2;
    final MockExecutorService txWorkerExecutor = new MockExecutorService();
    txWorkerExecutor.setAutoRun(false);
    final EthScheduler scheduler =
        new EthScheduler(
            new MockExecutorService(),
            new MockScheduledExecutor(),
            txWorkerExecutor,
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            customCap,
            0,
            Integer.MAX_VALUE);
    final EthPeer peer = mock(EthPeer.class);

    for (int i = 0; i < customCap; i++) {
      assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    }
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isFalse();

    txWorkerExecutor.runPendingFutures();
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
  }

  @Test
  public void scheduleTxWorkerTask_refusesEveryPeerAtTheHardInFlightCeiling() {
    final int cap = 2;
    final int ceiling = 3;
    final MockExecutorService txWorkerExecutor = new MockExecutorService();
    txWorkerExecutor.setAutoRun(false);
    final EthScheduler scheduler =
        new EthScheduler(
            new MockExecutorService(),
            new MockScheduledExecutor(),
            txWorkerExecutor,
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            cap,
            0,
            ceiling);
    final EthPeer peer = mock(EthPeer.class);
    final EthPeer otherPeer = mock(EthPeer.class);

    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    assertThat(scheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isTrue();
    // the total is at the ceiling: even a peer below its cap is refused
    assertThat(scheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isFalse();

    txWorkerExecutor.runPendingFutures();
    assertThat(scheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isTrue();
  }

  @Test
  public void scheduleTxWorkerTask_absorbsBurstsUntilTotalInFlightReachesSoftThreshold() {
    final int cap = 1;
    final int threshold = 4;
    final MockExecutorService txWorkerExecutor = new MockExecutorService();
    txWorkerExecutor.setAutoRun(false);
    final EthScheduler scheduler =
        new EthScheduler(
            new MockExecutorService(),
            new MockScheduledExecutor(),
            txWorkerExecutor,
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            cap,
            threshold,
            Integer.MAX_VALUE);
    final EthPeer peer = mock(EthPeer.class);
    final EthPeer otherPeer = mock(EthPeer.class);

    // a single peer may burst past its cap while the total in flight is below the threshold
    for (int i = 0; i < threshold; i++) {
      assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    }

    // at the threshold the peer that built up the backlog is throttled first, while another
    // peer still gets its cap
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isFalse();
    assertThat(scheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isTrue();
    assertThat(scheduler.scheduleTxWorkerTask(otherPeer, () -> {})).isFalse();

    // draining the tasks resumes burst absorption
    txWorkerExecutor.runPendingFutures();
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
  }

  @Test
  public void scheduleTxWorkerTask_releasesSlotWhenTaskCompletes() {
    ethScheduler.disableAutoRun();
    final EthPeer peer = mock(EthPeer.class);

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER; i++) {
      assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
    }
    assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isFalse();

    ethScheduler.runPendingFutures();

    assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
  }

  @Test
  public void scheduleTxWorkerTask_releasesSlotWhenTaskThrows() {
    ethScheduler.disableAutoRun();
    final EthPeer peer = mock(EthPeer.class);

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER; i++) {
      assertThat(
              ethScheduler.scheduleTxWorkerTask(
                  peer,
                  () -> {
                    throw new RuntimeException("whoops");
                  }))
          .isTrue();
    }
    assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isFalse();

    ethScheduler.runPendingFutures();

    assertThat(ethScheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
  }

  @Test
  public void scheduleTxWorkerTask_releasesSlotWhenTaskIsEvictedFromQueue() throws Exception {
    // single worker thread blocked on a latch, so queued tasks only leave by eviction
    final CountDownLatch blockWorker = new CountDownLatch(1);
    final ThreadPoolExecutor txWorkerExecutor =
        new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS, new BoundedQueue(2, "test", new NoOpMetricsSystem()));
    final EthScheduler scheduler =
        new EthScheduler(
            new MockExecutorService(),
            new MockScheduledExecutor(),
            txWorkerExecutor,
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            new MockExecutorService(),
            DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER,
            0,
            Integer.MAX_VALUE);
    try {
      final EthPeer blockingPeer = mock(EthPeer.class);
      final EthPeer peer = mock(EthPeer.class);
      assertThat(
              scheduler.scheduleTxWorkerTask(
                  blockingPeer,
                  () -> {
                    try {
                      blockWorker.await();
                    } catch (final InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                  }))
          .isTrue();
      Awaitility.await()
          .atMost(Duration.ofSeconds(5))
          .until(() -> txWorkerExecutor.getActiveCount() == 1);

      // each offer past the queue capacity of 2 evicts the oldest queued task, which must
      // release its slot: scheduling keeps succeeding well past the per-peer cap
      for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER * 3; i++) {
        assertThat(scheduler.scheduleTxWorkerTask(peer, () -> {})).isTrue();
      }
    } finally {
      blockWorker.countDown();
      txWorkerExecutor.shutdownNow();
    }
  }
}
