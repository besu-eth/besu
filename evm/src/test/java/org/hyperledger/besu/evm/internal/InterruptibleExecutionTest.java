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
package org.hyperledger.besu.evm.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class InterruptibleExecutionTest {

  @AfterEach
  void cleanUp() {
    EvmKillSwitch.disarmForTesting();
    Thread.interrupted(); // do not leak an interrupt flag into other tests
  }

  @Test
  void runsTheTaskAndReturnsItsResult() {
    assertThat(new InterruptibleExecution().run(() -> 42)).isEqualTo(42);
  }

  @Test
  void interruptStopsARunningTaskAndReleasesTheArmWhenItExits() throws Exception {
    final InterruptibleExecution execution = new InterruptibleExecution();
    final CountDownLatch polling = new CountDownLatch(1);
    final AtomicReference<Throwable> thrown = new AtomicReference<>();
    final AtomicBoolean flagAfterTask = new AtomicBoolean();
    final Thread worker =
        new Thread(
            () -> {
              try {
                execution.run(
                    () -> {
                      polling.countDown();
                      while (true) {
                        EvmKillSwitch.poll();
                        Thread.onSpinWait();
                      }
                    });
              } catch (final Throwable t) {
                thrown.set(t);
              }
              flagAfterTask.set(Thread.currentThread().isInterrupted());
            });
    worker.start();
    assertThat(polling.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

    execution.interrupt();
    worker.join(10_000);

    assertThat(worker.isAlive()).isFalse();
    assertThat(thrown.get()).isInstanceOf(EvmInterruptedException.class);
    // the kill observed its own completion: the arm is released and the flag did not leak
    assertThat(EvmKillSwitch.isArmed()).isFalse();
    assertThat(flagAfterTask).isFalse();
  }

  @Test
  void interruptBeforeTheTaskStartsVetoesIt() {
    final InterruptibleExecution execution = new InterruptibleExecution();
    // CompletableFuture.cancel(true) never interrupts, so a cancellation landing here, before
    // the thread is registered, must survive until run instead of letting the task execute
    execution.interrupt();
    assertThat(EvmKillSwitch.isArmed()).isFalse();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    final AtomicBoolean ran = new AtomicBoolean();
    Thread.currentThread().interrupt(); // the FutureTask.cancel(true) half of the cancellation
    assertThatThrownBy(() -> execution.run(() -> ran.set(true)))
        .isInstanceOf(EvmInterruptedException.class);
    assertThat(ran).isFalse();
    assertThat(EvmKillSwitch.isArmed()).isFalse();
    // the veto cleared the interrupt aimed at the vetoed task, as the normal exit path does
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void interruptAfterTheTaskIsANoOp() {
    final InterruptibleExecution execution = new InterruptibleExecution();
    execution.run(() -> 1);
    execution.interrupt();
    assertThat(EvmKillSwitch.isArmed()).isFalse();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void clearsTheFlagAndReleasesWhenAnInterruptedTaskFinishesOnItsOwn() {
    final InterruptibleExecution execution = new InterruptibleExecution();
    execution.run(
        () -> {
          // the interrupt lands while the task runs, but the task never polls
          execution.interrupt();
          assertThat(EvmKillSwitch.isArmed()).isTrue();
          assertThat(Thread.currentThread().isInterrupted()).isTrue();
        });

    assertThat(EvmKillSwitch.isArmed()).isFalse();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void clearsAnInterruptItDidNotDeliver() {
    final InterruptibleExecution execution = new InterruptibleExecution();
    // a Future.cancel(true) aimed at this task can land before the thread is registered, so a
    // flag still set when the task exits is cleared even when this execution never interrupted
    execution.run(() -> Thread.currentThread().interrupt());

    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void interruptArmsAgainAfterTheFirstArmWasWrittenOffAsStale() throws Exception {
    final InterruptibleExecution execution = new InterruptibleExecution();
    final AtomicBoolean stop = new AtomicBoolean();
    final CountDownLatch started = new CountDownLatch(1);
    final Thread worker =
        new Thread(
            () ->
                execution.run(
                    () -> {
                      started.countDown();
                      // sits "blocked outside the EVM", ignoring the interrupt
                      while (!stop.get()) {
                        Thread.onSpinWait();
                      }
                    }),
            "stale-rearm-worker");
    worker.start();
    try {
      // wait for the registration, so the interrupt kills instead of vetoing
      assertThat(started.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      execution.interrupt();
      assertThat(EvmKillSwitch.isArmed()).isTrue();

      // the safety net writes the arm off while the task stays stuck
      final long disarmDeadline = System.currentTimeMillis() + 10_000;
      while (EvmKillSwitch.isArmed() && System.currentTimeMillis() < disarmDeadline) {
        Thread.sleep(10);
      }
      assertThat(EvmKillSwitch.isArmed()).isFalse();

      // the kill is still wanted: a new interrupt arms a fresh period
      execution.interrupt();
      assertThat(EvmKillSwitch.isArmed()).isTrue();
    } finally {
      stop.set(true);
      worker.join(10_000);
    }
    assertThat(worker.isAlive()).isFalse();
    assertThat(EvmKillSwitch.isArmed()).isFalse(); // the exit released the re-arm
  }
}
