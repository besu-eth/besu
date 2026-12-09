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

import java.util.function.Supplier;

/**
 * One cancellable unit of EVM work: records the thread running it so {@link #interrupt()} can stop
 * it through the {@link EvmKillSwitch}, pairing each scoped arm with its release.
 *
 * <p>{@link #run} registers the calling thread for the duration of the task. {@code interrupt} arms
 * the kill switch with a scoped arm, once however often it is called, and interrupts the registered
 * thread, so the task stops at the EVM's next poll. When the task exits, {@code run} releases the
 * arm and clears a leftover interrupt flag, so neither can leak into unrelated work scheduled next
 * on the same pool thread. All transitions happen under this object's lock, which makes interrupt
 * delivery race-free: an interrupt can only land while the task is running.
 *
 * <p>An instance belongs to one task; {@code interrupt} is safe from any thread. An interrupt
 * arriving before the task has registered its thread vetoes it instead: {@code run} throws {@link
 * EvmInterruptedException} without executing the task. Without the veto that interrupt would be
 * lost and the task would run in full, because a caller cancelling through a {@code
 * CompletableFuture} has no other interrupt aimed at the task — unlike {@code FutureTask}, {@code
 * CompletableFuture.cancel(true)} never interrupts its runner.
 */
public final class InterruptibleExecution {

  // All guarded by this.
  private Thread thread;
  private boolean interrupted;
  private boolean interruptedBeforeRun;
  private long killToken;

  /** Creates an InterruptibleExecution. */
  public InterruptibleExecution() {}

  /**
   * Runs the task with the current thread registered for {@link #interrupt()}.
   *
   * @param task the work that the EVM kill switch may stop
   * @param <T> the type of the task's result
   * @return the task's result
   * @throws EvmInterruptedException when {@code interrupt} arrived before this call: the task was
   *     already cancelled, so it is not executed at all
   */
  public <T> T run(final Supplier<T> task) {
    synchronized (this) {
      if (interruptedBeforeRun) {
        // the cancellation that vetoed this task may also have interrupted its thread, through
        // FutureTask.cancel(true): clear the flag here too, as the finally below is not reached
        Thread.interrupted();
        throw new EvmInterruptedException("EVM execution cancelled before it started");
      }
      thread = Thread.currentThread();
    }
    try {
      return task.get();
    } finally {
      synchronized (this) {
        thread = null;
        // clear a leftover interrupt unconditionally, so it cannot leak into an unrelated task
        // scheduled next on this pool thread: every caller pairs interrupt() with
        // Future.cancel(true), whose interrupt is also aimed at this task but can land before the
        // thread is registered, leaving this.interrupted false
        Thread.interrupted();
        if (interrupted) {
          interrupted = false;
          EvmKillSwitch.release(killToken);
        }
      }
    }
  }

  /**
   * Runs the task with the current thread registered for {@link #interrupt()}.
   *
   * @param task the work that the EVM kill switch may stop
   */
  public void run(final Runnable task) {
    run(
        () -> {
          task.run();
          return null;
        });
  }

  /**
   * Interrupts the thread of the running task, so the EVM kill switch stops it at its next poll;
   * the kill switch stays armed until the task exits. Called before the task has registered its
   * thread, it vetoes the task instead, making {@link #run} throw without executing it.
   */
  public synchronized void interrupt() {
    if (thread == null) {
      // no kill switch arm: there is nothing running to stop, and if the task was never going
      // to start (its future won the cancellation race) no release would come either
      interruptedBeforeRun = true;
      return;
    }
    if (!interrupted || !EvmKillSwitch.isLive(killToken)) {
      // arm on the first interrupt, and arm again when the earlier arm was written off as
      // stale while the task sat blocked outside the EVM: the kill is still wanted, so it is
      // worth another armed period
      interrupted = true;
      killToken = EvmKillSwitch.armScoped();
    }
    thread.interrupt();
  }
}
