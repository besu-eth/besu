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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import org.junit.jupiter.api.Test;

public class InFlightTaskLimiterTest {

  private static final int CAP = 2;

  private final InFlightTaskLimiter<String> limiter = new InFlightTaskLimiter<>(CAP, 0);
  private final QueueingExecutor executor = new QueueingExecutor();

  @Test
  public void enforcesCapPerKeyIndependently() {
    for (int i = 0; i < CAP; i++) {
      assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
    }
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isFalse();
    assertThat(limiter.trySubmit("b", () -> {}, executor)).isTrue();
  }

  @Test
  public void releasesSlotWhenTaskCompletes() {
    for (int i = 0; i < CAP; i++) {
      assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
    }
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isFalse();

    executor.runAll();

    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
  }

  @Test
  public void releasesSlotWhenTaskThrows() {
    final Runnable failingTask =
        () -> {
          throw new RuntimeException("whoops");
        };
    for (int i = 0; i < CAP; i++) {
      assertThat(limiter.trySubmit("a", failingTask, executor)).isTrue();
    }
    assertThatThrownBy(executor::runAll).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(executor::runAll).isInstanceOf(RuntimeException.class);

    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
  }

  @Test
  public void releasesSlotWhenTaskIsEvicted() {
    for (int i = 0; i < CAP; i++) {
      assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
    }
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isFalse();

    ((EvictableTask) executor.tasks.poll()).onEvicted();

    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
  }

  @Test
  public void releasesSlotOnlyOnceWhenAnInlineExecutorRunsAThrowingTask() {
    // first task is queued and keeps holding its slot
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();

    // an executor that runs the task inline: run() releases the slot, and the exception also
    // reaches trySubmit, which must not release it a second time
    final Executor inlineExecutor = Runnable::run;
    assertThatThrownBy(
            () ->
                limiter.trySubmit(
                    "a",
                    () -> {
                      throw new RuntimeException("whoops");
                    },
                    inlineExecutor))
        .isInstanceOf(RuntimeException.class);

    // exactly one slot is free under a cap of 2; a double release would free two
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
    assertThat(limiter.trySubmit("a", () -> {}, executor)).isFalse();
  }

  @Test
  public void doesNotEnforceCapWhileTotalInFlightIsBelowSoftThreshold() {
    final int threshold = 5;
    final InFlightTaskLimiter<String> burstLimiter = new InFlightTaskLimiter<>(CAP, threshold);

    // a single key may burst past its cap while the total in flight is below the threshold
    for (int i = 0; i < threshold; i++) {
      assertThat(burstLimiter.trySubmit("a", () -> {}, executor)).isTrue();
    }

    // at the threshold the cap kicks in: the bursting key is over it and gets rejected, while a
    // key below the cap is still accepted
    assertThat(burstLimiter.trySubmit("a", () -> {}, executor)).isFalse();
    assertThat(burstLimiter.trySubmit("b", () -> {}, executor)).isTrue();
    assertThat(burstLimiter.trySubmit("b", () -> {}, executor)).isTrue();
    assertThat(burstLimiter.trySubmit("b", () -> {}, executor)).isFalse();
  }

  @Test
  public void resumesAbsorbingBurstsWhenTotalInFlightDrainsBelowSoftThreshold() {
    final int threshold = 3;
    final InFlightTaskLimiter<String> burstLimiter = new InFlightTaskLimiter<>(CAP, threshold);

    for (int i = 0; i < threshold; i++) {
      assertThat(burstLimiter.trySubmit("a", () -> {}, executor)).isTrue();
    }
    assertThat(burstLimiter.trySubmit("a", () -> {}, executor)).isFalse();

    executor.runAll();

    for (int i = 0; i < threshold; i++) {
      assertThat(burstLimiter.trySubmit("a", () -> {}, executor)).isTrue();
    }
  }

  @Test
  public void refusesEverySubmissionWhileTotalInFlightIsAtTheHardCeiling() {
    final int ceiling = 3;
    final InFlightTaskLimiter<String> cappedLimiter = new InFlightTaskLimiter<>(CAP, 0, ceiling);

    // distinct keys, each below the per-key cap: only the ceiling can refuse them
    assertThat(cappedLimiter.trySubmit("a", () -> {}, executor)).isTrue();
    assertThat(cappedLimiter.trySubmit("b", () -> {}, executor)).isTrue();
    assertThat(cappedLimiter.trySubmit("c", () -> {}, executor)).isTrue();
    assertThat(cappedLimiter.trySubmit("d", () -> {}, executor)).isFalse();
    assertThat(cappedLimiter.trySubmit("a", () -> {}, executor)).isFalse();

    executor.runAll();

    assertThat(cappedLimiter.trySubmit("d", () -> {}, executor)).isTrue();
  }

  @Test
  public void refusedSubmissionAtTheHardCeilingDoesNotLeakATotalSlot() {
    final int ceiling = 2;
    final InFlightTaskLimiter<String> cappedLimiter = new InFlightTaskLimiter<>(CAP, 0, ceiling);

    assertThat(cappedLimiter.trySubmit("a", () -> {}, executor)).isTrue();
    assertThat(cappedLimiter.trySubmit("b", () -> {}, executor)).isTrue();
    // repeated refusals at the ceiling must not consume total slots
    for (int i = 0; i < 10; i++) {
      assertThat(cappedLimiter.trySubmit("c", () -> {}, executor)).isFalse();
    }

    executor.runAll();

    assertThat(cappedLimiter.trySubmit("c", () -> {}, executor)).isTrue();
    assertThat(cappedLimiter.trySubmit("d", () -> {}, executor)).isTrue();
  }

  @Test
  public void rejectsNonPositiveCapAndNegativeThresholdAndNonPositiveCeiling() {
    assertThatThrownBy(() -> new InFlightTaskLimiter<String>(0, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new InFlightTaskLimiter<String>(1, -1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new InFlightTaskLimiter<String>(1, 0, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new InFlightTaskLimiter<String>(1, 5, 5))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void releasesSlotWhenExecutorRejectsTask() {
    final Executor rejectingExecutor =
        task -> {
          throw new RejectedExecutionException();
        };
    for (int i = 0; i < CAP; i++) {
      assertThatThrownBy(() -> limiter.trySubmit("a", () -> {}, rejectingExecutor))
          .isInstanceOf(RejectedExecutionException.class);
    }

    assertThat(limiter.trySubmit("a", () -> {}, executor)).isTrue();
  }

  private static final class QueueingExecutor implements Executor {
    private final Queue<Runnable> tasks = new ArrayDeque<>();

    @Override
    public void execute(final Runnable task) {
      tasks.add(task);
    }

    private void runAll() {
      Runnable task;
      while ((task = tasks.poll()) != null) {
        task.run();
      }
    }
  }
}
