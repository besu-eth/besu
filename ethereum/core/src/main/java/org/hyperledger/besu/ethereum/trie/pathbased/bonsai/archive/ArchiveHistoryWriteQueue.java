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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Runs history writes on a pool. Once {@link #MAX_QUEUED} wait, the caller runs the next one
 * itself, so history keeps up with import.
 */
public class ArchiveHistoryWriteQueue {
  /** The most writes queued on or running in the pool at once. */
  public static final int MAX_QUEUED = 16;

  private final ExecutorService writers;
  // counted here, as a pool that drops a full queue's task would lose a write
  private final Semaphore queued = new Semaphore(MAX_QUEUED);

  /**
   * Creates the queue.
   *
   * @param writers the pool, shut down on {@link #shutdown}. It must hold {@link #MAX_QUEUED} tasks
   *     without dropping any.
   */
  public ArchiveHistoryWriteQueue(final ExecutorService writers) {
    this.writers = writers;
  }

  /**
   * Runs a write on the pool, or on this thread if the pool is full or rejects it.
   *
   * @param write the write
   */
  public void execute(final Runnable write) {
    if (!queued.tryAcquire()) {
      write.run();
      return;
    }
    try {
      writers.execute(
          () -> {
            try {
              write.run();
            } finally {
              queued.release();
            }
          });
    } catch (final RejectedExecutionException e) {
      queued.release();
      write.run();
    }
  }

  /** Waits until no write is queued on or running in the pool. */
  public void drain() {
    queued.acquireUninterruptibly(MAX_QUEUED);
    queued.release(MAX_QUEUED);
  }

  /**
   * Waits for a bounded time until no write is queued on or running in the pool.
   *
   * @param timeout how long to wait
   * @return true if none is left; false on a timeout or interrupt
   */
  public boolean drain(final Duration timeout) {
    try {
      if (!queued.tryAcquire(MAX_QUEUED, timeout.toNanos(), TimeUnit.NANOSECONDS)) {
        return false;
      }
      queued.release(MAX_QUEUED);
      return true;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** Lets the queued writes finish and takes no more. */
  public void shutdown() {
    writers.shutdown();
  }
}
