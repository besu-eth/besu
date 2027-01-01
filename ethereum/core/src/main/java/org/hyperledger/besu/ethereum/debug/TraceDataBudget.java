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
package org.hyperledger.besu.ethereum.debug;

/**
 * Bounds the call data, return data and memory that a tracer copies and keeps.
 *
 * <p>A transaction can pass the same large memory region as call data to many cheap calls, so the
 * bytes a tracer keeps are not bounded by gas. A tracer charges each buffer it keeps here and stops
 * recording once the budget is exceeded. Once exceeded, the budget stays exceeded.
 */
public final class TraceDataBudget {

  /** The default budget: 256 MiB of kept data per tracer. */
  public static final long DEFAULT_MAX_BYTES = 256L * 1024 * 1024;

  private final long maxBytes;
  private long usedBytes;
  private boolean exceeded;

  /** Creates a budget of {@link #DEFAULT_MAX_BYTES}. */
  public TraceDataBudget() {
    this(DEFAULT_MAX_BYTES);
  }

  /**
   * Creates a budget.
   *
   * @param maxBytes the number of bytes the tracer may keep
   */
  public TraceDataBudget(final long maxBytes) {
    this.maxBytes = maxBytes;
  }

  /**
   * Charges bytes that the tracer is about to keep.
   *
   * @param bytes the number of bytes
   * @return whether the tracer may keep them; false once the budget is exceeded
   */
  public boolean charge(final long bytes) {
    if (exceeded) {
      return false;
    }
    if (bytes > maxBytes - usedBytes) {
      exceeded = true;
      return false;
    }
    usedBytes += bytes;
    return true;
  }

  /**
   * Whether a charge has been refused.
   *
   * @return true once the budget is exceeded
   */
  public boolean isExceeded() {
    return exceeded;
  }

  /**
   * The number of bytes the budget allows.
   *
   * @return the maximum number of bytes
   */
  public long getMaxBytes() {
    return maxBytes;
  }
}
