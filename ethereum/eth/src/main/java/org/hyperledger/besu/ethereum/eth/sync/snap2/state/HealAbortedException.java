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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import java.util.Optional;

import com.google.common.base.Throwables;

/**
 * A heal ended before applying anything, as when peers stopped serving the nodes of its pivot: the
 * state stays at the current pivot, and a heal to a newer one can follow.
 */
public final class HealAbortedException extends RuntimeException {

  public HealAbortedException(final String message) {
    super(message, null, false, false);
  }

  /** Returns the abort in the causes of an error, if any. */
  public static Optional<HealAbortedException> in(final Throwable error) {
    return Throwables.getCausalChain(error).stream()
        .filter(HealAbortedException.class::isInstance)
        .map(HealAbortedException.class::cast)
        .findFirst();
  }
}
