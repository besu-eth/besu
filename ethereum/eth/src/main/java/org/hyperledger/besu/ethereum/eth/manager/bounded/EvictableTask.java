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

/**
 * A task that must be notified when a {@link BoundedQueue} evicts it before execution, so any
 * resource accounted for at submission time (e.g. a per-peer in-flight slot) can be released.
 */
public interface EvictableTask {

  /** Called exactly once if the task is evicted from the queue without being run. */
  void onEvicted();
}
