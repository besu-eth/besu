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
package org.hyperledger.besu.plugin.services;

/**
 * A subscription whose events are delivered asynchronously through the queue of an {@link
 * OrderingGroup}.
 */
public interface AsyncSubscription extends Subscription {

  /**
   * The ordering group that delivers the events of this subscription. Pass it when subscribing
   * another listener to receive the events of both listeners in order.
   *
   * @return the ordering group of this subscription
   */
  OrderingGroup orderingGroup();
}
