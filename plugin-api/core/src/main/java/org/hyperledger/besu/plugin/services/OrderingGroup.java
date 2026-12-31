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
 * A group of subscriptions whose events are delivered one at a time, through one queue, in the
 * order Besu notifies them.
 *
 * <p>Implemented by Besu only: ordering groups implemented by plugins are rejected. Plugins don't
 * create groups: Besu creates a new group, with the next sequential id, for each listener
 * subscribed without one, and returns it from {@link AsyncSubscription#orderingGroup()}. To receive
 * the events of another listener in order with those of the first one, pass that group when
 * subscribing the other listener. The group can be joined while at least one of its subscriptions
 * is open. A slow listener delays the events of all the listeners of its group.
 *
 * <p>Ordering groups are currently available for the transaction pool events only.
 */
public interface OrderingGroup {

  /**
   * The sequential id of the group, unique within the Besu instance.
   *
   * @return the id of the group
   */
  long id();
}
