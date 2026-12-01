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
package org.hyperledger.besu.plugin.services.p2p;

import org.hyperledger.besu.plugin.RegistrationService;
import org.hyperledger.besu.plugin.Unstable;

/**
 * Lets plugins add their own RLPx sub-protocols. A plugin receives their messages through {@link
 * PeerEventService} and sends them through {@link P2PService}. A sub-protocol runs on top of eth: a
 * peer that negotiates it without eth is disconnected.
 */
@Unstable
public interface SubProtocolService extends RegistrationService {

  /**
   * Registers a sub-protocol to advertise to peers.
   *
   * @param subProtocol the sub-protocol to add
   * @throws org.hyperledger.besu.plugin.RegistrationClosedException if called after registration
   *     has closed
   * @throws IllegalStateException if another plugin already registered that name, compared ignoring
   *     case
   */
  void registerSubProtocol(SubProtocolDefinition subProtocol);
}
