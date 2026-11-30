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
package org.hyperledger.besu.services;

import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Collects the sub-protocols registered by plugins. */
public class SubProtocolServiceImpl implements SubProtocolService {

  private final List<SubProtocolDefinition> subProtocols = new ArrayList<>();

  /** Default constructor. */
  public SubProtocolServiceImpl() {}

  @Override
  public void registerSubProtocol(final SubProtocolDefinition subProtocol) {
    subProtocols.add(subProtocol);
  }

  /**
   * Returns the registered sub-protocols.
   *
   * @return a read-only view of the sub-protocols, in registration order
   */
  public List<SubProtocolDefinition> getSubProtocols() {
    return Collections.unmodifiableList(subProtocols);
  }
}
