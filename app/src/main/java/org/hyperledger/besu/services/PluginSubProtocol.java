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

import org.hyperledger.besu.ethereum.p2p.rlpx.wire.SubProtocol;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

/** Exposes a plugin sub-protocol to the RLPx layer. */
public class PluginSubProtocol implements SubProtocol {

  private final SubProtocolDefinition definition;

  /**
   * Creates the sub-protocol.
   *
   * @param definition the sub-protocol registered by the plugin
   */
  public PluginSubProtocol(final SubProtocolDefinition definition) {
    this.definition = definition;
  }

  @Override
  public String getName() {
    return definition.getName();
  }

  @Override
  public int messageSpace(final int protocolVersion) {
    return definition.messageSpace(protocolVersion);
  }

  @Override
  public boolean isValidMessageCode(final int protocolVersion, final int code) {
    return definition.isValidMessageCode(protocolVersion, code);
  }

  @Override
  public String messageName(final int protocolVersion, final int code) {
    return definition.messageName(protocolVersion, code);
  }
}
