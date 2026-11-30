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

import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.p2p.network.ProtocolManager;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Message;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

import java.util.List;

/**
 * Advertises the versions of a plugin sub-protocol and drops peers that do not also speak eth. The
 * plugin handles its messages and peer events through {@link
 * org.hyperledger.besu.plugin.services.p2p.P2PService}.
 */
public class PluginProtocolManager implements ProtocolManager {

  private final String name;
  private final List<Capability> capabilities;

  /**
   * Creates the protocol manager.
   *
   * @param definition the sub-protocol registered by the plugin
   */
  public PluginProtocolManager(final SubProtocolDefinition definition) {
    this.name = definition.getName();
    this.capabilities =
        definition.getVersions().stream().map(version -> Capability.create(name, version)).toList();
  }

  @Override
  public String getSupportedProtocol() {
    return name;
  }

  @Override
  public List<Capability> getSupportedCapabilities() {
    return capabilities;
  }

  @Override
  public void stop() {}

  @Override
  public void awaitStop() {}

  @Override
  public void processMessage(final Capability cap, final Message message) {}

  @Override
  public void handleNewConnection(final PeerConnection peerConnection) {
    // without eth, the peer would escape the eth handshake timeout and --max-peers
    if (peerConnection.capability(EthProtocol.NAME) == null) {
      peerConnection.disconnect(DisconnectReason.USELESS_PEER);
    }
  }

  @Override
  public void handleDisconnect(
      final PeerConnection peerConnection,
      final DisconnectReason disconnectReason,
      final boolean initiatedByPeer) {}

  @Override
  public int getHighestProtocolVersion() {
    return capabilities.stream().mapToInt(Capability::getVersion).max().orElse(0);
  }
}
