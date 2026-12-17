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
package org.hyperledger.besu.ethereum.p2p.rlpx;

import static com.google.common.base.Preconditions.checkState;

import org.hyperledger.besu.cryptoservices.NodeKeyUtils;
import org.hyperledger.besu.ethereum.p2p.config.RlpxConfiguration;
import org.hyperledger.besu.ethereum.p2p.peers.MutableLocalNode;
import org.hyperledger.besu.ethereum.p2p.peers.PeerTestHelper;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.MockConnectionInitializer;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnectionEvents;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.stream.Stream;

/** A started {@link RlpxAgent} with one peer slot, whose DiscV4 dial cap is already full. */
public final class RlpxAgentAtDiscV4DialCap {

  private RlpxAgentAtDiscV4DialCap() {}

  /**
   * Creates the agent and fills its only DiscV4 dial slot with a handshake that never finishes, so
   * every further {@link ConnectSource#DISCV4} dial to a new peer is refused.
   *
   * @return the started agent
   */
  public static RlpxAgent create() {
    final NoOpMetricsSystem metricsSystem = new NoOpMetricsSystem();
    final MockConnectionInitializer connectionInitializer =
        new MockConnectionInitializer(new PeerConnectionEvents(metricsSystem));
    connectionInitializer.setAutocompleteConnections(false);
    final MutableLocalNode localNode = PeerTestHelper.createMutableLocalNode();
    final RlpxAgent agent =
        RlpxAgent.builder()
            .nodeKey(NodeKeyUtils.generate())
            .localNode(localNode)
            .config(RlpxConfiguration.create())
            .peerPrivileges(peerId -> false)
            .peerPermissions(PeerPermissions.noop())
            .metricsSystem(metricsSystem)
            .connectionInitializer(connectionInitializer)
            .allConnectionsSupplier(Stream::empty)
            .allActiveConnectionsSupplier(Stream::empty)
            .maxPeers(1)
            .build();
    agent.start();
    localNode.setEnode(PeerTestHelper.enode());
    agent.connect(PeerTestHelper.createPeer(), ConnectSource.DISCV4);
    checkState(agent.getPendingDiscV4ConnectionCount() == 1, "the DiscV4 dial cap is not full");
    return agent;
  }
}
