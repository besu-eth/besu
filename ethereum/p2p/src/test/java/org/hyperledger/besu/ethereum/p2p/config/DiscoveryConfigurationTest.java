/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.p2p.config;

import static org.assertj.core.api.Java6Assertions.assertThat;
import static org.assertj.core.api.Java6Assertions.assertThatThrownBy;

import org.hyperledger.besu.ethereum.p2p.peers.EnodeURLImpl;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;

import java.net.InetAddress;
import java.util.Collections;

import com.google.common.net.InetAddresses;
import org.junit.jupiter.api.Test;

public class DiscoveryConfigurationTest {

  @Test
  public void setEnodeBootnodes_withDiscoveryDisabled() {
    final EnodeURLImpl invalidBootnode =
        EnodeURLImpl.builder()
            .nodeId(Peer.randomId())
            .ipAddress("127.0.0.1")
            .listeningPort(30303)
            .disableDiscovery()
            .build();

    DiscoveryConfiguration config = DiscoveryConfiguration.create();

    assertThatThrownBy(() -> config.setEnodeBootnodes(Collections.singletonList(invalidBootnode)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid bootnodes")
        .hasMessageContaining("Bootnodes must have discovery enabled");
  }

  @Test
  public void setEnodeBootnodes_withListeningDisabled() {
    final EnodeURLImpl invalidBootnode =
        EnodeURLImpl.builder()
            .nodeId(Peer.randomId())
            .ipAddress("127.0.0.1")
            .discoveryAndListeningPorts(0)
            .build();

    DiscoveryConfiguration config = DiscoveryConfiguration.create();

    assertThatThrownBy(() -> config.setEnodeBootnodes(Collections.singletonList(invalidBootnode)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid bootnodes")
        .hasMessageContaining("Bootnodes must have discovery enabled");
  }

  @Test
  public void setEnodeBootnodes_withNull_normalizesToEmptyList() {
    final DiscoveryConfiguration config = DiscoveryConfiguration.create();

    config.setEnodeBootnodes(null);

    assertThat(config.getEnodeBootnodes()).isEmpty();
    assertThat(config.getBootnodeIdentifiers()).isEmpty();
  }

  @Test
  public void setEnrBootnodes_withNull_normalizesToEmptyList() {
    final DiscoveryConfiguration config = DiscoveryConfiguration.create();

    config.setEnrBootnodes(null);

    assertThat(config.getEnrBootnodes()).isEmpty();
    assertThat(config.getBootnodeIdentifiers()).isEmpty();
  }

  @Test
  public void isDiscoveredPeerAddressAllowed_measuresAgainstTheAddressItCameFrom() {
    final DiscoveryConfiguration config = DiscoveryConfiguration.create();

    // From the public internet: only public addresses
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("203.0.113.7"), ip("198.51.100.1")))
        .isTrue();
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("10.0.0.1"), ip("198.51.100.1"))).isFalse();
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("127.0.0.1"), ip("198.51.100.1")))
        .isFalse();

    // From a private address: private and public, but not loopback
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("10.0.0.1"), ip("10.0.0.2"))).isTrue();
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("127.0.0.1"), ip("10.0.0.2"))).isFalse();

    // From loopback: anything, so a local test network needs no configuration
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("127.0.0.1"), ip("127.0.0.1"))).isTrue();

    // Never a peer, whatever it came from
    assertThat(config.isDiscoveredPeerAddressAllowed(ip("169.254.169.254"), ip("127.0.0.1")))
        .isFalse();
  }

  @Test
  public void isDiscoveredPeerAddressAllowedForLocalNode_usesTheAdvertisedAddress() {
    final DiscoveryConfiguration onPublicInternet =
        DiscoveryConfiguration.create().setAdvertisedHost("203.0.113.7");

    assertThat(onPublicInternet.isDiscoveredPeerAddressAllowedForLocalNode(ip("198.51.100.1")))
        .isTrue();
    assertThat(onPublicInternet.isDiscoveredPeerAddressAllowedForLocalNode(ip("10.0.0.1")))
        .isFalse();
    assertThat(onPublicInternet.isDiscoveredPeerAddressAllowedForLocalNode(ip("127.0.0.1")))
        .isFalse();

    final DiscoveryConfiguration onPrivateNetwork =
        DiscoveryConfiguration.create().setAdvertisedHost("10.0.0.2");

    assertThat(onPrivateNetwork.isDiscoveredPeerAddressAllowedForLocalNode(ip("10.0.0.1")))
        .isTrue();
    assertThat(onPrivateNetwork.isDiscoveredPeerAddressAllowedForLocalNode(ip("127.0.0.1")))
        .isFalse();

    // The default advertised host is loopback, as on a local test network
    assertThat(
            DiscoveryConfiguration.create()
                .isDiscoveredPeerAddressAllowedForLocalNode(ip("127.0.0.1")))
        .isTrue();
  }

  private static InetAddress ip(final String address) {
    return InetAddresses.forString(address);
  }
}
