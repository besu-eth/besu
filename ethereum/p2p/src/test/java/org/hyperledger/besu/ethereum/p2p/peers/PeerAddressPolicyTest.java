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
package org.hyperledger.besu.ethereum.p2p.peers;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.ethereum.p2p.peers.PeerAddressPolicy.Scope;

import java.net.InetAddress;

import com.google.common.net.InetAddresses;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class PeerAddressPolicyTest {

  private static final String LOOPBACK = "127.0.0.1";
  private static final String PRIVATE = "10.1.2.3";
  private static final String PUBLIC = "93.184.216.34";

  @ParameterizedTest
  @ValueSource(
      strings = {
        // Link-local, including the metadata endpoint most clouds use
        "169.254.169.254",
        "169.254.0.1",
        "fe80::1",
        "febf::1",
        // Unspecified and multicast
        "0.0.0.0",
        "::",
        "224.0.0.1",
        // Metadata endpoints that are not link-local, so no scope rule would catch them
        "100.100.100.200",
        "fd00:ec2::254",
        "168.63.129.16"
      })
  void addressesThatAreNeverAPeer(final String address) {
    final InetAddress ip = InetAddresses.forString(address);
    assertThat(PeerAddressPolicy.scopeOf(ip)).isNull();
    assertThat(PeerAddressPolicy.isAllowedPeerAddress(ip)).isFalse();
    // No address it could be learned from makes it allowed
    for (final String from : new String[] {LOOPBACK, PRIVATE, PUBLIC}) {
      assertThat(PeerAddressPolicy.isAllowedFrom(ip, InetAddresses.forString(from))).isFalse();
    }
  }

  @ParameterizedTest
  @CsvSource({
    "127.0.0.1, LOOPBACK",
    "127.1.2.3, LOOPBACK",
    "::1, LOOPBACK",
    // RFC 1918
    "10.0.0.1, PRIVATE",
    "172.16.0.1, PRIVATE",
    "192.168.1.1, PRIVATE",
    // Carrier-grade NAT, which isSiteLocalAddress does not cover
    "100.64.0.1, PRIVATE",
    "100.127.255.255, PRIVATE",
    // IPv6 unique local, which isSiteLocalAddress does not cover
    "fc00::1, PRIVATE",
    "fd12:3456::1, PRIVATE",
    "93.184.216.34, PUBLIC",
    "8.8.8.8, PUBLIC",
    // Just outside carrier-grade NAT
    "100.63.255.255, PUBLIC",
    "100.128.0.1, PUBLIC",
    "2606:2800:220:1::1, PUBLIC"
  })
  void sortsAddressesIntoScopes(final String address, final Scope expected) {
    assertThat(PeerAddressPolicy.scopeOf(InetAddresses.forString(address))).isEqualTo(expected);
  }

  @Test
  void aPeerMayIntroduceAddressesNoMorePrivateThanItself() {
    // From loopback: anything, so a local test network works with no configuration
    assertAllowedFrom(LOOPBACK, LOOPBACK, PRIVATE, PUBLIC);
    // From a private address: private and public, so a private network works, but not loopback
    assertAllowedFrom(PRIVATE, PRIVATE, PUBLIC);
    assertRejectedFrom(PRIVATE, LOOPBACK);
    // From the public internet: only public. This is the case that mattered.
    assertAllowedFrom(PUBLIC, PUBLIC);
    assertRejectedFrom(PUBLIC, LOOPBACK, PRIVATE);
  }

  @Test
  void anAddressThatIsNeverAPeerIntroducesOnlyPublicAddresses() {
    final InetAddress linkLocal = InetAddresses.forString("169.254.169.254");
    assertThat(PeerAddressPolicy.isAllowedFrom(InetAddresses.forString(PUBLIC), linkLocal))
        .isTrue();
    assertThat(PeerAddressPolicy.isAllowedFrom(InetAddresses.forString(PRIVATE), linkLocal))
        .isFalse();
    assertThat(PeerAddressPolicy.isAllowedFrom(InetAddresses.forString(LOOPBACK), linkLocal))
        .isFalse();
  }

  @Test
  void ipv4MappedAddressesAreSortedAsTheIpv4AddressTheyMapTo() {
    // ::ffff:127.0.0.1 arrives as an Inet6Address that no JDK check recognises, yet a dual-stack
    // socket dials 127.0.0.1
    final InetAddress mappedLoopback = InetAddresses.forString("::ffff:127.0.0.1");
    assertThat(PeerAddressPolicy.scopeOf(mappedLoopback)).isEqualTo(Scope.LOOPBACK);
    assertThat(PeerAddressPolicy.isAllowedFrom(mappedLoopback, InetAddresses.forString(PUBLIC)))
        .isFalse();

    final InetAddress mappedLinkLocal = InetAddresses.forString("::ffff:169.254.169.254");
    assertThat(PeerAddressPolicy.scopeOf(mappedLinkLocal)).isNull();

    // The sender side too, so a mapped loopback sender is not mistaken for a public one
    assertThat(PeerAddressPolicy.isAllowedFrom(InetAddresses.forString(LOOPBACK), mappedLoopback))
        .isTrue();
  }

  private static void assertAllowedFrom(final String from, final String... addresses) {
    for (final String address : addresses) {
      assertThat(
              PeerAddressPolicy.isAllowedFrom(
                  InetAddresses.forString(address), InetAddresses.forString(from)))
          .describedAs("%s learned from %s", address, from)
          .isTrue();
    }
  }

  private static void assertRejectedFrom(final String from, final String... addresses) {
    for (final String address : addresses) {
      assertThat(
              PeerAddressPolicy.isAllowedFrom(
                  InetAddresses.forString(address), InetAddresses.forString(from)))
          .describedAs("%s learned from %s", address, from)
          .isFalse();
    }
  }
}
