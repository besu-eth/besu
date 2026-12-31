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

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Set;

import com.google.common.net.InetAddresses;

/**
 * Decides whether a peer address learned at runtime, rather than configured by the operator, may be
 * used.
 *
 * <p>Addresses are sorted into {@link Scope}s, and an address is accepted only when it is at least
 * as reachable as the address it was learned from: a peer may introduce us to addresses no more
 * private than itself. A node on the public internet has no business telling us about a peer on
 * 127.0.0.1 or 10.0.0.0/8, while another process on this machine may tell us about anything.
 *
 * <p>This needs no configuration. A node on a public address accepts only public peers; a node on a
 * private network keeps working, because its peers reach it from private addresses; and a local
 * test network keeps working, because its peers reach it over loopback.
 *
 * <p>Some addresses are never allowed, whatever they were learned from: link-local addresses
 * (169.254.0.0/16, fe80::/10), the unspecified address, multicast, and the cloud instance metadata
 * endpoints, which are the addresses worth steering a connection at in the first place.
 *
 * <p>An IPv4-mapped IPv6 address, such as ::ffff:127.0.0.1, is sorted as the IPv4 address it maps
 * to: it arrives as an Inet6Address that none of the JDK checks recognise, yet a dual-stack socket
 * dials the IPv4 address.
 */
public final class PeerAddressPolicy {

  /**
   * How reachable an address is, from least to most. An address may only be learned from one of the
   * same or a narrower scope.
   */
  public enum Scope {
    /** Points at this machine: 127.0.0.0/8, ::1. */
    LOOPBACK,
    /** Reachable only within a private network: RFC 1918, fc00::/7, 100.64.0.0/10. */
    PRIVATE,
    /** Reachable from anywhere. */
    PUBLIC
  }

  /**
   * Addresses that are never a peer, and that a request can be steered at to reach a cloud
   * provider's instance metadata. The link-local ones (such as 169.254.169.254, used by AWS, GCP,
   * Azure, DigitalOcean and Oracle) are already covered by the link-local check; these are the ones
   * that are not.
   */
  private static final Set<InetAddress> METADATA_ADDRESSES =
      Set.of(
          // Alibaba Cloud, inside 100.64.0.0/10 and so otherwise PRIVATE
          InetAddresses.forString("100.100.100.200"),
          // AWS IMDS over IPv6, inside fd00::/8 and so otherwise PRIVATE
          InetAddresses.forString("fd00:ec2::254"),
          // Azure WireServer, inside a public range and so otherwise PUBLIC
          InetAddresses.forString("168.63.129.16"));

  private PeerAddressPolicy() {}

  /**
   * Whether a peer address learned from another address may be used.
   *
   * @param address the address the peer would be contacted at
   * @param learnedFrom the address it was learned from, e.g. the peer that sent the record
   * @return true if the address may be used
   */
  public static boolean isAllowedFrom(final InetAddress address, final InetAddress learnedFrom) {
    final Scope scope = scopeOf(address);
    if (scope == null) {
      // Never allowed, so there is no address it could be learned from
      return false;
    }
    // An address that is never allowed may still be the one we learned from, e.g. a packet whose
    // source is link-local. Nothing is trusted to it, so it counts as the widest scope, which
    // introduces the least.
    final Scope from = scopeOf(learnedFrom);
    return scope.compareTo(from == null ? Scope.PUBLIC : from) >= 0;
  }

  /**
   * How reachable an address is, or null if it is one that is never allowed. As the address
   * something was learned from, a never-allowed address counts as PUBLIC, which introduces the
   * least.
   *
   * @param address the address
   * @return the scope, or null if the address is never allowed
   */
  public static Scope scopeOf(final InetAddress address) {
    final InetAddress checked = withoutIpv4Mapping(null, address);
    if (checked.isLinkLocalAddress()
        || checked.isAnyLocalAddress()
        || checked.isMulticastAddress()
        || METADATA_ADDRESSES.contains(checked)) {
      return null;
    }
    if (checked.isLoopbackAddress()) {
      return Scope.LOOPBACK;
    }
    return isPrivate(checked) ? Scope.PRIVATE : Scope.PUBLIC;
  }

  /**
   * Whether an address is reachable only within a private network. Covers what {@link
   * InetAddress#isSiteLocalAddress()} does not: IPv6 unique local addresses (fc00::/7), which it
   * does not recognise, and carrier-grade NAT (100.64.0.0/10).
   */
  private static boolean isPrivate(final InetAddress address) {
    if (address.isSiteLocalAddress()) {
      return true;
    }
    final byte[] bytes = address.getAddress();
    if (address instanceof Inet6Address) {
      // fc00::/7
      return (bytes[0] & 0xfe) == 0xfc;
    }
    // 100.64.0.0/10
    return (bytes[0] & 0xff) == 100 && (bytes[1] & 0xc0) == 64;
  }

  /**
   * Whether an address is one that is never allowed, whatever it was learned from. Used where there
   * is nothing to compare against, such as a peer that is about to be dialled and whose record
   * already passed the scope check when it was learned.
   *
   * @param address the address
   * @return true if the address may be used
   */
  public static boolean isAllowedPeerAddress(final InetAddress address) {
    return scopeOf(address) != null;
  }

  /**
   * Returns an IPv4-mapped IPv6 address, such as ::ffff:127.0.0.1, as the IPv4 address it maps to.
   * Such an address can arrive as an Inet6Address that none of the JDK address checks recognize,
   * yet a dual-stack socket dials the IPv4 address. Any other address is returned unchanged.
   *
   * @param hostname the hostname to keep on the converted address, or null
   * @param address the address
   * @return the address without IPv4 mapping
   */
  public static InetAddress withoutIpv4Mapping(final String hostname, final InetAddress address) {
    if (!(address instanceof Inet6Address)) {
      return address;
    }
    final InetAddress converted;
    try {
      converted = InetAddress.getByAddress(hostname, address.getAddress());
    } catch (final UnknownHostException e) {
      // Not reachable: a 16-byte address is always a legal length
      return address;
    }
    return converted instanceof Inet4Address ? converted : address;
  }
}
