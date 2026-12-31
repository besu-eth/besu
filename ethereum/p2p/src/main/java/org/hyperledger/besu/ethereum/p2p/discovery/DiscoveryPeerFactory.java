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
package org.hyperledger.besu.ethereum.p2p.discovery;

import org.hyperledger.besu.ethereum.p2p.discovery.discv4.internal.DiscoveryPeerV4;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.EthereumNodeRecord;
import org.hyperledger.besu.ethereum.p2p.peers.EnodeURLImpl;

import java.util.Optional;

import org.ethereum.beacon.discovery.schema.EnrField;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DiscoveryPeerFactory {
  private static final Logger LOG = LoggerFactory.getLogger(DiscoveryPeerFactory.class);

  private DiscoveryPeerFactory() {
    // utility class
  }

  public static DiscoveryPeer fromEnode(final EnodeURLImpl enode) {
    return DiscoveryPeerV4.fromEnode(enode);
  }

  public static DiscoveryPeer fromNodeRecord(
      final NodeRecord nodeRecord, final boolean preferIpv6Outbound) {
    EthereumNodeRecord enr = EthereumNodeRecord.fromNodeRecord(nodeRecord);
    return fromEthereumNodeRecord(enr, preferIpv6Outbound);
  }

  /**
   * Converts a NodeRecord to a DiscoveryPeer, or returns empty if it cannot be converted, so a
   * caller walking many records can skip one without losing the rest. Routine on DiscV5, which
   * keeps records with no IP address in its table; also covers a missing or malformed key.
   *
   * @param nodeRecord the NodeRecord to convert
   * @param preferIpv6Outbound whether to prefer the IPv6 address of a dual-stack record
   * @return the DiscoveryPeer, or empty if the record cannot be converted
   */
  public static Optional<DiscoveryPeer> tryFromNodeRecord(
      final NodeRecord nodeRecord, final boolean preferIpv6Outbound) {
    if (!EthereumNodeRecord.hasIpAddress(nodeRecord)) {
      if (LOG.isTraceEnabled()) {
        LOG.trace("Skipping node record with no IP address, key {}", rawKey(nodeRecord));
      }
      return Optional.empty();
    }
    try {
      return Optional.of(fromNodeRecord(nodeRecord, preferIpv6Outbound));
    } catch (final RuntimeException e) {
      if (LOG.isTraceEnabled()) {
        LOG.trace("Skipping unusable node record, key {}: {}", rawKey(nodeRecord), e.getMessage());
      }
      return Optional.empty();
    }
  }

  // The raw key entry, not getNodeId(), which derives the id from the key and can itself throw on
  // the malformed records being skipped here.
  private static Object rawKey(final NodeRecord nodeRecord) {
    return nodeRecord.get(EnrField.PKEY_SECP256K1);
  }

  public static DiscoveryPeer fromEthereumNodeRecord(final EthereumNodeRecord enr) {
    return fromEthereumNodeRecord(enr, false);
  }

  public static DiscoveryPeer fromEthereumNodeRecord(
      final EthereumNodeRecord enr, final boolean preferIpv6Outbound) {
    DiscoveryPeer peer = fromEnode(buildEnodeUrl(enr, preferIpv6Outbound));
    peer.setNodeRecord(enr.nodeRecord());
    return peer;
  }

  private static EnodeURLImpl buildEnodeUrl(
      final EthereumNodeRecord enr, final boolean preferIpv6Outbound) {
    final boolean hasIpv4 = enr.ip().isPresent();
    final boolean hasIpv6 = enr.ipV6().isPresent();

    if (hasIpv6 && (!hasIpv4 || preferIpv6Outbound)) {
      return EnodeURLImpl.builder()
          .ipAddress(
              enr.ipV6()
                  .orElseThrow(
                      () ->
                          new IllegalStateException(
                              "IPv6 address not present in ENR despite shouldUseIpv6 returning true")))
          .nodeId(enr.publicKey())
          .discoveryPort(enr.udpV6().or(enr::udp))
          .listeningPort(enr.tcpV6().or(enr::tcp))
          .build();
    }
    return EnodeURLImpl.builder()
        .ipAddress(enr.ip().get())
        .nodeId(enr.publicKey())
        .discoveryPort(enr.udp())
        .listeningPort(enr.tcp())
        .build();
  }
}
