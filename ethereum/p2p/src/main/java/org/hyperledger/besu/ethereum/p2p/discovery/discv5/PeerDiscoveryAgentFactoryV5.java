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
package org.hyperledger.besu.ethereum.p2p.discovery.discv5;

import org.hyperledger.besu.crypto.SECPPublicKey;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.ethereum.forkid.ForkIdManager;
import org.hyperledger.besu.ethereum.p2p.config.DiscoveryConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.DiscoveryPeer;
import org.hyperledger.besu.ethereum.p2p.discovery.DiscoveryPeerFactory;
import org.hyperledger.besu.ethereum.p2p.discovery.NodeRecordManager;
import org.hyperledger.besu.ethereum.p2p.discovery.PeerDiscoveryAgent;
import org.hyperledger.besu.ethereum.p2p.discovery.PeerDiscoveryAgentFactory;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.EthereumNodeRecord;
import org.hyperledger.besu.ethereum.p2p.peers.DefaultPeerId;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgent;
import org.hyperledger.besu.ethereum.storage.StorageProvider;
import org.hyperledger.besu.nat.NatService;
import org.hyperledger.besu.plugin.services.MetricsSystem;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.ethereum.beacon.discovery.AddressAccessPolicy;
import org.ethereum.beacon.discovery.DiscoverySystemBuilder;
import org.ethereum.beacon.discovery.MutableDiscoverySystem;
import org.ethereum.beacon.discovery.crypto.Signer;
import org.ethereum.beacon.discovery.network.NettyDiscoveryServer;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.storage.NewAddressHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Factory for creating DiscV5 {@link PeerDiscoveryAgent} instances.
 *
 * <p>This factory is responsible for wiring together the dependencies needed by {@link
 * PeerDiscoveryAgentV5}. It intentionally does <em>not</em> initialize the local node record or
 * build the {@link MutableDiscoverySystem} — both are deferred to {@link
 * PeerDiscoveryAgentV5#start(int)}, where the actual RLPx TCP port is known.
 *
 * <p>The resulting {@link PeerDiscoveryAgent} integrates DiscV5 discovery with Besu's P2P
 * networking stack.
 */
public final class PeerDiscoveryAgentFactoryV5 implements PeerDiscoveryAgentFactory {
  private static final Logger LOG = LoggerFactory.getLogger(PeerDiscoveryAgentFactoryV5.class);

  private final NetworkingConfiguration config;

  private final NodeRecordManager nodeRecordManager;
  private final NodeKey nodeKey;
  private final PeerPermissions peerPermissions;
  private final ForkIdManager forkIdManager;
  private final MetricsSystem metricsSystem;

  // Non-null when BOTH mode injects pre-bound discovery servers instead of calling builder.listen()
  private final List<NettyDiscoveryServer> customDiscoveryServers;

  /**
   * Creates a new DiscV5 peer discovery agent factory.
   *
   * @param nodeKey the local node key used for identity and signing
   * @param config the networking configuration
   * @param peerPermissions peer permissions to enforce on discovered peers (including subnet
   *     filtering via {@link org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissionSubnet})
   * @param natService NAT service for external address discovery
   * @param metricsSystem metrics system for registering DiscV5 metrics (bucket stats, etc.)
   * @param storageProvider storage provider for persisting node records
   * @param forkIdManager manager providing fork ID information for peer compatibility
   */
  public PeerDiscoveryAgentFactoryV5(
      final NodeKey nodeKey,
      final NetworkingConfiguration config,
      final PeerPermissions peerPermissions,
      final NatService natService,
      final MetricsSystem metricsSystem,
      final StorageProvider storageProvider,
      final ForkIdManager forkIdManager) {
    this(
        config,
        nodeKey,
        peerPermissions,
        forkIdManager,
        metricsSystem,
        new NodeRecordManager(
            storageProvider,
            nodeKey,
            forkIdManager,
            natService,
            config.discoveryConfiguration().isSnapServerEnabled(),
            config.discoveryConfiguration().isSnap2ServerEnabled()));
  }

  /** Package-private constructor for testing with a pre-built {@link NodeRecordManager}. */
  PeerDiscoveryAgentFactoryV5(
      final NetworkingConfiguration config,
      final NodeKey nodeKey,
      final PeerPermissions peerPermissions,
      final ForkIdManager forkIdManager,
      final MetricsSystem metricsSystem,
      final NodeRecordManager nodeRecordManager) {
    this(config, nodeKey, peerPermissions, forkIdManager, metricsSystem, nodeRecordManager, null);
  }

  /**
   * Package-private constructor for BOTH mode: injects pre-bound {@link NettyDiscoveryServer}
   * instances instead of calling {@code builder.listen(...)}.
   */
  PeerDiscoveryAgentFactoryV5(
      final NetworkingConfiguration config,
      final NodeKey nodeKey,
      final PeerPermissions peerPermissions,
      final ForkIdManager forkIdManager,
      final MetricsSystem metricsSystem,
      final NodeRecordManager nodeRecordManager,
      final List<NettyDiscoveryServer> customDiscoveryServers) {
    this.config = Objects.requireNonNull(config, "config must not be null");
    this.nodeKey = Objects.requireNonNull(nodeKey, "nodeKey must not be null");
    this.peerPermissions =
        Objects.requireNonNull(peerPermissions, "peerPermissions must not be null");
    this.forkIdManager = Objects.requireNonNull(forkIdManager, "forkIdManager must not be null");
    this.metricsSystem = Objects.requireNonNull(metricsSystem, "metricsSystem must not be null");
    this.nodeRecordManager =
        Objects.requireNonNull(nodeRecordManager, "nodeRecordManager must not be null");
    this.customDiscoveryServers = customDiscoveryServers;
  }

  /**
   * Creates a DiscV5 {@link PeerDiscoveryAgent}.
   *
   * <p>The local node record and discovery system are built lazily during {@link
   * PeerDiscoveryAgentV5#start(int)} so that the ENR {@code tcp}/{@code tcp6} fields receive the
   * actual RLPx TCP port rather than the discovery bind port.
   *
   * @param rlpxAgent the RLPx agent
   * @return a configured DiscV5 peer discovery agent ready to be started
   */
  @Override
  public PeerDiscoveryAgent create(final RlpxAgent rlpxAgent) {
    return new PeerDiscoveryAgentV5(
        config,
        peerPermissions,
        forkIdManager,
        nodeRecordManager,
        rlpxAgent,
        metricsSystem,
        config.discoveryConfiguration().isPreferIpv6Outbound(),
        buildDefaultDiscoverySystemFactory());
  }

  /** Creates the {@link PeerDiscoveryAgentV5.DiscoverySystemFactory} for this factory. */
  private PeerDiscoveryAgentV5.DiscoverySystemFactory buildDefaultDiscoverySystemFactory() {
    final DiscoveryConfiguration discoveryConfig = config.discoveryConfiguration();

    return (localNodeRecord, nodeRecordListener) -> {
      final DiscoverySystemBuilder builder =
          new DiscoverySystemBuilder()
              .signer(new NodeKeySigner(nodeKey))
              .localNodeRecord(localNodeRecord)
              .localNodeRecordListener(nodeRecordListener)
              // The discovery library's default newAddressHandler auto-rewrites the local ENR
              // from peer reports; we replace it explicitly. When --p2p-host-ipv6 is pinned we
              // install NOOP to suppress that default. Otherwise we install IpV6NewAddressHandler
              // to route validated IPv6 peer-consensus reports into NodeRecordManager for
              // auto-discovery. IPv4 reports are always ignored here — NatService
              // (UPnP/NAT-PMP/MANUAL) handles IPv4 external address resolution at startup.
              .newAddressHandler(
                  discoveryConfig.getAdvertisedHostIpv6().isPresent()
                      ? NewAddressHandler.NOOP
                      : new IpV6NewAddressHandler(nodeRecordManager))
              .addressAccessPolicy(createAddressAccessPolicy())
              .bootnodes(
                  discoveryConfig.getEnrBootnodes().stream()
                      .map(EthereumNodeRecord::nodeRecord)
                      .toList());

      if (customDiscoveryServers != null && !customDiscoveryServers.isEmpty()) {
        // BOTH mode: use pre-bound shared channels instead of binding new sockets
        builder.discoveryServers(customDiscoveryServers.toArray(new NettyDiscoveryServer[0]));
      } else if (discoveryConfig.isDualStackEnabled()) {
        final InetSocketAddress ipv4 =
            new InetSocketAddress(discoveryConfig.getBindHost(), discoveryConfig.getBindPort());
        final InetSocketAddress ipv6 =
            new InetSocketAddress(
                discoveryConfig
                    .getBindHostIpv6()
                    .orElseThrow(
                        () ->
                            new IllegalStateException(
                                "Discovery dual-stack is enabled but bindHostIpv6 is not set")),
                discoveryConfig.getBindPortIpv6());
        builder.listen(ipv4, ipv6);
      } else {
        builder.listen(discoveryConfig.getBindHost(), discoveryConfig.getBindPort());
      }

      return builder.buildMutable();
    };
  }

  /**
   * Creates an {@link AddressAccessPolicy} that delegates IP-level checks to {@link
   * PeerPermissions#isPermitted(InetSocketAddress)} and full peer identity checks to {@link
   * PeerPermissions#isPermitted(Peer, Peer, Action)}.
   *
   * <p>The {@code allow(InetSocketAddress)} method delegates to {@code
   * peerPermissions.isPermitted(address)}, which in turn checks subnet restrictions via {@link
   * org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissionSubnet} if configured. This
   * provides the earliest possible filtering — raw UDP packets from disallowed IPs are dropped
   * before protocol processing.
   *
   * <p>The {@code allow(NodeRecord, InetSocketAddress)} method first rejects a record if any
   * address it advertises is one the sending peer could not legitimately introduce, such as a
   * loopback address sent by a peer on the public internet (see {@link
   * DiscoveryConfiguration#isDiscoveredPeerAddressAllowed}). The library applies it, with the
   * address the record was received from, both to records in NODES responses and to the record a
   * peer presents for itself in a handshake (discovery 26.12.1 and later), so such records never
   * reach lookup results or the table. The {@code allow(NodeRecord)} overload, for a record with no
   * sender, measures it against the local node's own address instead; the library no longer calls
   * it, so it is only a fallback. It then checks the record's addresses via the same IP-level
   * permissions, then creates a {@link DiscoveryPeer} from the ENR and checks full {@link
   * PeerPermissions} including node ID-based and enode-based rules.
   *
   * @return the address access policy
   */
  AddressAccessPolicy createAddressAccessPolicy() {
    final DiscoveryConfiguration discoveryConfig = config.discoveryConfiguration();
    final boolean noPermissions = peerPermissions == PeerPermissions.NOOP;

    return new AddressAccessPolicy() {
      @Override
      public boolean allow(final InetSocketAddress address) {
        return noPermissions || peerPermissions.isPermitted(address);
      }

      @Override
      public boolean allow(final NodeRecord record, final InetSocketAddress learnedFrom) {
        // A record from a NODES response, or one a peer presents for itself in a handshake: the
        // peer it came from bounds the addresses it may introduce, so a node on the public
        // internet cannot steer us at a private address
        return allow(record, learnedFrom.getAddress());
      }

      @Override
      public boolean allow(final NodeRecord record) {
        // A record with no sender. Discovery 26.12.1 passes the sender for every record it
        // receives, so this is only a fallback; the local node's own address stands in as the
        // reference scope.
        return allow(record, (InetAddress) null);
      }

      private boolean allow(final NodeRecord record, final InetAddress learnedFrom) {
        // Check IP-level permissions on all available addresses (IPv4 and IPv6).
        // A dual-stack ENR carries separate ip/ip6, udp/udp6, tcp/tcp6 fields;
        // every advertised address must pass the subnet check.
        final Optional<InetSocketAddress> udp;
        final Optional<InetSocketAddress> udp6;
        final Optional<InetSocketAddress> tcp;
        final Optional<InetSocketAddress> tcp6;
        try {
          udp = record.getUdpAddress();
          udp6 = record.getUdp6Address();
          tcp = record.getTcpAddress();
          tcp6 = record.getTcp6Address();
        } catch (final RuntimeException e) {
          // The address getters throw on an out-of-range port.
          LOG.trace("DiscV5: Rejecting peer with malformed address in NodeRecord", e);
          return false;
        }

        // Every advertised address must also be one this record could legitimately introduce,
        // given where it came from. This keeps such records out of lookup results (and so out of
        // the RLPx dial) and out of the table.
        if (!hasAllowedAddressClasses(record, List.of(udp, udp6, tcp, tcp6), learnedFrom)) {
          return false;
        }
        if (noPermissions) {
          return true;
        }

        if (!isAddressPermitted(udp)
            || !isAddressPermitted(udp6)
            || !isAddressPermitted(tcp)
            || !isAddressPermitted(tcp6)) {
          return false;
        }

        final Peer localNode =
            nodeRecordManager
                .getLocalNode()
                .map(Peer.class::cast)
                // Defensive: in practice the local node is always initialized before the
                // discovery system starts (see PeerDiscoveryAgentV5.initializeLocalNodeRecord),
                // so this branch should never execute. Reject rather than bypass identity
                // checks — the peer will be re-discovered on the next FINDNODE round.
                .orElse(null);
        if (localNode == null) {
          return false;
        }

        if (udp.isEmpty() && udp6.isEmpty() && tcp.isEmpty() && tcp6.isEmpty()) {
          // No address to build a full DiscoveryPeer — fall back to node-ID-only check.
          // Implementations that need an IP (e.g. subnet filters) default to true since
          // there is nothing to filter on; only ID-based checks (e.g. denylists) fire.
          try {
            final Bytes publicKey = EthereumNodeRecord.uncompressedPublicKey(record);
            return peerPermissions.isPermitted(
                localNode,
                new DefaultPeerId(publicKey),
                PeerPermissions.Action.DISCOVERY_ALLOW_IN_PEER_TABLE);
          } catch (final RuntimeException e) {
            LOG.debug("DiscV5: Rejecting peer with missing or malformed secp256k1 key", e);
            return false;
          }
        }

        try {
          final DiscoveryPeer remotePeer =
              DiscoveryPeerFactory.fromNodeRecord(
                  record, config.discoveryConfiguration().isPreferIpv6Outbound());
          return peerPermissions.isPermitted(
              localNode, remotePeer, PeerPermissions.Action.DISCOVERY_ALLOW_IN_PEER_TABLE);
        } catch (final RuntimeException e) {
          LOG.trace("DiscV5: Rejecting peer with malformed NodeRecord", e);
          return false;
        }
      }

      private boolean isAddressPermitted(final Optional<InetSocketAddress> address) {
        return address.isEmpty() || peerPermissions.isPermitted(address.get());
      }

      private boolean hasAllowedAddressClasses(
          final NodeRecord record,
          final List<Optional<InetSocketAddress>> addresses,
          final InetAddress learnedFrom) {
        final boolean allowed =
            addresses.stream()
                .flatMap(Optional::stream)
                .map(InetSocketAddress::getAddress)
                .filter(Objects::nonNull)
                .allMatch(
                    ip ->
                        learnedFrom == null
                            ? discoveryConfig.isDiscoveredPeerAddressAllowedForLocalNode(ip)
                            : discoveryConfig.isDiscoveredPeerAddressAllowed(ip, learnedFrom));
        if (!allowed) {
          LOG.trace("DiscV5: Rejecting peer with a disallowed address: {}", record);
        }
        return allowed;
      }
    };
  }

  /**
   * An implementation of the {@link Signer} interface that uses the node's {@link NodeKey} for
   * signing and key agreement.
   */
  private static class NodeKeySigner implements Signer {
    private final SignatureAlgorithm signatureAlgorithm = SignatureAlgorithmFactory.getInstance();

    private final NodeKey nodeKey;

    /**
     * Creates a new NodeKeySigner.
     *
     * @param nodeKey the node key to use for signing and key agreement
     */
    public NodeKeySigner(final NodeKey nodeKey) {
      this.nodeKey = nodeKey;
    }

    /**
     * Derives a shared secret using ECDH with the given peer public key.
     *
     * @param remotePubKey the destination peer's public key
     * @return the derived shared secret
     */
    @Override
    public Bytes deriveECDHKeyAgreement(final Bytes remotePubKey) {
      final Bytes uncompressedKey;
      if (remotePubKey.size() == 33) {
        // Compressed key (0x02/0x03 prefix) — decompress to the 64-byte format without prefix
        final byte[] encoded =
            signatureAlgorithm
                .getCurve()
                .getCurve()
                .decodePoint(remotePubKey.toArrayUnsafe())
                .getEncoded(false);
        uncompressedKey = Bytes.wrap(encoded, 1, 64);
      } else {
        uncompressedKey = remotePubKey;
      }
      final SECPPublicKey publicKey = signatureAlgorithm.createPublicKey(uncompressedKey);
      return nodeKey.calculateECDHKeyAgreementCompressed(publicKey);
    }

    /**
     * Creates a signature of message `x`.
     *
     * @param messageHash message, hashed
     * @return ECDSA signature with properties merged together: r || s
     */
    @Override
    public Bytes sign(final Bytes32 messageHash) {
      Bytes signature = nodeKey.sign(messageHash).encodedBytes();
      return signature.slice(0, 64);
    }

    /**
     * Derives the compressed public key corresponding to the private key held by this module.
     *
     * @return the compressed public key
     */
    @Override
    public Bytes deriveCompressedPublicKeyFromPrivate() {
      return Bytes.wrap(
          signatureAlgorithm.publicKeyAsEcPoint(nodeKey.getPublicKey()).getEncoded(true));
    }
  }
}
