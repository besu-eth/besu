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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.p2p.discovery.discv5.DiscV5LookupAddressPolicyTest.freeUdpPort;
import static org.hyperledger.besu.ethereum.p2p.discovery.discv5.DiscV5LookupAddressPolicyTest.randomSigner;
import static org.hyperledger.besu.ethereum.p2p.discovery.discv5.DiscV5LookupAddressPolicyTest.withEthEntry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.cryptoservices.NodeKeyUtils;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.forkid.ForkId;
import org.hyperledger.besu.ethereum.forkid.ForkIdManager;
import org.hyperledger.besu.ethereum.p2p.config.DiscoveryConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.ImmutableNetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.NodeRecordManager;
import org.hyperledger.besu.ethereum.p2p.discovery.PeerDiscoveryAgent;
import org.hyperledger.besu.ethereum.p2p.discovery.discv5.DiscV5LookupAddressPolicyTest.Dial;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.ConnectSource;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgent;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.nat.NatService;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import com.google.common.net.InetAddresses;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioDatagramChannel;
import org.apache.tuweni.bytes.Bytes;
import org.awaitility.Awaitility;
import org.ethereum.beacon.discovery.DiscoverySystemBuilder;
import org.ethereum.beacon.discovery.MutableDiscoverySystem;
import org.ethereum.beacon.discovery.crypto.Signer;
import org.ethereum.beacon.discovery.network.NettyDiscoveryServer;
import org.ethereum.beacon.discovery.network.NettyDiscoveryServerImpl;
import org.ethereum.beacon.discovery.pipeline.Envelope;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.schema.NodeRecordBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;

/**
 * The record a peer presents for itself in a DiscV5 handshake must be checked against the address
 * the handshake came from: a peer on the public internet must not get a record claiming a loopback
 * address into the table, and so must never be dialed there.
 *
 * <p>Every node in a test is on loopback, and a loopback sender may introduce any address. So the
 * Besu node's socket sits behind a handler that works like NAT: packets from each remote node
 * arrive looking as if they came from a public address, and replies to that address go back to the
 * node's real loopback port. The handshake is otherwise real, between a Besu DiscV5 agent and stock
 * discovery library nodes.
 */
class DiscV5HandshakeAddressPolicyTest {

  private static final String ATTACKER_PUBLIC_IP = "203.0.113.7";
  private static final String HONEST_PUBLIC_IP = "203.0.113.8";
  private static final int TCP_PORT = 30303;

  /** Real loopback address of a remote node to the public address the Besu node sees. */
  private final Map<InetSocketAddress, InetSocketAddress> realToPublic = new ConcurrentHashMap<>();

  private final Map<InetSocketAddress, InetSocketAddress> publicToReal = new ConcurrentHashMap<>();
  private final List<MutableDiscoverySystem> remotes = new ArrayList<>();
  private PeerDiscoveryAgent victim;

  @AfterEach
  void tearDown() {
    if (victim != null) {
      victim.stop();
    }
    remotes.forEach(MutableDiscoverySystem::stop);
  }

  @Test
  void handshakeRecordClaimingLoopbackFromAPublicSenderIsRefusedAndNotDialed() throws Exception {
    final List<Dial> dials = new CopyOnWriteArrayList<>();
    victim = startVictim(dials);
    final NodeRecord victimRecord = victim.getLocalNodeRecord().orElseThrow();

    // A node on the public internet whose record says it is at 127.0.0.1, so that the Besu node
    // would dial its own loopback interface
    final MutableDiscoverySystem attacker = startRemote(ATTACKER_PUBLIC_IP, "127.0.0.1");
    final CompletableFuture<Void> attackerPing = attacker.ping(victimRecord);
    // The Besu node fails the handshake, so the attacker never gets an answer
    assertThatThrownBy(() -> attackerPing.get(30, TimeUnit.SECONDS)).isNotNull();

    // An honest node on the public internet, whose record is at the address it sends from: it must
    // be accepted and dialed, which proves the handshake path works and that a discovery round has
    // run since the attacker's record was refused
    final MutableDiscoverySystem honest = startRemote(HONEST_PUBLIC_IP, HONEST_PUBLIC_IP);
    honest.ping(victimRecord).get(30, TimeUnit.SECONDS);
    Awaitility.await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(250))
        .until(() -> dials.stream().anyMatch(d -> d.host().equals(HONEST_PUBLIC_IP)));

    final Bytes attackerId = attacker.getLocalNodeRecord().getNodeId();
    assertThat(victim.streamDiscoveredPeers())
        .noneMatch(p -> p.getNodeRecord().map(r -> r.getNodeId().equals(attackerId)).orElse(false));
    assertThat(dials)
        .allMatch(d -> d.source() == ConnectSource.DISCV5)
        .allMatch(d -> d.host().equals(HONEST_PUBLIC_IP) && d.port() == TCP_PORT);
  }

  /**
   * A stock library node listening on loopback that the Besu node sees at {@code publicIp}, with a
   * record that advertises {@code advertisedIp}.
   */
  private MutableDiscoverySystem startRemote(final String publicIp, final String advertisedIp)
      throws Exception {
    final int port = freeUdpPort();
    final InetSocketAddress real = new InetSocketAddress(InetAddress.getLoopbackAddress(), port);
    final InetSocketAddress seenAs = new InetSocketAddress(InetAddresses.forString(publicIp), port);
    realToPublic.put(real, seenAs);
    publicToReal.put(seenAs, real);

    final Signer signer = randomSigner();
    final NodeRecord record =
        withEthEntry(
            new NodeRecordBuilder()
                .signer(signer)
                .address(advertisedIp, port, Optional.of(TCP_PORT), Optional.empty())
                .build(),
            signer);
    final MutableDiscoverySystem remote =
        new DiscoverySystemBuilder()
            .signer(signer)
            .localNodeRecord(record)
            .listen("127.0.0.1", port)
            .recursiveLookupInterval(Duration.ofHours(1))
            .lifeCheckInterval(Duration.ofHours(1))
            // Keep its record as built: it would otherwise rewrite its address from what the Besu
            // node reports seeing
            .newAddressHandler((oldRecord, newAddress) -> Optional.of(oldRecord))
            .buildMutable();
    remotes.add(remote);
    remote.start().get(10, TimeUnit.SECONDS);
    return remote;
  }

  /** A Besu DiscV5 agent with the default advertised address, behind the NAT handler. */
  private PeerDiscoveryAgent startVictim(final List<Dial> dials) throws Exception {
    final int port = freeUdpPort();
    final NetworkingConfiguration config =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(
                DiscoveryConfiguration.create()
                    .setEnabled(true)
                    .setBindHost("127.0.0.1")
                    .setBindPort(port))
            .build();

    final NodeKey nodeKey = NodeKeyUtils.generate();
    final ForkIdManager forkIdManager = mock(ForkIdManager.class);
    when(forkIdManager.getForkIdForChainHead())
        .thenReturn(new ForkId(Bytes.fromHexString("0x01020304"), 0L));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);

    final RlpxAgent rlpxAgent = mock(RlpxAgent.class);
    when(rlpxAgent.getConnectionCount()).thenReturn(0);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(rlpxAgent.isConnectingOrConnected(any())).thenReturn(false);
    when(rlpxAgent.getIpv6ListeningPort()).thenReturn(Optional.empty());
    when(rlpxAgent.connect(any(Peer.class), any(ConnectSource.class)))
        .thenAnswer(
            inv -> {
              final Peer peer = inv.getArgument(0);
              dials.add(
                  new Dial(
                      peer.getEnodeURL().getIpAsString(),
                      peer.getEnodeURL().getListeningPortOrZero(),
                      inv.getArgument(1)));
              return new CompletableFuture<>();
            });

    final NodeRecordManager nodeRecordManager =
        new NodeRecordManager(
            new InMemoryKeyValueStorageProvider(),
            nodeKey,
            forkIdManager,
            new NatService(Optional.empty()));
    final PeerDiscoveryAgent agent =
        new PeerDiscoveryAgentFactoryV5(
                config,
                nodeKey,
                PeerPermissions.NOOP,
                forkIdManager,
                new NoOpMetricsSystem(),
                nodeRecordManager,
                List.of(
                    new NattedServer(
                        new InetSocketAddress(InetAddress.getLoopbackAddress(), port))))
            .create(rlpxAgent);
    agent.start(TCP_PORT).get(10, TimeUnit.SECONDS);
    return agent;
  }

  /** The library's own server, with the NAT handler first in its channel's pipeline. */
  private final class NattedServer implements NettyDiscoveryServer {
    private final NettyDiscoveryServerImpl delegate;

    NattedServer(final InetSocketAddress listenAddress) {
      this.delegate = new NettyDiscoveryServerImpl(listenAddress, 0);
    }

    @Override
    public CompletableFuture<NioDatagramChannel> start() {
      return delegate
          .start()
          .thenApply(
              channel -> {
                channel.pipeline().addFirst(new Nat());
                return channel;
              });
    }

    @Override
    public void stop() {
      delegate.stop();
    }

    @Override
    public InetSocketAddress getListenAddress() {
      return delegate.getListenAddress();
    }

    @Override
    public Publisher<Envelope> getIncomingPackets() {
      return delegate.getIncomingPackets();
    }
  }

  private final class Nat extends ChannelDuplexHandler {
    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
      if (msg instanceof DatagramPacket packet && realToPublic.containsKey(packet.sender())) {
        ctx.fireChannelRead(
            new DatagramPacket(
                packet.content(), packet.recipient(), realToPublic.get(packet.sender())));
        return;
      }
      ctx.fireChannelRead(msg);
    }

    @Override
    public void write(
        final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise) {
      if (msg instanceof DatagramPacket packet && publicToReal.containsKey(packet.recipient())) {
        ctx.write(
            new DatagramPacket(packet.content(), publicToReal.get(packet.recipient())), promise);
        return;
      }
      ctx.write(msg, promise);
    }
  }
}
