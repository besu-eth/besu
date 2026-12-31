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
package org.hyperledger.besu.ethereum.p2p.network;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.cryptoservices.NodeKeyUtils;
import org.hyperledger.besu.ethereum.p2p.EthProtocolHelper;
import org.hyperledger.besu.ethereum.p2p.config.DiscoveryConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.ImmutableNetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.RlpxConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.discv4.PeerDiscoveryAgentV4;
import org.hyperledger.besu.ethereum.p2p.discovery.discv4.internal.DiscoveryPeerV4;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.DNSDaemonListener;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.EthereumNodeRecord;
import org.hyperledger.besu.ethereum.p2p.peers.EnodeURLImpl;
import org.hyperledger.besu.ethereum.p2p.peers.MaintainedPeers;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.peers.PeerTestHelper;
import org.hyperledger.besu.ethereum.p2p.rlpx.ConnectSource;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgent;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgentAtDiscV4DialCap;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.MockPeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MockSubProtocol;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.nat.NatMethod;
import org.hyperledger.besu.nat.NatService;
import org.hyperledger.besu.nat.core.domain.NetworkProtocol;
import org.hyperledger.besu.nat.upnp.UpnpNatManager;

import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import io.vertx.core.Vertx;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.crypto.SECP256K1;
import org.assertj.core.api.Assertions;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public final class DefaultP2PNetworkTest {
  final MaintainedPeers maintainedPeers = new MaintainedPeers();
  final SECP256K1.SecretKey mockKey =
      SECP256K1.SecretKey.fromBytes(
          Bytes32.fromHexString(
              "0x8f2a55949038a9610f50fb23b5883af3b4ecb3c3bb792cbcefbd1542c692be63"));
  @Mock PeerDiscoveryAgentV4 discoveryAgent;
  @Mock RlpxAgent rlpxAgent;

  @Captor private ArgumentCaptor<DiscoveryPeerV4> peerCaptor;

  // Tests' discovered peers are on 127.0.0.1, and the default advertised host is loopback too,
  // so they are allowed without any configuration
  private final NetworkingConfiguration config = config();

  private static NetworkingConfiguration config() {
    return configAdvertising("127.0.0.1");
  }

  private static NetworkingConfiguration configAdvertising(final String advertisedHost) {
    return ImmutableNetworkingConfiguration.builder()
        .discoveryConfiguration(
            DiscoveryConfiguration.create().setEnabled(false).setAdvertisedHost(advertisedHost))
        .rlpxConfiguration(
            RlpxConfiguration.create()
                .setBindPort(0)
                .setSupportedProtocols(MockSubProtocol.create()))
        .build();
  }

  @BeforeEach
  public void before() {
    lenient().when(rlpxAgent.start()).thenReturn(CompletableFuture.completedFuture(30303));
    lenient().when(rlpxAgent.stop()).thenReturn(CompletableFuture.completedFuture(null));
    lenient().when(discoveryAgent.stop()).thenReturn(CompletableFuture.completedFuture(null));
    lenient().when(discoveryAgent.checkForkId(any())).thenReturn(true);
    lenient()
        .when(discoveryAgent.start(anyInt()))
        .thenReturn(CompletableFuture.completedFuture(30301));
    // attemptPeerConnections() caps at (maxPeers - current); default to "plenty of room" so
    // existing tests that don't care about the cap keep exercising every candidate peer.
    lenient().when(rlpxAgent.getMaxPeers()).thenReturn(25);
    lenient().when(rlpxAgent.getConnectionCount()).thenReturn(0);
  }

  @Test
  public void addMaintainConnectionPeer_newPeer() {
    final DefaultP2PNetwork network = network();
    network.start();
    final Peer peer = PeerTestHelper.createPeer();

    assertThat(network.addMaintainedConnectionPeer(peer)).isTrue();

    assertThat(maintainedPeers.contains(peer)).isTrue();
    verify(rlpxAgent).connect(peer, ConnectSource.ADMIN);
    verify(discoveryAgent).addPeer(peer);
  }

  @Test
  public void addMaintainConnectionPeer_existingPeer() {
    final DefaultP2PNetwork network = network();
    network.start();
    final Peer peer = PeerTestHelper.createPeer();

    assertThat(network.addMaintainedConnectionPeer(peer)).isTrue();
    assertThat(network.addMaintainedConnectionPeer(peer)).isFalse();
    verify(rlpxAgent, times(2)).connect(peer, ConnectSource.ADMIN);
    verify(discoveryAgent, times(2)).addPeer(peer);
    assertThat(maintainedPeers.contains(peer)).isTrue();
  }

  @Test
  public void removeMaintainedConnectionPeer_alreadyMaintainedPeer() {
    final DefaultP2PNetwork network = network();
    network.start();
    final Peer peer = PeerTestHelper.createPeer();

    assertThat(network.addMaintainedConnectionPeer(peer)).isTrue();
    assertThat(network.removeMaintainedConnectionPeer(peer)).isTrue();

    assertThat(maintainedPeers.contains(peer)).isFalse();
    verify(rlpxAgent).connect(peer, ConnectSource.ADMIN);
    verify(discoveryAgent).addPeer(peer);
    verify(rlpxAgent).disconnect(peer.getId(), DisconnectReason.REQUESTED);
    verify(discoveryAgent).dropPeer(peer);
  }

  @Test
  public void removeMaintainedConnectionPeer_nonMaintainedPeer() {
    final DefaultP2PNetwork network = network();
    network.start();
    final Peer peer = PeerTestHelper.createPeer();

    assertThat(network.removeMaintainedConnectionPeer(peer)).isFalse();

    assertThat(maintainedPeers.contains(peer)).isFalse();
    verify(rlpxAgent, times(1)).disconnect(peer.getId(), DisconnectReason.REQUESTED);
    verify(discoveryAgent, times(1)).dropPeer(peer);
  }

  @Test
  public void checkMaintainedConnectionPeers_doesNotConnectToSelf() {
    final DefaultP2PNetwork network = network();
    network.start();

    final Optional<EnodeURLImpl> maybeSelfEnode = network.getLocalEnode();
    final Peer selfPeer = PeerTestHelper.createPeer(maybeSelfEnode.get());
    maintainedPeers.add(selfPeer);

    verify(rlpxAgent, times(0)).connect(eq(selfPeer), any(ConnectSource.class));

    network.checkMaintainedConnectionPeers();
    verify(rlpxAgent, times(0)).connect(eq(selfPeer), any(ConnectSource.class));
  }

  @Test
  public void checkMaintainedConnectionPeers_unconnectedPeer() {
    final DefaultP2PNetwork network = network();
    final Peer peer = PeerTestHelper.createPeer();

    network.start();

    maintainedPeers.add(peer);

    verify(rlpxAgent, times(0)).connect(peer, ConnectSource.MAINTAIN);

    network.checkMaintainedConnectionPeers();
    verify(rlpxAgent, times(1)).connect(peer, ConnectSource.MAINTAIN);
  }

  @Test
  public void checkMaintainedConnectionPeers_connectedPeer() {
    final DefaultP2PNetwork network = network();
    final Peer peer = PeerTestHelper.createPeer();

    // Stubbed before start(), which arms a 2s timer that runs checkMaintainedConnectionPeers() on
    // the scheduler thread. That background call invokes rlpxAgent too, and Mockito tracks the
    // invocation being stubbed per mock rather than per thread, so stubbing after start() can have
    // its when(...)/thenReturn(...) pair torn apart by the timer on a slow enough run.
    // thenAnswer() rather than thenReturn() because a Stream is single-use and the timer may
    // consume one before this test does.
    when(rlpxAgent.streamActiveConnections())
        .thenAnswer(invocation -> Stream.of(MockPeerConnection.create(peer)));

    network.start();

    maintainedPeers.add(peer);

    // Don't connect to an already connected peer
    network.checkMaintainedConnectionPeers();
    verify(rlpxAgent, times(0)).connect(peer, ConnectSource.MAINTAIN);
  }

  @Test
  public void beforeStartingNetworkEnodeURLShouldNotBePresent() {
    final P2PNetwork network = network();

    Assertions.assertThat(network.getLocalEnode()).isNotPresent();
  }

  @Test
  public void afterStartingNetworkEnodeURLShouldBePresent() {
    final P2PNetwork network = network();
    network.start();

    Assertions.assertThat(network.getLocalEnode()).isPresent();
  }

  @Test
  public void start_withNatManager() {
    final String externalIp = "127.0.0.3";
    config.rlpxConfiguration().setBindPort(30303);
    config.discoveryConfiguration().setBindPort(30301);

    final UpnpNatManager upnpNatManager = mock(UpnpNatManager.class);
    when(upnpNatManager.getNatMethod()).thenReturn(NatMethod.UPNP);
    when(upnpNatManager.queryExternalIPAddress())
        .thenReturn(CompletableFuture.completedFuture(externalIp));

    final NatService natService = spy(new NatService(Optional.of(upnpNatManager)));
    final P2PNetwork network = builder().natService(natService).build();

    network.start();
    verify(upnpNatManager)
        .requestPortForward(
            eq(config.rlpxConfiguration().getBindPort()), eq(NetworkProtocol.TCP), any());
    verify(upnpNatManager)
        .requestPortForward(
            eq(config.discoveryConfiguration().getBindPort()), eq(NetworkProtocol.UDP), any());

    Assertions.assertThat(network.getLocalEnode().get().getIpAsString()).isEqualTo(externalIp);
  }

  @Test
  public void start_withNatManagerUpnpP2p() {
    final String externalIp = "127.0.0.3";
    config.rlpxConfiguration().setBindPort(30303);
    config.discoveryConfiguration().setBindPort(30301);

    final UpnpNatManager upnpNatManager = mock(UpnpNatManager.class);
    when(upnpNatManager.getNatMethod()).thenReturn(NatMethod.UPNPP2PONLY);
    when(upnpNatManager.queryExternalIPAddress())
        .thenReturn(CompletableFuture.completedFuture(externalIp));

    final NatService natService = spy(new NatService(Optional.of(upnpNatManager)));
    final P2PNetwork network = builder().natService(natService).build();

    network.start();
    verify(upnpNatManager)
        .requestPortForward(
            eq(config.rlpxConfiguration().getBindPort()), eq(NetworkProtocol.TCP), any());
    verify(upnpNatManager)
        .requestPortForward(
            eq(config.discoveryConfiguration().getBindPort()), eq(NetworkProtocol.UDP), any());

    Assertions.assertThat(network.getLocalEnode().get().getIpAsString()).isEqualTo(externalIp);
  }

  @Test
  public void attemptPeerConnections_bondedPeers() {
    final DiscoveryPeerV4 discoPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    discoPeer.setBonded();
    final Stream<DiscoveryPeerV4> peerStream = Stream.of(discoPeer);
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(peerStream);

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();
    verify(rlpxAgent, times(1)).connect(peerCaptor.capture(), eq(ConnectSource.MAINTAIN));

    assertThat(peerCaptor.getValue()).isEqualTo(discoPeer);
  }

  @Test
  public void attemptPeerConnections_dialsBondedPeerRefusedAtThePendingDiscV4DialCap() {
    final RlpxAgent agentAtCap = RlpxAgentAtDiscV4DialCap.create();
    final DiscoveryPeerV4 refusedPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    refusedPeer.setBonded();
    assertThat(agentAtCap.connect(refusedPeer, ConnectSource.DISCV4)).isCompletedExceptionally();
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(Stream.of(refusedPeer));

    final DefaultP2PNetwork network =
        (DefaultP2PNetwork)
            builder()
                .rlpxAgentFactory((localNode, peerPrivileges, peerLookup) -> agentAtCap)
                .build();
    network.attemptPeerConnections();

    assertThat(agentAtCap.isConnectingOrConnected(refusedPeer.getId())).isTrue();
  }

  @Test
  public void attemptPeerConnections_skipsPeerWhoseForkIdCheckThrows() {
    final DiscoveryPeerV4 badPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    final DiscoveryPeerV4 goodPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    badPeer.setBonded();
    goodPeer.setBonded();
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(Stream.of(badPeer, goodPeer));
    when(discoveryAgent.checkForkId(badPeer)).thenThrow(new IllegalArgumentException("bad ENR"));

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();

    verify(rlpxAgent, times(1)).connect(peerCaptor.capture(), eq(ConnectSource.MAINTAIN));
    assertThat(peerCaptor.getValue()).isEqualTo(goodPeer);
  }

  @Test
  public void attemptPeerConnections_skipsPeersAtAnAddressThatIsNeverAPeer() {
    // Whether a loopback or private peer is legitimate was settled when its record was learned,
    // so this dial only refuses the addresses that are never a peer
    final DiscoveryPeerV4 linkLocalPeer = bondedPeerAt("169.254.169.254");
    final DiscoveryPeerV4 metadataPeer = bondedPeerAt("168.63.129.16");
    final DiscoveryPeerV4 loopbackPeer = bondedPeerAt("127.0.0.1");
    final DiscoveryPeerV4 privatePeer = bondedPeerAt("10.0.0.1");
    when(discoveryAgent.streamDiscoveredPeers())
        .thenReturn(Stream.of(linkLocalPeer, metadataPeer, loopbackPeer, privatePeer));

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();

    verify(rlpxAgent, times(2)).connect(peerCaptor.capture(), eq(ConnectSource.MAINTAIN));
    assertThat(peerCaptor.getAllValues()).containsExactly(loopbackPeer, privatePeer);
  }

  private static DiscoveryPeerV4 bondedPeerAt(final String ip) {
    final DiscoveryPeerV4 peer =
        DiscoveryPeerV4.fromEnode(PeerTestHelper.enodeBuilder().ipAddress(ip).build());
    peer.setBonded();
    return peer;
  }

  @Test
  public void attemptPeerConnections_unbondedPeers() {
    final DiscoveryPeerV4 discoPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    final Stream<DiscoveryPeerV4> peerStream = Stream.of(discoPeer);
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(peerStream);

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();
    verify(rlpxAgent, times(0)).connect(any(), any(ConnectSource.class));
  }

  @Test
  public void attemptPeerConnections_notListening() {
    final DiscoveryPeerV4 discoPeer = mock(DiscoveryPeerV4.class);
    when(discoPeer.isReadyForConnections()).thenCallRealMethod();
    when(discoPeer.isListening()).thenReturn(false);
    final Stream<DiscoveryPeerV4> peerStream = Stream.of(discoPeer);
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(peerStream);

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();
    verify(rlpxAgent, times(0)).connect(any(), any(ConnectSource.class));
  }

  @Test
  public void attemptPeerConnections_sortsPeersByLastContacted() {
    final List<DiscoveryPeerV4> discoPeers = new ArrayList<>();
    discoPeers.add(DiscoveryPeerV4.fromEnode(PeerTestHelper.enode()));
    discoPeers.add(DiscoveryPeerV4.fromEnode(PeerTestHelper.enode()));
    discoPeers.add(DiscoveryPeerV4.fromEnode(PeerTestHelper.enode()));
    discoPeers.forEach(DiscoveryPeerV4::setBonded);
    discoPeers.get(0).setLastAttemptedConnection(10);
    discoPeers.get(2).setLastAttemptedConnection(15);
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(discoPeers.stream());

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();
    verify(rlpxAgent, times(3)).connect(any(), eq(ConnectSource.MAINTAIN));
  }

  @Test
  public void attemptPeerConnections_overprovisionsButBoundsCandidateCount() {
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(rlpxAgent.getConnectionCount()).thenReturn(24);

    // 1 slot open, overprovision factor 3 -> at most 3 candidates attempted, out of 5 ready.
    final List<DiscoveryPeerV4> discoPeers = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      final DiscoveryPeerV4 peer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
      peer.setBonded();
      peer.setLastAttemptedConnection(i);
      discoPeers.add(peer);
    }
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(discoPeers.stream());

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();

    verify(rlpxAgent, times(3)).connect(any(), eq(ConnectSource.MAINTAIN));
    verify(rlpxAgent, never()).connect(eq(discoPeers.get(3)), any());
    verify(rlpxAgent, never()).connect(eq(discoPeers.get(4)), any());
  }

  @Test
  public void attemptPeerConnections_noAttemptsAtMaxPeers() {
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(rlpxAgent.getConnectionCount()).thenReturn(25);

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();

    verify(rlpxAgent, never()).connect(any(), any(ConnectSource.class));
    verify(discoveryAgent, never()).streamDiscoveredPeers();
  }

  @Test
  public void attemptPeerConnections_excludesAlreadyConnectingOrConnectedPeers() {
    final DiscoveryPeerV4 connectingPeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    final DiscoveryPeerV4 freePeer = DiscoveryPeerV4.fromEnode(PeerTestHelper.enode());
    connectingPeer.setBonded();
    freePeer.setBonded();
    when(rlpxAgent.isConnectingOrConnected(connectingPeer.getId())).thenReturn(true);
    when(discoveryAgent.streamDiscoveredPeers()).thenReturn(Stream.of(connectingPeer, freePeer));

    final DefaultP2PNetwork network = network();
    network.attemptPeerConnections();

    verify(rlpxAgent, never()).connect(eq(connectingPeer), any(ConnectSource.class));
    verify(rlpxAgent).connect(freePeer, ConnectSource.MAINTAIN);
  }

  @Test
  public void connect_delegatesToRlpxAgentWithAdminSource() {
    final DefaultP2PNetwork network = network();
    final Peer peer = PeerTestHelper.createPeer();

    network.connect(peer);

    verify(rlpxAgent).connect(peer, ConnectSource.ADMIN);
  }

  @Test
  public void cannotAddNodeWithSameEnodeID() {
    final DefaultP2PNetwork network = network();
    network.start();
    assertThat(network.getLocalEnode()).isPresent();
    final Peer peer = PeerTestHelper.createPeer(network.getLocalEnode().get().getNodeId());
    assertThat(network.addMaintainedConnectionPeer(peer)).isFalse();
  }

  @Test
  public void shouldNotStartDnsDiscoveryWhenDnsURLIsNotConfigured() {
    final DefaultP2PNetwork testClass = network();
    testClass.start();
    // ensure DnsDaemon is NOT present:
    assertThat(testClass.getDnsDaemon()).isNotPresent();
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  ", "\t"})
  public void shouldNotStartDnsDiscoveryWhenDnsURLIsBlank(final String url) {
    final DiscoveryConfiguration disco = DiscoveryConfiguration.create().setDnsDiscoveryURL(url);
    final NetworkingConfiguration blankUrlConfig =
        when(spy(config).discoveryConfiguration()).thenReturn(disco).getMock();
    final DefaultP2PNetwork testClass =
        (DefaultP2PNetwork) builder().config(blankUrlConfig).build();
    testClass.start();
    assertThat(testClass.getDnsDaemon()).isNotPresent();
    testClass.stop();
  }

  @Test
  public void shouldStartDnsDiscoveryWhenDnsURLIsConfigured() {
    // create a discovery config with a dns config
    final DiscoveryConfiguration disco =
        DiscoveryConfiguration.create().setDnsDiscoveryURL("enrtree://mock@localhost");

    // spy on config to return dns discovery config:
    final NetworkingConfiguration dnsConfig =
        when(spy(config).discoveryConfiguration()).thenReturn(disco).getMock();

    final Vertx vertx = Vertx.vertx(); // use real instance

    // spy on DefaultP2PNetwork
    final DefaultP2PNetwork testClass =
        (DefaultP2PNetwork) builder().vertx(vertx).config(dnsConfig).build();

    testClass.start();
    try {
      // the actual lookup won't work because of mock discovery url, however, a valid DNSDaemon
      // should be created.
      assertThat(testClass.getDnsDaemon()).isPresent();
    } finally {
      testClass.stop();
      vertx.close();
    }
  }

  @Test
  public void shouldUseDnsServerOverrideIfPresent() {
    // create a discovery config with a dns config
    final DiscoveryConfiguration disco =
        DiscoveryConfiguration.create().setDnsDiscoveryURL("enrtree://mock@localhost");

    // spy on config to return dns discovery config:
    final NetworkingConfiguration dnsConfig = spy(config);
    doReturn(disco).when(dnsConfig).discoveryConfiguration();
    doReturn(Optional.of("localhost")).when(dnsConfig).dnsDiscoveryServerOverride();

    Vertx vertx = Vertx.vertx(); // use real instance
    final DefaultP2PNetwork testClass =
        (DefaultP2PNetwork) builder().config(dnsConfig).vertx(vertx).build();
    testClass.start();

    // ensure we used the dns server override config when building DNSDaemon:
    try {
      assertThat(testClass.getDnsDaemon()).isPresent();
      verify(dnsConfig, times(2)).dnsDiscoveryServerOverride();
    } finally {
      testClass.stop();
      vertx.close();
    }
  }

  @Test
  public void startRlpxAgentFailureAwaitStopCompletesPromptly() {
    when(rlpxAgent.start())
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("bind failed")));

    final DefaultP2PNetwork network = network();
    Assertions.assertThatThrownBy(network::start).hasRootCauseInstanceOf(RuntimeException.class);

    // Partially started RLPx agent should have been stopped on failure
    verify(rlpxAgent).stop();

    // stop() + awaitStop() must not hang despite the partial start
    assertThat(
            CompletableFuture.runAsync(
                () -> {
                  network.stop();
                  network.awaitStop();
                }))
        .succeedsWithin(Duration.ofSeconds(5));
  }

  @Test
  public void startDiscoveryAgentFailureAwaitStopCompletesPromptly() {
    when(discoveryAgent.start(anyInt()))
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("bind failed")));

    final DefaultP2PNetwork network = network();
    Assertions.assertThatThrownBy(network::start).hasRootCauseInstanceOf(RuntimeException.class);

    // Both agents should have been stopped on failure
    verify(discoveryAgent).stop();
    verify(rlpxAgent).stop();

    // stop() + awaitStop() must not hang despite the partial start
    assertThat(
            CompletableFuture.runAsync(
                () -> {
                  network.stop();
                  network.awaitStop();
                }))
        .succeedsWithin(Duration.ofSeconds(5));
  }

  @Test
  public void dnsDaemonListenerSkipsRecordsFailingEnodeConversion() throws Exception {
    final DefaultP2PNetwork network = network();
    final DNSDaemonListener listener = network.createDaemonListener();

    final EthereumNodeRecord recordWithInvalidPort =
        new EthereumNodeRecord(
            Bytes.random(64),
            Optional.of(InetAddress.getByName("192.0.2.1")),
            Optional.of(70000),
            Optional.of(30303),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            mock(NodeRecord.class));
    final EthereumNodeRecord validRecord =
        new EthereumNodeRecord(
            Bytes.random(64),
            Optional.of(InetAddress.getByName("192.0.2.2")),
            Optional.of(30303),
            Optional.of(30303),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            mock(NodeRecord.class));

    listener.newRecords(1L, List.of(recordWithInvalidPort, validRecord));

    verify(discoveryAgent, times(1)).addPeer(any());
  }

  @Test
  public void dnsDaemonListenerSkipsRecordsWithDisallowedAddress() throws Exception {
    // A DNS tree has no sender, so records are measured against the local node's own address
    final DefaultP2PNetwork network =
        (DefaultP2PNetwork) builder().config(configAdvertising("203.0.113.7")).build();

    final List<EthereumNodeRecord> records = new ArrayList<>();
    // 198.51.100.1 is public, so a node on the public internet may use it; the rest are either
    // never a peer, or more private than the local node
    for (final String ip : List.of("169.254.169.254", "127.0.0.1", "10.0.0.1", "198.51.100.1")) {
      records.add(
          new EthereumNodeRecord(
              Bytes.random(64),
              Optional.of(InetAddress.getByName(ip)),
              Optional.of(30303),
              Optional.of(30303),
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              mock(NodeRecord.class)));
    }
    // Dual-stack record whose IPv6 address is link-local
    records.add(
        new EthereumNodeRecord(
            Bytes.random(64),
            Optional.of(InetAddress.getByName("192.0.2.1")),
            Optional.of(30303),
            Optional.of(30303),
            Optional.of(InetAddress.getByName("fe80::1")),
            Optional.of(30303),
            Optional.of(30303),
            mock(NodeRecord.class)));

    network.createDaemonListener().newRecords(1L, records);

    verify(discoveryAgent, times(1)).addPeer(peerCaptor.capture());
    assertThat(peerCaptor.getValue().getEnodeURL().getIpAsString()).isEqualTo("198.51.100.1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void dnsDaemonListenerRespectsOutboundIpv6Preference(final boolean preferIpv6)
      throws Exception {
    final DiscoveryConfiguration discoveryConfig =
        DiscoveryConfiguration.create().setPreferIpv6Outbound(preferIpv6);
    final NetworkingConfiguration dnsConfig = spy(config);
    doReturn(discoveryConfig).when(dnsConfig).discoveryConfiguration();
    final DefaultP2PNetwork network = (DefaultP2PNetwork) builder().config(dnsConfig).build();
    final InetAddress ipv4 = InetAddress.getByName("192.0.2.2");
    final InetAddress ipv6 = InetAddress.getByName("2001:db8::2");
    final EthereumNodeRecord record =
        new EthereumNodeRecord(
            Bytes.random(64),
            Optional.of(ipv4),
            Optional.of(30303),
            Optional.of(30303),
            Optional.of(ipv6),
            Optional.of(30304),
            Optional.of(30304),
            mock(NodeRecord.class));

    network.createDaemonListener().newRecords(1L, List.of(record));

    verify(discoveryAgent).addPeer(peerCaptor.capture());
    assertThat(peerCaptor.getValue().getEnodeURL().getIp()).isEqualTo(preferIpv6 ? ipv6 : ipv4);
    assertThat(peerCaptor.getValue().getEnodeURL().getListeningPort())
        .contains(preferIpv6 ? 30304 : 30303);
  }

  private DefaultP2PNetwork network() {
    return (DefaultP2PNetwork) builder().build();
  }

  private DefaultP2PNetwork.Builder builder() {

    final NodeKey nodeKey = NodeKeyUtils.generate();

    return DefaultP2PNetwork.builder()
        .config(config)
        .peerDiscoveryAgentFactory((rlpxAgent) -> discoveryAgent)
        .rlpxAgentFactory((localNode, peerPrivileges, peerLookup) -> rlpxAgent)
        .nodeKey(nodeKey)
        .maintainedPeers(maintainedPeers)
        .metricsSystem(new NoOpMetricsSystem())
        .supportedCapabilities(EthProtocolHelper.LATEST);
  }
}
