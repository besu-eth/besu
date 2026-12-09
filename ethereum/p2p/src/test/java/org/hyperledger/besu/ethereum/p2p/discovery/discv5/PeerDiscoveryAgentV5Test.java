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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SECP256K1;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.ethereum.forkid.ForkId;
import org.hyperledger.besu.ethereum.forkid.ForkIdManager;
import org.hyperledger.besu.ethereum.p2p.config.DiscoveryConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.ImmutableNetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.DiscoveryPeer;
import org.hyperledger.besu.ethereum.p2p.discovery.DiscoveryPeerFactory;
import org.hyperledger.besu.ethereum.p2p.discovery.NodeRecordManager;
import org.hyperledger.besu.ethereum.p2p.discovery.discv4.internal.DiscoveryPeerV4;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.EthereumNodeRecord;
import org.hyperledger.besu.ethereum.p2p.peers.DefaultPeerId;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions.Action;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissionsDenylist;
import org.hyperledger.besu.ethereum.p2p.rlpx.ConnectSource;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgent;
import org.hyperledger.besu.metrics.StubMetricsSystem;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt64;
import org.awaitility.Awaitility;
import org.ethereum.beacon.discovery.MutableDiscoverySystem;
import org.ethereum.beacon.discovery.schema.EnrField;
import org.ethereum.beacon.discovery.schema.IdentitySchema;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.schema.NodeRecordFactory;
import org.ethereum.beacon.discovery.storage.BucketStats;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PeerDiscoveryAgentV5Test {

  @Mock private RlpxAgent rlpxAgent;
  @Mock private ForkIdManager forkIdManager;
  @Mock private NodeRecordManager nodeRecordManager;
  @Mock private MutableDiscoverySystem mockSystem;
  @Mock private DiscoveryPeerV4 localPeer;
  @Mock private NodeRecord localNodeRecord;

  private static final String PEER_ENR =
      "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
          + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
          + "mFwwIN0Y3CCdl-DdWRwgnZf";

  private NetworkingConfiguration config;
  private PeerDiscoveryAgentV5 agent;

  @BeforeEach
  void setUp() {
    config =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(
                DiscoveryConfiguration.create()
                    .setEnabled(true)
                    .setAdvertisedHost("127.0.0.1")
                    .setBindHost("0.0.0.0")
                    .setBindPort(0))
            .build();

    // Set up the nodeRecordManager mock chain for initializeLocalNodeRecord
    lenient().when(rlpxAgent.getIpv6ListeningPort()).thenReturn(Optional.empty());
    lenient().when(nodeRecordManager.getLocalNode()).thenReturn(Optional.of(localPeer));
    lenient().when(localPeer.getNodeRecord()).thenReturn(Optional.of(localNodeRecord));

    // Set up mock system to return localNodeRecord with UDP address
    lenient().when(mockSystem.getLocalNodeRecord()).thenReturn(localNodeRecord);
    lenient()
        .when(localNodeRecord.getUdpAddress())
        .thenReturn(Optional.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 30303)));

    // Default stubs for discoveryTick() — the scheduler fires immediately on successful start,
    // so these must be present to avoid NPEs from unstubbed Mockito returns.
    lenient().when(rlpxAgent.getConnectionCount()).thenReturn(0);
    lenient().when(rlpxAgent.getMaxPeers()).thenReturn(25);
    lenient()
        .when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.completedFuture(List.of()));
    lenient().when(mockSystem.streamLiveNodes()).thenAnswer(invocation -> Stream.empty());

    agent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> mockSystem);
  }

  @AfterEach
  void tearDown() {
    agent.stop();
  }

  @Test
  void startTwiceSecondCallFails() throws Exception {
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));

    final CompletableFuture<Integer> first = agent.start(1234);
    assertThat(first.get()).isEqualTo(30303);

    final CompletableFuture<Integer> second = agent.start(1234);
    assertThat(second).isCompletedExceptionally();
    assertThat(second)
        .failsWithin(1, TimeUnit.SECONDS)
        .withThrowableOfType(ExecutionException.class)
        .withCauseInstanceOf(IllegalStateException.class)
        .withMessageContaining("Unable to start an already started PeerDiscoveryAgentV5");
  }

  @Test
  void startAfterStopFails() {
    agent.stop();

    final CompletableFuture<Integer> result = agent.start(1234);
    assertThat(result).isCompletedExceptionally();
    assertThat(result)
        .failsWithin(1, TimeUnit.SECONDS)
        .withThrowableOfType(ExecutionException.class)
        .withCauseInstanceOf(IllegalStateException.class)
        .withMessageContaining("after it has been stopped");

    verify(mockSystem, never()).start();
  }

  @Test
  void schedulerStartsOnlyAfterSystemStartCompletes() {
    final CompletableFuture<Void> startFuture = new CompletableFuture<>();
    when(mockSystem.start()).thenReturn(startFuture);

    agent.start(1234);

    // system.start() hasn't completed yet — scheduler should not have fired
    verify(mockSystem, never()).searchForNewPeers();

    // Complete system.start() — scheduler should now start and fire discovery
    startFuture.complete(null);

    Awaitility.await()
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(() -> verify(mockSystem, atLeastOnce()).searchForNewPeers());
  }

  @Test
  void asyncStartFailureCleansUpDiscoverySystem() {
    when(mockSystem.start())
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("bind failed")));

    final CompletableFuture<Integer> result = agent.start(1234);
    assertThat(result).isCompletedExceptionally();
    // Agent should not be in stopped state — start failed, not stopped
    assertThat(agent.isStopped()).isFalse();
    // Discovery system should have been cleaned up
    verify(mockSystem).stop();
  }

  @Test
  void synchronousInitFailureResetsStartedState() {
    // Factory throws during create() — synchronous failure before system.start()
    final PeerDiscoveryAgentV5 failingAgent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> {
              throw new RuntimeException("factory exploded");
            });

    try {
      final CompletableFuture<Integer> result = failingAgent.start(1234);
      assertThat(result).isCompletedExceptionally();
      // Agent should not be in stopped state — start failed, not stopped
      assertThat(failingAgent.isStopped()).isFalse();
      // Verify started flag was reset — a second start() should fail with
      // "factory exploded" (not "already started")
      final CompletableFuture<Integer> retry = failingAgent.start(1234);
      assertThat(retry)
          .failsWithin(1, TimeUnit.SECONDS)
          .withThrowableOfType(ExecutionException.class)
          .withCauseInstanceOf(RuntimeException.class)
          .withMessageContaining("factory exploded");
    } finally {
      failingAgent.stop();
    }
  }

  @Test
  void startWhenDisabledReturnsZero() throws Exception {
    final NetworkingConfiguration disabledConfig =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(DiscoveryConfiguration.create().setEnabled(false))
            .build();

    final PeerDiscoveryAgentV5 disabledAgent =
        new PeerDiscoveryAgentV5(
            disabledConfig,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> mockSystem);

    try {
      final CompletableFuture<Integer> result = disabledAgent.start(1234);
      assertThat(result.get()).isEqualTo(0);

      // Verify no interaction with the discovery system
      verify(mockSystem, never()).start();
    } finally {
      disabledAgent.stop();
    }
  }

  @Test
  void candidatePeersFilteredByPeerPermissions() throws Exception {
    // Create a PeerPermissions that rejects all peers
    final PeerPermissions rejectAll =
        new PeerPermissions() {
          @Override
          public boolean isPermitted(
              final Peer localNode, final Peer remotePeer, final Action action) {
            return false;
          }
        };

    final NodeRecord peerRecord =
        NodeRecordFactory.DEFAULT.fromEnr(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf");

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.completedFuture(List.of(peerRecord)));

    final PeerDiscoveryAgentV5 restrictedAgent =
        new PeerDiscoveryAgentV5(
            config,
            rejectAll,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> mockSystem);

    try {
      restrictedAgent.start(1234);

      // Wait for at least one discovery tick to complete
      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .untilAsserted(() -> verify(mockSystem, atLeastOnce()).searchForNewPeers());

      // Peers should never be connected — they are rejected by permissions
      verify(rlpxAgent, never()).connect(any(), any(ConnectSource.class));
    } finally {
      restrictedAgent.stop();
    }
  }

  @Test
  public void shouldEvictPeerWhenPermissionsRevoked() throws Exception {
    final NodeRecord peerNodeRecord =
        NodeRecordFactory.DEFAULT.fromEnr(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf");
    final DiscoveryPeer discoveryPeer = DiscoveryPeerFactory.fromNodeRecord(peerNodeRecord, false);
    final PeerPermissionsDenylist denylist = PeerPermissionsDenylist.create();

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));

    final PeerDiscoveryAgentV5 restrictedAgent =
        new PeerDiscoveryAgentV5(
            config,
            denylist,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> mockSystem);

    // Pre-stub before start() so the stub is in place before the scheduler thread begins
    // invoking mockSystem from another thread.
    Mockito.when(mockSystem.getNodeRecordBuckets()).thenReturn(List.of(List.of(peerNodeRecord)));

    try {
      // Block on start() so the thenApply/whenComplete chain (which schedules the discovery
      // tick) has fully run before the test thread does anything else.
      restrictedAgent.start(1234).get();
      restrictedAgent.addPeer(discoveryPeer);
      Mockito.verify(mockSystem, Mockito.timeout(5000)).addNodeRecord(peerNodeRecord);

      denylist.add(discoveryPeer.getId());
      Mockito.verify(mockSystem, Mockito.timeout(10000)).deleteNodeRecord(discoveryPeer.getId());
    } finally {
      restrictedAgent.stop();
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableNodeRecords")
  void streamDiscoveredPeersSkipsUnusableLiveNode(
      final String description, final NodeRecord unusable) throws Exception {
    final NodeRecord usable = NodeRecordFactory.DEFAULT.fromEnr(PEER_ENR);
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.streamLiveNodes()).thenAnswer(invocation -> Stream.of(unusable, usable));

    agent.start(1234).get();

    assertThat(agent.streamDiscoveredPeers().map(DiscoveryPeer::getId))
        .containsExactly(DiscoveryPeerFactory.fromNodeRecord(usable, false).getId());
  }

  // A malformed key is left out: NodeRecord.getNodeId() decodes the key, and the discovery library
  // needs the node ID to place a record in its table, so such a record never reaches this path.
  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableNodeRecordsWithValidKey")
  void discoveryTickConnectsPeersWhenAnotherNodeIsUnusable(
      final String description, final NodeRecord unusable) throws Exception {
    final NodeRecord usable = NodeRecordFactory.DEFAULT.fromEnr(PEER_ENR);
    final Bytes usableId = DiscoveryPeerFactory.fromNodeRecord(usable, false).getId();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.completedFuture(List.of(unusable)));
    when(mockSystem.streamLiveNodes()).thenAnswer(invocation -> Stream.of(unusable, usable));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);

    agent.start(1234).get();

    Awaitility.await()
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () ->
                verify(rlpxAgent, atLeastOnce())
                    .connect(
                        argThat(peer -> peer.getId().equals(usableId)), eq(ConnectSource.DISCV5)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableNodeRecords")
  void getPeerReturnsEmptyForUnusableNode(final String description, final NodeRecord unusable)
      throws Exception {
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.lookupNode(any())).thenReturn(Optional.of(unusable));

    agent.start(1234).get();

    assertThat(agent.getPeer(new DefaultPeerId(Bytes.random(64)))).isEmpty();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableNodeRecords")
  void permissionsUpdateEvictsDeniedNodeWhenTableHoldsUnusableNode(
      final String description, final NodeRecord unusable) throws Exception {
    final NodeRecord usable = NodeRecordFactory.DEFAULT.fromEnr(PEER_ENR);
    final Bytes usableId = DiscoveryPeerFactory.fromNodeRecord(usable, false).getId();
    final PeerPermissionsDenylist denylist = PeerPermissionsDenylist.create();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.getNodeRecordBuckets()).thenReturn(List.of(List.of(unusable, usable)));
    final PeerDiscoveryAgentV5 restrictedAgent = agentWithPermissions(denylist);

    try {
      restrictedAgent.start(1234).get();

      denylist.add(usableId);

      verify(mockSystem, Mockito.timeout(5000)).deleteNodeRecord(usableId);
      verify(mockSystem, never()).deleteNodeRecord(argThat(id -> !id.equals(usableId)));
    } finally {
      restrictedAgent.stop();
    }
  }

  @Test
  void permissionsUpdateEvictsDeniedNodeWithoutAddressByNodeId() throws Exception {
    final NodeRecord addressless = nodeRecordWithoutAddress();
    final Bytes addresslessId = EthereumNodeRecord.uncompressedPublicKey(addressless);
    final PeerPermissionsDenylist denylist = PeerPermissionsDenylist.create();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.getNodeRecordBuckets()).thenReturn(List.of(List.of(addressless)));
    final PeerDiscoveryAgentV5 restrictedAgent = agentWithPermissions(denylist);

    try {
      restrictedAgent.start(1234).get();

      // Checked by node ID, as when the record entered the table.
      denylist.add(addresslessId);

      verify(mockSystem, Mockito.timeout(5000)).deleteNodeRecord(addresslessId);
    } finally {
      restrictedAgent.stop();
    }
  }

  private PeerDiscoveryAgentV5 agentWithPermissions(final PeerPermissions permissions) {
    return new PeerDiscoveryAgentV5(
        config,
        permissions,
        forkIdManager,
        nodeRecordManager,
        rlpxAgent,
        new NoOpMetricsSystem(),
        false,
        (nodeRecord, listener) -> mockSystem);
  }

  // Remote ENRs that can sit in the DiscV5 table but cannot become a dialable peer.
  static Stream<Arguments> unusableNodeRecords() {
    return Stream.concat(
        unusableNodeRecordsWithValidKey(),
        Stream.of(Arguments.of("malformed key", nodeRecordWithMalformedKey())));
  }

  static Stream<Arguments> unusableNodeRecordsWithValidKey() {
    return Stream.of(
        Arguments.of("no address", nodeRecordWithoutAddress()),
        Arguments.of("out-of-range TCP port", nodeRecordWithOutOfRangeTcpPort()));
  }

  private static NodeRecord nodeRecordWithoutAddress() {
    return nodeRecord(randomCompressedKey(), List.of());
  }

  // The discovery library only uses the UDP endpoint, so a bad TCP port does not keep it out.
  private static NodeRecord nodeRecordWithOutOfRangeTcpPort() {
    return nodeRecord(
        randomCompressedKey(),
        List.of(
            new EnrField(EnrField.IP_V4, Bytes.of(192, 0, 2, 1)),
            new EnrField(EnrField.TCP, 70000),
            new EnrField(EnrField.UDP, 30303)));
  }

  private static NodeRecord nodeRecordWithMalformedKey() {
    return nodeRecord(
        Bytes.concatenate(Bytes.of(0x05), Bytes.random(32)),
        List.of(
            new EnrField(EnrField.IP_V4, Bytes.of(192, 0, 2, 1)),
            new EnrField(EnrField.TCP, 30303),
            new EnrField(EnrField.UDP, 30303)));
  }

  private static Bytes randomCompressedKey() {
    final SignatureAlgorithm secp256k1 = new SECP256K1();
    return secp256k1.compressPublicKey(secp256k1.generateKeyPair().getPublicKey());
  }

  private static NodeRecord nodeRecord(final Bytes compressedKey, final List<EnrField> fields) {
    final List<EnrField> allFields = new ArrayList<>();
    allFields.add(new EnrField(EnrField.ID, IdentitySchema.V4));
    allFields.add(new EnrField(EnrField.PKEY_SECP256K1, compressedKey));
    allFields.addAll(fields);
    return NodeRecordFactory.DEFAULT.createFromValues(UInt64.ONE, allFields);
  }

  static Stream<Object> malformedEthEntries() {
    final Bytes hash = Bytes.fromHexString("0xfc64ec04");
    return Stream.of(
        List.of(List.of(hash, Bytes.fromHexString("0x010203040506070809"))),
        List.of(List.of(hash, Bytes.fromHexString("0x00118c30"))),
        List.of(List.of(hash)),
        List.of());
  }

  @ParameterizedTest
  @MethodSource("malformedEthEntries")
  void checkForkIdRejectsPeerWhoseEthEntryCannotBeDecoded(final Object ethEntry) {
    final DiscoveryPeer peer = peerWithEthEntry(Optional.of(ethEntry));

    assertThat(peer.hasMalformedForkId()).isTrue();
    assertThat(agent.checkForkId(peer)).isFalse();
  }

  @Test
  void checkForkIdAcceptsPeerWithoutEthEntry() {
    final DiscoveryPeer peer = peerWithEthEntry(Optional.empty());

    assertThat(peer.hasMalformedForkId()).isFalse();
    assertThat(agent.checkForkId(peer)).isTrue();
  }

  @Test
  void forkIdFromStatusReplacesMalformedEthEntry() {
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);
    final DiscoveryPeer peer = peerWithEthEntry(Optional.of(List.of()));

    peer.setForkId(new ForkId(Bytes.fromHexString("0xfc64ec04"), 1150000L));

    assertThat(peer.hasMalformedForkId()).isFalse();
    assertThat(agent.checkForkId(peer)).isTrue();
  }

  private static DiscoveryPeer peerWithEthEntry(final Optional<Object> ethEntry) {
    final DiscoveryPeer peer =
        DiscoveryPeerFactory.fromNodeRecord(
            NodeRecordFactory.DEFAULT.fromEnr(
                "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                    + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                    + "mFwwIN0Y3CCdl-DdWRwgnZf"),
            false);
    final List<EnrField> fields = new ArrayList<>();
    fields.add(new EnrField(EnrField.ID, IdentitySchema.V4));
    ethEntry.ifPresent(entry -> fields.add(new EnrField("eth", entry)));
    peer.setNodeRecord(NodeRecordFactory.DEFAULT.createFromValues(UInt64.ONE, fields));
    return peer;
  }

  @Test
  void candidatePeersAllowedWithNoopPermissions() throws Exception {
    final NodeRecord peerRecord =
        NodeRecordFactory.DEFAULT.fromEnr(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf");

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.completedFuture(List.of(peerRecord)));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);

    // Agent with NOOP permissions (the default setUp agent) — permissions should not interfere
    agent.start(1234);

    // With NOOP permissions, the peer is not rejected by permissions - it reaches connect().
    Awaitility.await()
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () -> verify(rlpxAgent, atLeastOnce()).connect(any(), eq(ConnectSource.DISCV5)));
  }

  @Test
  void discoveryTickDoesNotReconnectAlreadyConnectingLiveNodes() throws Exception {
    final NodeRecord liveRecord =
        NodeRecordFactory.DEFAULT.fromEnr(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf");

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers()).thenReturn(CompletableFuture.completedFuture(List.of()));
    when(mockSystem.streamLiveNodes()).thenAnswer(invocation -> Stream.of(liveRecord));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);
    when(rlpxAgent.isConnectingOrConnected(any())).thenReturn(true);

    agent.start(1234);

    Awaitility.await()
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(() -> verify(mockSystem, atLeastOnce()).searchForNewPeers());

    verify(rlpxAgent, never()).connect(any(), any(ConnectSource.class));
  }

  @Test
  void discoveryTickConnectsKnownLiveNodeNeverAttempted() throws Exception {
    final NodeRecord liveRecord =
        NodeRecordFactory.DEFAULT.fromEnr(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf");

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers()).thenReturn(CompletableFuture.completedFuture(List.of()));
    when(mockSystem.streamLiveNodes()).thenAnswer(invocation -> Stream.of(liveRecord));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);

    agent.start(1234);

    Awaitility.await()
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () -> verify(rlpxAgent, atLeastOnce()).connect(any(), eq(ConnectSource.DISCV5)));
  }

  @Test
  void discoveryRunsWhenPeerCountBelowConfiguredMinimumRatio() throws Exception {
    // With 20 connections out of 25 max peers:
    //   default ratio 0.8 → 20 >= 20 → hasSufficientPeers() is true → discovery throttles to the
    // steady cadence
    //   custom  ratio 0.9 → 20 >= 22.5 → hasSufficientPeers() is false → discovery runs
    // This verifies that the config value is actually read rather than the old hard-coded 0.8.
    when(rlpxAgent.getConnectionCount()).thenReturn(20);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);

    final NetworkingConfiguration customConfig =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(
                DiscoveryConfiguration.create()
                    .setEnabled(true)
                    .setAdvertisedHost("127.0.0.1")
                    .setBindHost("0.0.0.0")
                    .setBindPort(0)
                    .setDiscV5MinimumPeerRatio(0.9))
            .build();

    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));

    final PeerDiscoveryAgentV5 customAgent =
        new PeerDiscoveryAgentV5(
            customConfig,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            new NoOpMetricsSystem(),
            false,
            (nodeRecord, listener) -> mockSystem);

    try {
      customAgent.start(1234).get();

      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .untilAsserted(() -> verify(mockSystem, atLeastOnce()).searchForNewPeers());
    } finally {
      customAgent.stop();
    }
  }

  private PeerDiscoveryAgentV5 agentWithIntervals(
      final int fastIntervalSeconds, final int steadyIntervalSeconds) {
    final NetworkingConfiguration customConfig =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(
                DiscoveryConfiguration.create()
                    .setEnabled(true)
                    .setAdvertisedHost("127.0.0.1")
                    .setBindHost("0.0.0.0")
                    .setBindPort(0)
                    .setDiscV5FastDiscoveryIntervalSeconds(fastIntervalSeconds)
                    .setDiscV5DiscoveryIntervalSeconds(steadyIntervalSeconds))
            .build();
    return new PeerDiscoveryAgentV5(
        customConfig,
        PeerPermissions.NOOP,
        forkIdManager,
        nodeRecordManager,
        rlpxAgent,
        new NoOpMetricsSystem(),
        false,
        (nodeRecord, listener) -> mockSystem);
  }

  @Test
  void saturatedNodeSkipsRoundsWithinSteadyInterval() throws Exception {
    when(rlpxAgent.getConnectionCount()).thenReturn(20);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));

    final PeerDiscoveryAgentV5 customAgent = agentWithIntervals(3600, 3600);
    try {
      customAgent.start(1234).get();
      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(5, TimeUnit.SECONDS)
          .untilAsserted(() -> verify(mockSystem, times(1)).searchForNewPeers());

      customAgent.runDiscoveryTick().get();

      // Bootstrap round happened well inside the 3600 s steady interval, so this tick is throttled.
      verify(mockSystem, times(1)).searchForNewPeers();
    } finally {
      customAgent.stop();
    }
  }

  @Test
  void saturatedNodeRunsRoundAfterSteadyInterval() throws Exception {
    when(rlpxAgent.getConnectionCount()).thenReturn(20);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));

    final PeerDiscoveryAgentV5 customAgent = agentWithIntervals(3600, 1);
    try {
      customAgent.start(1234).get();

      // Each poll drives one tick; once the 1 s steady interval elapses a second round runs, so a
      // saturated agent throttles rather than going dormant.
      Awaitility.await()
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .atMost(15, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                customAgent.runDiscoveryTick().get();
                verify(mockSystem, atLeast(2)).searchForNewPeers();
              });
    } finally {
      customAgent.stop();
    }
  }

  @Test
  void roundSkippedWhileInProgressDoesNotConsumeSteadyInterval() throws Exception {
    when(rlpxAgent.getConnectionCount()).thenReturn(20);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    final CompletableFuture<Collection<NodeRecord>> inFlight = new CompletableFuture<>();
    when(mockSystem.searchForNewPeers())
        .thenReturn(inFlight)
        .thenReturn(CompletableFuture.completedFuture(List.of()));

    final PeerDiscoveryAgentV5 customAgent = agentWithIntervals(3600, 1);
    try {
      customAgent.start(1234).get();
      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(5, TimeUnit.SECONDS)
          .untilAsserted(() -> verify(mockSystem, times(1)).searchForNewPeers());

      // Lower-bound wait so the 1 s steady interval has expired. Oversleeping is harmless: the
      // agent
      // only ticks when driven below, so this is not a "nothing happened" window.
      Thread.sleep(1_200);

      // Steady interval is open, but the first round is still in flight, so no round starts.
      customAgent.runDiscoveryTick().get();
      verify(mockSystem, times(1)).searchForNewPeers();

      inFlight.complete(List.of());

      // The skipped attempt must not have reset the steady-interval timer: the next tick runs a
      // round immediately instead of waiting another full interval.
      customAgent.runDiscoveryTick().get();
      verify(mockSystem, times(2)).searchForNewPeers();
    } finally {
      customAgent.stop();
    }
  }

  @Test
  void metricsReflectDiscoverySystemBucketStats() throws Exception {
    final StubMetricsSystem stubMetrics = new StubMetricsSystem();

    final BucketStats bucketStats = mock(BucketStats.class);
    when(mockSystem.getBucketStats()).thenReturn(bucketStats);
    when(bucketStats.getTotalLiveNodeCount()).thenReturn(5);
    when(bucketStats.getTotalNodeCount()).thenReturn(12);

    final PeerDiscoveryAgentV5 metricsAgent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            stubMetrics,
            false,
            (nodeRecord, listener) -> mockSystem);
    try {
      when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
      metricsAgent.start(1234).get();

      assertThat(stubMetrics.getGaugeValue("discv5_live_nodes_current")).isEqualTo(5.0);
      assertThat(stubMetrics.getGaugeValue("discv5_total_nodes_current")).isEqualTo(12.0);

      // Verify gauge is live — reflects updated values
      when(bucketStats.getTotalLiveNodeCount()).thenReturn(10);
      assertThat(stubMetrics.getGaugeValue("discv5_live_nodes_current")).isEqualTo(10.0);
    } finally {
      metricsAgent.stop();
    }
  }

  @Test
  void discoveryRoundSuccess_incrementsSuccessOutcomeCounter() throws Exception {
    final StubMetricsSystem stubMetrics = new StubMetricsSystem();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers()).thenReturn(CompletableFuture.completedFuture(List.of()));

    final PeerDiscoveryAgentV5 metricsAgent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            stubMetrics,
            false,
            (nodeRecord, listener) -> mockSystem);
    try {
      metricsAgent.start(1234).get();

      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .untilAsserted(
              () ->
                  assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "success"))
                      .isGreaterThanOrEqualTo(1));
      assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "timeout")).isZero();
    } finally {
      metricsAgent.stop();
    }
  }

  @Test
  void discoveryRoundNonTimeoutFailure_incrementsErrorOutcomeCounter() throws Exception {
    final StubMetricsSystem stubMetrics = new StubMetricsSystem();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("lookup failed")));

    final PeerDiscoveryAgentV5 metricsAgent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            stubMetrics,
            false,
            (nodeRecord, listener) -> mockSystem);
    try {
      metricsAgent.start(1234).get();

      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .untilAsserted(
              () ->
                  assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "error"))
                      .isGreaterThanOrEqualTo(1));
      assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "success")).isZero();
      assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "timeout")).isZero();
    } finally {
      metricsAgent.stop();
    }
  }

  @Test
  void discoveryRoundTimeout_incrementsTimeoutOutcomeCounter() throws Exception {
    final StubMetricsSystem stubMetrics = new StubMetricsSystem();
    when(mockSystem.start()).thenReturn(CompletableFuture.completedFuture(null));
    when(mockSystem.searchForNewPeers())
        .thenReturn(CompletableFuture.failedFuture(new TimeoutException("round timed out")));

    final PeerDiscoveryAgentV5 metricsAgent =
        new PeerDiscoveryAgentV5(
            config,
            PeerPermissions.NOOP,
            forkIdManager,
            nodeRecordManager,
            rlpxAgent,
            stubMetrics,
            false,
            (nodeRecord, listener) -> mockSystem);
    try {
      metricsAgent.start(1234).get();

      Awaitility.await()
          .pollInterval(50, TimeUnit.MILLISECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .untilAsserted(
              () ->
                  assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "timeout"))
                      .isGreaterThanOrEqualTo(1));
      assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "success")).isZero();
      assertThat(stubMetrics.getCounterValue("discv5_discovery_round_total", "error")).isZero();
    } finally {
      metricsAgent.stop();
    }
  }
}
