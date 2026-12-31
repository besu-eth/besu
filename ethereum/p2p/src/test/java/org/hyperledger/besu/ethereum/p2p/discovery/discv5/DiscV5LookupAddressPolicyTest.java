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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SecureRandomProvider;
import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.cryptoservices.NodeKeyUtils;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.forkid.ForkId;
import org.hyperledger.besu.ethereum.forkid.ForkIdManager;
import org.hyperledger.besu.ethereum.p2p.config.DiscoveryConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.ImmutableNetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.PeerDiscoveryAgent;
import org.hyperledger.besu.ethereum.p2p.discovery.dns.EthereumNodeRecord;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.ConnectSource;
import org.hyperledger.besu.ethereum.p2p.rlpx.RlpxAgent;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.nat.NatService;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.net.DatagramSocket;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.awaitility.Awaitility;
import org.ethereum.beacon.discovery.DiscoverySystemBuilder;
import org.ethereum.beacon.discovery.MutableDiscoverySystem;
import org.ethereum.beacon.discovery.crypto.Secp256k1;
import org.ethereum.beacon.discovery.crypto.Signer;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.schema.NodeRecordBuilder;
import org.ethereum.beacon.discovery.storage.KBuckets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * DiscV5 lookup results (records returned in NODES responses by a peer we queried) must not be
 * dialed over RLPx at addresses that are never a peer, such as link-local addresses and cloud
 * instance metadata endpoints. Runs a real Besu DiscV5 agent against a stock discovery library node
 * that returns signed records at such addresses, alongside records at an address it may
 * legitimately introduce, which must still be dialed.
 *
 * <p>Both nodes are on loopback, as they must be in a test, so this cannot exercise the rule that a
 * peer may only introduce addresses no more private than itself: a loopback peer may introduce
 * anything. {@code PeerAddressPolicyTest} and {@code PeerDiscoveryAgentFactoryV5Test} cover that.
 */
class DiscV5LookupAddressPolicyTest {

  private static final SecureRandom RANDOM = SecureRandomProvider.createSecureRandom();
  private static final BigInteger CURVE_N =
      new BigInteger("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141", 16);

  private MutableDiscoverySystem attacker;
  private PeerDiscoveryAgent victim;

  record Dial(String host, int port, ConnectSource source) {}

  @AfterEach
  void tearDown() {
    if (victim != null) {
      victim.stop();
    }
    if (attacker != null) {
      attacker.stop();
    }
  }

  @Test
  void lookupResultsAtAnAddressThatIsNeverAPeerAreNotDialed() throws Exception {
    // ---- Attacker: stock library node ----
    final int attackerPort = freeUdpPort();
    final Signer attackerSigner = randomSigner();
    final NodeRecord attackerRecord =
        new NodeRecordBuilder()
            .signer(attackerSigner)
            // No tcp: the attacker itself is not dialable, so only crafted records are.
            .address("127.0.0.1", attackerPort, Optional.empty(), Optional.empty())
            .build();
    final DiscoverySystemBuilder attackerBuilder =
        new DiscoverySystemBuilder()
            .signer(attackerSigner)
            .localNodeRecord(attackerRecord)
            .listen("127.0.0.1", attackerPort)
            // Avoid the attacker's own maintenance pinging / querying the crafted records.
            .recursiveLookupInterval(Duration.ofHours(1))
            .lifeCheckInterval(Duration.ofHours(1));
    attacker = attackerBuilder.buildMutable();

    // Repro shortcut: the stock FINDNODE handler only answers from LIVE bucket entries. A real
    // attacker would patch their node to return arbitrary records; here we mark them live.
    final Field bucketsField = DiscoverySystemBuilder.class.getDeclaredField("nodeBucketStorage");
    bucketsField.setAccessible(true);
    final KBuckets attackerBuckets = (KBuckets) bucketsField.get(attackerBuilder);

    // Crafted records: validly signed, fresh keys, no eth entry.
    final List<NodeRecord> crafted = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      crafted.add(liveCraftedRecord(attackerBuckets, "169.254.169.254", 30303, 80));
    }
    // Metadata endpoints that no scope rule would catch
    for (int i = 0; i < 2; i++) {
      crafted.add(liveCraftedRecord(attackerBuckets, "100.100.100.200", 30303, 8545));
      crafted.add(liveCraftedRecord(attackerBuckets, "168.63.129.16", 30303, 80));
    }
    // An address the loopback attacker may legitimately introduce: proves the round still dials
    // what it should
    for (int i = 0; i < 12; i++) {
      crafted.add(liveCraftedRecord(attackerBuckets, "10.11.12." + (i + 1), 30303, 30303));
    }

    assertThat(attacker.streamLiveNodes().count()).isEqualTo(crafted.size());
    attacker.start().get(10, TimeUnit.SECONDS);

    // ---- Victim: real Besu DiscV5 agent ----
    final int victimPort = freeUdpPort();
    final NetworkingConfiguration config =
        ImmutableNetworkingConfiguration.builder()
            .discoveryConfiguration(
                DiscoveryConfiguration.create()
                    .setEnabled(true)
                    .setBindHost("127.0.0.1")
                    .setBindPort(victimPort)
                    .setAdvertisedHost("127.0.0.1")
                    .setEnrBootnodes(List.of(EthereumNodeRecord.fromNodeRecord(attackerRecord))))
            .build();

    final NodeKey nodeKey = NodeKeyUtils.generate();
    final ForkIdManager forkIdManager = mock(ForkIdManager.class);
    when(forkIdManager.getForkIdForChainHead())
        .thenReturn(new ForkId(Bytes.fromHexString("0x01020304"), 0L));
    when(forkIdManager.peerCheck(any(ForkId.class))).thenReturn(true);

    final List<Dial> dials = new CopyOnWriteArrayList<>();
    final RlpxAgent rlpxAgent = mock(RlpxAgent.class);
    when(rlpxAgent.getConnectionCount()).thenReturn(0);
    when(rlpxAgent.getMaxPeers()).thenReturn(25);
    when(rlpxAgent.isConnectingOrConnected(any())).thenReturn(false);
    when(rlpxAgent.getIpv6ListeningPort()).thenReturn(Optional.empty());
    when(rlpxAgent.connect(any(Peer.class), any(ConnectSource.class)))
        .thenAnswer(
            inv -> {
              final Peer peer = inv.getArgument(0);
              final ConnectSource source = inv.getArgument(1);
              final Dial dial =
                  new Dial(
                      peer.getEnodeURL().getIpAsString(),
                      peer.getEnodeURL().getListeningPortOrZero(),
                      source);
              dials.add(dial);
              return new CompletableFuture<>();
            });

    victim =
        new PeerDiscoveryAgentFactoryV5(
                nodeKey,
                config,
                PeerPermissions.NOOP,
                new NatService(Optional.empty()),
                new NoOpMetricsSystem(),
                new InMemoryKeyValueStorageProvider(),
                forkIdManager)
            .create(rlpxAgent);
    victim.start(30303).get(10, TimeUnit.SECONDS);

    // The allowed records come back in the same NODES responses as the disallowed ones, so once
    // they are dialed the round has proposed every candidate it was going to.
    Awaitility.await()
        .atMost(Duration.ofSeconds(90))
        .pollInterval(Duration.ofMillis(250))
        .until(() -> dials.stream().anyMatch(d -> d.host().startsWith("10.11.12.")));
    // Give the remaining candidates of the same round a moment to be dialed.
    Thread.sleep(1000);

    assertThat(dials).allMatch(d -> d.source() == ConnectSource.DISCV5);
    assertThat(dials)
        .noneMatch(d -> d.host().equals("169.254.169.254"))
        .noneMatch(d -> d.host().equals("100.100.100.200"))
        .noneMatch(d -> d.host().equals("168.63.129.16"))
        .allMatch(d -> d.host().startsWith("10.11.12.") && d.port() == 30303);
  }

  /**
   * A crafted record that is live in the attacker's buckets. A fresh key can land in a bucket that
   * is already full, where it would not be live, so keys are drawn until one fits.
   */
  private NodeRecord liveCraftedRecord(
      final KBuckets buckets, final String ip, final int udp, final int tcp) {
    while (true) {
      final NodeRecord record = craftedRecord(ip, udp, tcp);
      buckets.onNodeContacted(record);
      if (attacker.streamLiveNodes().anyMatch(r -> r.getNodeId().equals(record.getNodeId()))) {
        return record;
      }
    }
  }

  private static NodeRecord craftedRecord(final String ip, final int udp, final int tcp) {
    final Signer signer = randomSigner();
    return withEthEntry(
        new NodeRecordBuilder()
            .signer(signer)
            .address(ip, udp, Optional.of(tcp), Optional.empty())
            .build(),
        signer);
  }

  /**
   * Adds an {@code eth} fork ID entry, as an execution client advertises, and signs the record
   * again. Without it, the record is not dialed.
   */
  static NodeRecord withEthEntry(final NodeRecord record, final Signer signer) {
    record.set("eth", List.of(List.of(Bytes.fromHexString("0x01020304"), Bytes.EMPTY)));
    record.sign(signer);
    return record;
  }

  static int freeUdpPort() throws Exception {
    try (DatagramSocket s = new DatagramSocket(0)) {
      return s.getLocalPort();
    }
  }

  static Signer randomSigner() {
    BigInteger priv;
    do {
      priv = new BigInteger(256, RANDOM);
    } while (priv.signum() == 0 || priv.compareTo(CURVE_N) >= 0);
    final BigInteger key = priv;
    final Bytes compressed = Secp256k1.compressedPublicKey(key);
    return new Signer() {
      @Override
      public Bytes deriveECDHKeyAgreement(final Bytes remotePubKey) {
        return Secp256k1.ecdh(key, remotePubKey);
      }

      @Override
      public Bytes sign(final Bytes32 messageHash) {
        return Secp256k1.sign(key, messageHash);
      }

      @Override
      public Bytes deriveCompressedPublicKeyFromPrivate() {
        return compressed;
      }
    };
  }
}
