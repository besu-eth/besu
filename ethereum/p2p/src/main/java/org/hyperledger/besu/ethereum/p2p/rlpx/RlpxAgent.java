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
package org.hyperledger.besu.ethereum.p2p.rlpx;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;

import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.ethereum.p2p.config.RlpxConfiguration;
import org.hyperledger.besu.ethereum.p2p.discovery.DiscoveryPeer;
import org.hyperledger.besu.ethereum.p2p.network.exceptions.IncompatiblePeerException;
import org.hyperledger.besu.ethereum.p2p.network.exceptions.PeerDisconnectedException;
import org.hyperledger.besu.ethereum.p2p.peers.LocalNode;
import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.peers.PeerAddressPolicy;
import org.hyperledger.besu.ethereum.p2p.peers.PeerPrivileges;
import org.hyperledger.besu.ethereum.p2p.permissions.PeerPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.ConnectionInitializer;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnectionEvents;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerLookup;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerRlpxPermissions;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.netty.NettyConnectionInitializer;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.PeerConnectionGatekeeper;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.data.EnodeURL;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;
import org.hyperledger.besu.util.Subscribers;

import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RlpxAgent {
  private static final Logger LOG = LoggerFactory.getLogger(RlpxAgent.class);

  /**
   * Singleton sentinel thrown when no ProtocolManager accepts an outbound connection. Capturing a
   * full stack trace on every peer-gate rejection allocates ~1-3 KB and calls a JVM native each
   * time; at high connection-attempt rates this adds measurable GC pressure. Using a stackless
   * singleton avoids that cost, following the same pattern as Netty's
   * StacklessClosedChannelException.
   */
  // Intentional static Throwable: this is a stackless sentinel used to avoid allocating a fresh
  // RuntimeException (and capturing a stack trace) on every peer-gate rejection. The singleton
  // is safe because it carries no mutable state and its stack trace is always empty.
  @SuppressWarnings("StaticAssignmentOfThrowable")
  private static final RuntimeException NO_PROTOCOL_MANAGER_EXCEPTION =
      new RuntimeException("None of the ProtocolManagers wants to connect to this peer") {
        @Override
        public synchronized Throwable fillInStackTrace() {
          return this;
        }
      };

  // Intentional static Throwable: a stackless, stateless sentinel like the one above, so DiscV4
  // dials refused at the pending cap allocate nothing.
  @SuppressWarnings("StaticAssignmentOfThrowable")
  private static final RuntimeException PENDING_DISCOVERY_CONNECTIONS_EXCEPTION =
      new RuntimeException("Too many outbound connections from discovery already in progress") {
        @Override
        public synchronized Throwable fillInStackTrace() {
          return this;
        }
      };

  private final LocalNode localNode;
  private final PeerConnectionEvents connectionEvents;
  private final ConnectionInitializer connectionInitializer;
  private final Subscribers<ConnectCallback> connectSubscribers = Subscribers.create();
  private volatile PeerConnectionGatekeeper peerConnectionGatekeeper;
  private final PeerRlpxPermissions peerPermissions;
  private final PeerPrivileges peerPrivileges;
  private final AtomicBoolean started = new AtomicBoolean(false);
  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private volatile ConnectionInitializer.ListeningAddresses listeningAddresses;
  private final int maxPeers;
  private final Supplier<Stream<PeerConnection>> allConnectionsSupplier;
  private final Supplier<Stream<PeerConnection>> allActiveConnectionsSupplier;
  private final Cache<Bytes, CompletableFuture<PeerConnection>> peersConnectingCache =
      CacheBuilder.newBuilder()
          .expireAfterWrite(
              Duration.ofSeconds(30L)) // we will at most try to connect every 30 seconds
          .concurrencyLevel(1)
          .build();
  // A DiscV4 bond triggers an outbound dial to a peer-chosen node id, so fresh ids bypass the
  // per-id dedup in peersConnectingCache. Bounding these in-flight dials stops a bond flood from
  // holding an unbounded number of handshaking sockets. Peers skipped at the cap stay bonded and
  // are dialed later by DefaultP2PNetwork's periodic connection sweep.
  private final AtomicInteger pendingDiscV4Connections = new AtomicInteger();
  private final LabelledMetric<Counter> connectAttemptCounter;
  private final LabelledMetric<Counter> connectOutcomeCounter;
  private final LabelledMetric<Counter> discoveredPeerAddressRejectedCounter;

  private RlpxAgent(
      final LocalNode localNode,
      final PeerConnectionEvents connectionEvents,
      final ConnectionInitializer connectionInitializer,
      final PeerRlpxPermissions peerPermissions,
      final PeerPrivileges peerPrivileges,
      final int maxPeers,
      final Supplier<Stream<PeerConnection>> allConnectionsSupplier,
      final Supplier<Stream<PeerConnection>> allActiveConnectionsSupplier,
      final LabelledMetric<Counter> connectAttemptCounter,
      final LabelledMetric<Counter> connectOutcomeCounter,
      final LabelledMetric<Counter> discoveredPeerAddressRejectedCounter) {
    this.localNode = localNode;
    this.connectionEvents = connectionEvents;
    this.connectionInitializer = connectionInitializer;
    this.peerPermissions = peerPermissions;
    this.peerPrivileges = peerPrivileges;
    this.maxPeers = maxPeers;
    this.allConnectionsSupplier = allConnectionsSupplier;
    this.allActiveConnectionsSupplier = allActiveConnectionsSupplier;
    this.connectAttemptCounter = connectAttemptCounter;
    this.connectOutcomeCounter = connectOutcomeCounter;
    this.discoveredPeerAddressRejectedCounter = discoveredPeerAddressRejectedCounter;
  }

  public static Builder builder() {
    return new Builder();
  }

  public CompletableFuture<Integer> start() {
    if (!started.compareAndSet(false, true)) {
      return CompletableFuture.failedFuture(
          new IllegalStateException(
              "Unable to start an already started " + getClass().getSimpleName()));
    }

    setupListeners();
    return connectionInitializer
        .start()
        .thenApply(
            (addresses) -> {
              this.listeningAddresses = addresses;
              LOG.info("P2P RLPx agent started and listening on {}.", addresses.ipv4Address());
              addresses
                  .ipv6Address()
                  .ifPresent(ipv6 -> LOG.info("P2P RLPx agent also listening on IPv6: {}", ipv6));
              return addresses.ipv4Address().getPort();
            })
        .whenComplete(
            (res, err) -> {
              if (err != null) {
                // the detail of this error is already logged by the completeExceptionally() call in
                // NettyConnectionInitializer
                LOG.error("Failed to start P2P RLPx agent. Check for port conflicts.");
              }
            });
  }

  /**
   * Returns the local IPv6 listening port after startup, if dual-stack is active.
   *
   * <p>Only valid after {@link #start()} has completed.
   *
   * @return the bound IPv6 port, or empty if no IPv6 socket was bound
   */
  public Optional<Integer> getIpv6ListeningPort() {
    if (listeningAddresses == null) {
      return Optional.empty();
    }
    return listeningAddresses.ipv6Address().map(InetSocketAddress::getPort);
  }

  public CompletableFuture<Void> stop() {
    if (!started.get() || !stopped.compareAndSet(false, true)) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Illegal attempt to stop " + getClass().getSimpleName()));
    }

    streamConnections().forEach((conn) -> conn.disconnect(DisconnectReason.CLIENT_QUITTING));
    return connectionInitializer.stop();
  }

  public Stream<PeerConnection> streamConnections() {
    try {
      return allConnectionsSupplier.get();
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  public Stream<PeerConnection> streamActiveConnections() {
    try {
      return allActiveConnectionsSupplier.get();
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  public int getConnectionCount() {
    try {
      return (int) allActiveConnectionsSupplier.get().count();
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Checks whether a connection to this peer already exists or is already in flight, without
   * initiating a new attempt.
   *
   * @param peerId the ID of the peer to check
   * @return {@code true} if a connection to this peer is already established or in progress
   */
  public boolean isConnectingOrConnected(final Bytes peerId) {
    if (peersConnectingCache.asMap().containsKey(peerId)) {
      return true;
    }
    try {
      return allConnectionsSupplier
          .get()
          .anyMatch(c -> c.getPeer().getId().equals(peerId) && !c.isDisconnected());
    } catch (final Exception e) {
      throw new RuntimeException("Failed to check connection state for peer " + peerId, e);
    }
  }

  public void disconnect(final Bytes peerId, final DisconnectReason reason) {
    try {
      allActiveConnectionsSupplier
          .get()
          .filter(c -> c.getPeer().getId().equals(peerId))
          .forEach(c -> c.disconnect(reason));
      final CompletableFuture<PeerConnection> peerConnectionCompletableFuture =
          getMapOfCompletableFutures().get(peerId);
      if (peerConnectionCompletableFuture != null) {
        if (!peerConnectionCompletableFuture.isDone()) {
          peerConnectionCompletableFuture.cancel(true);
        } else if (!peerConnectionCompletableFuture.isCompletedExceptionally()
            && !peerConnectionCompletableFuture.isCancelled()) {
          peerConnectionCompletableFuture.get().disconnect(reason);
        }
      }
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Connect to the peer, recording the originating source for metrics. The source counter is only
   * incremented for a genuinely new outbound attempt - not for a call that is coalesced onto an
   * already in-flight connection to the same peer, nor for one rejected before an attempt is ever
   * made (not ready, not listening, not permitted, or gated).
   *
   * <p>A peer from DiscV4 or DiscV5 is refused if its address is one that is never a peer, such as
   * a link-local address or a cloud instance metadata endpoint (see {@link
   * PeerAddressPolicy#isAllowedPeerAddress}). Whether a peer could legitimately be at a loopback or
   * private address is decided when its record is learned, where the address it came from is known.
   * {@link ConnectSource#ADMIN} and {@link ConnectSource#MAINTAIN} are not checked here: they cover
   * configured peers, and DefaultP2PNetwork filters the discovered peers it dials with {@code
   * MAINTAIN} itself.
   *
   * @param peer The peer to connect to
   * @param source The originating source of this connection attempt
   * @return A future that will resolve to the existing or newly-established connection with this
   *     peer.
   */
  public CompletableFuture<PeerConnection> connect(final Peer peer, final ConnectSource source) {
    if ((source == ConnectSource.DISCV4 || source == ConnectSource.DISCV5)
        && !isDiscoveredPeerAddressAllowed(peer)) {
      discoveredPeerAddressRejectedCounter.labels(source.label()).inc();
      LOG.atDebug()
          .setMessage("Not connecting to {} peer {}: its address {} is not allowed")
          .addArgument(source::label)
          .addArgument(peer::getLoggableId)
          .addArgument(() -> peer.getEnodeURL().getIpAsString())
          .log();
      return CompletableFuture.failedFuture(
          new IllegalArgumentException(
              "Address not allowed for discovered peer: " + peer.getEnodeURL().getIpAsString()));
    }
    return connect(
        peer,
        () -> connectAttemptCounter.labels(source.label()).inc(),
        source == ConnectSource.DISCV4);
  }

  private boolean isDiscoveredPeerAddressAllowed(final Peer peer) {
    // The record was measured against the address it was learned from when discovery accepted it;
    // this is the backstop for addresses that are never a peer, whatever they were learned from.
    return PeerAddressPolicy.isAllowedPeerAddress(peer.getEnodeURL().getIp());
  }

  /**
   * Connect to the peer
   *
   * @param peer The peer to connect to
   * @return A future that will resolve to the existing or newly-established connection with this
   *     peer.
   */
  public CompletableFuture<PeerConnection> connect(final Peer peer) {
    return connect(peer, () -> {}, false);
  }

  private CompletableFuture<PeerConnection> connect(
      final Peer peer, final Runnable onNewAttempt, final boolean isDiscV4) {
    // Check if we're ready to establish connections
    if (!localNode.isReady()) {
      return CompletableFuture.failedFuture(
          new IllegalStateException(
              "Cannot connect before "
                  + this.getClass().getSimpleName()
                  + " has finished starting"));
    }

    // Check peer is valid
    final EnodeURL enode = peer.getEnodeURL();
    if (!enode.isListening()) {
      final String errorMsg = "Attempt to connect to peer with no listening port: " + enode;
      LOG.warn(errorMsg);
      return CompletableFuture.failedFuture((new IllegalArgumentException(errorMsg)));
    }

    // Check permissions
    if (!peerPermissions.allowNewOutboundConnectionTo(peer)) {
      return CompletableFuture.failedFuture(peerPermissions.newOutboundConnectionException(peer));
    }

    final CompletableFuture<PeerConnection> peerConnectionCompletableFuture;
    final Optional<DisconnectReason> maybeDisconnectReason = gatePeerConnection(peer, false);

    if (maybeDisconnectReason.isEmpty()) {
      try {
        synchronized (this) {
          if (isDiscV4
              && pendingDiscV4Connections.get() >= maxPeers
              && !peersConnectingCache.asMap().containsKey(peer.getId())) {
            LOG.atTrace()
                .setMessage("Skipping DiscV4 connection to peer {}: {} connections already pending")
                .addArgument(peer::getId)
                .addArgument(pendingDiscV4Connections::get)
                .log();
            connectOutcomeCounter.labels("refused_pending_cap").inc();
            // The periodic sweep dials the least recently attempted peers first, so a refused
            // peer must not keep the never-attempted timestamp that would put it at the front.
            if (peer instanceof DiscoveryPeer discoveryPeer) {
              discoveryPeer.setLastAttemptedConnection(System.currentTimeMillis());
            }
            return CompletableFuture.failedFuture(PENDING_DISCOVERY_CONNECTIONS_EXCEPTION);
          }
          peerConnectionCompletableFuture =
              peersConnectingCache.get(
                  peer.getId(),
                  () -> {
                    onNewAttempt.run();
                    return createPeerConnectionCompletableFuture(peer, isDiscV4);
                  });
        }
      } catch (final ExecutionException e) {
        throw new RuntimeException(e);
      }
    } else {
      LOG.trace("None of the ProtocolManagers wants to connect to peer {}", peer.getId());
      return CompletableFuture.failedFuture(NO_PROTOCOL_MANAGER_EXCEPTION);
    }

    return peerConnectionCompletableFuture;
  }

  @NotNull
  private CompletableFuture<PeerConnection> createPeerConnectionCompletableFuture(
      final Peer peer, final boolean isDiscV4) {
    final CompletableFuture<PeerConnection> peerConnectionCompletableFuture =
        initiateOutboundConnection(peer, isDiscV4);
    peerConnectionCompletableFuture.whenComplete(
        (peerConnection, throwable) -> {
          if (throwable == null) {
            dispatchConnect(peerConnection);
          }
        });
    return peerConnectionCompletableFuture;
  }

  private void trackPendingDiscV4Connection(final CompletableFuture<PeerConnection> future) {
    pendingDiscV4Connections.incrementAndGet();
    future.whenComplete((connection, error) -> pendingDiscV4Connections.decrementAndGet());
  }

  private Optional<DisconnectReason> gatePeerConnection(final Peer peer, final boolean incoming) {
    return peerConnectionGatekeeper != null
        ? peerConnectionGatekeeper.checkPeerConnection(peer, incoming)
        : Optional.empty();
  }

  private void setupListeners() {
    connectionInitializer.subscribeIncomingConnect(this::handleIncomingConnection);
    peerPermissions.subscribeUpdate(this::handlePermissionsUpdate);
  }

  private void handlePermissionsUpdate(
      final boolean permissionsRestricted, final Optional<List<Peer>> peers) {
    if (!permissionsRestricted) {
      // Nothing to do
      return;
    }

    final Stream<PeerConnection> connectionsToCheck;
    if (peers.isPresent()) {
      final List<Bytes> changedPeersIds =
          peers.get().stream().map(p -> p.getId()).collect(Collectors.toList());
      connectionsToCheck =
          streamConnections().filter(c -> changedPeersIds.contains(c.getPeer().getId()));
    } else {
      connectionsToCheck = streamConnections();
    }

    connectionsToCheck.forEach(
        connection -> {
          if (!peerPermissions.allowOngoingConnection(
              connection.getPeer(), connection.inboundInitiated())) {
            LOG.debug(
                "Disconnecting from peer that is not permitted to maintain ongoing connection: {}",
                connection);
            connection.disconnect(DisconnectReason.REQUESTED);
          }
        });
  }

  private CompletableFuture<PeerConnection> initiateOutboundConnection(
      final Peer peer, final boolean isDiscV4) {
    LOG.trace("Initiating connection to peer: {}", peer.getEnodeURL());
    if (peer instanceof DiscoveryPeer discoveryPeer) {
      discoveryPeer.setLastAttemptedConnection(System.currentTimeMillis());
    }

    final CompletableFuture<PeerConnection> attempt = connectionInitializer.connect(peer);
    if (isDiscV4) {
      // Cancelling the derived future returned to callers leaves the socket handshaking, so the
      // slot is held until the underlying attempt itself finishes.
      trackPendingDiscV4Connection(attempt);
    }
    return attempt.whenComplete(
        (conn, err) -> {
          connectOutcomeCounter.labels(classifyConnectOutcome(err)).inc();
          if (err != null) {
            LOG.debug("Failed to connect to peer {}: {}", peer.getId(), err);
          } else {
            LOG.debug("Outbound connection established to peer: {}", peer.getId());
          }
        });
  }

  /**
   * Classifies the outcome of an outbound connection attempt for the {@code
   * rlpx_connect_outcome_total} metric. {@code connection_error} covers both a refused/unreachable
   * TCP connect and Netty's {@code ConnectTimeoutException} (a {@link ConnectException} subtype)
   * for the TCP connect itself; {@code timeout} is reserved for a stalled handshake/hello exchange
   * after the TCP connection succeeded.
   *
   * <p>The metric has one more value that this method never returns: {@code refused_pending_cap},
   * recorded directly when a DiscV4 dial is refused because the pending-connection cap is full. A
   * refused dial never starts an attempt, so it isn't counted in {@code
   * rlpx_outbound_connect_attempts_total}, and the outcome total can exceed the attempt total.
   */
  private static String classifyConnectOutcome(final Throwable err) {
    if (err == null) {
      return "success";
    } else if (err instanceof TimeoutException) {
      return "timeout";
    } else if (err instanceof ConnectException) {
      return "connection_error";
    } else if (err instanceof IncompatiblePeerException) {
      return "incompatible_capabilities";
    } else if (err instanceof PeerDisconnectedException) {
      return "peer_disconnected";
    } else {
      return "other";
    }
  }

  public boolean canExceedConnectionLimits(final Bytes peerId) {
    return peerPrivileges.canExceedConnectionLimits(peerId);
  }

  private void handleIncomingConnection(final PeerConnection peerConnection) {
    final Peer peer = peerConnection.getPeer();
    // Deny connection if our local node isn't ready
    if (!localNode.isReady()) {
      LOG.debug("Node is not ready. Disconnect incoming connection: {}", peerConnection);
      peerConnection.disconnect(DisconnectReason.UNKNOWN);
      return;
    }

    // Disconnect if not permitted
    if (!peerPermissions.allowNewInboundConnectionFrom(peer)) {
      LOG.debug(
          "Node is not permitted to connect. Disconnect incoming connection: {}", peerConnection);
      peerConnection.disconnect(DisconnectReason.UNKNOWN);
      return;
    }

    final Optional<DisconnectReason> maybeDisconnectReason = gatePeerConnection(peer, true);
    if (maybeDisconnectReason.isEmpty()) {
      dispatchConnect(peerConnection);
    } else {
      peerConnection.disconnect(maybeDisconnectReason.get());
    }
  }

  public void subscribeMessage(final Capability capability, final MessageCallback callback) {
    connectionEvents.subscribeMessage(capability, callback);
  }

  public void subscribeConnect(final ConnectCallback callback) {
    connectSubscribers.subscribe(callback);
  }

  public void setPeerConnectionGatekeeper(final PeerConnectionGatekeeper gatekeeper) {
    this.peerConnectionGatekeeper = gatekeeper;
  }

  public void subscribeDisconnect(final DisconnectCallback callback) {
    connectionEvents.subscribeDisconnect(callback);
  }

  private void dispatchConnect(final PeerConnection connection) {
    connectSubscribers.forEach(c -> c.onConnect(connection));
  }

  @VisibleForTesting
  public ConcurrentMap<Bytes, CompletableFuture<PeerConnection>> getMapOfCompletableFutures() {
    return peersConnectingCache.asMap();
  }

  public int getMaxPeers() {
    return maxPeers;
  }

  @VisibleForTesting
  int getPendingDiscV4ConnectionCount() {
    return pendingDiscV4Connections.get();
  }

  public static class Builder {
    /**
     * Lower bound for the number of inbound connections allowed in the RLPx handshake at once, so
     * that a small --max-peers still tolerates bursts of honest inbound handshakes.
     */
    private static final int PENDING_INBOUND_CONNECTIONS_CAP_FLOOR = 50;

    private NodeKey nodeKey;
    private LocalNode localNode;
    private RlpxConfiguration config;
    private PeerPrivileges peerPrivileges;
    private PeerPermissions peerPermissions;
    private ConnectionInitializer connectionInitializer;
    private PeerConnectionEvents connectionEvents;
    private MetricsSystem metricsSystem;
    private Supplier<Stream<PeerConnection>> allConnectionsSupplier;
    private Supplier<Stream<PeerConnection>> allActiveConnectionsSupplier;
    private int maxPeers;
    private PeerLookup peerLookup;

    private Builder() {}

    public RlpxAgent build() {
      validate();

      if (connectionEvents == null) {
        connectionEvents = new PeerConnectionEvents(metricsSystem);
      }
      if (connectionInitializer == null) {
        LOG.debug("Using default NettyConnectionInitializer");
        connectionInitializer =
            new NettyConnectionInitializer(
                nodeKey,
                config,
                localNode,
                connectionEvents,
                metricsSystem,
                peerLookup,
                Math.max(2 * maxPeers, PENDING_INBOUND_CONNECTIONS_CAP_FLOOR));
      }

      final PeerRlpxPermissions rlpxPermissions =
          new PeerRlpxPermissions(localNode, peerPermissions);
      final LabelledMetric<Counter> connectAttemptCounter =
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.NETWORK,
              "rlpx_outbound_connect_attempts_total",
              "Total outbound RLPx connection attempts by originating source",
              "source");
      final LabelledMetric<Counter> connectOutcomeCounter =
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.NETWORK,
              "rlpx_connect_outcome_total",
              "Outcome of outbound RLPx connection attempts",
              "result");
      final LabelledMetric<Counter> discoveredPeerAddressRejectedCounter =
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.NETWORK,
              "rlpx_discovered_peer_address_rejected_total",
              "Outbound RLPx connections to discovered peers refused because of the peer address",
              "source");
      return new RlpxAgent(
          localNode,
          connectionEvents,
          connectionInitializer,
          rlpxPermissions,
          peerPrivileges,
          maxPeers,
          allConnectionsSupplier,
          allActiveConnectionsSupplier,
          connectAttemptCounter,
          connectOutcomeCounter,
          discoveredPeerAddressRejectedCounter);
    }

    private void validate() {
      checkState(nodeKey != null, "NodeKey must be configured");
      checkState(localNode != null, "LocalNode must be configured");
      checkState(config != null, "RlpxConfiguration must be set");
      checkState(peerPrivileges != null, "PeerPrivileges must be configured");
      checkState(peerPermissions != null, "PeerPermissions must be configured");
      checkState(metricsSystem != null, "MetricsSystem must be configured");
    }

    public Builder nodeKey(final NodeKey nodeKey) {
      checkNotNull(nodeKey);
      this.nodeKey = nodeKey;
      return this;
    }

    public Builder localNode(final LocalNode localNode) {
      checkNotNull(localNode);
      this.localNode = localNode;
      return this;
    }

    public Builder connectionInitializer(final ConnectionInitializer connectionInitializer) {
      checkNotNull(connectionInitializer);
      this.connectionInitializer = connectionInitializer;
      return this;
    }

    public Builder config(final RlpxConfiguration config) {
      checkNotNull(config);
      this.config = config;
      return this;
    }

    public Builder peerPrivileges(final PeerPrivileges peerPrivileges) {
      checkNotNull(peerPrivileges);
      this.peerPrivileges = peerPrivileges;
      return this;
    }

    public Builder peerPermissions(final PeerPermissions peerPermissions) {
      checkNotNull(peerPermissions);
      this.peerPermissions = peerPermissions;
      return this;
    }

    public Builder connectionEvents(final PeerConnectionEvents connectionEvents) {
      checkNotNull(connectionEvents);
      this.connectionEvents = connectionEvents;
      return this;
    }

    public Builder metricsSystem(final MetricsSystem metricsSystem) {
      checkNotNull(metricsSystem);
      this.metricsSystem = metricsSystem;
      return this;
    }

    public Builder allConnectionsSupplier(
        final Supplier<Stream<PeerConnection>> allConnectionsSupplier) {
      this.allConnectionsSupplier = allConnectionsSupplier;
      return this;
    }

    public Builder allActiveConnectionsSupplier(
        final Supplier<Stream<PeerConnection>> allActiveConnectionsSupplier) {
      this.allActiveConnectionsSupplier = allActiveConnectionsSupplier;
      return this;
    }

    public Builder maxPeers(final int maxPeers) {
      this.maxPeers = maxPeers;
      return this;
    }

    public Builder peerLookup(final PeerLookup peerLookup) {
      this.peerLookup = peerLookup;
      return this;
    }
  }
}
