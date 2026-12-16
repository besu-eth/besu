/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.eth.manager.snap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.Synchronizer;
import org.hyperledger.besu.ethereum.eth.SnapProtocol;
import org.hyperledger.besu.ethereum.eth.SnapProtocolVersion;
import org.hyperledger.besu.ethereum.eth.manager.EthMessage;
import org.hyperledger.besu.ethereum.eth.manager.EthMessages;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.MockPeerConnection;
import org.hyperledger.besu.ethereum.eth.messages.snap.GetTrieNodesMessage;
import org.hyperledger.besu.ethereum.eth.messages.snap.SnapV1;
import org.hyperledger.besu.ethereum.eth.messages.snap.TrieNodesMessage;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.SnapSyncConfiguration;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.DefaultMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Message;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.worldstate.FlatDbMode;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.metrics.StubMetricsSystem;
import org.hyperledger.besu.plugin.services.BesuEvents.InitialSyncCompletionListener;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.storage.WorldStateKeyValueStorage;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class SnapProtocolManagerTest {

  @Mock private WorldStateStorageCoordinator worldStateStorageCoordinator;
  @Mock private SnapSyncConfiguration snapConfig;
  @Mock private EthPeers ethPeers;
  @Mock private EthMessages snapMessages;
  @Mock private ProtocolContext protocolContext;
  @Mock private Synchronizer synchronizer;
  @Mock private EthScheduler ethScheduler;
  @Mock private EthPeer ethPeer;
  private final StubMetricsSystem metricsSystem = new StubMetricsSystem();
  private long nanoTime;

  private SnapProtocolManager snapProtocolManager;

  @BeforeEach
  void setUp() {
    when(snapConfig.isSnapServerEnabled()).thenReturn(false);
    snapProtocolManager = createSnapProtocolManager();
  }

  @Test
  void advertisesOnlySnap1OutsideTheSnap2Sync() {
    snapProtocolManager = createSnapProtocolManager(false);

    assertThat(snapProtocolManager.getSupportedCapabilities())
        .containsExactly(SnapProtocolVersion.V1.getCapability());
  }

  @Test
  void advertisesSnap2ForTheSnap2Sync() {
    snapProtocolManager = createSnapProtocolManager(true);

    assertThat(snapProtocolManager.getSupportedCapabilities())
        .containsExactly(
            SnapProtocolVersion.V1.getCapability(), SnapProtocolVersion.V2.getCapability());
  }

  @Test
  void servesOnceTheSnapServerStartsAfterTheSync() {
    when(snapConfig.isSnapServerEnabled()).thenReturn(true);
    final WorldStateKeyValueStorage storage = mock(WorldStateKeyValueStorage.class);
    when(storage.getDataStorageFormat()).thenReturn(DataStorageFormat.BONSAI);
    when(worldStateStorageCoordinator.worldStateKeyValueStorage()).thenReturn(storage);
    when(worldStateStorageCoordinator.isMatchingFlatMode(FlatDbMode.FULL)).thenReturn(true);
    snapProtocolManager = createSnapProtocolManager(false);
    assertThat(snapProtocolManager.isServing()).isFalse();

    syncCompleted();

    assertThat(snapProtocolManager.isServing()).isTrue();
  }

  @Test
  void servesNothingWithTheSnapServerDisabled() {
    syncCompleted();

    assertThat(snapProtocolManager.isServing()).isFalse();
  }

  @Test
  void addsSnap2OnceAndTellsTheListeners() {
    snapProtocolManager = createSnapProtocolManager(false);
    final List<Capability> added = new ArrayList<>();
    snapProtocolManager.subscribeCapabilityAdded(added::add);

    assertThat(snapProtocolManager.advertiseSnap2()).isTrue();
    assertThat(snapProtocolManager.advertiseSnap2()).isFalse();

    assertThat(snapProtocolManager.getSupportedCapabilities())
        .containsExactly(
            SnapProtocolVersion.V1.getCapability(), SnapProtocolVersion.V2.getCapability());
    assertThat(added).containsExactly(SnapProtocolVersion.V2.getCapability());
  }

  @Test
  void failsWhenAListenerFailsToAddSnap2() {
    snapProtocolManager = createSnapProtocolManager(false);
    snapProtocolManager.subscribeCapabilityAdded(
        capability -> {
          throw new IllegalStateException("no network");
        });

    assertThatThrownBy(snapProtocolManager::advertiseSnap2)
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void addsNothingWhenSnap2IsAdvertisedFromTheStart() {
    snapProtocolManager = createSnapProtocolManager(true);
    final List<Capability> added = new ArrayList<>();
    snapProtocolManager.subscribeCapabilityAdded(added::add);

    assertThat(snapProtocolManager.advertiseSnap2()).isFalse();

    assertThat(added).isEmpty();
  }

  @Test
  void disconnectsPeerOnDecompressionFailure() {
    final MockPeerConnection peerConnection =
        new MockPeerConnection(
            new HashSet<>(Collections.singletonList(SnapProtocolVersion.V1.getCapability())),
            (cap, msg, conn) -> {});
    when(ethPeers.peer(peerConnection)).thenReturn(ethPeer);
    when(ethPeer.statusHasBeenReceived(peerConnection)).thenReturn(true);
    when(ethPeer.validateReceivedMessage(any(), any())).thenReturn(true);

    // Create a RawMessage with invalid compressed data that will throw FramingException
    final RawMessage badMessage = new RawMessage(0x00, new byte[] {0x01, 0x02, 0x03});
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), new DefaultMessage(peerConnection, badMessage));

    assertThat(peerConnection.isDisconnected()).isTrue();
    verify(ethPeer, never())
        .disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
  }

  @Test
  void sendsResponseOnConnectionThatReceivedRequest() throws PeerConnection.PeerNotConnected {
    final MockPeerConnection requestConnection = snapPeerConnection();
    final MessageData request =
        GetTrieNodesMessage.create(Hash.ZERO, List.of(List.of(Bytes.EMPTY)))
            .wrapMessageData(BigInteger.ONE);
    final MessageData response = new RawMessage(SnapV1.TRIE_NODES, Bytes.EMPTY);

    when(ethPeers.peer(requestConnection)).thenReturn(ethPeer);
    when(ethPeer.statusHasBeenReceived(requestConnection)).thenReturn(true);
    when(ethPeer.validateReceivedMessage(any(EthMessage.class), eq(SnapProtocol.NAME)))
        .thenReturn(true);
    doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return CompletableFuture.<Void>completedFuture(null);
            })
        .when(ethScheduler)
        .scheduleSnapServerTask(any(Runnable.class));
    when(snapMessages.dispatch(any(EthMessage.class), eq(SnapProtocolVersion.V1.getCapability())))
        .thenReturn(Optional.of(response));

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), new DefaultMessage(requestConnection, request));

    verify(ethPeer).send(any(MessageData.class), eq(SnapProtocol.NAME), same(requestConnection));
  }

  @Test
  void disconnectsConnectionThatSendsSnapMessageBeforeStatus() {
    final PeerConnection selectedConnection = mock(PeerConnection.class);
    final PeerConnection requestConnection = mock(PeerConnection.class);
    final MessageData request = new RawMessage(SnapV1.GET_ACCOUNT_RANGE, Bytes.EMPTY);

    when(ethPeers.peer(requestConnection)).thenReturn(ethPeer);
    when(ethPeer.getConnection()).thenReturn(selectedConnection);
    when(ethPeer.statusHasBeenReceived(requestConnection)).thenReturn(false);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), new DefaultMessage(requestConnection, request));

    verify(requestConnection)
        .disconnect(DisconnectReason.BREACH_OF_PROTOCOL_RECEIVED_OTHER_MESSAGE_BEFORE_STATUS);
    verify(selectedConnection, never())
        .disconnect(DisconnectReason.BREACH_OF_PROTOCOL_RECEIVED_OTHER_MESSAGE_BEFORE_STATUS);
  }

  @Test
  void limitsConcurrentSnapRequestsPerPeer() {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(2);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    stubPendingSnapServerTasks();

    for (int i = 0; i < 5; i++) {
      snapProtocolManager.processMessage(
          SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, i));
    }

    // Only the first 2 requests are scheduled; the remaining 3 are dropped once the per-peer cap
    // (reproducing the unbounded fan-out this test guards against, absent the cap) is reached.
    verify(ethScheduler, times(2)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void perPeerCapDoesNotBlockADistinctPeer() {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(2);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnectionA = snapPeerConnection();
    stubPeer(ethPeer, peerConnectionA);
    final EthPeer ethPeerB = mock(EthPeer.class);
    final MockPeerConnection peerConnectionB = snapPeerConnection();
    stubPeer(ethPeerB, peerConnectionB);
    stubPendingSnapServerTasks();

    for (int i = 0; i < 2; i++) {
      snapProtocolManager.processMessage(
          SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnectionA, i));
      snapProtocolManager.processMessage(
          SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnectionB, i));
    }

    // Both peers stay within their own per-peer cap, so all 4 requests are scheduled.
    verify(ethScheduler, times(4)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void limitsConcurrentSnapRequestsGlobally() {
    when(snapConfig.getMaxConcurrentSnapRequestsGlobal()).thenReturn(3);
    snapProtocolManager = createSnapProtocolManager();
    stubPendingSnapServerTasks();

    // 3 distinct peers, each individually under any per-peer cap, sending 2 requests each.
    for (int peerIndex = 0; peerIndex < 3; peerIndex++) {
      final EthPeer peer = mock(EthPeer.class);
      final MockPeerConnection peerConnection = snapPeerConnection();
      stubPeer(peer, peerConnection);
      for (int i = 0; i < 2; i++) {
        snapProtocolManager.processMessage(
            SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, i));
      }
    }

    // Only the first 3 requests (across all peers) are scheduled once the global cap is reached.
    verify(ethScheduler, times(3)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void releasesSlotWhenScheduledTaskCompletes() {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    final List<CompletableFuture<Void>> scheduledTasks = new ArrayList<>();
    when(ethScheduler.scheduleSnapServerTask(any(Runnable.class)))
        .thenAnswer(
            invocation -> {
              final CompletableFuture<Void> future = new CompletableFuture<>();
              scheduledTasks.add(future);
              return future;
            });

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0));
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 1));
    // Second request dropped: the peer's single slot is still held by the first, in-flight task.
    verify(ethScheduler, times(1)).scheduleSnapServerTask(any(Runnable.class));

    scheduledTasks.get(0).complete(null);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 2));
    // Completing the first task freed the slot, so the third request is now accepted.
    verify(ethScheduler, times(2)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void tracksGlobalInFlightGaugeWhenGlobalCapIsDisabled() {
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    final List<CompletableFuture<Void>> scheduledTasks = new ArrayList<>();
    when(ethScheduler.scheduleSnapServerTask(any(Runnable.class)))
        .thenAnswer(
            invocation -> {
              final CompletableFuture<Void> future = new CompletableFuture<>();
              scheduledTasks.add(future);
              return future;
            });

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0));

    assertThat(metricsSystem.getGaugeValue("snap_service_requests_in_flight_current"))
        .isEqualTo(1.0);

    scheduledTasks.get(0).complete(null);

    assertThat(metricsSystem.getGaugeValue("snap_service_requests_in_flight_current"))
        .isEqualTo(0.0);
  }

  @Test
  void releasesSlotWhenSchedulingThrowsSynchronously() {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    // Simulates CompletableFuture.runAsync throwing RejectedExecutionException synchronously,
    // e.g. because the services executor is shutting down, before scheduleServiceTask ever
    // returns a future to attach the release-on-complete handler to.
    when(ethScheduler.scheduleSnapServerTask(any(Runnable.class)))
        .thenThrow(new RejectedExecutionException("executor is shutting down"))
        .thenAnswer(invocation -> new CompletableFuture<Void>());

    assertThatThrownBy(
            () ->
                snapProtocolManager.processMessage(
                    SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0)))
        .isInstanceOf(RejectedExecutionException.class);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 1));
    // If the failed first attempt had leaked its reserved slot, this second request would be
    // dropped (only 1 call to scheduleServiceTask) instead of being scheduled (2 calls).
    verify(ethScheduler, times(2)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void clearsPeerSlotsOnDisconnectPreventingALeak() {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    stubPendingSnapServerTasks();

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0));
    verify(ethScheduler, times(1)).scheduleSnapServerTask(any(Runnable.class));

    // The peer disconnects before its in-flight task ever completes.
    snapProtocolManager.handleDisconnect(
        peerConnection, DisconnectReason.TCP_SUBSYSTEM_ERROR, false);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 1));
    // Disconnect cleanup freed the slot rather than leaking it, so this request is accepted.
    verify(ethScheduler, times(2)).scheduleSnapServerTask(any(Runnable.class));
  }

  @Test
  void respondsEmptyOnArrivalConnectionWhenGlobalCapReached()
      throws PeerConnection.PeerNotConnected {
    when(snapConfig.getMaxConcurrentSnapRequestsGlobal()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();
    stubPendingSnapServerTasks();

    final MockPeerConnection selectedConnection = snapPeerConnection();
    final MockPeerConnection arrivalConnection = snapPeerConnection();
    stubPeer(ethPeer, selectedConnection);
    when(ethPeers.peer(arrivalConnection)).thenReturn(ethPeer);
    when(ethPeer.statusHasBeenReceived(arrivalConnection)).thenReturn(true);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(selectedConnection, 0));
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(arrivalConnection, 7));

    verify(ethScheduler, times(1)).scheduleSnapServerTask(any(Runnable.class));
    final ArgumentCaptor<MessageData> sent = ArgumentCaptor.forClass(MessageData.class);
    verify(ethPeer).send(sent.capture(), eq(SnapProtocol.NAME), same(arrivalConnection));
    assertThat(sent.getValue().getCode()).isEqualTo(SnapV1.TRIE_NODES);
    assertThat(TrieNodesMessage.readFrom(sent.getValue()).nodes(true)).isEmpty();
    assertThat(sent.getValue().unwrapMessageData().getKey()).isEqualTo(BigInteger.valueOf(7));
    verify(ethPeer, never()).send(any(), any(), same(selectedConnection));
  }

  @Test
  void respondsEmptyWhenPerPeerCapReached() throws PeerConnection.PeerNotConnected {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    stubPendingSnapServerTasks();

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0));
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 1));

    // The first request holds the peer's only slot; the second is rejected but still answered
    // rather than left to time out.
    verify(ethScheduler, times(1)).scheduleSnapServerTask(any(Runnable.class));
    final ArgumentCaptor<MessageData> sent = ArgumentCaptor.forClass(MessageData.class);
    verify(ethPeer).send(sent.capture(), eq(SnapProtocol.NAME), eq(peerConnection));
    assertThat(sent.getValue().getCode()).isEqualTo(SnapV1.TRIE_NODES);
    assertThat(TrieNodesMessage.readFrom(sent.getValue()).nodes(true)).isEmpty();
    assertThat(sent.getValue().unwrapMessageData().getKey()).isEqualTo(BigInteger.ONE);
  }

  @Test
  void respondsEmptyWhenGlobalCapReached() throws PeerConnection.PeerNotConnected {
    when(snapConfig.getMaxConcurrentSnapRequestsGlobal()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();
    stubPendingSnapServerTasks();

    final MockPeerConnection peerConnectionA = snapPeerConnection();
    stubPeer(ethPeer, peerConnectionA);
    final EthPeer ethPeerB = mock(EthPeer.class);
    final MockPeerConnection peerConnectionB = snapPeerConnection();
    stubPeer(ethPeerB, peerConnectionB);

    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnectionA, 0));
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnectionB, 7));

    // The global cap is already spent on peer A's request, so peer B's is rejected but answered.
    verify(ethScheduler, times(1)).scheduleSnapServerTask(any(Runnable.class));
    final ArgumentCaptor<MessageData> sent = ArgumentCaptor.forClass(MessageData.class);
    verify(ethPeerB).send(sent.capture(), eq(SnapProtocol.NAME), eq(peerConnectionB));
    assertThat(sent.getValue().unwrapMessageData().getKey()).isEqualTo(BigInteger.valueOf(7));
    verify(ethPeer, never()).send(any(), any(), any());
  }

  @Test
  void disconnectsPeerWhenRejectedRequestIsMalformed() throws PeerConnection.PeerNotConnected {
    when(snapConfig.getMaxConcurrentSnapRequestsPerPeer()).thenReturn(1);
    snapProtocolManager = createSnapProtocolManager();

    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    stubPendingSnapServerTasks();

    // First request holds the peer's only slot.
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, 0));

    // Second request is over cap, and its body isn't a valid RLP list, so decoding a request id
    // for the empty reply fails.
    final MessageData malformed = new RawMessage(SnapV1.GET_TRIE_NODES, Bytes.of(0x01));
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), new DefaultMessage(peerConnection, malformed));

    assertThat(peerConnection.isDisconnected()).isTrue();
    verify(ethPeer, never())
        .disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    verify(ethPeer, never()).send(any(), any(), any());
  }

  @Test
  void answersEmptyARequestThatWaitedTooLongForAThread() throws PeerConnection.PeerNotConnected {
    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    final Runnable request = queuedRequest(peerConnection, 3);

    nanoTime += SnapProtocolManager.MAX_QUEUE_WAIT_NANOS + 1;
    request.run();

    verify(snapMessages, never()).dispatch(any(), any());
    final ArgumentCaptor<MessageData> sent = ArgumentCaptor.forClass(MessageData.class);
    verify(ethPeer).send(sent.capture(), eq(SnapProtocol.NAME), eq(peerConnection));
    assertThat(TrieNodesMessage.readFrom(sent.getValue()).nodes(true)).isEmpty();
    assertThat(sent.getValue().unwrapMessageData().getKey()).isEqualTo(BigInteger.valueOf(3));
    assertThat(metricsSystem.getCounterValue("snap_service_requests_expired_total")).isEqualTo(1);
  }

  @Test
  void servesARequestThatWaitedUpToTheLimit() {
    final MockPeerConnection peerConnection = snapPeerConnection();
    stubPeer(ethPeer, peerConnection);
    final Runnable request = queuedRequest(peerConnection, 3);

    nanoTime += SnapProtocolManager.MAX_QUEUE_WAIT_NANOS;
    request.run();

    verify(snapMessages).dispatch(any(), any());
    assertThat(metricsSystem.getCounterValue("snap_service_requests_expired_total")).isZero();
  }

  // sends a request that waits for a snap server thread, returned to run it
  private Runnable queuedRequest(final PeerConnection peerConnection, final int requestId) {
    snapProtocolManager = createSnapProtocolManager();
    stubPendingSnapServerTasks();
    snapProtocolManager.processMessage(
        SnapProtocolVersion.V1.getCapability(), getTrieNodesMessage(peerConnection, requestId));
    final ArgumentCaptor<Runnable> request = ArgumentCaptor.forClass(Runnable.class);
    verify(ethScheduler).scheduleSnapServerTask(request.capture());
    return request.getValue();
  }

  private void stubPeer(final EthPeer peer, final PeerConnection connection) {
    when(ethPeers.peer(connection)).thenReturn(peer);
    when(peer.getConnection()).thenReturn(connection);
    when(peer.statusHasBeenReceived(connection)).thenReturn(true);
    when(peer.validateReceivedMessage(any(), any())).thenReturn(true);
  }

  private void stubPendingSnapServerTasks() {
    when(ethScheduler.scheduleSnapServerTask(any(Runnable.class)))
        .thenAnswer(invocation -> new CompletableFuture<Void>());
  }

  private MockPeerConnection snapPeerConnection() {
    return new MockPeerConnection(
        new HashSet<>(Collections.singletonList(SnapProtocolVersion.V1.getCapability())),
        (cap, msg, conn) -> {});
  }

  private Message getTrieNodesMessage(final PeerConnection peerConnection, final int requestId) {
    final MessageData data =
        GetTrieNodesMessage.create(Hash.ZERO, List.of(List.of(Bytes.EMPTY)))
            .wrapMessageData(BigInteger.valueOf(requestId));
    return new DefaultMessage(peerConnection, data);
  }

  private SnapProtocolManager createSnapProtocolManager() {
    return createSnapProtocolManager(false);
  }

  // tells the snap server of the last manager created that the initial sync completed
  private void syncCompleted() {
    final ArgumentCaptor<InitialSyncCompletionListener> server =
        ArgumentCaptor.forClass(InitialSyncCompletionListener.class);
    verify(synchronizer, atLeastOnce()).subscribeInitialSync(server.capture());
    server.getValue().onInitialSyncCompleted();
  }

  private SnapProtocolManager createSnapProtocolManager(final boolean advertiseSnap2) {
    return new SnapProtocolManager(
        worldStateStorageCoordinator,
        snapConfig,
        advertiseSnap2,
        ethPeers,
        snapMessages,
        ethScheduler,
        protocolContext,
        synchronizer,
        metricsSystem,
        () -> nanoTime);
  }
}
