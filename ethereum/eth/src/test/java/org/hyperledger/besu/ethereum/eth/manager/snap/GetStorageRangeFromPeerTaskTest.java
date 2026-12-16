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
package org.hyperledger.besu.ethereum.eth.manager.snap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.PendingPeerRequest;
import org.hyperledger.besu.ethereum.eth.manager.RequestManager.ResponseCallback;
import org.hyperledger.besu.ethereum.eth.manager.RequestManager.ResponseStream;
import org.hyperledger.besu.ethereum.eth.manager.exceptions.PeerBreachedProtocolException;
import org.hyperledger.besu.ethereum.eth.manager.task.AbstractPeerTask.PeerTaskResult;
import org.hyperledger.besu.ethereum.eth.messages.snap.SnapV1;
import org.hyperledger.besu.ethereum.eth.messages.snap.StorageRangeMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.trie.RangeManager;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import kotlin.collections.ArrayDeque;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GetStorageRangeFromPeerTaskTest {

  private final EthPeer peer = mock(EthPeer.class);
  private final AtomicReference<ResponseCallback> callback = new AtomicReference<>();
  private EthContext ethContext;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    final ResponseStream stream = mock(ResponseStream.class);
    when(stream.getPeer()).thenReturn(peer);
    when(stream.then(any()))
        .thenAnswer(
            invocation -> {
              callback.set(invocation.getArgument(0));
              return stream;
            });

    final PendingPeerRequest pendingRequest = mock(PendingPeerRequest.class);
    when(pendingRequest.abort()).thenReturn(Optional.of(stream));
    doAnswer(
            invocation -> {
              ((Consumer<ResponseStream>) invocation.getArgument(0)).accept(stream);
              return null;
            })
        .when(pendingRequest)
        .then(any(), any());

    final EthPeers ethPeers = mock(EthPeers.class);
    when(ethPeers.executePeerRequest(any(), anyLong(), any())).thenReturn(pendingRequest);

    ethContext = mock(EthContext.class);
    when(ethContext.getEthPeers()).thenReturn(ethPeers);
    when(ethContext.getScheduler()).thenReturn(mock(EthScheduler.class));
  }

  @Test
  void creditsAPeerThatServesAtMostTheRequestedStorageRanges() {
    final CompletableFuture<PeerTaskResult<StorageRangeMessage.SlotRangeData>> result =
        requestOneAccount();

    callback.get().exec(false, emptyStorageRanges(1), peer);

    assertThat(result).isCompleted();
    assertThat(result.join().getResult().slots()).hasSize(1);
    verify(peer).recordUsefulResponse();
    verify(peer, never()).disconnect(any(DisconnectReason.class));
  }

  @Test
  void disconnectsWithoutCreditAPeerThatServesMoreStorageRangesThanRequested() {
    final CompletableFuture<PeerTaskResult<StorageRangeMessage.SlotRangeData>> result =
        requestOneAccount();

    callback.get().exec(false, emptyStorageRanges(1_000), peer);

    assertThat(result)
        .failsWithin(Duration.ZERO)
        .withThrowableOfType(ExecutionException.class)
        .withCauseInstanceOf(PeerBreachedProtocolException.class);
    verify(peer).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    verify(peer, never()).recordUsefulResponse();
  }

  private CompletableFuture<PeerTaskResult<StorageRangeMessage.SlotRangeData>> requestOneAccount() {
    final GetStorageRangeFromPeerTask task =
        GetStorageRangeFromPeerTask.forStorageRange(
            ethContext,
            List.of(Bytes32.random()),
            RangeManager.MIN_RANGE,
            RangeManager.MAX_RANGE,
            mock(BlockHeader.class),
            new NoOpMetricsSystem());
    final CompletableFuture<PeerTaskResult<StorageRangeMessage.SlotRangeData>> result = task.run();
    assertThat(callback.get()).isNotNull();
    return result;
  }

  private static MessageData emptyStorageRanges(final int count) {
    final ArrayDeque<NavigableMap<Bytes32, Bytes>> slots = new ArrayDeque<>();
    for (int i = 0; i < count; i++) {
      slots.add(new TreeMap<>());
    }
    final MessageData wrapped =
        StorageRangeMessage.create(slots, List.of()).wrapMessageData(BigInteger.ONE);
    return new RawMessage(SnapV1.STORAGE_RANGE, wrapped.getData());
  }
}
