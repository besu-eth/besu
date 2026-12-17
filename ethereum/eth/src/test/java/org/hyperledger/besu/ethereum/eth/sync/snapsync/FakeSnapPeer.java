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
package org.hyperledger.besu.ethereum.eth.sync.snapsync;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.eth.manager.ChainState;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.PeerReputation;
import org.hyperledger.besu.ethereum.eth.manager.PendingPeerRequest;
import org.hyperledger.besu.ethereum.eth.manager.RequestManager.ResponseCallback;
import org.hyperledger.besu.ethereum.eth.manager.RequestManager.ResponseStream;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.Stream;

/** The only snap peer of a mocked {@link EthContext}, for the real peer tasks to ask. */
final class FakeSnapPeer {

  private FakeSnapPeer() {}

  /** Makes the peer answer every request with the given message. */
  static void answerEveryRequestWith(final EthContext ethContext, final MessageData answer) {
    final EthPeers ethPeers = mock(EthPeers.class);
    final EthPeer peer = mock(EthPeer.class);
    final ChainState chainState = mock(ChainState.class);
    when(chainState.getEstimatedTotalDifficulty()).thenReturn(Difficulty.ZERO);
    when(peer.chainState()).thenReturn(chainState);
    when(peer.getReputation()).thenReturn(mock(PeerReputation.class));
    when(peer.getConnection()).thenReturn(mock(PeerConnection.class));
    when(peer.isServingSnap()).thenReturn(true);
    when(ethPeers.streamBestPeers())
        .thenAnswer(invocation -> Stream.of(EthPeerImmutableAttributes.from(peer)));

    final ResponseStream responseStream = mock(ResponseStream.class);
    when(responseStream.getPeer()).thenReturn(peer);
    when(responseStream.then(any()))
        .thenAnswer(
            invocation -> {
              final ResponseCallback callback = invocation.getArgument(0);
              callback.exec(false, answer, peer);
              return responseStream;
            });
    final PendingPeerRequest pendingRequest = mock(PendingPeerRequest.class);
    when(pendingRequest.abort()).thenReturn(Optional.of(responseStream));
    doAnswer(
            invocation -> {
              final Consumer<ResponseStream> onSent = invocation.getArgument(0);
              onSent.accept(responseStream);
              return null;
            })
        .when(pendingRequest)
        .then(any(), any());
    when(ethPeers.executePeerRequest(any(), anyLong(), any())).thenReturn(pendingRequest);

    when(ethContext.getEthPeers()).thenReturn(ethPeers);
    when(ethContext.getScheduler()).thenReturn(new DeterministicEthScheduler());
  }
}
