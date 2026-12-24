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
package org.hyperledger.besu.ethereum.eth.sync.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.eth.manager.ChainState;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.PeerReputation;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.SnapSyncProcessState;
import org.hyperledger.besu.ethereum.eth.sync.state.SyncState;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class PivotSelectorFromPeersTest {
  private @Mock EthContext ethContext;
  private @Mock EthPeers ethPeers;
  private @Mock SyncState syncState;

  private PivotSelectorFromPeers selector;

  @BeforeEach
  public void beforeTest() {
    SynchronizerConfiguration syncConfig =
        SynchronizerConfiguration.builder().syncMinimumPeerCount(2).syncPivotDistance(1).build();

    selector = new PivotSelectorFromPeers(ethContext, syncConfig, syncState, 120);
  }

  @Test
  public void testSelectNewPivotBlock() {
    EthPeerImmutableAttributes peer1 = EthPeerImmutableAttributes.from(mockPeer(true, 10, true));
    EthPeerImmutableAttributes peer2 = EthPeerImmutableAttributes.from(mockPeer(true, 8, true));

    Mockito.when(ethContext.getEthPeers()).thenReturn(ethPeers);
    Mockito.when(ethPeers.streamAvailablePeers()).thenReturn(Stream.of(peer1, peer2));
    Mockito.when(ethPeers.getBestPeerComparator())
        .thenReturn((p1, ignored) -> p1 == peer1 ? 1 : -1);

    try {
      SnapSyncProcessState result = selector.selectNewPivotBlock().get();
      Assertions.assertEquals(9, result.getPivotBlockNumber().getAsLong());
    } catch (Exception e) {
      Assertions.fail("Unexpected exception thrown", e);
    }
  }

  @Test
  public void reusesPreviousPivotWhileHeadIsWithinWindow() {
    // Cycle 1: best peer at height 10 → pivot = 10 - pivotDistance(1) = 9
    // Cycle 2: best peer at height 100 → 100 - 9 = 91 < 120, must reuse 9
    final EthPeerImmutableAttributes peer10a =
        EthPeerImmutableAttributes.from(mockPeer(true, 10, true));
    final EthPeerImmutableAttributes peer10b =
        EthPeerImmutableAttributes.from(mockPeer(true, 10, true));
    final EthPeerImmutableAttributes peer100 =
        EthPeerImmutableAttributes.from(mockPeer(true, 100, true));
    final EthPeerImmutableAttributes peer99 =
        EthPeerImmutableAttributes.from(mockPeer(true, 99, true));

    Mockito.when(ethContext.getEthPeers()).thenReturn(ethPeers);
    Mockito.when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(peer10a, peer10b))
        .thenReturn(Stream.of(peer100, peer99));
    Mockito.when(ethPeers.getBestPeerComparator())
        .thenReturn(
            (left, right) ->
                Long.compare(left.estimatedChainHeight(), right.estimatedChainHeight()));

    try {
      Assertions.assertEquals(
          9, selector.selectNewPivotBlock().get().getPivotBlockNumber().getAsLong());
      Assertions.assertEquals(
          9, selector.selectNewPivotBlock().get().getPivotBlockNumber().getAsLong());
    } catch (Exception e) {
      Assertions.fail("Unexpected exception thrown", e);
    }
  }

  @Test
  public void rotatesPivotOnceHeadHasAdvancedBeyondWindow() {
    // Cycle 1: pivot = 9. Cycle 2: best peer at 200 → 200 - 9 = 191 >= 120 → rotate to 199.
    final EthPeerImmutableAttributes peer10a =
        EthPeerImmutableAttributes.from(mockPeer(true, 10, true));
    final EthPeerImmutableAttributes peer10b =
        EthPeerImmutableAttributes.from(mockPeer(true, 10, true));
    final EthPeerImmutableAttributes peer200 =
        EthPeerImmutableAttributes.from(mockPeer(true, 200, true));
    final EthPeerImmutableAttributes peer199 =
        EthPeerImmutableAttributes.from(mockPeer(true, 199, true));

    Mockito.when(ethContext.getEthPeers()).thenReturn(ethPeers);
    Mockito.when(ethPeers.streamAvailablePeers())
        .thenReturn(Stream.of(peer10a, peer10b))
        .thenReturn(Stream.of(peer200, peer199));
    Mockito.when(ethPeers.getBestPeerComparator())
        .thenReturn(
            (left, right) ->
                Long.compare(left.estimatedChainHeight(), right.estimatedChainHeight()));

    try {
      Assertions.assertEquals(
          9, selector.selectNewPivotBlock().get().getPivotBlockNumber().getAsLong());
      Assertions.assertEquals(
          199, selector.selectNewPivotBlock().get().getPivotBlockNumber().getAsLong());
    } catch (Exception e) {
      Assertions.fail("Unexpected exception thrown", e);
    }
  }

  @Test
  public void testSelectNewPivotBlockWithInsufficientPeers() {
    Mockito.when(ethContext.getEthPeers()).thenReturn(ethPeers);
    Mockito.when(ethPeers.streamAvailablePeers()).thenReturn(Stream.empty());

    try {
      selector.selectNewPivotBlock().get();
      Assertions.fail("Expected CompletableFuture to be failed but it completed successfully");
    } catch (Exception e) {
      // Expected - the future should fail when there are insufficient peers
    }
  }

  @Test
  public void prepareRetryCompletesEvenWhenWaitForPeerNeverCompletes() {
    Mockito.when(ethContext.getEthPeers()).thenReturn(ethPeers);
    Mockito.when(ethPeers.streamAvailablePeers()).thenReturn(Stream.empty());
    Mockito.when(ethPeers.waitForPeer(any()))
        .thenAnswer(invocation -> new CompletableFuture<EthPeer>());
    Mockito.when(syncState.getLocalChainHeight()).thenReturn(8L);
    Mockito.when(syncState.bestChainHeight()).thenReturn(8L);

    assertThat(selector.prepareRetry()).succeedsWithin(Duration.ofSeconds(10));
  }

  private EthPeer mockPeer(
      final boolean hasEstimatedHeight, final long chainHeight, final boolean isFullyValidated) {
    EthPeer ethPeer = Mockito.mock(EthPeer.class);
    ChainState chainState = Mockito.mock(ChainState.class);
    Mockito.when(ethPeer.chainState()).thenReturn(chainState);
    Mockito.when(chainState.hasEstimatedHeight()).thenReturn(hasEstimatedHeight);
    Mockito.when(chainState.getEstimatedHeight()).thenReturn(chainHeight);
    Mockito.when(ethPeer.isFullyValidated()).thenReturn(isFullyValidated);
    Mockito.when(chainState.getEstimatedTotalDifficulty()).thenReturn(Difficulty.of(0));
    Mockito.when(ethPeer.getReputation()).thenReturn(new PeerReputation());
    PeerConnection connection = mock(PeerConnection.class);
    Mockito.when(ethPeer.getConnection()).thenReturn(connection);

    return ethPeer;
  }
}
