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
package org.hyperledger.besu.ethereum.eth.manager.peertask.task;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask.Response;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CutBlockContinuationTest {

  private static final BlockHeader CUT_BLOCK =
      new BlockHeaderTestFixture().gasLimit(30_000_000L).buildHeader();
  private static final int MAX_CONTINUATIONS =
      GetSyncReceiptsFromPeerTask.maxContinuations(CUT_BLOCK);

  private final EthPeer peer = mock(EthPeer.class);
  private final EthPeer other = mock(EthPeer.class);
  private final CutBlockContinuation continuation = new CutBlockContinuation();

  @Test
  void carriesTheReceiptsOfACutBlockAndAsksTheRestOfThePeerThatCutIt() {
    final List<SyncTransactionReceipt> partial = receipts(2);

    continuation.onAnswer(new Response(Map.of(), partial), Optional.of(peer));

    assertThat(continuation.partialReceipts()).isEqualTo(partial);
    assertThat(continuation.peer()).contains(peer);
  }

  @Test
  void restartsABlockWhosePeerIsUnknown() {
    continuation.onAnswer(new Response(Map.of(), receipts(2)), Optional.empty());

    assertThat(continuation.partialReceipts()).isEmpty();
    assertThat(continuation.peer()).isEmpty();
  }

  @Test
  void blamesAndLeavesOutAPeerThatKeepsTheBlockCutPastTheLimit() {
    cut();
    for (int page = 1; page <= MAX_CONTINUATIONS; page++) {
      continuation.restartAtLimit(CUT_BLOCK);
      assertThat(continuation.peer()).contains(peer);
      continuation.onAnswer(new Response(Map.of(), receipts(1 + page)), Optional.of(peer));
    }
    verify(peer, never()).recordUselessResponse(any());

    continuation.restartAtLimit(CUT_BLOCK);

    verify(peer).recordUselessResponse(any());
    assertThat(continuation.peer()).isEmpty();
    assertThat(continuation.partialReceipts()).isEmpty();
    assertThat(continuation.excludedPeers()).containsExactly(peer);
  }

  @ParameterizedTest(name = "pages before the waits: {0}")
  @ValueSource(ints = {0, 1})
  void blamesAPeerAtTheLimitOnlyIfItSentAPageThatLeftTheBlockCut(final int pages) {
    cut();
    for (int page = 1; page <= pages; page++) {
      continuation.onAnswer(new Response(Map.of(), receipts(1 + page)), Optional.of(peer));
    }
    IntStream.range(pages, MAX_CONTINUATIONS).forEach(wait -> continuation.onBusyPeer());

    continuation.restartAtLimit(CUT_BLOCK);

    verify(peer, pages > 0 ? times(1) : never()).recordUselessResponse(any());
    assertThat(continuation.peer()).isEmpty();
    assertThat(continuation.excludedPeers()).containsExactly(peer);
  }

  @Test
  void countsOnlyThePagesThatCompleteNoBlock() {
    cut();
    for (int page = 1; page < MAX_CONTINUATIONS; page++) {
      continuation.onAnswer(new Response(Map.of(), receipts(1 + page)), Optional.of(peer));
    }
    // a page that completes the block and cuts the next starts the count again
    continuation.onAnswer(
        new Response(Map.of(mock(SyncBlock.class), receipts(3)), receipts(1)), Optional.of(peer));
    for (int page = 1; page < MAX_CONTINUATIONS; page++) {
      continuation.onAnswer(new Response(Map.of(), receipts(1 + page)), Optional.of(peer));
    }

    continuation.restartAtLimit(CUT_BLOCK);

    verify(peer, never()).recordUselessResponse(any());
    assertThat(continuation.peer()).contains(peer);
  }

  @Test
  void leavesOutThePeersThatFailedTheBlockUntilAPeerCompletesOne() {
    cut();
    continuation.restartWithoutPeer();
    continuation.onAnswer(new Response(Map.of(), receipts(1)), Optional.of(other));
    continuation.restartWithoutPeer();

    assertThat(continuation.peer()).isEmpty();
    assertThat(continuation.partialReceipts()).isEmpty();
    assertThat(continuation.excludedPeers()).containsExactlyInAnyOrder(peer, other);

    continuation.onAnswer(
        new Response(Map.of(mock(SyncBlock.class), receipts(3)), List.of()), Optional.of(other));

    assertThat(continuation.excludedPeers()).isEmpty();
  }

  @Test
  void restartsWithoutLeavingOutThePeerWhenAsked() {
    cut();

    continuation.restart();

    assertThat(continuation.peer()).isEmpty();
    assertThat(continuation.partialReceipts()).isEmpty();
    assertThat(continuation.excludedPeers()).isEmpty();
  }

  @Test
  void letsTheExcludedPeersBackWhenOnlyTheyAreLeft() {
    cut();
    continuation.restartWithoutPeer();

    continuation.clearExcludedPeers();

    assertThat(continuation.excludedPeers()).isEmpty();
  }

  // the peer sends the first receipt of the block and cuts it
  private void cut() {
    continuation.onAnswer(new Response(Map.of(), receipts(1)), Optional.of(peer));
  }

  private static List<SyncTransactionReceipt> receipts(final int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> new SyncTransactionReceipt(Bytes.of(i)))
        .toList();
  }
}
