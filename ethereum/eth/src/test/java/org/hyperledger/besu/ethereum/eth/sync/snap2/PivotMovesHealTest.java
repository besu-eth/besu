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
package org.hyperledger.besu.ethereum.eth.sync.snap2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.sync.snap2.state.StateSync;
import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.TestTries;
import org.hyperledger.besu.plugin.services.exception.StorageException;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The moves of a chain without block access lists, which heal the state from trie nodes. */
class PivotMovesHealTest {

  private static final PivotMoves.Settings HEALING = new PivotMoves.Settings(4, 2, true);

  // enough state that a few rounds persist only part of it
  private final SyncFixture node =
      new SyncFixture(5, TestWorld.random(new Random(5), 1500, 4, 800), true);
  private final List<BlockHeader> storedHeaders = new ArrayList<>();
  private final List<RestartException> restarts = new ArrayList<>();
  private StateSync stateSync;

  @AfterEach
  void stopTheDownload() {
    if (stateSync != null) {
      stateSync.stop();
    }
  }

  @Test
  void healsToThePivotOnceTheHeadIsFarEnough() {
    node.chain.extend(8);
    final PivotMoves moves = moves(2);
    node.stateRound();
    node.stateRound();

    moves.maybeMove();
    node.runUntil(() -> pivot() == 4, node::stateRound);

    // one heal over both blocks, whose headers are stored without lists
    assertThat(storedHeaders).isEqualTo(node.chain.headers(3, 4));
    assertThat(node.blockchain.getBlockAccessList(node.chain.header(3).getHash())).isEmpty();
    assertThat(node.network.trieNodeRequestCount()).isPositive();
    assertThat(moves.moves()).isOne();
    assertThat(restarts).isEmpty();
    assertThat(builtRoot()).isEqualTo(node.chain.world(4).root());
  }

  @Test
  void healsAgainOncePeersServeTheNodes() {
    node.chain.extend(8);
    final PivotMoves moves = moves(2);
    node.stateRound();
    node.stateRound();
    node.network.forget(node.chain.world(4).root());

    moves.maybeMove();
    node.runUntil(() -> !node.network.hasUnanswered(), node::stateRound);

    // the state stays at the pivot, the attempt goes on; the headers were stored before the heal
    assertThat(pivot()).isEqualTo(2);
    assertThat(storedHeaders).isEqualTo(node.chain.headers(3, 4));
    assertThat(restarts).isEmpty();

    node.network.serve(node.chain.world(4));
    moves.maybeMove();
    node.runUntil(() -> pivot() == 4, node::stateRound);

    // the next move stores them again
    final List<BlockHeader> twice = new ArrayList<>(node.chain.headers(3, 4));
    twice.addAll(node.chain.headers(3, 4));
    assertThat(storedHeaders).isEqualTo(twice);
    assertThat(builtRoot()).isEqualTo(node.chain.world(4).root());
  }

  @Test
  void restartsWhenAHealFailsToApply() {
    node.chain.extend(8);
    final PivotMoves moves = moves(2);
    node.downloadState();
    doThrow(new StorageException("disk failure")).when(node.storage).batch();

    moves.maybeMove();
    node.runUntil(() -> !node.network.hasUnanswered(), node::stateRound);

    assertThat(restarts).singleElement().extracting(Throwable::getCause).isNotNull();
    assertThat(moves.moves()).isZero();
  }

  // the headers go first, so that a failure to store them leaves the state at the pivot
  @Test
  void keepsThePivotWhenTheHeadersFailToStore() {
    node.chain.extend(8);
    final PivotMoves moves =
        moves(
            2,
            headers -> {
              throw new StorageException("disk failure");
            });
    node.stateRound();
    node.stateRound();

    moves.maybeMove();
    node.runUntil(() -> !node.network.hasUnanswered(), node::stateRound);

    assertThat(pivot()).isEqualTo(2);
    assertThat(node.network.trieNodeRequestCount()).isZero();
    assertThat(moves.moves()).isZero();
    assertThat(restarts).isEmpty();
  }

  // the moves of a download started at the pivot
  private PivotMoves moves(final long pivot) {
    return moves(pivot, storedHeaders::addAll);
  }

  private PivotMoves moves(final long pivot, final Consumer<List<BlockHeader>> storeHeaders) {
    stateSync = node.stateSync();
    stateSync.start(node.chain.header(pivot));
    node.tasks.runAll();
    return new PivotMoves(
        stateSync,
        storeHeaders,
        node.blockchain,
        node.chain,
        node.fetcher,
        node.balFetcher,
        HEALING,
        restarts::add,
        node.delays);
  }

  private long pivot() {
    return stateSync.pivot().header().getNumber();
  }

  // the root of the state downloaded and healed, once the download ends
  private Bytes32 builtRoot() {
    node.downloadState();
    stateSync.stop();
    return TestTries.build(node.storage, stateSync::storageTrieLeft).root();
  }
}
