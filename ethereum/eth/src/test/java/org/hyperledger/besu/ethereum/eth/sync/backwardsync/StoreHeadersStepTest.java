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
package org.hyperledger.besu.ethereum.eth.sync.backwardsync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;

import java.util.ArrayList;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class StoreHeadersStepTest {

  private final HeaderStore headerStore =
      new HeaderStore(new InMemoryKeyValueStorage(), new MainnetBlockHeaderFunctions());
  // chain.get(n) is block #n
  private final List<BlockHeader> chain = chain(10, Bytes.EMPTY);
  // the same numbers on another chain, as a peer on it answers by number
  private final List<BlockHeader> otherChain = chain(10, Bytes.of(1));
  private final List<Hash> requestedByHash = new ArrayList<>();
  private int peerAnswerSize = Integer.MAX_VALUE;
  // the answers with headers, the peers answer nothing after them
  private int answersLeft = Integer.MAX_VALUE;
  private Hash finalizedBlockHash = Hash.ZERO;

  @Test
  void storesEachBatchThatIsTheParentChainOfTheHeadersAbove() {
    final StoreHeadersStep step = step();

    step.accept(descending(chain, 9, 5));
    step.accept(descending(chain, 4, 1));

    assertThat(headerStore.getRange(1, 9)).isEqualTo(chain.subList(1, 10));
    assertThat(step.lowest()).isEqualTo(chain.get(1));
    assertThat(requestedByHash).isEmpty();
  }

  @Test
  void downloadsByHashABatchFromAnotherChain() {
    final StoreHeadersStep step = step();
    step.accept(descending(chain, 9, 5));

    step.accept(descending(otherChain, 4, 1));

    assertThat(requestedByHash).containsExactly(chain.get(4).getHash());
    assertThat(headerStore.getRange(1, 9)).isEqualTo(chain.subList(1, 10));
    assertThat(step.lowest()).isEqualTo(chain.get(1));
  }

  @Test
  void downloadsByHashABatchThatLeavesTheChainBelowItsTop() {
    final StoreHeadersStep step = step();
    step.accept(descending(chain, 9, 5));
    final List<BlockHeader> batch = new ArrayList<>(descending(chain, 4, 3));
    batch.addAll(descending(otherChain, 2, 1));

    step.accept(batch);

    assertThat(requestedByHash).containsExactly(chain.get(4).getHash());
    assertThat(headerStore.getRange(1, 9)).isEqualTo(chain.subList(1, 10));
    assertThat(step.lowest()).isEqualTo(chain.get(1));
  }

  @Test
  void asksByHashUntilTheBatchBottomWhenPeersAnswerPartly() {
    peerAnswerSize = 3;
    final StoreHeadersStep step = step();

    step.accept(descending(otherChain, 9, 2));

    assertThat(requestedByHash)
        .containsExactly(chain.get(9).getHash(), chain.get(6).getHash(), chain.get(3).getHash());
    assertThat(headerStore.getRange(2, 9)).isEqualTo(chain.subList(2, 10));
    assertThat(step.lowest()).isEqualTo(chain.get(2));
  }

  @Test
  void failsWhenNoPeerServesTheParentsByHash() {
    peerAnswerSize = 0;
    final StoreHeadersStep step = step();
    step.accept(descending(chain, 9, 5));

    assertThatThrownBy(() -> step.accept(descending(otherChain, 4, 1)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(headerStore.get(4)).isEmpty();
    assertThat(step.lowest()).isEqualTo(chain.get(5));
  }

  @Test
  void keepsTheParentsStoredBeforeAByHashDownloadFails() {
    peerAnswerSize = 2;
    answersLeft = 1;
    final StoreHeadersStep step = step();

    assertThatThrownBy(() -> step.accept(descending(otherChain, 9, 2)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(requestedByHash).containsExactly(chain.get(9).getHash(), chain.get(7).getHash());
    assertThat(headerStore.getRange(8, 9)).isEqualTo(chain.subList(8, 10));
    assertThat(headerStore.get(7)).isEmpty();
    assertThat(step.lowest()).isEqualTo(chain.get(8));
  }

  @Test
  void findsTheFinalizedBlockAmongTheHeaders() {
    finalizedBlockHash = chain.get(6).getHash();
    final StoreHeadersStep step = step();

    step.accept(descending(chain, 9, 5));
    step.accept(descending(chain, 4, 1));

    assertThat(step.finalizedNumber()).isEqualTo(6);
  }

  @Test
  void findsTheFinalizedBlockAmongTheHeadersDownloadedByHash() {
    finalizedBlockHash = chain.get(3).getHash();
    final StoreHeadersStep step = step();

    step.accept(descending(otherChain, 9, 1));

    assertThat(step.finalizedNumber()).isEqualTo(3);
  }

  @Test
  void hasNoFinalizedBlockWhenItIsNotAmongTheHeaders() {
    finalizedBlockHash = chain.get(0).getHash();
    final StoreHeadersStep step = step();

    step.accept(descending(chain, 9, 1));

    assertThat(step.finalizedNumber()).isEqualTo(-1);
  }

  @Test
  void clearRemovesTheStoredHeaders() {
    headerStore.putAll(chain);

    headerStore.clear();

    assertThat(headerStore.get(5)).isEmpty();
  }

  private StoreHeadersStep step() {
    return new StoreHeadersStep(
        headerStore, chain.get(10), () -> finalizedBlockHash, this::downloadByHash);
  }

  // a peer on our chain: up to count headers from the one with hash down
  private List<BlockHeader> downloadByHash(final Hash hash, final int count) {
    requestedByHash.add(hash);
    final int top =
        (int)
            chain.stream()
                .filter(header -> header.getHash().equals(hash))
                .findFirst()
                .orElseThrow()
                .getNumber();
    final int size = answersLeft-- > 0 ? Math.min(count, peerAnswerSize) : 0;
    return size == 0 ? List.of() : descending(chain, top, top - size + 1);
  }

  private static List<BlockHeader> descending(
      final List<BlockHeader> headers, final int from, final int to) {
    return new ArrayList<>(headers.subList(to, from + 1)).reversed();
  }

  private static List<BlockHeader> chain(final int head, final Bytes extraData) {
    final List<BlockHeader> headers = new ArrayList<>();
    headers.add(new BlockHeaderTestFixture().number(0).buildHeader());
    for (int number = 1; number <= head; number++) {
      headers.add(
          new BlockHeaderTestFixture()
              .number(number)
              .parentHash(headers.getLast().getHash())
              .extraData(extraData)
              .buildHeader());
    }
    return headers;
  }
}
