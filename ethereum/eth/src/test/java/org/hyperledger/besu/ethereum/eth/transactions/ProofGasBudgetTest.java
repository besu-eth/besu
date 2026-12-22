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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.eth.transactions.ProofGasBudget.PEER_GAS;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class ProofGasBudgetTest {

  private static final Bytes PEER_1 = Bytes.of(1);
  private static final Bytes PEER_2 = Bytes.of(2);
  private static final Bytes PEER_3 = Bytes.of(3);

  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final Set<Bytes> connected = new HashSet<>();
  private final ProofGasBudget budget = new ProofGasBudget(2, () -> Set.copyOf(connected));

  @Test
  void reservesUpToThePeersBudget() {
    assertThat(budget.reserve(PEER_1, hash(1), PEER_GAS - 1)).isTrue();
    assertThat(budget.reserve(PEER_1, hash(2), 2)).isFalse();
    assertThat(budget.reserve(PEER_1, hash(3), 1)).isTrue();
    assertThat(budget.reserve(PEER_1, hash(4), 1)).isFalse();
    assertThat(budget.reserve(PEER_2, hash(5), PEER_GAS)).isTrue();
  }

  @Test
  void reservesUpToTheTotalOfAllPeers() {
    budget.reserve(PEER_1, hash(1), PEER_GAS);
    budget.reserve(PEER_2, hash(2), PEER_GAS - 1);

    assertThat(budget.reserve(PEER_3, hash(3), 2)).isFalse();
    assertThat(budget.reserve(PEER_3, hash(4), 1)).isTrue();
  }

  @Test
  void keepsOnePeersBudgetWhenMaxPeersIsZero() {
    final ProofGasBudget noPeers = new ProofGasBudget(0, Set::of);

    assertThat(noPeers.reserve(PEER_1, hash(1), PEER_GAS)).isTrue();
    assertThat(noPeers.reserve(PEER_2, hash(2), 1)).isFalse();
  }

  @Test
  void countsChargedGasInTheTotalUntilTheChainHeadMoves() {
    budget.reserve(PEER_1, hash(1), PEER_GAS);
    budget.reserve(PEER_2, hash(2), PEER_GAS);
    budget.settle(PEER_1, hash(1), PEER_GAS, true);
    budget.settle(PEER_2, hash(2), PEER_GAS, false);

    assertThat(budget.reserve(PEER_3, hash(3), PEER_GAS)).isTrue();
    assertThat(budget.reserve(PEER_2, hash(4), 1)).isFalse();

    budget.onBlockAdded(newHead());
    assertThat(budget.reserve(PEER_2, hash(4), PEER_GAS)).isTrue();
  }

  @Test
  void doesNotReserveATransactionAlreadyInFlight() {
    budget.reserve(PEER_1, hash(1), 1);

    assertThat(budget.reserve(PEER_1, hash(1), 1)).isFalse();
    assertThat(budget.reserve(PEER_2, hash(1), 1)).isFalse();

    budget.settle(PEER_1, hash(1), 1, false);
    assertThat(budget.reserve(PEER_2, hash(1), 1)).isTrue();
  }

  @Test
  void keepsChargedGasUntilTheChainHeadMoves() {
    budget.reserve(PEER_1, hash(1), PEER_GAS);
    budget.settle(PEER_1, hash(1), PEER_GAS, true);
    assertThat(budget.reserve(PEER_1, hash(2), 1)).isFalse();

    budget.onBlockAdded(BlockAddedEvent.createForFork(generator.block()));
    assertThat(budget.reserve(PEER_1, hash(2), 1)).isFalse();

    budget.onBlockAdded(newHead());
    assertThat(budget.reserve(PEER_1, hash(2), PEER_GAS)).isTrue();
  }

  @Test
  void clearsChargesOnAReorg() {
    budget.reserve(PEER_1, hash(1), PEER_GAS);
    budget.settle(PEER_1, hash(1), PEER_GAS, true);

    final Block block = generator.block();
    budget.onBlockAdded(
        BlockAddedEvent.createForChainReorg(
            block, List.of(), List.of(), List.of(), List.of(), block.getHeader().getParentHash()));

    assertThat(budget.reserve(PEER_1, hash(2), PEER_GAS)).isTrue();
  }

  @Test
  void keepsTheBudgetOfAPeerConnectedAtTheHeadOnceNewerPeersSpentTheTotal() {
    connected.add(PEER_1);
    budget.onBlockAdded(newHead());
    budget.reserve(PEER_2, hash(1), PEER_GAS);
    budget.reserve(PEER_3, hash(2), PEER_GAS);

    assertThat(budget.reserve(PEER_1, hash(3), PEER_GAS)).isTrue();
    assertThat(budget.reserve(PEER_1, hash(4), 1)).isFalse();
  }

  @Test
  void takesThePeersConnectedWhenTheChainHeadMoves() {
    budget.reserve(PEER_2, hash(1), PEER_GAS);
    budget.reserve(PEER_3, hash(2), PEER_GAS);
    connected.add(PEER_1);
    assertThat(budget.reserve(PEER_1, hash(3), 1)).isFalse();

    budget.onBlockAdded(newHead());
    assertThat(budget.reserve(PEER_1, hash(3), 1)).isTrue();

    connected.clear();
    budget.onBlockAdded(newHead());
    assertThat(budget.reserve(PEER_1, hash(4), 1)).isFalse();
  }

  @Test
  void keepsInFlightGasWhenTheChainHeadMoves() {
    budget.reserve(PEER_1, hash(1), PEER_GAS);

    budget.onBlockAdded(newHead());
    assertThat(budget.reserve(PEER_1, hash(2), 1)).isFalse();

    // gas reserved under the old head counts against the new one once charged
    budget.settle(PEER_1, hash(1), PEER_GAS, true);
    assertThat(budget.reserve(PEER_1, hash(2), 1)).isFalse();
  }

  private BlockAddedEvent newHead() {
    return BlockAddedEvent.createForHeadAdvancement(generator.block(), List.of(), List.of());
  }

  private static Hash hash(final int value) {
    return Hash.wrap(Bytes32.leftPad(Bytes.of(value)));
  }
}
