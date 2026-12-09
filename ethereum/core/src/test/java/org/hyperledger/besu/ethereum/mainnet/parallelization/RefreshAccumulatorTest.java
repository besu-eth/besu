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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.WorldStateConfig.createStatefulConfigWithTrie;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.mainnet.parallelization.RefreshAccumulator.Seeds;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.NoOpTrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.NoOpBonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.cache.NoOpBonsaiWorldStateCacheManager;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.Map;

import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

class RefreshAccumulatorTest {

  private static final Address ACCOUNT =
      Address.fromHexString("0x1000000000000000000000000000000000000001");
  private static final StorageSlotKey SLOT = new StorageSlotKey(UInt256.valueOf(7));
  private static final UInt256 V0 = UInt256.valueOf(100);
  private static final UInt256 V1 = UInt256.valueOf(200);
  private static final UInt256 V2 = UInt256.valueOf(300);

  @Test
  void aSeededSlotStartsFromItsSeedAndKeepsTheParentValueAsPriorAfterTheRunCloses() {
    try (BonsaiWorldState worldState = newWorldState()) {
      persistAccountWithSlot(worldState);
      final RefreshAccumulator accumulator;
      try (BonsaiWorldState run = newWorldStateOnTheSameStorage(worldState)) {
        accumulator = new RefreshAccumulator(run, seed(V1), Seeds.NONE);
        run.setAccumulator(accumulator);

        assertThat(accumulator.getStorageValueByStorageSlotKey(ACCOUNT, SLOT)).contains(V1);
        assertThat(accumulator.getPriorStorageValue(ACCOUNT, SLOT.getSlotKey().orElseThrow()))
            .as("the transaction's original value")
            .isEqualTo(V1);
      }

      // the storage moves on after the run: a prior loaded only now would read the new value
      final BonsaiWorldStateUpdateAccumulator head =
          (BonsaiWorldStateUpdateAccumulator) worldState.updater();
      head.getAccount(ACCOUNT).setStorageValue(SLOT.getSlotKey().orElseThrow(), V2);
      head.commit();
      worldState.persist(null);

      final BonsaiValue<UInt256> loaded = accumulator.getStorageToUpdate().get(ACCOUNT).get(SLOT);
      assertThat(loaded.getPrior()).isEqualTo(V0);
      assertThat(loaded.getUpdated()).isEqualTo(V1);
      assertThat(accumulator.startedFrom()).isEqualTo(seed(V1));
    }
  }

  @Test
  void aSlotBeyondTheSeedsStartsFromMoreSeeds() {
    try (BonsaiWorldState worldState = newWorldState()) {
      persistAccountWithSlot(worldState);
      try (BonsaiWorldState run = newWorldStateOnTheSameStorage(worldState)) {
        final RefreshAccumulator accumulator =
            new RefreshAccumulator(
                run,
                Map.of(),
                (address, slotKey) -> address.equals(ACCOUNT) && slotKey.equals(SLOT) ? V1 : null);
        run.setAccumulator(accumulator);

        assertThat(accumulator.getStorageValueByStorageSlotKey(ACCOUNT, SLOT)).contains(V1);
        assertThat(accumulator.startedFrom()).isEqualTo(seed(V1));
      }
    }
  }

  @Test
  void aSeedWinsOverMoreSeeds() {
    try (BonsaiWorldState worldState = newWorldState()) {
      persistAccountWithSlot(worldState);
      try (BonsaiWorldState run = newWorldStateOnTheSameStorage(worldState)) {
        final RefreshAccumulator accumulator =
            new RefreshAccumulator(run, seed(V1), (address, slotKey) -> V2);
        run.setAccumulator(accumulator);

        assertThat(accumulator.getStorageValueByStorageSlotKey(ACCOUNT, SLOT)).contains(V1);
      }
    }
  }

  @Test
  void aSlotWithoutSeedStartsFromTheParentValue() {
    try (BonsaiWorldState worldState = newWorldState()) {
      persistAccountWithSlot(worldState);
      try (BonsaiWorldState run = newWorldStateOnTheSameStorage(worldState)) {
        final RefreshAccumulator accumulator = new RefreshAccumulator(run, Map.of(), Seeds.NONE);
        run.setAccumulator(accumulator);

        assertThat(accumulator.getStorageValueByStorageSlotKey(ACCOUNT, SLOT)).contains(V0);
        assertThat(accumulator.startedFrom()).isEmpty();
      }
    }
  }

  @Test
  void aSeedOfASlotItDoesNotLoadIsNotRecorded() {
    try (BonsaiWorldState worldState = newWorldState()) {
      persistAccountWithSlot(worldState);
      try (BonsaiWorldState run = newWorldStateOnTheSameStorage(worldState)) {
        final RefreshAccumulator accumulator = new RefreshAccumulator(run, seed(V1), Seeds.NONE);
        run.setAccumulator(accumulator);

        assertThat(accumulator.startedFrom()).isEmpty();
        assertThat(accumulator.getStorageToUpdate()).isEmpty();
      }
    }
  }

  private static Map<Address, Map<StorageSlotKey, UInt256>> seed(final UInt256 value) {
    return Map.of(ACCOUNT, Map.of(SLOT, value));
  }

  private static void persistAccountWithSlot(final BonsaiWorldState worldState) {
    final BonsaiWorldStateUpdateAccumulator accumulator =
        (BonsaiWorldStateUpdateAccumulator) worldState.updater();
    accumulator.createAccount(ACCOUNT, 0L, Wei.ONE);
    accumulator.getAccount(ACCOUNT).setStorageValue(SLOT.getSlotKey().orElseThrow(), V0);
    accumulator.commit();
    worldState.persist(null);
  }

  private static BonsaiWorldState newWorldState() {
    return newWorldState(
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG));
  }

  /** A world state on the storage of another, as a parallel transaction runs. */
  private static BonsaiWorldState newWorldStateOnTheSameStorage(final BonsaiWorldState worldState) {
    return newWorldState(worldState.getWorldStateStorage());
  }

  private static BonsaiWorldState newWorldState(final BonsaiWorldStateKeyValueStorage storage) {
    return new BonsaiWorldState(
        storage,
        new NoOpBonsaiCachedMerkleTrieLoader(),
        new NoOpBonsaiWorldStateCacheManager(
            storage, EvmConfiguration.DEFAULT, new BonsaiCodeCache()),
        new NoOpTrieLogManager(),
        EvmConfiguration.DEFAULT,
        createStatefulConfigWithTrie(),
        new BonsaiCodeCache());
  }
}
