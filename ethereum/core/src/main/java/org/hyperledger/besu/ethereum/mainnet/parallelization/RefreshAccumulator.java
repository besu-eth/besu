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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;

import java.util.HashMap;
import java.util.Map;

import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;

/**
 * The accumulator of a refresh. A slot it loads from the parent state starts from its seed, or else
 * from the value {@link Seeds} gives for it, and keeps the parent's value as its prior. It records
 * the values it started slots from.
 */
final class RefreshAccumulator extends BonsaiWorldStateUpdateAccumulator {

  /** The values the transactions before a refresh are expected to leave in its slots. */
  @FunctionalInterface
  interface Seeds {
    /** No values: the slots start from the parent's. */
    Seeds NONE = (address, slotKey) -> null;

    /**
     * The value the transactions before the refresh are expected to leave in the slot.
     *
     * @param address the account
     * @param slotKey the slot
     * @return the value, or null if none is expected
     */
    @Nullable UInt256 seedFor(Address address, StorageSlotKey slotKey);
  }

  private final Map<Address, Map<StorageSlotKey, UInt256>> seeds;
  private final Seeds moreSeeds;
  private final Map<Address, Map<StorageSlotKey, UInt256>> startedFrom = new HashMap<>();

  /**
   * Creates the accumulator of a refresh on the world state.
   *
   * @param worldState the refresh's world state, on the parent state
   * @param seeds the values the refresh starts from, by account
   * @param moreSeeds the values the slots it reads beyond them start from
   */
  RefreshAccumulator(
      final BonsaiWorldState worldState,
      final Map<Address, Map<StorageSlotKey, UInt256>> seeds,
      final Seeds moreSeeds) {
    super(
        worldState,
        (address, value) -> {},
        (address, slot) -> {},
        worldState.updater().getEvmConfiguration(),
        worldState.codeCache());
    this.seeds = seeds;
    this.moreSeeds = moreSeeds;
  }

  /** The values the slots it loaded started from instead of the parent's, by account. */
  Map<Address, Map<StorageSlotKey, UInt256>> startedFrom() {
    return startedFrom;
  }

  @Override
  protected void onStorageValueLoaded(
      final Address address,
      final StorageSlotKey storageSlotKey,
      final BonsaiValue<UInt256> storageValue) {
    final UInt256 value = seedFor(address, storageSlotKey);
    if (value == null) {
      return;
    }

    // the prior is loaded now, the world state can be closed when it is read
    storageValue.setPrior(storageValue.getPrior()).setUpdated(value);
    startedFrom.computeIfAbsent(address, a -> new HashMap<>()).put(storageSlotKey, value);
  }

  private @Nullable UInt256 seedFor(final Address address, final StorageSlotKey slotKey) {
    final Map<StorageSlotKey, UInt256> account = seeds.get(address);
    final UInt256 seed = account == null ? null : account.get(slotKey);
    return seed != null ? seed : moreSeeds.seedFor(address, slotKey);
  }
}
