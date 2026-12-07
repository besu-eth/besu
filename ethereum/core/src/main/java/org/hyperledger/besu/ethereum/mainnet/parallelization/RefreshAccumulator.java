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

import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;

/**
 * The accumulator of a refresh. Once {@link #startFrom} is called, a slot it loads from the parent
 * state starts from the value the transactions before the refresh are expected to leave there, when
 * there is one, and keeps the parent's value as its prior.
 */
final class RefreshAccumulator extends BonsaiWorldStateUpdateAccumulator {

  /** The values the transactions before a refresh are expected to leave in the slots. */
  @FunctionalInterface
  interface PredictedValues {
    /**
     * The value the transactions before the refresh are expected to leave in the slot.
     *
     * @param address the account
     * @param slotKey the slot
     * @return the value, or null if none is predicted
     */
    @Nullable UInt256 valueOf(Address address, StorageSlotKey slotKey);
  }

  private @Nullable PredictedValues predicted;

  RefreshAccumulator(final BonsaiWorldState worldState) {
    super(
        worldState,
        (address, value) -> {},
        (address, slot) -> {},
        worldState.updater().getEvmConfiguration(),
        worldState.codeCache());
  }

  /**
   * Starts the slots loaded from now on from their predicted values.
   *
   * @param predicted the predicted values
   */
  void startFrom(final PredictedValues predicted) {
    this.predicted = predicted;
  }

  @Override
  protected void onStorageValueLoaded(
      final Address address,
      final StorageSlotKey storageSlotKey,
      final BonsaiValue<UInt256> storageValue) {
    final PredictedValues values = predicted;
    final UInt256 value = values == null ? null : values.valueOf(address, storageSlotKey);
    if (value != null) {
      // the prior is loaded now, the world state can be closed when it is read
      storageValue.setPrior(storageValue.getPrior()).setUpdated(value);
    }
  }
}
