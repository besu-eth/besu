/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.core.feemarket;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;

/**
 * Predicts the base fee of the next block. When the head and its parent both carry slot numbers
 * (EIP-7843), the maximum base fee change is derived from the head's spacing per slot {@code
 * (head.timestamp - parent.timestamp) / (head.slot - parent.slot)}, applied to one more slot, per
 * EIP-8198 (Quick Slots). Otherwise falls back to the fixed-denominator behaviour.
 */
public final class BaseFeeNextBlockPredictor {

  private BaseFeeNextBlockPredictor() {}

  public static Wei computeNextBaseFee(
      final BaseFeeMarket feeMarket,
      final long nextBlockNumber,
      final Wei parentBaseFee,
      final long parentBlockGasUsed,
      final long targetGasUsed,
      final BlockHeader parentHeader,
      final BlockHeader headHeader) {
    if (headHeader.getOptionalSlotNumber().isPresent()
        && parentHeader.getOptionalSlotNumber().isPresent()) {
      final long headSlot = headHeader.getOptionalSlotNumber().get();
      final long parentSlot = parentHeader.getOptionalSlotNumber().get();
      if (headSlot > parentSlot) {
        final long slotsElapsed = headSlot - parentSlot;
        final long secondsElapsed = headHeader.getTimestamp() - parentHeader.getTimestamp();
        final long spacing = secondsElapsed / slotsElapsed;
        // Assume the next block follows the head with the head's spacing per slot, applied to one
        // more slot: currentSlot = headSlot + 1, currentTimestamp = headTimestamp + spacing.
        return feeMarket.computeBaseFee(
            nextBlockNumber,
            parentBaseFee,
            parentBlockGasUsed,
            targetGasUsed,
            headSlot,
            headHeader.getTimestamp(),
            headSlot + 1,
            headHeader.getTimestamp() + spacing);
      }
    }
    return feeMarket.computeBaseFee(
        nextBlockNumber, parentBaseFee, parentBlockGasUsed, targetGasUsed);
  }
}
