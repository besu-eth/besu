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
package org.hyperledger.besu.ethereum.mainnet.feemarket;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;

public interface BaseFeeMarket extends FeeMarket {

  enum ValidationMode {
    NONE,
    INITIAL,
    ONGOING
  }

  @Override
  default boolean implementsBaseFee() {
    return true;
  }

  long getBasefeeMaxChangeDenominator();

  Wei getInitialBasefee();

  long getSlackCoefficient();

  /**
   * Compute the "gas target" for this block, which results in no baseFee adjustment in a subsequent
   * block.
   *
   * @param blockHeader block header to compute gas target of.
   * @return long target gas value.
   */
  default long targetGasUsed(final BlockHeader blockHeader) {
    return blockHeader.getGasLimit() / getSlackCoefficient();
  }

  Wei computeBaseFee(
      final long blockNumber,
      final Wei parentBaseFee,
      final long parentBlockGasUsed,
      final long targetGasUsed);

  /**
   * Compute the base fee using the spacing between this block and its parent (slot numbers and
   * timestamps), per EIP-8198 "Quick Slots". All intermediate arithmetic uses BigInteger so that
   * {@code BASE_FEE_MAX_CHANGE_DENOMINATOR * BASE_FEE_REFERENCE_SLOT_SECONDS * slots_elapsed}
   * cannot overflow 64 bits.
   *
   * @param blockNumber the block number.
   * @param parentBaseFee the parent block's base fee.
   * @param parentBlockGasUsed the parent block's gas used.
   * @param targetGasUsed the gas target for this block.
   * @param parentSlotNumber the parent block's slot number.
   * @param parentTimestamp the parent block's timestamp.
   * @param currentSlotNumber this block's slot number.
   * @param currentTimestamp this block's timestamp.
   * @return the expected base fee for this block.
   */
  default Wei computeBaseFee(
      final long blockNumber,
      final Wei parentBaseFee,
      final long parentBlockGasUsed,
      final long targetGasUsed,
      final long parentSlotNumber,
      final long parentTimestamp,
      final long currentSlotNumber,
      final long currentTimestamp) {
    return computeBaseFee(blockNumber, parentBaseFee, parentBlockGasUsed, targetGasUsed);
  }

  ValidationMode baseFeeValidationMode(final long blockNumber);

  ValidationMode gasLimitValidationMode(final long blockNumber);

  boolean isBeforeForkBlock(final long blockNumber);
}
