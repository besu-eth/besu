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

import org.hyperledger.besu.config.BlobSchedule;
import org.hyperledger.besu.datatypes.Wei;

import java.math.BigInteger;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EIP-8198 "Quick Slots" fee market, selected only from the Bogotá fork onwards.
 *
 * <p>Extends {@link BlobFeeMarket} and overrides the 8-argument {@code computeBaseFee} to derive
 * the maximum base fee change from the block spacing (slot numbers and timestamps) rather than a
 * fixed denominator. Includes blob fee behavior from {@link BlobFeeMarket}.
 */
public class QuickSlotsLondonFeeMarket extends BlobFeeMarket {

  private static final Logger LOG = LoggerFactory.getLogger(QuickSlotsLondonFeeMarket.class);

  // EIP-8198: the reference slot duration in seconds used to derive the max base fee change.
  private static final long BASE_FEE_REFERENCE_SLOT_SECONDS = 12L;

  public QuickSlotsLondonFeeMarket(
      final long londonForkBlockNumber, final Optional<Wei> baseFeePerGasOverride) {
    super(
        londonForkBlockNumber,
        baseFeePerGasOverride,
        BlobSchedule.CANCUN_DEFAULT.getBaseFeeUpdateFraction());
  }

  public QuickSlotsLondonFeeMarket(
      final long londonForkBlockNumber,
      final Optional<Wei> baseFeePerGasOverride,
      final long baseFeeUpdateFraction) {
    super(londonForkBlockNumber, baseFeePerGasOverride, baseFeeUpdateFraction);
  }

  @Override
  public Wei computeBaseFee(
      final long blockNumber,
      final Wei parentBaseFee,
      final long parentBlockGasUsed,
      final long targetGasUsed,
      final long parentSlotNumber,
      final long parentTimestamp,
      final long currentSlotNumber,
      final long currentTimestamp) {
    if (getLondonForkBlockNumber() == blockNumber) {
      return getInitialBasefee();
    }

    // If slots did not advance, the slot-increasing validation rule rejects this header.
    // Fall back to the 4-arg formula which uses the fixed denominator.
    if (currentSlotNumber <= parentSlotNumber) {
      return computeBaseFee(blockNumber, parentBaseFee, parentBlockGasUsed, targetGasUsed);
    }

    final long gasDelta;
    if (parentBlockGasUsed == targetGasUsed) {
      return parentBaseFee;
    } else if (parentBlockGasUsed > targetGasUsed) {
      gasDelta = parentBlockGasUsed - targetGasUsed;
    } else {
      gasDelta = targetGasUsed - parentBlockGasUsed;
    }

    // target_fee_gas_delta = parentBaseFee * gasDelta / targetGasUsed
    final BigInteger targetFeeGasDelta =
        parentBaseFee
            .toBigInteger()
            .multiply(BigInteger.valueOf(gasDelta))
            .divide(BigInteger.valueOf(targetGasUsed));

    // slots_elapsed = currentSlotNumber - parentSlotNumber
    final BigInteger slotsElapsed = BigInteger.valueOf(currentSlotNumber - parentSlotNumber);

    // base_fee_max_change_denominator = BASE_FEE_MAX_CHANGE_DENOMINATOR * 12 * slots_elapsed
    final BigInteger denominator =
        BigInteger.valueOf(getBasefeeMaxChangeDenominator())
            .multiply(BigInteger.valueOf(BASE_FEE_REFERENCE_SLOT_SECONDS))
            .multiply(slotsElapsed);

    // seconds_elapsed = min(currentTimestamp - parentTimestamp, 12 * slots_elapsed)
    final BigInteger secondsElapsed = BigInteger.valueOf(currentTimestamp - parentTimestamp);
    final BigInteger secondsCap =
        BigInteger.valueOf(BASE_FEE_REFERENCE_SLOT_SECONDS).multiply(slotsElapsed);
    final BigInteger boundedSeconds =
        secondsElapsed.compareTo(secondsCap) <= 0 ? secondsElapsed : secondsCap;

    // base_fee_per_gas_delta = target_fee_gas_delta * seconds_elapsed / denominator
    final BigInteger delta = targetFeeGasDelta.multiply(boundedSeconds).divide(denominator);

    final Wei baseFee;
    if (parentBlockGasUsed > targetGasUsed) {
      // max(..., 1) floor on increases
      final BigInteger increaseDelta = delta.max(BigInteger.ONE);
      baseFee = parentBaseFee.add(Wei.of(increaseDelta));
    } else {
      baseFee = parentBaseFee.subtract(Wei.of(delta));
    }

    LOG.trace(
        "block #{} parentBaseFee: {} parentGasUsed: {} parentGasTarget: {} slotsElapsed: {} secondsElapsed: {} baseFee: {}",
        blockNumber,
        parentBaseFee,
        parentBlockGasUsed,
        targetGasUsed,
        slotsElapsed,
        boundedSeconds,
        baseFee);
    return baseFee;
  }
}
