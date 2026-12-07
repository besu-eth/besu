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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.BlobSchedule;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.QuickSlotsLondonFeeMarket;

import java.util.Optional;

import org.junit.jupiter.api.Test;

public class QuickSlotsLondonFeeMarketTest {

  private static final long FORK_BLOCK = 783L;
  private static final long TARGET_GAS_USED = 10_000_000L;
  private static final long PARENT_SLOT = 100L;
  private static final long PARENT_TIMESTAMP = 1000L;
  private static final long INITIAL_BASE_FEE = 1_000_000_000L; // 1 gwei

  private final QuickSlotsLondonFeeMarket feeMarket =
      new QuickSlotsLondonFeeMarket(
          783L,
          Optional.of(Wei.of(INITIAL_BASE_FEE)),
          BlobSchedule.CANCUN_DEFAULT.getBaseFeeUpdateFraction());
  private final long parentBlockGasUsed = TARGET_GAS_USED + 1_000_000L;

  @Test
  public void gasUsedEqualsTargetFeeUnchanged() {
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            TARGET_GAS_USED,
            TARGET_GAS_USED,
            PARENT_SLOT,
            PARENT_TIMESTAMP,
            PARENT_SLOT + 1,
            PARENT_TIMESTAMP + 12);
    // parentGasUsed == targetGasUsed -> fee unchanged (1_000_000_000)
    assertThat(result).isEqualTo(Wei.of(INITIAL_BASE_FEE));
  }

  @Test
  public void twelveSecondsOneSlotIncreaseEqualsOldMethod() {
    final Wei oldMethod =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1, Wei.of(INITIAL_BASE_FEE), parentBlockGasUsed, TARGET_GAS_USED);
    final Wei newMethod =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    // 12s, 1 slot = old fixed denominator (1/8 max change)
    assertThat(newMethod).isEqualTo(oldMethod);
    // 1_012_500_000 (1_000_000_000 * 1/8 + 1 floor)
    assertThat(newMethod).isEqualTo(Wei.of(1_012_500_000L));
  }

  @Test
  public void twelveSecondsOneSlotDecreaseEqualsOldMethod() {
    final long belowTarget = TARGET_GAS_USED - 1_000_000L;
    final Wei oldMethod =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1, Wei.of(INITIAL_BASE_FEE), belowTarget, TARGET_GAS_USED);
    final Wei newMethod =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            belowTarget,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    // 12s, 1 slot = old fixed denominator (1/8 max change)
    assertThat(newMethod).isEqualTo(oldMethod);
    // 987_500_000
    assertThat(newMethod).isEqualTo(Wei.of(987_500_000L));
  }

  @Test
  public void tenSecondsOneSlotIncreaseFiveFortyEighths() {
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1010L);
    // 10s, 1 slot -> max change 10/96 = 5/48
    // targetFeeGasDelta = 1_000_000_000 * 1_000_000 / 10_000_000 = 100_000_000
    // delta = 100_000_000 * 10 / 96 = 10_416_666
    assertThat(result).isEqualTo(Wei.of(1_010_416_666L));
    assertThat(result).isLessThan(Wei.of(1_012_500_000L)); // less than 12s case
  }

  @Test
  public void tenSecondsOneSlotDecreaseFiveFortyEighths() {
    final long belowTarget = TARGET_GAS_USED - 1_000_000L;
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            belowTarget,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1010L);
    // 10s, 1 slot -> max change 10/96 = 5/48
    // targetFeeGasDelta = 100_000_000
    // delta = 100_000_000 * 10 / 96 = 10_416_666
    assertThat(result).isEqualTo(Wei.of(989_583_334L));
    assertThat(result).isGreaterThan(Wei.of(987_500_000L)); // less decrease than 12s case
  }

  @Test
  public void twoSlotsTwentyFourSecondsEqualsTwelveSecondsOneSlot() {
    final Wei twoSlots =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 2,
            1024L); // 24s / 2 slots = 12s/slot
    final Wei oneSlot =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    assertThat(twoSlots).isEqualTo(oneSlot);
  }

  @Test
  public void twoSlotsTwelveSecondsHalvesChange() {
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 2,
            1012L); // 12s / 2 slots = 6s/slot
    final Wei oneSlot =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    // 6s/slot -> max change 6/96 = 1/16, half of 1/8
    // targetFeeGasDelta = 100_000_000
    // delta = 100_000_000 * 12 / (8 * 12 * 2) = 100_000_000 * 12 / 192 = 6_250_000
    assertThat(result).isEqualTo(Wei.of(1_006_250_000L));
    assertThat(oneSlot).isEqualTo(Wei.of(1_012_500_000L));
  }

  @Test
  public void timestampGapLargerThanTwelveTimesSlotsElapsedIsCapped() {
    final Wei capped =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1100L); // 100s gap, capped at 12s
    final Wei twelveSeconds =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    assertThat(capped).isEqualTo(twelveSeconds);
  }

  @Test
  public void hugeSlotsElapsedDoesNotOverflow() {
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            0,
            1000L,
            Long.MAX_VALUE,
            1012L);
    // denominator = 8 * 12 * Long.MAX_VALUE, so the change truncates to zero and the +1 floor
    // applies
    assertThat(result).isEqualTo(Wei.of(INITIAL_BASE_FEE + 1));
  }

  @Test
  public void tinyBaseFeeIncreaseAtLeastOneWei() {
    final Wei tinyBaseFee = Wei.of(100L);
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            tinyBaseFee,
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    // 12s, 1 slot: delta = 100 * 1/8 = 12.5 -> floor 1
    assertThat(result).isEqualTo(tinyBaseFee.add(Wei.ONE));
  }

  @Test
  public void decreaseNeverGoesBelowZero() {
    final Wei smallBaseFee = Wei.of(5L);
    final long belowTarget = TARGET_GAS_USED - 1_000_000L;
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            smallBaseFee,
            belowTarget,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT + 1,
            1012L);
    // delta = 5 * 1_000_000 / 10_000_000 * 12 / 96 = 5 * 0.1 * 1/8 = 0.0625 -> truncated to 0
    // so no decrease happens
    assertThat(result).isEqualTo(smallBaseFee);
  }

  @Test
  public void forkBlockReturnsInitialBaseFee() {
    final Wei result =
        feeMarket.computeBaseFee(
            FORK_BLOCK, Wei.of(INITIAL_BASE_FEE), TARGET_GAS_USED, TARGET_GAS_USED, 0, 0, 1, 12);
    assertThat(result).isEqualTo(Wei.of(INITIAL_BASE_FEE));
  }

  @Test
  public void equalOrLowerSlotReturnsOldFormula() {
    final Wei resultEqual =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT,
            1012L); // equal slots
    final Wei resultLower =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1,
            Wei.of(INITIAL_BASE_FEE),
            parentBlockGasUsed,
            TARGET_GAS_USED,
            PARENT_SLOT,
            1000L,
            PARENT_SLOT - 1,
            1012L); // lower slot
    final Wei oldMethod =
        feeMarket.computeBaseFee(
            FORK_BLOCK + 1, Wei.of(INITIAL_BASE_FEE), parentBlockGasUsed, TARGET_GAS_USED);
    // Both should fall back to old 4-arg formula
    assertThat(resultEqual).isEqualTo(oldMethod);
    assertThat(resultLower).isEqualTo(oldMethod);
  }

  @Test
  public void implementsBlobFeeAndMatchesCancunBlobPrice() {
    assertThat(feeMarket.implementsBlobFee()).isTrue();

    final BlobGas excessBlobGas = BlobGas.of(1_000_000L);
    final Wei quickSlotsBlobPrice = feeMarket.blobGasPricePerGas(excessBlobGas);

    final BaseFeeMarket cancunMarket =
        FeeMarket.cancun(783L, Optional.of(Wei.of(INITIAL_BASE_FEE)), BlobSchedule.CANCUN_DEFAULT);
    final Wei cancunBlobPrice = cancunMarket.blobGasPricePerGas(excessBlobGas);

    assertThat(quickSlotsBlobPrice).isEqualTo(cancunBlobPrice);
  }
}
