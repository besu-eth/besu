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
package org.hyperledger.besu.ethereum.mainnet.headervalidationrules;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;

import java.util.Optional;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

public class GasLimitRangeAndDeltaValidationRuleTest {

  public static Stream<Arguments> data() {
    return Stream.of(
        Arguments.of(
            4096,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4095, 4097),
            true,
            Optional.empty()),
        // In Range, no change = valid,
        Arguments.of(
            4096,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4094, 4095),
            false,
            Optional.empty()),
        // Out of Range, no change = invalid,
        Arguments.of(
            4099,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4000, 4200),
            true,
            Optional.empty()),
        // In Range, <1/1024 change = valid,
        Arguments.of(
            4093,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4000, 4200),
            true,
            Optional.empty()),
        // In Range, ,1/1024 change = valid,
        Arguments.of(
            4092,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4000, 4200),
            false,
            Optional.empty()),
        // In Range, == 1/1024 change = invalid,
        Arguments.of(
            4100,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4000, 4200),
            false,
            Optional.empty()),
        // In Range, == 1/1024 change = invalid,
        Arguments.of(
            4099,
            4096,
            new GasLimitRangeAndDeltaValidationRule(4000, 4200),
            false,
            Optional.of(Wei.of(10L)))
        // In Range, <1/1024 change, has basefee = invalid,
        );
  }

  @ParameterizedTest
  @MethodSource("data")
  public void test(
      final long headerGasLimit,
      final long parentGasLimit,
      final GasLimitRangeAndDeltaValidationRule uut,
      final boolean expectedResult,
      final Optional<Wei> optionalBaseFee) {
    final BlockHeaderTestFixture blockHeaderBuilder = new BlockHeaderTestFixture();

    blockHeaderBuilder.gasLimit(headerGasLimit);
    optionalBaseFee.ifPresent(baseFee -> blockHeaderBuilder.baseFeePerGas(baseFee));
    final BlockHeader header = blockHeaderBuilder.buildHeader();

    blockHeaderBuilder.gasLimit(parentGasLimit);
    final BlockHeader parent = blockHeaderBuilder.buildHeader();

    assertThat(uut.validate(header, parent)).isEqualTo(expectedResult);
  }

  @ParameterizedTest(name = "parent gas limit {0}, London fork block {1}")
  @CsvSource({"4096, -1", "30000000, -1", "30000000, 1", "9223372036854775807, -1"})
  public void maxGasLimitAfterIsTheLargestGasLimitTheRuleAccepts(
      final long parentGasLimit, final long londonForkBlock) {
    final Optional<BaseFeeMarket> baseFeeMarket =
        londonForkBlock < 0 ? Optional.empty() : Optional.of(FeeMarket.london(londonForkBlock));
    final GasLimitRangeAndDeltaValidationRule rule =
        new GasLimitRangeAndDeltaValidationRule(1024, Long.MAX_VALUE, baseFeeMarket);
    final BlockHeader parent = new BlockHeaderTestFixture().gasLimit(parentGasLimit).buildHeader();

    final long max = GasLimitRangeAndDeltaValidationRule.maxGasLimitAfter(parent, 1, baseFeeMarket);

    assertThat(rule.validate(childOf(parent, max, baseFeeMarket), parent)).isTrue();
    if (max < Long.MAX_VALUE) {
      assertThat(rule.validate(childOf(parent, max + 1, baseFeeMarket), parent)).isFalse();
    }
  }

  private static BlockHeader childOf(
      final BlockHeader parent, final long gasLimit, final Optional<BaseFeeMarket> baseFeeMarket) {
    final BlockHeaderTestFixture child =
        new BlockHeaderTestFixture().number(parent.getNumber() + 1).gasLimit(gasLimit);
    baseFeeMarket.ifPresent(market -> child.baseFeePerGas(Wei.of(10L)));
    return child.buildHeader();
  }
}
