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
import static org.hyperledger.besu.ethereum.mainnet.headervalidationrules.EIP1559Helper.blockHeader;

import org.hyperledger.besu.config.BlobSchedule;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.feemarket.QuickSlotsLondonFeeMarket;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class BaseFeeMarketBlockHeaderGasPriceValidationRuleTest {

  private static final long FORK_BLOCK = 800L;
  private final BaseFeeMarket baseFeeMarket = FeeMarket.london(FORK_BLOCK);
  private BaseFeeMarketBlockHeaderGasPriceValidationRule validationRule;
  private final BaseFeeMarket feeMarket = FeeMarket.london(FORK_BLOCK);

  @BeforeEach
  public void setUp() {
    validationRule = new BaseFeeMarketBlockHeaderGasPriceValidationRule(baseFeeMarket);
  }

  @Test
  public void shouldTReturnFalseIfParentMissingBaseFeePostFork() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK - 1, 0, Optional.of(Wei.of(10_000L))),
                blockHeader(FORK_BLOCK - 2, 0, Optional.empty())))
        .isFalse();
  }

  @Test
  public void shouldThrowIfMissingBaseFee() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK - 2, 0, Optional.empty()),
                blockHeader(FORK_BLOCK - 1, 0, Optional.of(Wei.of(10_000L)))))
        .isFalse();
  }

  @Test
  public void shouldReturnTrueIfInitialBaseFeeAtForkBlock() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK, 0, Optional.of(feeMarket.getInitialBasefee())), null))
        .isTrue();
  }

  @Test
  public void shouldReturnFalseIfNotInitialBaseFeeAtForkBlock() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK, 0, Optional.of(feeMarket.getInitialBasefee().subtract(1L))),
                null))
        .isFalse();
  }

  @Test
  public void shouldReturnIfNoBaseFeeAfterForkBlock() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK + 2, 0, Optional.empty()),
                blockHeader(FORK_BLOCK + 1, 0, Optional.empty())))
        .isFalse();
  }

  @Test
  public void shouldReturnTrueIfCurrentBaseFeeEqualsExpected() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK + 2, 0, Optional.of(feeMarket.getInitialBasefee())),
                blockHeader(FORK_BLOCK + 1, 0, Optional.of(feeMarket.getInitialBasefee()))))
        .isTrue();
  }

  @Test
  public void shouldReturnFalseIfCurrentBaseFeeDoesNotEqualExpected() {
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK + 2, 0, Optional.of(feeMarket.getInitialBasefee())),
                blockHeader(FORK_BLOCK + 1, 0, Optional.of(feeMarket.getInitialBasefee()), 2)))
        .isFalse();
  }

  @Test
  public void shouldReturnTrueIfUsingZeroBaseFeeMarket() {
    // covers scenario where chain is converted from a non-zero base fee to a zero base fee
    final BaseFeeMarket zeroBaseFeeMarket = FeeMarket.zeroBaseFee(FORK_BLOCK);
    final var validationRule =
        new BaseFeeMarketBlockHeaderGasPriceValidationRule(zeroBaseFeeMarket);
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK + 2, 0, Optional.of(zeroBaseFeeMarket.getInitialBasefee())),
                blockHeader(FORK_BLOCK + 1, 0, Optional.of(feeMarket.getInitialBasefee()), 2)))
        .isTrue();
  }

  @Test
  public void shouldReturnTrueIfUsingZeroBaseFeeMarketOnNonZeroLondonForkBlock() {
    // syncing across a london fork where baseFee wasn't zeroed,
    // but is now using a ZeroBaseFeeMarket
    final BaseFeeMarket zeroBaseFeeMarket = FeeMarket.zeroBaseFee(FORK_BLOCK);
    final var validationRule =
        new BaseFeeMarketBlockHeaderGasPriceValidationRule(zeroBaseFeeMarket);
    final Wei londonFeeMarketBaseFee = feeMarket.getInitialBasefee();
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK, 0, Optional.of(londonFeeMarketBaseFee)),
                blockHeader(FORK_BLOCK - 1, 0, Optional.of(londonFeeMarketBaseFee))))
        .isTrue();
  }

  @Test
  public void shouldReturnTrueIfUsingFixedBaseFeeMarket() {
    final BaseFeeMarket fixedBaseFeeMarket = FeeMarket.fixedBaseFee(FORK_BLOCK, Wei.ONE);
    final var validationRule =
        new BaseFeeMarketBlockHeaderGasPriceValidationRule(fixedBaseFeeMarket);
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK + 2, 0, Optional.of(fixedBaseFeeMarket.getInitialBasefee())),
                blockHeader(FORK_BLOCK + 1, 0, Optional.of(feeMarket.getInitialBasefee()), 2)))
        .isTrue();
  }

  @Test
  public void shouldReturnTrueIfUsingFixedBaseFeeMarketOnNonZeroLondonForkBlock() {
    final BaseFeeMarket zeroBaseFeeMarket = FeeMarket.fixedBaseFee(FORK_BLOCK, Wei.ONE);
    final var validationRule =
        new BaseFeeMarketBlockHeaderGasPriceValidationRule(zeroBaseFeeMarket);
    final Wei londonFeeMarketBaseFee = feeMarket.getInitialBasefee();
    assertThat(
            validationRule.validate(
                blockHeader(FORK_BLOCK, 0, Optional.of(londonFeeMarketBaseFee)),
                blockHeader(FORK_BLOCK - 1, 0, Optional.of(londonFeeMarketBaseFee))))
        .isTrue();
  }

  @Test
  public void quickSlotsLondonFeeMarketValidatesNewFormulaWithTenSecondSpacing() {
    final BaseFeeMarket quickSlotsMarket =
        new QuickSlotsLondonFeeMarket(
            FORK_BLOCK,
            Optional.of(feeMarket.getInitialBasefee()),
            BlobSchedule.CANCUN_DEFAULT.getBaseFeeUpdateFraction());
    final var validationRule = new BaseFeeMarketBlockHeaderGasPriceValidationRule(quickSlotsMarket);

    // parent: slot 100, ts 1000, baseFee 1_000_000_000, gasUsed above target
    // head:   slot 101, ts 1010 (10s spacing), baseFee should be 1_010_416_666 (5/48 change)
    final BlockHeader parent =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 1)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_000_000_000L))
            .timestamp(1000L)
            .slotNumber(100L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .buildHeader();
    final BlockHeader head =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 2)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_010_416_666L))
            .timestamp(1010L)
            .slotNumber(101L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .parentHash(parent.getHash())
            .buildHeader();

    assertThat(validationRule.validate(head, parent)).isTrue();

    // new-formula value rejected
    final BlockHeader headWrong =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 2)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_012_500_000L))
            .timestamp(1010L)
            .slotNumber(101L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .parentHash(parent.getHash())
            .buildHeader();
    assertThat(validationRule.validate(headWrong, parent)).isFalse();
  }

  @Test
  public void plainLondonFeeMarketRejectsNewFormulaValue() {
    final BaseFeeMarket plainMarket = FeeMarket.london(FORK_BLOCK);
    final var validationRule = new BaseFeeMarketBlockHeaderGasPriceValidationRule(plainMarket);

    // parent: slot 100, ts 1000, baseFee 1_000_000_000, gasUsed above target
    // head:   slot 101, ts 1010 (10s spacing)
    // plain market ignores slots -> old formula (1/8) -> 1_012_500_000
    final BlockHeader parent =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 1)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_000_000_000L))
            .timestamp(1000L)
            .slotNumber(100L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .buildHeader();
    final BlockHeader headOld =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 2)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_012_500_000L))
            .timestamp(1010L)
            .slotNumber(101L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .parentHash(parent.getHash())
            .buildHeader();
    final BlockHeader headNew =
        new BlockHeaderTestFixture()
            .number(FORK_BLOCK + 2)
            .gasLimit(20_000_000L)
            .gasUsed(11_000_000L)
            .baseFeePerGas(Wei.of(1_010_416_666L))
            .timestamp(1010L)
            .slotNumber(101L)
            .difficulty(Difficulty.ONE)
            .coinbase(Address.ZERO)
            .parentHash(parent.getHash())
            .buildHeader();

    // old formula accepted
    assertThat(validationRule.validate(headOld, parent)).isTrue();
    // new formula rejected
    assertThat(validationRule.validate(headNew, parent)).isFalse();
  }
}
