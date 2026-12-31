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

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.mainnet.AbstractGasLimitSpecification;
import org.hyperledger.besu.ethereum.mainnet.DetachedBlockHeaderValidationRule;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;

import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Responsible for ensuring the gasLimit specified in the supplied block header is within bounds as
 * specified at construction. And that the gasLimit for this block is within certain bounds of its
 * parent block.
 */
public class GasLimitRangeAndDeltaValidationRule extends AbstractGasLimitSpecification
    implements DetachedBlockHeaderValidationRule {

  private static final Logger LOG =
      LoggerFactory.getLogger(GasLimitRangeAndDeltaValidationRule.class);

  private final Optional<BaseFeeMarket> baseFeeMarket;

  public GasLimitRangeAndDeltaValidationRule(
      final long minGasLimit, final long maxGasLimit, final Optional<BaseFeeMarket> baseFeeMarket) {
    super(minGasLimit, maxGasLimit);
    this.baseFeeMarket = baseFeeMarket;
  }

  public GasLimitRangeAndDeltaValidationRule(final long minGasLimit, final long maxGasLimit) {
    this(minGasLimit, maxGasLimit, Optional.empty());
  }

  @Override
  public boolean validate(final BlockHeader header, final BlockHeader parent) {
    final long gasLimit = header.getGasLimit();

    if ((gasLimit < minGasLimit) || (gasLimit > maxGasLimit)) {
      LOG.info(
          "Invalid block header: gasLimit = {} is outside range {} --> {}",
          gasLimit,
          minGasLimit,
          maxGasLimit);
      return false;
    }

    if (baseFeeMarket.isEmpty() && header.getBaseFee().isPresent()) {
      LOG.info(
          "Invalid block header: basefee should not be present in a block without a base fee market");
      return false;
    }

    long parentGasLimit = deltaBaseGasLimit(parent, header.getNumber(), baseFeeMarket);

    final long difference = Math.abs(parentGasLimit - gasLimit);
    final long bounds = deltaBound(parentGasLimit);
    // this is an exclusive bound, so the difference should be strictly less:
    if (Long.compareUnsigned(difference, bounds) >= 0) {
      LOG.info(
          "Invalid block header: gas limit delta {} is out of bounds of {}", difference, bounds);
      return false;
    }

    return true;
  }

  /**
   * The largest gas limit that a child of {@code parent} can have under the delta rule.
   *
   * <p>The rule's own {@code maxGasLimit} range check is not applied, so the rule may still reject
   * it.
   *
   * @param parent the parent block header
   * @param blockNumber the number of the child block
   * @param baseFeeMarket the child's base fee market, if it has one
   * @return the largest gas limit the child may have, saturated at {@link Long#MAX_VALUE}
   */
  public static long maxGasLimitAfter(
      final BlockHeader parent,
      final long blockNumber,
      final Optional<BaseFeeMarket> baseFeeMarket) {
    final long parentGasLimit = deltaBaseGasLimit(parent, blockNumber, baseFeeMarket);
    final long bound = deltaBound(parentGasLimit);
    if (bound == 0) {
      // no difference is below a zero bound, so the parent gas limit itself is the tightest cap
      return parentGasLimit;
    }
    // the bound is exclusive
    final long maxIncrease = bound - 1;
    return parentGasLimit > Long.MAX_VALUE - maxIncrease
        ? Long.MAX_VALUE
        : parentGasLimit + maxIncrease;
  }

  private static long deltaBaseGasLimit(
      final BlockHeader parent,
      final long blockNumber,
      final Optional<BaseFeeMarket> baseFeeMarket) {
    return baseFeeMarket
        .filter(
            market ->
                BaseFeeMarket.ValidationMode.INITIAL.equals(
                    market.gasLimitValidationMode(blockNumber)))
        .map(market -> parent.getGasLimit() * market.getSlackCoefficient())
        .orElse(parent.getGasLimit());
  }

  @Override
  public String toString() {
    return "GasLimitRangeAndDeltaValidation";
  }
}
