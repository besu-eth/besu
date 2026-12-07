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
package org.hyperledger.besu.ethereum.mainnet.headervalidationrules;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;

import org.junit.jupiter.api.Test;

class SlotNumberIncreasingValidationRuleTest {

  private final SlotNumberIncreasingValidationRule rule = new SlotNumberIncreasingValidationRule();

  @Test
  void rejectsEqualSlotNumber() {
    final BlockHeader parent =
        new BlockHeaderTestFixture().slotNumber(5L).timestamp(1000L).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture().slotNumber(5L).timestamp(1012L).buildHeader();

    assertThat(rule.validate(header, parent, null)).isFalse();
  }

  @Test
  void rejectsLowerSlotNumber() {
    final BlockHeader parent =
        new BlockHeaderTestFixture().slotNumber(5L).timestamp(1000L).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture().slotNumber(4L).timestamp(1012L).buildHeader();

    assertThat(rule.validate(header, parent, null)).isFalse();
  }

  @Test
  void acceptsHigherSlotNumber() {
    final BlockHeader parent =
        new BlockHeaderTestFixture().slotNumber(5L).timestamp(1000L).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture().slotNumber(6L).timestamp(1012L).buildHeader();

    assertThat(rule.validate(header, parent, null)).isTrue();
  }

  @Test
  void rejectsHeaderWithMissingSlotNumber() {
    final BlockHeader parent =
        new BlockHeaderTestFixture().slotNumber(5L).timestamp(1000L).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture().slotNumber(null).timestamp(1012L).buildHeader();

    assertThat(rule.validate(header, parent, null)).isFalse();
  }

  @Test
  void rejectsParentWithMissingSlotNumber() {
    final BlockHeader parent =
        new BlockHeaderTestFixture().slotNumber(null).timestamp(1000L).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture().slotNumber(6L).timestamp(1012L).buildHeader();

    assertThat(rule.validate(header, parent, null)).isFalse();
  }
}
