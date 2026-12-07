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

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.mainnet.AttachedBlockHeaderValidationRule;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EIP-8198 (Quick Slots): a block is invalid unless {@code header.slot_number >
 * parent.slot_number}, in addition to the existing timestamp check. Not detached: it needs the
 * parent header to compare slot numbers. Valid only if the header carries a slot number strictly
 * greater than the parent's slot number.
 */
public class SlotNumberIncreasingValidationRule implements AttachedBlockHeaderValidationRule {

  private static final Logger LOG =
      LoggerFactory.getLogger(SlotNumberIncreasingValidationRule.class);

  @Override
  public boolean validate(
      final BlockHeader header, final BlockHeader parent, final ProtocolContext protocolContext) {
    final var headerSlot = header.getOptionalSlotNumber();
    final var parentSlot = parent.getOptionalSlotNumber();
    if (headerSlot.isEmpty() || parentSlot.isEmpty()) {
      LOG.info("Invalid block header: slotNumber must be present on both header and parent");
      return false;
    }
    if (headerSlot.get() <= parentSlot.get()) {
      LOG.info(
          "Invalid block header: slotNumber {} must be greater than parent slotNumber {}",
          headerSlot.get(),
          parentSlot.get());
      return false;
    }
    return true;
  }

  @Override
  public String toString() {
    return "SlotNumberIncreasing";
  }
}
