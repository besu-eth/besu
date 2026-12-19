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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters;

import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.core.json.QuantityJson;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public final class PayloadAttributesV4 extends PayloadAttributesV3 {

  private final Long slotNumber;
  private final Long targetGasLimit;

  @JsonCreator
  public PayloadAttributesV4(
      @JsonProperty("timestamp") final String timestamp,
      @JsonProperty("prevRandao") final String prevRandao,
      @JsonProperty("suggestedFeeRecipient") final String suggestedFeeRecipient,
      @JsonProperty("withdrawals") final List<Withdrawal> withdrawals,
      @JsonProperty("parentBeaconBlockRoot") final String parentBeaconBlockRoot,
      @JsonProperty("slotNumber") final String slotNumber,
      @JsonProperty("targetGasLimit") final String targetGasLimit) {
    super(timestamp, prevRandao, suggestedFeeRecipient, withdrawals, parentBeaconBlockRoot);
    this.slotNumber = parseSlotNumber(slotNumber);
    this.targetGasLimit = parseTargetGasLimit(targetGasLimit);
  }

  /**
   * The whole uint64 range is legal here, as in {@code engine_newPayload} ({@link Long#decode}
   * would throw above {@link Long#MAX_VALUE}). Returns null on a missing or malformed value; a null
   * from either leaves the attributes not matching the {@code PayloadAttributesV4} structure, which
   * the caller rejects with {@code -38003: Invalid payload attributes}.
   */
  private static Long parseSlotNumber(final String slotNumber) {
    if (slotNumber == null) {
      return null;
    }
    try {
      return QuantityJson.parseUint64(slotNumber);
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * The whole uint64 range is legal, but gas limits are compared as signed longs. Every target
   * above {@link Long#MAX_VALUE} is beyond the highest buildable gas limit, so clamping keeps them
   * all moving the gas limit upwards instead of wrapping to a negative target.
   */
  static Long parseTargetGasLimit(final String targetGasLimit) {
    if (targetGasLimit == null) {
      return null;
    }
    // QUANTITY-validated; values above Long.MAX_VALUE come back negative (unsigned) and clamp up.
    final long value = QuantityJson.parseUint64(targetGasLimit);
    return value < 0 ? Long.MAX_VALUE : value;
  }

  public Long getSlotNumber() {
    return slotNumber;
  }

  public Long getTargetGasLimit() {
    return targetGasLimit;
  }
}
