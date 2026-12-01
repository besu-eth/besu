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

import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * The payload attributes of {@code engine_forkchoiceUpdatedV5} (Bogota, EIP-7805): the attributes
 * of V4 with the {@code inclusionLists} the payload must satisfy. The value is kept raw and read
 * with {@link InclusionListsParameter}, so that a value without its structure is answered with an
 * invalid-payload-attributes error rather than a request parsing error.
 */
public final class PayloadAttributesV5 extends PayloadAttributesV4 {

  private final List<Object> inclusionLists;

  @JsonCreator
  public PayloadAttributesV5(
      @JsonProperty("timestamp") final String timestamp,
      @JsonProperty("prevRandao") final String prevRandao,
      @JsonProperty("suggestedFeeRecipient") final String suggestedFeeRecipient,
      @JsonProperty("withdrawals") final List<Withdrawal> withdrawals,
      @JsonProperty("parentBeaconBlockRoot") final String parentBeaconBlockRoot,
      @JsonProperty("slotNumber") final String slotNumber,
      @JsonProperty("targetGasLimit") final String targetGasLimit,
      @JsonProperty("inclusionLists") final List<Object> inclusionLists) {
    super(
        timestamp,
        prevRandao,
        suggestedFeeRecipient,
        withdrawals,
        parentBeaconBlockRoot,
        slotNumber,
        targetGasLimit);
    this.inclusionLists = inclusionLists;
  }

  public List<Object> getInclusionLists() {
    return inclusionLists;
  }
}
