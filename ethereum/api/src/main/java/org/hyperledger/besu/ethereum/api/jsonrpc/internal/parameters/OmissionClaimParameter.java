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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.OmissionClaim;

import java.util.regex.Pattern;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * An {@code OmissionClaimV1} of the Bogota engine API (EIP-7805): the claim that the inclusion list
 * transaction {@code transactionHash} could not be included in the payload, evaluated at the index
 * {@code evaluationIndex} of its transactions. An element that does not match the structure — a
 * hash that is not 32 bytes, or an index that does not follow the {@code QUANTITY} encoding or
 * exceeds {@code 2**64 - 1}, like {@code "0x01"}, {@code "0x"} or {@code "0x10000000000000000"} —
 * is rejected.
 */
public class OmissionClaimParameter {

  private static final Pattern QUANTITY = Pattern.compile("0x(0|[1-9a-f][0-9a-f]*)");

  private final Hash transactionHash;
  private final long evaluationIndex;

  @JsonCreator
  public OmissionClaimParameter(
      @JsonProperty(value = "transactionHash", required = true) final String transactionHash,
      @JsonProperty(value = "evaluationIndex", required = true) final String evaluationIndex) {
    this.transactionHash = Hash.fromHexString(transactionHash);
    // strict QUANTITY: a 0x prefix, no leading zeros, lower case, at most 64 bits
    if (evaluationIndex == null
        || !QUANTITY.matcher(evaluationIndex).matches()
        || evaluationIndex.length() > 2 + 16) {
      throw new IllegalArgumentException(
          "evaluationIndex is not a 64-bit QUANTITY: " + evaluationIndex);
    }
    this.evaluationIndex = Long.parseUnsignedLong(evaluationIndex.substring(2), 16);
  }

  public OmissionClaim toOmissionClaim() {
    return new OmissionClaim(transactionHash, evaluationIndex);
  }
}
