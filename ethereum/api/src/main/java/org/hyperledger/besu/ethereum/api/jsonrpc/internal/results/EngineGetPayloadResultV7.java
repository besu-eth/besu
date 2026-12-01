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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ExecutionPayloadV4;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.OmissionClaim;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * The result of {@code engine_getPayloadV7} (Bogota, EIP-7805): the result of {@code
 * engine_getPayloadV6} extended with the {@code omissionClaims} generated from the payload and the
 * inclusion lists provided to the payload build process.
 */
@JsonPropertyOrder({
  "executionPayload",
  "blockValue",
  "blobsBundle",
  "shouldOverrideBuilder",
  "executionRequests",
  "omissionClaims"
})
public final class EngineGetPayloadResultV7 extends EngineGetPayloadResultV6 {

  private final List<OmissionClaimResult> omissionClaims;

  public EngineGetPayloadResultV7(
      final ExecutionPayloadV4 executionPayload,
      final Wei blockValue,
      final BlobsBundleV2 blobsBundle,
      final List<Request> executionRequests,
      final List<OmissionClaim> omissionClaims) {
    super(executionPayload, blockValue, blobsBundle, executionRequests);
    this.omissionClaims = omissionClaims.stream().map(OmissionClaimResult::new).toList();
  }

  @JsonGetter(value = "omissionClaims")
  public List<OmissionClaimResult> getOmissionClaims() {
    return omissionClaims;
  }

  /** An {@code OmissionClaimV1} of the Bogota engine API. */
  public static final class OmissionClaimResult {

    private final String transactionHash;
    private final String evaluationIndex;

    OmissionClaimResult(final OmissionClaim omissionClaim) {
      this.transactionHash = omissionClaim.transactionHash().toHexString();
      this.evaluationIndex = "0x" + Long.toUnsignedString(omissionClaim.evaluationIndex(), 16);
    }

    @JsonGetter(value = "transactionHash")
    public String getTransactionHash() {
      return transactionHash;
    }

    @JsonGetter(value = "evaluationIndex")
    public String getEvaluationIndex() {
      return evaluationIndex;
    }
  }
}
