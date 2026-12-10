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

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;

import java.util.Optional;

public sealed class ForkchoiceUpdatedRequestParametersV1<PA extends PayloadAttributesV1>
    permits ForkchoiceUpdatedRequestParametersV2 {
  private final ForkchoiceStateV1 forkchoiceState;
  private final PA payloadAttributes;
  // Non-null when payloadAttributes were present but failed to decode (e.g. non-QUANTITY
  // timestamp). The Engine API requires applying forkchoice before processing attributes, so this
  // error is returned only after a successful forkchoice update.
  private final RpcErrorType deferredPayloadAttributesError;

  public ForkchoiceUpdatedRequestParametersV1(
      final ForkchoiceStateV1 forkchoiceState, final Optional<PA> payloadAttributes) {
    this(forkchoiceState, payloadAttributes, null);
  }

  public ForkchoiceUpdatedRequestParametersV1(
      final ForkchoiceStateV1 forkchoiceState,
      final Optional<PA> payloadAttributes,
      final RpcErrorType deferredPayloadAttributesError) {
    this.forkchoiceState = forkchoiceState;
    this.payloadAttributes = payloadAttributes.orElse(null);
    this.deferredPayloadAttributesError = deferredPayloadAttributesError;
  }

  public ForkchoiceUpdatedRequestParametersV1(
      final ForkchoiceUpdatedRequestParametersV1<? extends PA> requestParameters) {
    this.forkchoiceState = requestParameters.forkchoiceState();
    this.payloadAttributes = requestParameters.payloadAttributes().orElse(null);
    this.deferredPayloadAttributesError =
        requestParameters.deferredPayloadAttributesError().orElse(null);
  }

  public ForkchoiceStateV1 forkchoiceState() {
    return forkchoiceState;
  }

  public Optional<PA> payloadAttributes() {
    return Optional.ofNullable(payloadAttributes);
  }

  public Optional<RpcErrorType> deferredPayloadAttributesError() {
    return Optional.ofNullable(deferredPayloadAttributesError);
  }
}
