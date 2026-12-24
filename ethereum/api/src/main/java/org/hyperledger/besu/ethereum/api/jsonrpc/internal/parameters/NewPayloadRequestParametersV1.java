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

import java.util.Optional;

public sealed class NewPayloadRequestParametersV1<EP extends ExecutionPayloadV1>
    permits NewPayloadRequestParametersV2 {
  private final EP payloadParameter;
  private final Optional<String> transactionCountError;

  public NewPayloadRequestParametersV1(
      final EP payloadParameter, final Optional<String> transactionCountError) {
    this.payloadParameter = payloadParameter;
    this.transactionCountError = transactionCountError;
  }

  public EP payloadParameter() {
    return payloadParameter;
  }

  /**
   * Why the payload's transactions were left undecoded, if they were.
   *
   * @return the validation error for a payload with more transactions than its gas limit can pay
   *     for, empty if its transactions were decoded
   */
  public Optional<String> transactionCountError() {
    return transactionCountError;
  }
}
