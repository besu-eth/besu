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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;

/** Thrown when a trace would keep more call and return data than its budget allows. */
public class TraceDataLimitExceededException extends RuntimeException {

  /**
   * Creates the exception.
   *
   * @param maxBytes the budget that the trace exceeded, in bytes
   */
  public TraceDataLimitExceededException(final long maxBytes) {
    super("Trace data exceeds the limit of " + maxBytes + " bytes");
  }

  /**
   * The error to answer the request with.
   *
   * @return the error type
   */
  public RpcErrorType getRpcErrorType() {
    return RpcErrorType.EXCEEDS_RPC_TRACE_DATA_LIMIT;
  }
}
