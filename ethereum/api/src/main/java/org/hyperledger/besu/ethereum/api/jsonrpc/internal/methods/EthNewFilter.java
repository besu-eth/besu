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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcParameters;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.filter.FilterCountExceededException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.filter.FilterManager;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.FilterParameter;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.JsonRpcParameterException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;

import java.util.Optional;

public class EthNewFilter implements JsonRpcMethod {

  private final FilterManager filterManager;
  private final BlockchainQueries blockchainQueries;
  private final long maxLogRange;
  private final int maxFilterAddresses;

  public EthNewFilter(
      final FilterManager filterManager,
      final BlockchainQueries blockchainQueries,
      final long maxLogRange,
      final int maxFilterAddresses) {
    this.filterManager = filterManager;
    this.blockchainQueries = blockchainQueries;
    this.maxLogRange = maxLogRange;
    this.maxFilterAddresses = maxFilterAddresses;
  }

  @Override
  public String getName() {
    return RpcMethod.ETH_NEW_FILTER.getMethodName();
  }

  @Override
  public JsonRpcResponse response(final JsonRpcRequestContext requestContext) {
    final FilterParameter filter;
    try {
      filter = requestContext.getRequiredParameter(0, FilterParameter.class);
    } catch (JsonRpcParameterException e) {
      throw new InvalidJsonRpcParameters(
          "Invalid filter paramters (index 0)", RpcErrorType.INVALID_FILTER_PARAMS, e);
    }

    if (!filter.isValid()) {
      return new JsonRpcErrorResponse(
          requestContext.getRequest().getId(), RpcErrorType.INVALID_FILTER_PARAMS);
    }

    if (maxFilterAddresses > 0 && filter.getAddresses().size() > maxFilterAddresses) {
      return new JsonRpcErrorResponse(
          requestContext.getRequest().getId(), RpcErrorType.EXCEEDS_RPC_MAX_FILTER_ADDRESSES);
    }

    final Optional<Hash> blockHash = filter.getBlockHash();
    if (blockHash.isPresent()
        && blockchainQueries.getBlockHeaderByHash(blockHash.get()).isEmpty()) {
      return new JsonRpcErrorResponse(
          requestContext.getRequest().getId(), RpcErrorType.BLOCK_NOT_FOUND);
    }

    if (blockHash.isEmpty() && maxLogRange > 0) {
      final long headBlockNumber = blockchainQueries.headBlockNumber();
      final long fromBlockNumber =
          filter.getFromBlock().getBlockNumber(blockchainQueries).orElse(headBlockNumber);
      final long toBlockNumber =
          filter.getToBlock().getBlockNumber(blockchainQueries).orElse(headBlockNumber);
      FilterParameter.validateBlockRange(fromBlockNumber, toBlockNumber, headBlockNumber);
      if (toBlockNumber - fromBlockNumber > maxLogRange) {
        return new JsonRpcErrorResponse(
            requestContext.getRequest().getId(), RpcErrorType.EXCEEDS_RPC_MAX_BLOCK_RANGE);
      }
    }

    final String logFilterId;
    try {
      logFilterId =
          blockHash.isPresent()
              ? filterManager.installLogFilter(blockHash.get(), filter.getLogsQuery())
              : filterManager.installLogFilter(
                  filter.getFromBlock(), filter.getToBlock(), filter.getLogsQuery());
    } catch (final FilterCountExceededException e) {
      return new JsonRpcErrorResponse(
          requestContext.getRequest().getId(), RpcErrorType.EXCEEDS_RPC_MAX_ACTIVE_FILTERS);
    }

    return new JsonRpcSuccessResponse(requestContext.getRequest().getId(), logFilterId);
  }
}
