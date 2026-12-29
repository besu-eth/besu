/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.api.mip16;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcError;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;

import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** JSON-RPC method adapter for one MIP-16 eth_query* method. */
public final class EthQueryMethod implements JsonRpcMethod {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private final String name;
  private final BiFunction<JsonNode, BooleanSupplier, ObjectNode> handler;

  /**
   * Creates a JSON-RPC method adapter for a MIP-16 query handler.
   *
   * @param name JSON-RPC method name
   * @param handler query execution handler
   */
  public EthQueryMethod(final String name, final Function<JsonNode, ObjectNode> handler) {
    this(name, (node, isAlive) -> handler.apply(node));
  }

  /**
   * Creates a JSON-RPC method adapter for a cancellation-aware MIP-16 query handler.
   *
   * @param name JSON-RPC method name
   * @param handler query execution handler receiving request payload and liveness supplier
   */
  public EthQueryMethod(
      final String name, final BiFunction<JsonNode, BooleanSupplier, ObjectNode> handler) {
    this.name = name;
    this.handler = handler;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public JsonRpcResponse response(final JsonRpcRequestContext req) {
    final Object[] params = req.getRequest().getParams();
    if (params == null || params.length != 1) {
      return new JsonRpcErrorResponse(
          req.getRequest().getId(), new JsonRpcError(-32602, "expected 1 parameter", null));
    }
    try {
      final JsonNode node = MAPPER.valueToTree(params[0]);
      return new JsonRpcSuccessResponse(
          req.getRequest().getId(), handler.apply(node, req::isAlive));
    } catch (Mip16Service.Mip16Exception e) {
      return new JsonRpcErrorResponse(
          req.getRequest().getId(), new JsonRpcError(e.code, e.getMessage(), null));
    } catch (Exception e) {
      return new JsonRpcErrorResponse(
          req.getRequest().getId(), new JsonRpcError(-32603, e.getMessage(), null));
    }
  }
}
