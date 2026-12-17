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
package org.hyperledger.besu.ethereum.api.jsonrpc.websocket;

import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType.INVALID_REQUEST;

import org.hyperledger.besu.ethereum.api.handlers.IsAliveHandler;
import org.hyperledger.besu.ethereum.api.jsonrpc.JsonRpcConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.JsonRpcObjectMapperFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.JsonRpcExecutor;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.methods.WebSocketRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.plugin.services.rpc.RpcResponseType;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.core.JsonGenerator.Feature;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WebSocketMessageHandler {

  private static final ObjectMapper jsonObjectMapper =
      JsonRpcObjectMapperFactory.getResponseMapper();

  private static final Logger LOG = LoggerFactory.getLogger(WebSocketMessageHandler.class);
  private static final ObjectWriter JSON_OBJECT_WRITER =
      jsonObjectMapper
          .writer()
          .without(Feature.FLUSH_PASSED_TO_STREAM)
          .with(Feature.AUTO_CLOSE_TARGET);

  private final Vertx vertx;
  private final JsonRpcExecutor jsonRpcExecutor;
  final EthScheduler ethScheduler;
  private final long timeoutSec;
  private final int maxBatchSize;

  public WebSocketMessageHandler(
      final Vertx vertx,
      final JsonRpcExecutor jsonRpcExecutor,
      final EthScheduler ethScheduler,
      final long timeoutSec) {
    this(
        vertx,
        jsonRpcExecutor,
        ethScheduler,
        timeoutSec,
        JsonRpcConfiguration.DEFAULT_MAX_BATCH_SIZE);
  }

  /**
   * Creates a handler that rejects batches larger than {@code maxBatchSize}, as the HTTP transport
   * does.
   *
   * @param vertx the vertx instance
   * @param jsonRpcExecutor the executor for the requests
   * @param ethScheduler the scheduler used to check that a request is still wanted
   * @param timeoutSec the timeout of each request, in seconds
   * @param maxBatchSize the maximum number of requests in a batch; zero or less means no limit
   */
  public WebSocketMessageHandler(
      final Vertx vertx,
      final JsonRpcExecutor jsonRpcExecutor,
      final EthScheduler ethScheduler,
      final long timeoutSec,
      final int maxBatchSize) {
    this.vertx = vertx;
    this.jsonRpcExecutor = jsonRpcExecutor;
    this.ethScheduler = ethScheduler;
    this.timeoutSec = timeoutSec;
    this.maxBatchSize = maxBatchSize;
  }

  public void handle(
      final ServerWebSocket websocket, final Buffer buffer, final Optional<User> user) {
    if (buffer.length() == 0) {
      replyToClient(websocket, errorResponse(null, RpcErrorType.INVALID_REQUEST));
    } else {
      try {
        final JsonObject jsonRpcRequest = buffer.toJsonObject();

        if (jsonRpcExecutor.isStreamingMethod(jsonRpcRequest.getString("method"))) {
          vertx
              .<Void>executeBlocking(
                  () -> {
                    try (JsonResponseStreamer streamer = new JsonResponseStreamer(websocket)) {
                      jsonRpcExecutor.executeStreaming(
                          user,
                          null,
                          null,
                          new IsAliveHandler(ethScheduler, timeoutSec),
                          jsonRpcRequest,
                          req -> {
                            final WebSocketRpcRequest websocketRequest =
                                req.mapTo(WebSocketRpcRequest.class);
                            websocketRequest.setConnectionId(websocket.textHandlerID());
                            return websocketRequest;
                          },
                          streamer,
                          jsonObjectMapper);
                      return null;
                    }
                  })
              .onFailure(
                  throwable -> {
                    LOG.error("Error streaming JSON-RPC response", throwable);
                    try {
                      final Integer id = jsonRpcRequest.getInteger("id", null);
                      replyToClient(websocket, errorResponse(id, RpcErrorType.INTERNAL_ERROR));
                    } catch (ClassCastException idNotIntegerException) {
                      replyToClient(websocket, errorResponse(null, RpcErrorType.INTERNAL_ERROR));
                    }
                  });
          return;
        }

        vertx
            .<JsonRpcResponse>executeBlocking(
                () ->
                    jsonRpcExecutor.execute(
                        user,
                        null,
                        null,
                        new IsAliveHandler(ethScheduler, timeoutSec),
                        jsonRpcRequest,
                        req -> {
                          final WebSocketRpcRequest websocketRequest =
                              req.mapTo(WebSocketRpcRequest.class);
                          websocketRequest.setConnectionId(websocket.textHandlerID());
                          return websocketRequest;
                        }))
            .onSuccess(
                jsonRpcResponse -> {
                  replyToClient(websocket, jsonRpcResponse);
                  cleanupSubscriptionsIfConnectionClosed(websocket);
                })
            .onFailure(
                throwable -> {
                  try {
                    final Integer id = jsonRpcRequest.getInteger("id", null);
                    replyToClient(websocket, errorResponse(id, RpcErrorType.INTERNAL_ERROR));
                  } catch (ClassCastException idNotIntegerException) {
                    replyToClient(websocket, errorResponse(null, RpcErrorType.INTERNAL_ERROR));
                  }
                });
      } catch (DecodeException jsonObjectDecodeException) {
        try {
          final JsonArray batchJsonRpcRequest = buffer.toJsonArray();
          if (JsonRpcConfiguration.exceedsMaxBatchSize(maxBatchSize, batchJsonRpcRequest.size())) {
            replyToClient(websocket, errorResponse(null, RpcErrorType.EXCEEDS_RPC_MAX_BATCH_SIZE));
            return;
          }
          vertx
              .<List<JsonRpcResponse>>executeBlocking(
                  () -> {
                    List<JsonRpcResponse> responses = new ArrayList<>();
                    for (int i = 0; i < batchJsonRpcRequest.size(); i++) {
                      final JsonObject jsonRequest;
                      try {
                        jsonRequest = batchJsonRpcRequest.getJsonObject(i);
                      } catch (ClassCastException e) {
                        responses.add(new JsonRpcErrorResponse(null, INVALID_REQUEST));
                        continue;
                      }
                      responses.add(
                          jsonRpcExecutor.execute(
                              user,
                              null,
                              null,
                              new IsAliveHandler(ethScheduler, timeoutSec),
                              jsonRequest,
                              req -> {
                                final WebSocketRpcRequest websocketRequest =
                                    req.mapTo(WebSocketRpcRequest.class);
                                websocketRequest.setConnectionId(websocket.textHandlerID());
                                return websocketRequest;
                              }));
                    }
                    return responses;
                  })
              .onSuccess(
                  jsonRpcBatchResponse -> {
                    final JsonRpcResponse[] completed =
                        jsonRpcBatchResponse.stream()
                            .filter(
                                jsonRpcResponse ->
                                    jsonRpcResponse.getType() != RpcResponseType.NONE)
                            .toArray(JsonRpcResponse[]::new);
                    replyToClient(websocket, completed);
                    cleanupSubscriptionsIfConnectionClosed(websocket);
                  })
              .onFailure(
                  throwable ->
                      replyToClient(websocket, errorResponse(null, RpcErrorType.INTERNAL_ERROR)));
        } catch (RuntimeException jsonArrayDecodeException) {
          replyToClient(websocket, errorResponse(null, RpcErrorType.INTERNAL_ERROR));
        }
      }
    }
  }

  /**
   * Guards against a race between subscription registration and connection close. A subscribe
   * request is processed on a worker thread, so the connection can close (triggering the
   * close-handler's subscription removal) before the subscription is registered, orphaning it. Now
   * that processing has completed and any subscription is registered, re-trigger removal if the
   * connection has since closed.
   *
   * @param websocket the connection the request was received on
   */
  private void cleanupSubscriptionsIfConnectionClosed(final ServerWebSocket websocket) {
    if (websocket.isClosed()) {
      vertx
          .eventBus()
          .publish(
              SubscriptionManager.EVENTBUS_REMOVE_SUBSCRIPTIONS_ADDRESS, websocket.textHandlerID());
    }
  }

  private void replyToClient(final ServerWebSocket websocket, final Object result) {
    vertx
        .<Void>executeBlocking(
            () -> {
              traceResponse(result);
              // JsonResponseStreamer may block while waiting for the websocket write queue to
              // drain, so keep the full response serialization path off the event loop.
              JSON_OBJECT_WRITER.writeValue(new JsonResponseStreamer(websocket), result);
              return null;
            },
            false)
        .onFailure(ex -> LOG.error("Error streaming JSON-RPC response", ex));
  }

  private JsonRpcResponse errorResponse(final Object id, final RpcErrorType error) {
    return new JsonRpcErrorResponse(id, error);
  }

  private void traceResponse(final Object response) {
    LOG.atTrace().log(() -> serializeForTrace(response));
  }

  private String serializeForTrace(final Object response) {
    try {
      return jsonObjectMapper.writeValueAsString(response);
    } catch (JsonProcessingException e) {
      LOG.error("Error tracing JSON-RPC response", e);
      return null;
    }
  }
}
