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
package org.hyperledger.besu.ethereum.api.jsonrpc.ipc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPPrivateKey;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.BaseJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.JsonRpcExecutor;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.DebugTraceBlock;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.methods.WebSocketMethodsFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.api.query.BackendQuery;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetSocket;
import io.vertx.core.net.SocketAddress;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@EnabledOnOs({OS.LINUX, OS.MAC})
@ExtendWith(VertxExtension.class)
class JsonRpcIpcServiceTest {

  @TempDir private Path tempDir;
  private Vertx vertx;
  private VertxTestContext testContext;
  // Vertx 5 wraps NetClient in a CleanableNetClient backed by a Cleaner that closes all
  // connections when the client becomes unreachable.  Tests must hold a strong reference to the
  // NetClient for the entire duration of the test to prevent premature GC-driven disconnection.
  private NetClient netClient;

  @BeforeEach
  public void setUp() {
    vertx = Vertx.vertx(new VertxOptions().setPreferNativeTransport(true));
    testContext = new VertxTestContext();
    netClient = vertx.createNetClient();
  }

  @AfterEach
  public void after() throws Throwable {
    try {
      assertThat(testContext.awaitCompletion(5, TimeUnit.SECONDS))
          .describedAs("Test completed on time")
          .isTrue();
      if (testContext.failed()) {
        throw testContext.causeOfFailure();
      }
    } finally {
      netClient.close();
    }
  }

  @Test
  void successfulExecution() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcMethod testMethod = mock(JsonRpcMethod.class);
    when(testMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(1, "TEST OK"));
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), Map.of("test_method", testMethod)));
    final String expectedResponse = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"TEST OK\"}\n";

    assertSocketCall(
        service,
        socketPath,
        expectedResponse,
        new JsonObject().put("id", 1).put("method", "test_method").toBuffer());
  }

  @Test
  void successfulBatchExecution() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcMethod fooMethod = mock(JsonRpcMethod.class);
    when(fooMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(1, "FOO OK"));
    final JsonRpcMethod barMethod = mock(JsonRpcMethod.class);
    when(barMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(2, "BAR OK"));
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(),
                Map.of("foo_method", fooMethod, "bar_method", barMethod)));

    assertSocketCall(
        service,
        socketPath,
        "[{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"FOO OK\"},{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":\"BAR OK\"}]\n",
        new JsonArray(
                Arrays.asList(
                    new JsonObject().put("id", 1).put("method", "foo_method"),
                    new JsonObject().put("id", 2).put("method", "bar_method")))
            .toBuffer());
  }

  @Test
  void batchOverMaxBatchSizeIsRejectedWithoutExecutingAnyRequest() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcMethod testMethod = mock(JsonRpcMethod.class);
    // without the limit the batch would run and answer three results instead of the error
    when(testMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(1, "OK"));
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), Map.of("test_method", testMethod)),
            Optional.empty(),
            2);
    // the same single error the HTTP transport returns for an oversized batch
    final String expectedResponse =
        "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32005,\"message\":\"Number of requests exceeds max batch size\"}}\n";

    assertSocketCall(service, socketPath, expectedResponse, batchOfThree());
  }

  @Test
  void batchAtMaxBatchSizeIsExecuted() {
    assertBatchOfThreeIsExecutedWithMaxBatchSize(3);
  }

  @Test
  void nonPositiveMaxBatchSizeMeansNoLimit() {
    assertBatchOfThreeIsExecutedWithMaxBatchSize(-1);
  }

  private void assertBatchOfThreeIsExecutedWithMaxBatchSize(final int maxBatchSize) {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcMethod testMethod = mock(JsonRpcMethod.class);
    when(testMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(1, "OK"));
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), Map.of("test_method", testMethod)),
            Optional.empty(),
            maxBatchSize);
    final String okResponse = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"OK\"}";

    assertSocketCall(
        service,
        socketPath,
        "[" + okResponse + "," + okResponse + "," + okResponse + "]\n",
        batchOfThree());
  }

  private static Buffer batchOfThree() {
    final JsonObject request = new JsonObject().put("id", 1).put("method", "test_method");
    return new JsonArray(Arrays.asList(request, request, request)).toBuffer();
  }

  @Test
  void validJsonButNotRpcShouldReturnInvalidRequest() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), Collections.emptyMap()));
    final String expectedResponse =
        "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32600,\"message\":\"Invalid Request\"}}\n";

    assertSocketCall(service, socketPath, expectedResponse, Buffer.buffer("{\"foo\":\"bar\"}"));
  }

  @Test
  void nonJsonRequestShouldReturnParseError() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcIpcService service =
        new JsonRpcIpcService(vertx, socketPath, mock(JsonRpcExecutor.class));
    final String expectedResponse =
        "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32700,\"message\":\"Parse error\"}}\n";

    assertSocketCall(service, socketPath, expectedResponse, Buffer.buffer("bad request"));
  }

  @Test
  void concatenatedJsonRequestsShouldBeHandledIndependently() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcMethod fooMethod = mock(JsonRpcMethod.class);
    when(fooMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(1, "FOO OK"));
    final JsonRpcMethod barMethod = mock(JsonRpcMethod.class);
    when(barMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(2, "BAR OK"));
    final JsonRpcMethod bazMethod = mock(JsonRpcMethod.class);
    when(bazMethod.response(any())).thenReturn(new JsonRpcSuccessResponse(3, "BAZ OK"));
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(),
                Map.of("foo_method", fooMethod, "bar_method", barMethod, "baz_method", bazMethod)));

    // Simulate concurrent requests concatenated in a single buffer
    // This mimics what happens when multiple requests arrive at the same time
    final String concatenatedJson =
        "{\"id\":1,\"method\":\"foo_method\"}"
            + "{\"id\":2,\"method\":\"bar_method\"}"
            + "{\"id\":3,\"method\":\"baz_method\"}";

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket -> {
                                  final StringBuilder receivedResponses = new StringBuilder();
                                  socket
                                      .handler(
                                          buffer -> {
                                            receivedResponses.append(buffer.toString());
                                            // Wait for all 3 responses (each ends with \n)
                                            if (receivedResponses.toString().split("\n").length
                                                == 3) {
                                              testContext.verify(
                                                  () -> {
                                                    String responses = receivedResponses.toString();
                                                    // Verify all three responses are present
                                                    assertThat(responses)
                                                        .contains(
                                                            "\"id\":1", "\"result\":\"FOO OK\"");
                                                    assertThat(responses)
                                                        .contains(
                                                            "\"id\":2", "\"result\":\"BAR OK\"");
                                                    assertThat(responses)
                                                        .contains(
                                                            "\"id\":3", "\"result\":\"BAZ OK\"");
                                                    service
                                                        .stop()
                                                        .onComplete(
                                                            testContext.succeedingThenComplete());
                                                  });
                                            }
                                          })
                                      .write(Buffer.buffer(concatenatedJson));
                                }))));
  }

  @Test
  void shouldDeleteSocketFileOnStop() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcIpcService service =
        new JsonRpcIpcService(vertx, socketPath, mock(JsonRpcExecutor.class));
    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    service
                        .stop()
                        .onComplete(
                            testContext.succeeding(
                                handler ->
                                    testContext.verify(
                                        () -> {
                                          assertThat(socketPath).doesNotExist();
                                          testContext.completeNow();
                                        })))));
  }

  private void assertSocketCall(
      final JsonRpcIpcService service,
      final Path socketPath,
      final String expectedResponse,
      final Buffer request) {
    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket ->
                                    socket
                                        .handler(
                                            buffer ->
                                                testContext.verify(
                                                    () -> {
                                                      assertThat(buffer)
                                                          .hasToString(expectedResponse);
                                                      service
                                                          .stop()
                                                          .onComplete(
                                                              testContext.succeedingThenComplete());
                                                    }))
                                        .write(request)))));
  }

  @Test
  void subscriptionRequestSuccessful() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final SubscriptionManager subscriptionManager =
        new SubscriptionManager(new NoOpMetricsSystem());
    vertx.deployVerticle(subscriptionManager);

    final Map<String, JsonRpcMethod> methods =
        new WebSocketMethodsFactory(subscriptionManager, new HashMap<>(), 0).methods();

    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), methods),
            Optional.of(subscriptionManager));

    final String request = "{\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]}\n";
    final String expectedResponse = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"0x1\"}";

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket ->
                                    socket
                                        .handler(
                                            buffer ->
                                                testContext.verify(
                                                    () -> {
                                                      assertThat(buffer.toString().trim())
                                                          .isEqualTo(expectedResponse);
                                                      service
                                                          .stop()
                                                          .onComplete(
                                                              testContext.succeedingThenComplete());
                                                    }))
                                        .write(Buffer.buffer(request))))));
  }

  @Test
  void unsubscribeRequestSuccessful() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final SubscriptionManager subscriptionManager =
        new SubscriptionManager(new NoOpMetricsSystem());
    vertx.deployVerticle(subscriptionManager);

    final Map<String, JsonRpcMethod> methods =
        new WebSocketMethodsFactory(subscriptionManager, new HashMap<>(), 0).methods();

    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), methods),
            Optional.of(subscriptionManager));

    final String subscribeRequest =
        "{\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]}\n";
    final String unsubscribeRequest =
        "{\"id\":2,\"method\":\"eth_unsubscribe\",\"params\":[\"0x1\"]}\n";
    final AtomicInteger messageCount = new AtomicInteger(0);

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket -> {
                                  socket.handler(
                                      buffer -> {
                                        final int count = messageCount.incrementAndGet();
                                        if (count == 1) {
                                          // First response is subscribe
                                          socket.write(Buffer.buffer(unsubscribeRequest));
                                        } else if (count == 2) {
                                          // Second response is unsubscribe
                                          testContext.verify(
                                              () -> {
                                                assertThat(buffer.toString().trim())
                                                    .contains("\"result\":true");
                                                service
                                                    .stop()
                                                    .onComplete(
                                                        testContext.succeedingThenComplete());
                                              });
                                        }
                                      });
                                  socket.write(Buffer.buffer(subscribeRequest));
                                }))));
  }

  @Test
  void batchRequestDoesNotSupportSubscriptions() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final SubscriptionManager subscriptionManager =
        new SubscriptionManager(new NoOpMetricsSystem());
    vertx.deployVerticle(subscriptionManager);

    final Map<String, JsonRpcMethod> methods =
        new WebSocketMethodsFactory(subscriptionManager, new HashMap<>(), 0).methods();

    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(new BaseJsonRpcProcessor(), methods),
            Optional.of(subscriptionManager));

    final String batchRequest =
        "[{\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]},"
            + "{\"id\":2,\"method\":\"eth_subscribe\",\"params\":[\"logs\"]}]";

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket ->
                                    socket
                                        .handler(
                                            buffer ->
                                                testContext.verify(
                                                    () -> {
                                                      // Batch requests with subscriptions should
                                                      // fail
                                                      assertThat(buffer.toString())
                                                          .contains("\"error\"");
                                                      service
                                                          .stop()
                                                          .onComplete(
                                                              testContext.succeedingThenComplete());
                                                    }))
                                        .write(Buffer.buffer(batchRequest))))));
  }

  @Test
  void singleRequestIsAliveWhileConnected() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(), Map.of("test_alive", backendQueryAliveMethod())));

    assertSocketCall(
        service,
        socketPath,
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ALIVE OK\"}\n",
        new JsonObject().put("id", 1).put("method", "test_alive").toBuffer());
  }

  @Test
  void batchRequestIsAliveWhileConnected() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(), Map.of("test_alive", backendQueryAliveMethod())));

    final JsonArray batch =
        new JsonArray(
            List.of(
                new JsonObject().put("id", 1).put("method", "test_alive"),
                new JsonObject().put("id", 2).put("method", "test_alive")));

    assertSocketCall(
        service,
        socketPath,
        "[{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"ALIVE OK\"},{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":\"ALIVE OK\"}]\n",
        batch.toBuffer());
  }

  @Test
  void debugTraceBlockOverIpcReturnsTransactionTrace() {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final GenesisConfig genesisConfig =
        GenesisConfig.fromResource(
            "/org/hyperledger/besu/ethereum/api/jsonrpc/trace/chain-data/genesis-osaka.json");
    final ExecutionContextTestFixture fixture =
        ExecutionContextTestFixture.builder(genesisConfig)
            .dataStorageFormat(DataStorageFormat.BONSAI)
            .build();
    final BlockchainQueries blockchainQueries =
        new BlockchainQueries(
            fixture.getProtocolSchedule(),
            fixture.getBlockchain(),
            fixture.getStateArchive(),
            MiningConfiguration.MINING_DISABLED);
    final DebugTraceBlock debugTraceBlock =
        new DebugTraceBlock(fixture.getProtocolSchedule(), blockchainQueries);

    final KeyPair keyPair =
        SignatureAlgorithmFactory.getInstance()
            .createKeyPair(
                SECPPrivateKey.create(
                    Bytes32.fromHexString(
                        "c87509a1c067bbde78beb793e6fa76530b6382a4c0241e5e4a9ec0a0f44dc0d3"),
                    SignatureAlgorithm.ALGORITHM));
    final Transaction tx =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(5))
            .maxFeePerGas(Wei.of(7))
            .gasLimit(100_000L)
            .to(Address.fromHexString("0x0030000000000000000000000000000000000000"))
            .value(Wei.ZERO)
            .payload(Bytes32.leftPad(Bytes.of(5)))
            .chainId(BigInteger.valueOf(42))
            .signAndBuild(keyPair);
    final BlockHeader genesis = fixture.getBlockchain().getChainHeadHeader();
    final Block block =
        new Block(
            new BlockHeaderTestFixture()
                .number(genesis.getNumber() + 1L)
                .parentHash(genesis.getHash())
                .gasLimit(30_000_000L)
                .baseFeePerGas(Wei.of(7))
                .buildHeader(),
            new BlockBody(List.of(tx), Collections.emptyList(), Optional.empty()));

    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(), Map.of("debug_traceBlock", debugTraceBlock)));
    final Buffer request =
        new JsonObject()
            .put("id", 1)
            .put("method", "debug_traceBlock")
            .put("params", new JsonArray().add(block.toRlp().toString()))
            .toBuffer();

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket -> {
                                  final StringBuilder responseBuffer = new StringBuilder();
                                  socket
                                      .handler(
                                          buffer -> {
                                            responseBuffer.append(buffer.toString());
                                            final int newlineIdx = responseBuffer.indexOf("\n");
                                            if (newlineIdx >= 0) {
                                              socket.handler(null);
                                              final String line =
                                                  responseBuffer.substring(0, newlineIdx);
                                              testContext.verify(
                                                  () -> {
                                                    final JsonObject responseJson =
                                                        new JsonObject(line);
                                                    final JsonArray result =
                                                        responseJson.getJsonArray("result");
                                                    assertThat(result).hasSize(1);
                                                    final JsonObject txTrace =
                                                        result.getJsonObject(0);
                                                    assertThat(txTrace.getString("txHash"))
                                                        .isEqualTo(tx.getHash().toHexString());
                                                    assertThat(
                                                            txTrace
                                                                .getJsonObject("result")
                                                                .getString("returnValue"))
                                                        .isEqualTo(
                                                            "0x0000000000000000000000000000000000000000000000000000000000000006");
                                                    service
                                                        .stop()
                                                        .onComplete(
                                                            testContext.succeedingThenComplete());
                                                  });
                                            }
                                          })
                                      .write(request);
                                }))));
  }

  @Test
  void isAliveBecomesFalseWhenClientDisconnects() throws InterruptedException {
    final Path socketPath = tempDir.resolve("besu-test.ipc");
    final CountDownLatch requestStarted = new CountDownLatch(1);
    final CountDownLatch handlerFinished = new CountDownLatch(1);
    final AtomicBoolean initiallyAlive = new AtomicBoolean(false);
    final AtomicBoolean notAliveAfterDisconnect = new AtomicBoolean(false);
    final AtomicReference<NetSocket> clientSocket = new AtomicReference<>();

    final JsonRpcMethod disconnectCheckMethod =
        new JsonRpcMethod() {
          @Override
          public String getName() {
            return "test_disconnect";
          }

          @Override
          public JsonRpcResponse response(final JsonRpcRequestContext requestContext) {
            initiallyAlive.set(requestContext.isAlive());
            requestStarted.countDown();
            final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (requestContext.isAlive() && System.nanoTime() < deadlineNanos) {
              LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
            notAliveAfterDisconnect.set(!requestContext.isAlive());
            handlerFinished.countDown();
            return new JsonRpcSuccessResponse(requestContext.getRequest().getId(), "DONE");
          }
        };

    final JsonRpcIpcService service =
        new JsonRpcIpcService(
            vertx,
            socketPath,
            new JsonRpcExecutor(
                new BaseJsonRpcProcessor(), Map.of("test_disconnect", disconnectCheckMethod)));

    service
        .start()
        .onComplete(
            testContext.succeeding(
                server ->
                    netClient
                        .connect(SocketAddress.domainSocketAddress(socketPath.toString()))
                        .onComplete(
                            testContext.succeeding(
                                socket -> {
                                  clientSocket.set(socket);
                                  socket.write(
                                      new JsonObject()
                                          .put("id", 1)
                                          .put("method", "test_disconnect")
                                          .toBuffer());
                                }))));

    assertThat(requestStarted.await(5, TimeUnit.SECONDS)).isTrue();
    clientSocket.get().close().onFailure(testContext::failNow);
    assertThat(handlerFinished.await(5, TimeUnit.SECONDS)).isTrue();

    testContext.verify(
        () -> {
          assertThat(initiallyAlive).isTrue();
          assertThat(notAliveAfterDisconnect).isTrue();
          service.stop().onComplete(testContext.succeedingThenComplete());
        });
  }

  private static JsonRpcMethod backendQueryAliveMethod() {
    return new JsonRpcMethod() {
      @Override
      public String getName() {
        return "test_alive";
      }

      @Override
      public JsonRpcResponse response(final JsonRpcRequestContext requestContext) {
        try {
          final String result = BackendQuery.runIfAlive(() -> "ALIVE OK", requestContext::isAlive);
          return new JsonRpcSuccessResponse(requestContext.getRequest().getId(), result);
        } catch (final RuntimeException e) {
          throw e;
        } catch (final Exception e) {
          throw new IllegalStateException(e);
        }
      }
    };
  }
}
