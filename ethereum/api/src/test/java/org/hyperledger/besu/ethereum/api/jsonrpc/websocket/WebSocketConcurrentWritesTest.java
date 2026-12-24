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
package org.hyperledger.besu.ethereum.api.jsonrpc.websocket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.ethereum.api.handlers.TimeoutOptions;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.BaseJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.JsonRpcExecutor;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.StreamingJsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.methods.WebSocketMethodsFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.syncing.NotSynchronisingResult;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.http.ClientWebSocket;
import io.vertx.core.http.WebSocketClient;
import io.vertx.core.http.WebSocketClientOptions;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Checks that the messages of one connection never interleave their frames (#12392). It runs
 * against the real Vert.x server and client, because the client is what rejects a data frame that
 * arrives inside a fragmented message.
 */
public class WebSocketConcurrentWritesTest {

  private static final long TIMEOUT_MILLIS = 10_000;
  private static final long GRACE_MILLIS = 300;
  private static final int WORKER_POOL_SIZE = 4;
  private static final String CHUNK = "a".repeat(8192);
  private static final int CHUNKS_PER_HALF = 4;

  private Vertx vertx;
  private WebSocketConfiguration configuration;
  private SubscriptionManager subscriptionManager;
  private Map<String, JsonRpcMethod> methods;
  private WebSocketService service;
  private WebSocketClient webSocketClient;

  @BeforeEach
  public void before() throws Exception {
    vertx = Vertx.vertx(new VertxOptions().setWorkerPoolSize(WORKER_POOL_SIZE));
    configuration = WebSocketConfiguration.createDefault();
    configuration.setPort(0);
    configuration.setHostsAllowlist(List.of("*"));

    subscriptionManager = new SubscriptionManager(new NoOpMetricsSystem(), configuration);
    await(vertx.deployVerticle(subscriptionManager));
    methods = new WebSocketMethodsFactory(subscriptionManager, new HashMap<>(), 0).methods();
    service =
        new WebSocketService(
            vertx,
            configuration,
            new WebSocketMessageHandler(
                vertx,
                new JsonRpcExecutor(new BaseJsonRpcProcessor(), methods),
                mock(EthScheduler.class),
                TimeoutOptions.defaultOptions().getTimeoutSeconds()),
            new NoOpMetricsSystem());
    service.start().get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    webSocketClient =
        vertx.createWebSocketClient(
            new WebSocketClientOptions()
                .setMaxFrameSize(1024 * 1024)
                .setMaxMessageSize(16 * 1024 * 1024));
  }

  @AfterEach
  public void after() throws Exception {
    service.stop().get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    await(vertx.close());
  }

  @Test
  public void smallResponseWaitsForLargeResponseInProgress() throws Exception {
    final GatedResult large = new GatedResult();
    addMethod("temp_large", () -> large);
    final AtomicInteger smallCalls = addMethod("temp_small", () -> "small");
    final RecordingClient client = new RecordingClient();

    client.send("temp_large", 1);
    client.awaitUnfinishedMessage(large);
    client.send("temp_small", 2);
    waitFor("the small request to be executed", () -> smallCalls.get() == 1);
    Thread.sleep(GRACE_MILLIS);
    large.resume.countDown();

    client.awaitMessages(2);
    assertCompleteLargeResponse(client.messages.get(0), 1);
    assertThat(new JsonObject(client.messages.get(1)).getString("result")).isEqualTo("small");
    client.assertStillOpen();
  }

  @Test
  public void notificationsWaitForLargeResponseInProgress() throws Exception {
    // enough of them to overflow the stack if each write started the next one recursively
    final int notifications = 10_000;
    final GatedResult large = new GatedResult();
    addMethod("temp_large", () -> large);
    final RecordingClient client = new RecordingClient();
    final long subscriptionId = client.subscribe();

    client.send("temp_large", 2);
    client.awaitUnfinishedMessage(large);
    for (int i = 0; i < notifications; i++) {
      subscriptionManager.sendMessage(subscriptionId, new NotSynchronisingResult());
    }
    Thread.sleep(GRACE_MILLIS);
    large.resume.countDown();

    client.awaitMessages(2 + notifications);
    assertCompleteLargeResponse(client.messages.get(1), 2);
    assertThat(client.messages.subList(2, 2 + notifications))
        .allMatch(message -> message.contains("eth_subscription"));
    client.assertStillOpen();
  }

  @Test
  public void notificationWaitsForStreamingMethodInProgress() throws Exception {
    final GatedResult large = new GatedResult();
    methods.put("temp_streaming", streamingMethod("temp_streaming", large));
    final RecordingClient client = new RecordingClient();
    final long subscriptionId = client.subscribe();

    client.send("temp_streaming", 2);
    client.awaitUnfinishedMessage(large);
    subscriptionManager.sendMessage(subscriptionId, new NotSynchronisingResult());
    Thread.sleep(GRACE_MILLIS);
    large.resume.countDown();

    client.awaitMessages(3);
    assertCompleteLargeResponse(client.messages.get(1), 2);
    assertThat(client.messages.get(2)).contains("eth_subscription");
    client.assertStillOpen();
  }

  @Test
  public void streamingMethodWaitsForLargeResponseInProgress() throws Exception {
    final GatedResult large = new GatedResult();
    final GatedResult streamed = new GatedResult();
    streamed.resume.countDown();
    addMethod("temp_large", () -> large);
    methods.put("temp_streaming", streamingMethod("temp_streaming", streamed));
    final RecordingClient client = new RecordingClient();

    client.send("temp_large", 1);
    client.awaitUnfinishedMessage(large);
    client.send("temp_streaming", 2);
    Thread.sleep(GRACE_MILLIS);
    large.resume.countDown();

    client.awaitMessages(2);
    assertCompleteLargeResponse(client.messages.get(0), 1);
    assertCompleteLargeResponse(client.messages.get(1), 2);
    client.assertStillOpen();
  }

  @Test
  public void slowClientDoesNotUseUpTheWorkerPool() throws Exception {
    final AtomicInteger endlessCalls = addMethod("temp_endless", EndlessResult::new);
    addMethod("temp_small", () -> "small");

    final Socket slow = connectWithoutReading("temp_endless");
    try {
      for (int i = 1; i < WORKER_POOL_SIZE; i++) {
        AbortiveWebSocketClient.sendText(slow, request("temp_endless", i + 1));
      }
      waitFor("the slow client's requests", () -> endlessCalls.get() == WORKER_POOL_SIZE);
      Thread.sleep(GRACE_MILLIS);

      final RecordingClient other = new RecordingClient();
      other.send("temp_small", 1);
      other.awaitMessages(1);
    } finally {
      AbortiveWebSocketClient.reset(slow);
    }
  }

  @Test
  public void queuedResponsesAreDroppedWhenConnectionClosesMidResponse() throws Exception {
    final List<EndlessResult> results = new CopyOnWriteArrayList<>();
    final AtomicInteger endlessCalls =
        addMethod(
            "temp_endless",
            () -> {
              final EndlessResult result = new EndlessResult();
              results.add(result);
              return result;
            });
    addMethod("temp_small", () -> "small");

    final Socket slow = connectWithoutReading("temp_endless");
    try {
      AbortiveWebSocketClient.sendText(slow, request("temp_endless", 2));
      AbortiveWebSocketClient.sendText(slow, request("temp_endless", 3));
      waitFor("all requests to be executed", () -> endlessCalls.get() == 3);
      waitFor("the first response to start", () -> results.get(0).started.getCount() == 0);
    } finally {
      AbortiveWebSocketClient.reset(slow);
    }

    assertThat(results.get(0).abandoned.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS))
        .as("the response in progress should be abandoned")
        .isTrue();
    Thread.sleep(GRACE_MILLIS);
    assertThat(results.subList(1, 3))
        .as("queued responses should not be written to a closed connection")
        .allMatch(result -> result.started.getCount() == 1);

    final RecordingClient other = new RecordingClient();
    other.send("temp_small", 1);
    other.awaitMessages(1);
  }

  @Test
  public void notificationHandlerIsRemovedWhenConnectionCloses() throws Exception {
    final RecordingClient client = new RecordingClient();
    final String connectionId =
        subscriptionManager.getSubscriptionById(client.subscribe()).getConnectionId();

    await(client.webSocket.close());

    waitFor("the notification handler to be removed", () -> hasNoHandler(connectionId));
  }

  private boolean hasNoHandler(final String address) {
    try {
      await(vertx.eventBus().request(address, "", new DeliveryOptions().setSendTimeout(100)));
      return false;
    } catch (final Exception e) {
      return e.getCause() instanceof ReplyException reply
          && reply.failureType() == ReplyFailure.NO_HANDLERS;
    }
  }

  private Socket connectWithoutReading(final String method) throws IOException {
    return AbortiveWebSocketClient.handshakeAndSendWithoutReading(
        configuration.getHost(), configuration.getPort(), request(method, 1));
  }

  private static String request(final String method, final int id) {
    return new JsonObject()
        .put("jsonrpc", "2.0")
        .put("id", id)
        .put("method", method)
        .put("params", List.of())
        .encode();
  }

  /** Adds a method that returns the supplied result, and returns the count of its calls. */
  private AtomicInteger addMethod(final String name, final Supplier<Object> result) {
    final AtomicInteger calls = new AtomicInteger();
    methods.put(
        name,
        new JsonRpcMethod() {
          @Override
          public String getName() {
            return name;
          }

          @Override
          public JsonRpcResponse response(final JsonRpcRequestContext request) {
            final Object value = result.get();
            calls.incrementAndGet();
            return new JsonRpcSuccessResponse(request.getRequest().getId(), value);
          }
        });
    return calls;
  }

  private static JsonRpcMethod streamingMethod(final String name, final Object result) {
    return new StreamingJsonRpcMethod() {
      @Override
      public String getName() {
        return name;
      }

      @Override
      public void streamResponse(
          final JsonRpcRequestContext request, final OutputStream out, final ObjectMapper mapper)
          throws IOException {
        mapper.writeValue(out, new JsonRpcSuccessResponse(request.getRequest().getId(), result));
      }
    };
  }

  private static void assertCompleteLargeResponse(final String message, final int id) {
    final JsonObject response = new JsonObject(message);
    assertThat(response.getInteger("id")).isEqualTo(id);
    assertThat(response.getJsonArray("result")).hasSize(2 * CHUNKS_PER_HALF);
  }

  private static void waitFor(final String description, final BooleanSupplier condition)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("timed out waiting for " + description).isLessThan(deadline);
      Thread.sleep(10);
    }
  }

  private static <T> T await(final Future<T> future) throws Exception {
    return future
        .toCompletionStage()
        .toCompletableFuture()
        .get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
  }

  /** Records what the client receives, and why the connection failed if it did. */
  private final class RecordingClient {
    final ClientWebSocket webSocket = webSocketClient.webSocket();
    final List<String> messages = new CopyOnWriteArrayList<>();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final CountDownLatch unfinishedMessage = new CountDownLatch(1);
    volatile boolean closed = false;

    RecordingClient() throws Exception {
      webSocket.frameHandler(
          frame -> {
            if (!frame.isFinal()) {
              unfinishedMessage.countDown();
            }
          });
      webSocket.textMessageHandler(messages::add);
      webSocket.exceptionHandler(failures::add);
      webSocket.closeHandler(v -> closed = true);
      await(webSocket.connect(configuration.getPort(), configuration.getHost(), "/"));
    }

    void send(final String method, final int id) throws Exception {
      await(webSocket.writeTextMessage(request(method, id)));
    }

    long subscribe() throws Exception {
      await(
          webSocket.writeTextMessage(
              "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"syncing\"]}"));
      awaitMessages(1);
      return Long.decode(new JsonObject(messages.get(0)).getString("result"));
    }

    /** Waits until the server has stopped inside a response and the client has part of it. */
    void awaitUnfinishedMessage(final GatedResult result) throws InterruptedException {
      assertThat(result.halfWritten.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isTrue();
      assertThat(unfinishedMessage.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isTrue();
    }

    void awaitMessages(final int count) throws InterruptedException {
      waitFor(
          count + " messages",
          () -> {
            assertThat(failures).as("the client should not reject the stream").isEmpty();
            return messages.size() >= count;
          });
      assertThat(messages).hasSize(count);
    }

    void assertStillOpen() {
      assertThat(failures).isEmpty();
      assertThat(closed).isFalse();
    }
  }

  /** A large result that stops halfway until it is told to resume. */
  @JsonSerialize(using = GatedResultSerializer.class)
  private static final class GatedResult {
    final CountDownLatch halfWritten = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
  }

  private static final class GatedResultSerializer extends JsonSerializer<GatedResult> {
    @Override
    public void serialize(
        final GatedResult value, final JsonGenerator gen, final SerializerProvider serializers)
        throws IOException {
      gen.writeStartArray();
      writeHalf(gen);
      value.halfWritten.countDown();
      try {
        if (!value.resume.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)) {
          throw new IOException("the test did not resume the response");
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException(e);
      }
      writeHalf(gen);
      gen.writeEndArray();
    }

    private static void writeHalf(final JsonGenerator gen) throws IOException {
      for (int i = 0; i < CHUNKS_PER_HALF; i++) {
        gen.writeString(CHUNK);
      }
    }
  }

  /** A result that never ends, so that a client that does not read stalls it. */
  @JsonSerialize(using = EndlessResultSerializer.class)
  private static final class EndlessResult {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch abandoned = new CountDownLatch(1);
  }

  private static final class EndlessResultSerializer extends JsonSerializer<EndlessResult> {
    @Override
    public void serialize(
        final EndlessResult value, final JsonGenerator gen, final SerializerProvider serializers)
        throws IOException {
      value.started.countDown();
      gen.writeStartArray();
      try {
        while (true) {
          gen.writeString(CHUNK);
        }
      } finally {
        value.abandoned.countDown();
      }
    }
  }
}
