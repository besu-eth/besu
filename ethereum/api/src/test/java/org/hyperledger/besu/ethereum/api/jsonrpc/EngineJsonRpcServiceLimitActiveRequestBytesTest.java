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
package org.hyperledger.besu.ethereum.api.jsonrpc;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.ethereum.api.jsonrpc.authentication.AuthenticationService;
import org.hyperledger.besu.ethereum.api.jsonrpc.authentication.EngineAuthService;
import org.hyperledger.besu.ethereum.api.jsonrpc.health.HealthService;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.methods.WebSocketMethodsFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.metrics.StubMetricsSystem;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.nat.NatService;

import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class EngineJsonRpcServiceLimitActiveRequestBytesTest {

  @Test
  public void engineErrorResponsesUseHttp200ForMethodErrors() throws Exception {
    for (String method : List.of("test_invalidParams", "test_unknownPayload")) {
      final var body =
          """
      {
        "jsonrpc":"2.0",
        "id":17,
        "method":"%s",
        "params":[]
      }
      """
              .formatted(method);
      final var request =
          new Request.Builder()
              .post(RequestBody.create(body, MediaType.parse("application/json")))
              .url(baseUrl)
              .build();
      try (final Response response = new OkHttpClient().newCall(request).execute()) {
        assertThat(response.code()).isEqualTo(200);
        final var json = new JsonObject(response.body().string());
        assertThat(json.getInteger("id")).isEqualTo(17);
        final var error = json.getJsonObject("error");
        assertThat(error.getInteger("code"))
            .isEqualTo(
                method.equals("test_invalidParams")
                    ? RpcErrorType.INVALID_PAYLOAD_ID_PARAMS.getCode()
                    : RpcErrorType.UNKNOWN_PAYLOAD.getCode());
        assertThat(error.getValue("data")).isNull();
      }
    }
  }

  private static final long MAX_ACTIVE_REQUEST_BYTES = 4096;
  private static final String PROBE_BODY =
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_syncing\",\"params\":[]}";
  private static final String BLOCKED_METHOD_NAME = "test_blockedMethod";
  private static final String BLOCKED_METHOD_BODY =
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"" + BLOCKED_METHOD_NAME + "\",\"params\":[]}";
  private static final long BLOCKED_METHOD_BODY_BYTES = BLOCKED_METHOD_BODY.getBytes(UTF_8).length;

  private Vertx vertx;
  private StubMetricsSystem metricsSystem;
  private EngineJsonRpcService engineJsonRpcService;
  private String baseUrl;
  private final List<Socket> heldSockets = new ArrayList<>();
  private final CountDownLatch blockedMethodLatch = new CountDownLatch(1);
  private final CountDownLatch blockedMethodEntered = new CountDownLatch(1);

  @BeforeEach
  public void setUp() throws Exception {
    vertx = Vertx.vertx();
    metricsSystem = new StubMetricsSystem();
    engineJsonRpcService = startService(MAX_ACTIVE_REQUEST_BYTES);
    baseUrl = engineJsonRpcService.url();
  }

  @AfterEach
  public void tearDown() {
    blockedMethodLatch.countDown();
    closeHeldSockets();
    if (engineJsonRpcService != null) {
      engineJsonRpcService.stop().join();
    }
    if (vertx != null) {
      vertx.close().toCompletionStage().toCompletableFuture().join();
    }
  }

  @Test
  public void rejectsRequestsOverTheActiveRequestBytesBoundAndReleasesBytes() throws Exception {
    // authenticated service: the bound is applied before the body, so a request with a valid
    // token holds its declared body size from its headers on
    engineJsonRpcService.stop().join();
    final EngineAuthService authService =
        new EngineAuthService(
            vertx, Optional.empty(), Files.createTempDirectory("engine-limit-bound-auth"));
    engineJsonRpcService = startService(MAX_ACTIVE_REQUEST_BYTES, Optional.of(authService));
    baseUrl = engineJsonRpcService.url();
    final String bearer = "Bearer " + authService.createToken();

    holdRequestSlot(Optional.of(bearer), 1536);
    holdRequestSlot(Optional.of(bearer), 1536);
    awaitActiveRequestBytes(3072);

    // a request whose declared body would exceed the bound is rejected from its headers, with a
    // JSON-RPC error body
    final String rejection = sendPartialBodyRequest(Optional.of(bearer), 2048);
    assertThat(rejection).contains("429");
    assertThat(rejection).contains("In-flight request body limit exceeded");
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes"))
        .as("a rejected request should not increase the in-flight body bytes")
        .isEqualTo(3072);
    assertThat(metricsSystem.getCounterValue("rejected_engine_request_count")).isEqualTo(1);

    // a small request still fits under the bound while the large holders are in flight
    try (final Response resp =
        new OkHttpClient()
            .newCall(probeRequest().newBuilder().header("Authorization", bearer).build())
            .execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }

    // health endpoints are not gated
    try (final Response resp = new OkHttpClient().newCall(readinessRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }

    // a client that disconnects before finishing its request frees its reserved bytes
    closeHeldSockets();
    awaitActiveRequestBytes(0);
  }

  @Test
  public void boundAppliesAfterTheBodyWhenRequestsAreNotAuthenticatedFirst() throws Exception {
    // without authentication there is no header-only check before the body, so a request whose
    // body never arrives must not reserve any bytes
    engineJsonRpcService.stop().join();
    engineJsonRpcService = startService(2 * BLOCKED_METHOD_BODY_BYTES);
    baseUrl = engineJsonRpcService.url();

    for (int i = 0; i < 3; i++) {
      holdRequestSlot(Optional.empty(), 1024);
    }
    awaitActiveConnectionCount(3);
    Thread.sleep(200);
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes"))
        .as("a request without a complete body should not reserve bytes")
        .isEqualTo(0);
    try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }
    closeHeldSockets();

    // complete requests count their buffered body against the bound
    sendBlockedMethodRequest();
    sendBlockedMethodRequest();
    awaitActiveRequestBytes(2 * BLOCKED_METHOD_BODY_BYTES);
    try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(429);
    }

    blockedMethodLatch.countDown();
    awaitActiveRequestBytes(0);
    try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }
  }

  @Test
  public void requestsWithoutContentLengthReserveTheMaximumBodySize() throws Exception {
    // a chunked request declares no length, so the full per-request body limit is reserved
    engineJsonRpcService.stop().join();
    final EngineAuthService authService =
        new EngineAuthService(
            vertx, Optional.empty(), Files.createTempDirectory("engine-limit-chunked-auth"));
    engineJsonRpcService =
        startService(MAX_ACTIVE_REQUEST_BYTES, Optional.of(authService), OptionalLong.of(2048));
    baseUrl = engineJsonRpcService.url();
    final String bearer = "Bearer " + authService.createToken();

    holdChunkedRequestSlot(bearer);
    holdChunkedRequestSlot(bearer);
    awaitActiveRequestBytes(4096);

    try (final Response resp =
        new OkHttpClient()
            .newCall(probeRequest().newBuilder().header("Authorization", bearer).build())
            .execute()) {
      assertThat(resp.code()).isEqualTo(429);
    }

    closeHeldSockets();
    awaitActiveRequestBytes(0);
  }

  @Test
  public void chunkedRequestsShrinkToTheirRealSizeOnceTheBodyArrives() throws Exception {
    // the worst-case reservation of a request with no declared length is returned to the budget
    // once its body has been buffered, so only its real size is held through execution
    engineJsonRpcService.stop().join();
    final EngineAuthService authService =
        new EngineAuthService(
            vertx, Optional.empty(), Files.createTempDirectory("engine-limit-reconcile-auth"));
    engineJsonRpcService =
        startService(MAX_ACTIVE_REQUEST_BYTES, Optional.of(authService), OptionalLong.of(2048));
    baseUrl = engineJsonRpcService.url();
    final String bearer = "Bearer " + authService.createToken();

    sendChunkedBlockedMethodRequest(bearer);
    assertThat(blockedMethodEntered.await(5, TimeUnit.SECONDS)).isTrue();
    awaitActiveRequestBytes(BLOCKED_METHOD_BODY_BYTES);

    blockedMethodLatch.countDown();
    awaitActiveRequestBytes(0);
  }

  @Test
  public void completedRequestsReleaseTheirReservedBytes() throws Exception {
    for (int i = 0; i < 3; i++) {
      try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
        assertThat(resp.code()).isEqualTo(200);
      }
    }
    awaitActiveRequestBytes(0);
  }

  @Test
  public void zeroMaxActiveRequestBytesMeansNoLimit() throws Exception {
    engineJsonRpcService.stop().join();
    engineJsonRpcService = startService(0);
    baseUrl = engineJsonRpcService.url();

    for (int i = 0; i < 3; i++) {
      holdRequestSlot(Optional.empty(), 1024);
    }
    awaitActiveConnectionCount(3);

    try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }
  }

  @Test
  public void requestsWithoutValidTokenAreRejectedBeforeReservingBytes() throws Exception {
    engineJsonRpcService.stop().join();
    final Path authDataDir = Files.createTempDirectory("engine-limit-auth");
    final EngineAuthService authService =
        new EngineAuthService(vertx, Optional.empty(), authDataDir);
    engineJsonRpcService = startService(MAX_ACTIVE_REQUEST_BYTES, Optional.of(authService));
    baseUrl = engineJsonRpcService.url();

    try (final Response resp = new OkHttpClient().newCall(probeRequest()).execute()) {
      assertThat(resp.code()).isEqualTo(401);
    }
    try (final Response resp =
        new OkHttpClient()
            .newCall(probeRequest().newBuilder().header("Authorization", "Bearer bad").build())
            .execute()) {
      assertThat(resp.code()).isEqualTo(401);
    }
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes"))
        .as("an unauthenticated request should not reserve bytes")
        .isEqualTo(0);

    // the rejection must not wait for the request body: a request with an invalid token and an
    // unfinished body is answered right away
    final String rejection = sendPartialBodyRequest(Optional.of("Bearer bad"), 1024);
    assertThat(rejection).contains("401");
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes")).isEqualTo(0);

    try (final Response resp =
        new OkHttpClient()
            .newCall(
                probeRequest()
                    .newBuilder()
                    .header("Authorization", "Bearer " + authService.createToken())
                    .build())
            .execute()) {
      assertThat(resp.code()).isEqualTo(200);
    }
  }

  @Test
  public void postToOtherPathsIsAnsweredWithoutReadingTheBody() throws Exception {
    // only the JSON-RPC endpoint reads a body: a POST to any other path is answered from its
    // headers alone, even without a token on an authenticated service
    engineJsonRpcService.stop().join();
    final EngineAuthService authService =
        new EngineAuthService(
            vertx, Optional.empty(), Files.createTempDirectory("engine-limit-other-path"));
    engineJsonRpcService = startService(MAX_ACTIVE_REQUEST_BYTES, Optional.of(authService));
    baseUrl = engineJsonRpcService.url();

    final URI uri = URI.create(baseUrl);
    try (final Socket socket = new Socket(uri.getHost(), uri.getPort())) {
      socket.setSoTimeout(5000);
      final String partialRequest =
          "POST /x HTTP/1.1\r\n"
              + "Host: "
              + uri.getHost()
              + ":"
              + uri.getPort()
              + "\r\n"
              + "Content-Type: application/json\r\n"
              + "Content-Length: 1024\r\n"
              + "\r\n"
              + "{\"jsonrpc\":";
      socket.getOutputStream().write(partialRequest.getBytes(UTF_8));
      socket.getOutputStream().flush();
      final byte[] responseStart = new byte[64];
      final int read = socket.getInputStream().read(responseStart);
      assertThat(read).isGreaterThan(0);
      assertThat(new String(responseStart, 0, read, UTF_8)).contains("404");
    }
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes")).isEqualTo(0);
  }

  @Test
  public void bytesAreHeldUntilExecutionFinishesWhenTheClientDisconnects() throws Exception {
    final Socket socket = sendBlockedMethodRequest();
    awaitActiveRequestBytes(BLOCKED_METHOD_BODY_BYTES);
    assertThat(blockedMethodEntered.await(5, TimeUnit.SECONDS)).isTrue();

    socket.close();
    awaitActiveConnectionCount(0);
    Thread.sleep(200);
    assertThat(metricsSystem.getGaugeValue("active_engine_request_bytes"))
        .as("the reserved bytes should be held while the request is still executing")
        .isEqualTo((double) BLOCKED_METHOD_BODY_BYTES);

    blockedMethodLatch.countDown();
    awaitActiveRequestBytes(0);
  }

  private EngineJsonRpcService startService(final long maxActiveRequestBytes) throws Exception {
    return startService(maxActiveRequestBytes, Optional.empty());
  }

  private EngineJsonRpcService startService(
      final long maxActiveRequestBytes, final Optional<AuthenticationService> authenticationService)
      throws Exception {
    return startService(maxActiveRequestBytes, authenticationService, OptionalLong.empty());
  }

  private EngineJsonRpcService startService(
      final long maxActiveRequestBytes,
      final Optional<AuthenticationService> authenticationService,
      final OptionalLong maxRequestContentLength)
      throws Exception {
    final JsonRpcConfiguration config = JsonRpcConfiguration.createEngineDefault();
    config.setPort(0);
    config.setHostsAllowlist(List.of("*"));
    config.setMaxActiveRequestBytes(maxActiveRequestBytes);
    maxRequestContentLength.ifPresent(config::setMaxRequestContentLength);
    config.setAuthenticationEnabled(false);

    final Map<String, JsonRpcMethod> methods =
        new WebSocketMethodsFactory(
                new SubscriptionManager(new NoOpMetricsSystem()), new HashMap<>(), 0)
            .methods();
    methods.put(BLOCKED_METHOD_NAME, blockedMethod());
    methods.put(
        "test_invalidParams",
        errorMethod("test_invalidParams", RpcErrorType.INVALID_PAYLOAD_ID_PARAMS));
    methods.put(
        "test_unknownPayload", errorMethod("test_unknownPayload", RpcErrorType.UNKNOWN_PAYLOAD));

    final Path dataDir = Files.createTempDirectory("engine-limit-active-request-bytes");
    final EngineJsonRpcService service =
        new EngineJsonRpcService(
            vertx,
            dataDir,
            config,
            metricsSystem,
            new NatService(Optional.empty(), true),
            methods,
            Optional.empty(),
            new EthScheduler(1, 1, 1, new NoOpMetricsSystem()),
            authenticationService,
            HealthService.ALWAYS_HEALTHY,
            HealthService.ALWAYS_HEALTHY);
    service.start().join();
    return service;
  }

  /** Waits on {@link #blockedMethodLatch}, signalling {@link #blockedMethodEntered} first. */
  private JsonRpcMethod blockedMethod() {
    return new JsonRpcMethod() {
      @Override
      public String getName() {
        return BLOCKED_METHOD_NAME;
      }

      @Override
      public JsonRpcResponse response(final JsonRpcRequestContext request) {
        blockedMethodEntered.countDown();
        try {
          blockedMethodLatch.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return new JsonRpcSuccessResponse(request.getRequest().getId(), "done");
      }
    };
  }

  private JsonRpcMethod errorMethod(final String name, final RpcErrorType errorType) {
    return new JsonRpcMethod() {
      @Override
      public String getName() {
        return name;
      }

      @Override
      public JsonRpcResponse response(final JsonRpcRequestContext request) {
        return new JsonRpcErrorResponse(request.getRequest().getId(), errorType);
      }
    };
  }

  /** Sends a complete POST invoking the blocked method, which executes until released. */
  private Socket sendBlockedMethodRequest() throws IOException {
    final URI uri = URI.create(baseUrl);
    final Socket socket = new Socket(uri.getHost(), uri.getPort());
    heldSockets.add(socket);
    final String request =
        "POST / HTTP/1.1\r\n"
            + "Host: "
            + uri.getHost()
            + ":"
            + uri.getPort()
            + "\r\n"
            + "Content-Type: application/json\r\n"
            + "Content-Length: "
            + BLOCKED_METHOD_BODY_BYTES
            + "\r\n"
            + "\r\n"
            + BLOCKED_METHOD_BODY;
    socket.getOutputStream().write(request.getBytes(UTF_8));
    socket.getOutputStream().flush();
    return socket;
  }

  /** Sends a complete chunked POST invoking the blocked method, with no declared length. */
  private void sendChunkedBlockedMethodRequest(final String authorizationHeader)
      throws IOException {
    final URI uri = URI.create(baseUrl);
    final Socket socket = new Socket(uri.getHost(), uri.getPort());
    heldSockets.add(socket);
    final String request =
        "POST / HTTP/1.1\r\n"
            + "Host: "
            + uri.getHost()
            + ":"
            + uri.getPort()
            + "\r\n"
            + "Authorization: "
            + authorizationHeader
            + "\r\n"
            + "Content-Type: application/json\r\n"
            + "Transfer-Encoding: chunked\r\n"
            + "\r\n"
            + Long.toHexString(BLOCKED_METHOD_BODY_BYTES)
            + "\r\n"
            + BLOCKED_METHOD_BODY
            + "\r\n0\r\n\r\n";
    socket.getOutputStream().write(request.getBytes(UTF_8));
    socket.getOutputStream().flush();
  }

  /** Sends the headers and part of the body of a POST, keeping the request in flight. */
  private void holdRequestSlot(final Optional<String> authorizationHeader, final long contentLength)
      throws IOException {
    final URI uri = URI.create(baseUrl);
    final Socket socket = new Socket(uri.getHost(), uri.getPort());
    heldSockets.add(socket);
    socket.getOutputStream().write(partialBodyRequest(authorizationHeader, contentLength));
    socket.getOutputStream().flush();
  }

  /** Sends the headers and part of a chunked POST with no declared length. */
  private void holdChunkedRequestSlot(final String authorizationHeader) throws IOException {
    final URI uri = URI.create(baseUrl);
    final Socket socket = new Socket(uri.getHost(), uri.getPort());
    heldSockets.add(socket);
    final String partialRequest =
        "POST / HTTP/1.1\r\n"
            + "Host: "
            + uri.getHost()
            + ":"
            + uri.getPort()
            + "\r\n"
            + "Authorization: "
            + authorizationHeader
            + "\r\n"
            + "Content-Type: application/json\r\n"
            + "Transfer-Encoding: chunked\r\n"
            + "\r\n"
            + "b\r\n"
            + "{\"jsonrpc\":";
    socket.getOutputStream().write(partialRequest.getBytes(UTF_8));
    socket.getOutputStream().flush();
  }

  /**
   * Sends the headers and part of the body of a POST on its own socket and returns the start of the
   * response, which must arrive without the body having been completed.
   */
  private String sendPartialBodyRequest(
      final Optional<String> authorizationHeader, final long contentLength) throws IOException {
    final URI uri = URI.create(baseUrl);
    try (final Socket socket = new Socket(uri.getHost(), uri.getPort())) {
      socket.setSoTimeout(5000);
      socket.getOutputStream().write(partialBodyRequest(authorizationHeader, contentLength));
      socket.getOutputStream().flush();
      // read until the server closes the connection or stops sending; the response is complete
      // well before the socket timeout
      socket.setSoTimeout(2000);
      final byte[] response = new byte[1024];
      int total = 0;
      try {
        int read;
        while (total < response.length
            && (read = socket.getInputStream().read(response, total, response.length - total))
                > 0) {
          total += read;
        }
      } catch (final SocketTimeoutException e) {
        // no more data: the server kept the connection open after the response
      }
      assertThat(total).isGreaterThan(0);
      return new String(response, 0, total, UTF_8);
    }
  }

  private byte[] partialBodyRequest(
      final Optional<String> authorizationHeader, final long contentLength) {
    final URI uri = URI.create(baseUrl);
    final String partialRequest =
        "POST / HTTP/1.1\r\n"
            + "Host: "
            + uri.getHost()
            + ":"
            + uri.getPort()
            + "\r\n"
            + authorizationHeader.map(h -> "Authorization: " + h + "\r\n").orElse("")
            + "Content-Type: application/json\r\n"
            + "Content-Length: "
            + contentLength
            + "\r\n"
            + "\r\n"
            + "{\"jsonrpc\":";
    return partialRequest.getBytes(UTF_8);
  }

  private void closeHeldSockets() {
    heldSockets.forEach(
        socket -> {
          try {
            socket.close();
          } catch (final IOException e) {
            // closing a test socket twice is harmless
          }
        });
    heldSockets.clear();
  }

  private void awaitActiveRequestBytes(final long expected) throws InterruptedException {
    awaitGaugeValue("active_engine_request_bytes", expected);
  }

  private void awaitActiveConnectionCount(final long expected) throws InterruptedException {
    awaitGaugeValue("active_engine_connection_count", expected);
  }

  private void awaitGaugeValue(final String gaugeName, final long expected)
      throws InterruptedException {
    final double expectedValue = expected;
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (metricsSystem.getGaugeValue(gaugeName) != expectedValue
        && System.nanoTime() <= deadline) {
      Thread.sleep(50);
    }
    assertThat(metricsSystem.getGaugeValue(gaugeName)).isEqualTo(expectedValue);
  }

  private Request probeRequest() {
    return new Request.Builder()
        .post(RequestBody.create(PROBE_BODY, MediaType.parse("application/json")))
        .url(baseUrl)
        .build();
  }

  private Request readinessRequest() {
    return new Request.Builder().get().url(baseUrl + HealthService.READINESS_PATH).build();
  }
}
