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

import static com.google.common.base.Preconditions.checkArgument;
import static org.hyperledger.besu.ethereum.api.jsonrpc.authentication.AuthenticationUtils.truncToken;

import org.hyperledger.besu.ethereum.api.handlers.HandlerFactory;
import org.hyperledger.besu.ethereum.api.handlers.TimeoutOptions;
import org.hyperledger.besu.ethereum.api.jsonrpc.authentication.AuthenticationService;
import org.hyperledger.besu.ethereum.api.jsonrpc.authentication.AuthenticationUtils;
import org.hyperledger.besu.ethereum.api.jsonrpc.authentication.DefaultAuthenticationService;
import org.hyperledger.besu.ethereum.api.jsonrpc.context.ContextKey;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.AuthenticatedJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.BaseJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.JsonRpcExecutor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.JsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.TimedJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.execution.TracedJsonRpcProcessor;
import org.hyperledger.besu.ethereum.api.jsonrpc.health.HealthService;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.Logging403ErrorHandler;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.WebSocketConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.WebSocketConnection;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.WebSocketMessageHandler;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.api.tls.TlsConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.metrics.opentelemetry.OpenTelemetrySystem;
import org.hyperledger.besu.nat.NatMethod;
import org.hyperledger.besu.nat.NatService;
import org.hyperledger.besu.nat.core.domain.NatServiceType;
import org.hyperledger.besu.nat.core.domain.NetworkProtocol;
import org.hyperledger.besu.nat.upnp.UpnpNatManager;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;
import org.hyperledger.besu.plugin.services.metrics.OperationTimer;
import org.hyperledger.besu.util.ExceptionUtils;
import org.hyperledger.besu.util.NetworkUtility;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.annotations.VisibleForTesting;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.baggage.propagation.W3CBaggagePropagator;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.extension.trace.propagation.B3Propagator;
import io.opentelemetry.extension.trace.propagation.JaegerPropagator;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.VertxException;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpConnection;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.ServerWebSocketHandshake;
import io.vertx.core.json.Json;
import io.vertx.core.net.HostAndPort;
import io.vertx.core.net.PfxOptions;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.auth.User;
import io.vertx.ext.web.Route;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.ext.web.handler.CorsHandler;
import jakarta.validation.constraints.NotNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EngineJsonRpcService {

  private static final Logger LOG = LoggerFactory.getLogger(EngineJsonRpcService.class);

  private static final String SPAN_CONTEXT = "span_context";
  // Per-request once-only release of the bytes reserved in limitActiveRequestBytes.
  private static final String RESERVED_REQUEST_BYTES = "reserved_request_bytes";
  // Present once the request has been handed to the blocking executor queue.
  private static final String EXECUTION_QUEUED = "execution_queued";
  private static final InetSocketAddress EMPTY_SOCKET_ADDRESS = new InetSocketAddress("0.0.0.0", 0);
  private static final String APPLICATION_JSON = "application/json";

  private static final TextMapPropagator traceFormats =
      TextMapPropagator.composite(
          JaegerPropagator.getInstance(),
          B3Propagator.injectingSingleHeader(),
          W3CBaggagePropagator.getInstance());

  private static final TextMapGetter<HttpServerRequest> requestAttributesGetter =
      new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(final HttpServerRequest carrier) {
          return carrier.headers().names();
        }

        @Nullable
        @Override
        public String get(final @Nullable HttpServerRequest carrier, final String key) {
          if (carrier == null) {
            return null;
          }
          return carrier.headers().get(key);
        }
      };

  private final Vertx vertx;
  private final JsonRpcConfiguration config;
  private final Map<String, JsonRpcMethod> rpcMethods;
  private final NatService natService;
  private final Path dataDir;
  private final LabelledMetric<OperationTimer> requestTimer;
  private TracerProvider tracerProvider;
  private Tracer tracer;
  private final int maxActiveConnections;
  private final AtomicInteger activeConnectionsCount = new AtomicInteger();
  private final long maxActiveRequestBytes;
  private final AtomicLong activeRequestBytes = new AtomicLong();
  private final Counter rejectedRequestCount;

  /** Remote address → once-only release for accepted TCP connections (Layer B / abrupt WS). */
  private final ConcurrentHashMap<SocketAddress, Runnable> connectionReleases =
      new ConcurrentHashMap<>();

  private final WebSocketConfiguration socketConfiguration;
  private final Optional<WebSocketMessageHandler> webSocketMessageHandler;

  @VisibleForTesting public final Optional<AuthenticationService> authenticationService;

  private HttpServer httpServer;
  private final HealthService livenessService;
  private final HealthService readinessService;

  private final MetricsSystem metricsSystem;

  /**
   * Construct a EngineJsonRpcService to handle either http or websocket clients
   *
   * @param vertx The vertx process that will be running this service
   * @param dataDir The data directory where requests can be buffered
   * @param config Configuration for the rpc methods being loaded
   * @param metricsSystem The metrics service that activities should be reported to
   * @param natService The NAT environment manager.
   * @param methods The json rpc methods that should be enabled
   * @param maybeSockets websocket configuration to use
   * @param scheduler for managing ETH tasks
   * @param authenticationService used to grant or deny access to methods served
   * @param livenessService A service responsible for reporting whether this node is live
   * @param readinessService A service responsible for reporting whether this node has fully started
   */
  public EngineJsonRpcService(
      final Vertx vertx,
      final Path dataDir,
      final JsonRpcConfiguration config,
      final MetricsSystem metricsSystem,
      final NatService natService,
      final Map<String, JsonRpcMethod> methods,
      final Optional<WebSocketConfiguration> maybeSockets,
      final EthScheduler scheduler,
      final Optional<AuthenticationService> authenticationService,
      final HealthService livenessService,
      final HealthService readinessService) {
    this.dataDir = dataDir;
    this.requestTimer =
        metricsSystem.createLabelledTimer(
            BesuMetricCategory.RPC,
            "request_time",
            "Time taken to process a JSON-RPC request",
            "methodName");
    metricsSystem.createIntegerGauge(
        BesuMetricCategory.RPC,
        "active_engine_connection_count",
        "Total no of active rpc engine connections",
        activeConnectionsCount::intValue);
    metricsSystem.createLongGauge(
        BesuMetricCategory.RPC,
        "active_engine_request_bytes",
        "Total declared body size in bytes of the rpc engine requests in flight",
        activeRequestBytes::longValue);
    this.rejectedRequestCount =
        metricsSystem.createCounter(
            BesuMetricCategory.RPC,
            "rejected_engine_request_count",
            "Total no of rpc engine requests rejected over the in-flight request body limit");
    JsonRpcProcessor jsonRpcProcessor = new BaseJsonRpcProcessor();
    if (metricsSystem instanceof OpenTelemetrySystem openTelemetrySystem) {
      this.tracerProvider = openTelemetrySystem.getTracerProvider();
    }

    this.socketConfiguration =
        maybeSockets.isPresent() ? maybeSockets.get() : WebSocketConfiguration.createDefault();

    if (authenticationService.isPresent()) {
      jsonRpcProcessor =
          new AuthenticatedJsonRpcProcessor(
              jsonRpcProcessor,
              authenticationService.get(),
              this.socketConfiguration.getRpcApisNoAuth());
    }

    final JsonRpcExecutor jsonRpcExecutor = new JsonRpcExecutor(jsonRpcProcessor, methods);
    this.webSocketMessageHandler =
        Optional.of(
            new WebSocketMessageHandler(
                vertx,
                jsonRpcExecutor,
                scheduler,
                this.socketConfiguration.getTimeoutSec(),
                config.getMaxBatchSize()));

    validateConfig(config);
    this.config = config;
    this.vertx = vertx;
    this.natService = natService;
    this.rpcMethods = methods;
    this.authenticationService = authenticationService;
    this.livenessService = livenessService;
    this.readinessService = readinessService;
    this.maxActiveConnections = config.getMaxActiveConnections();
    this.maxActiveRequestBytes = config.getMaxActiveRequestBytes();
    this.metricsSystem = metricsSystem;
  }

  public CompletableFuture<Void> start() {
    LOG.info("Starting JSON-RPC service on {}:{}", config.getHost(), config.getPort());
    LOG.debug("max number of active connections {}", maxActiveConnections);
    if (this.tracerProvider != null) {
      this.tracer = tracerProvider.get("org.hyperledger.besu.jsonrpc", "1.0.0");
    } else {
      this.tracer = OpenTelemetry.noop().getTracer("org.hyperledger.besu.jsonrpc", "1.0.0");
    }
    final CompletableFuture<Void> resultFuture = new CompletableFuture<>();
    try {
      // Create the HTTP server and a router object.
      httpServer = vertx.createHttpServer(getHttpServerOptions());
      httpServer.webSocketHandshakeHandler(webSocketHandshakeHandler());
      httpServer.connectionHandler(connectionHandler());

      httpServer
          .requestHandler(buildRouter())
          .listen()
          .onComplete(
              res -> {
                if (!res.failed()) {
                  resultFuture.complete(null);
                  config.setPort(httpServer.actualPort());
                  LOG.info(
                      "JSON-RPC service started and listening on {}:{}{}",
                      config.getHost(),
                      config.getPort(),
                      tlsLogMessage());

                  natService.ifNatEnvironment(
                      NatMethod.UPNP,
                      natManager ->
                          ((UpnpNatManager) natManager)
                              .requestPortForward(
                                  config.getPort(), NetworkProtocol.TCP, NatServiceType.JSON_RPC));

                  return;
                }

                httpServer = null;
                resultFuture.completeExceptionally(getFailureException(res.cause()));
              });
    } catch (final JsonRpcServiceException tlsException) {
      httpServer = null;
      resultFuture.completeExceptionally(tlsException);
    } catch (final VertxException listenException) {
      httpServer = null;
      resultFuture.completeExceptionally(
          new JsonRpcServiceException(
              String.format(
                  "Ethereum JSON-RPC listener failed to start: %s",
                  ExceptionUtils.rootCause(listenException).getMessage())));
    }

    return resultFuture;
  }

  public CompletableFuture<Void> stop() {
    stopEngineCallListener();

    if (httpServer == null) {
      return CompletableFuture.completedFuture(null);
    }

    final CompletableFuture<Void> resultFuture = new CompletableFuture<>();
    httpServer
        .close()
        .onComplete(
            res -> {
              if (res.failed()) {
                resultFuture.completeExceptionally(res.cause());
              } else {
                httpServer = null;
                resultFuture.complete(null);
              }
            });
    return resultFuture;
  }

  private void stopEngineCallListener() {
    // all engine rpc methods share one listener interface
    rpcMethods.values().stream()
        .filter(ExecutionEngineJsonRpcMethod.class::isInstance)
        .map(ExecutionEngineJsonRpcMethod.class::cast)
        .findFirst()
        .ifPresent(method -> method.getEngineCallListener().stop());
  }

  private Handler<HttpConnection> connectionHandler() {
    return connection -> {
      if (maxActiveConnections > 0 && activeConnectionsCount.get() >= maxActiveConnections) {
        // disallow new connections to prevent DoS
        LOG.warn(
            "Rejecting new connection from {}. {}/{} max active connections limit reached.",
            connection.remoteAddress(),
            activeConnectionsCount.get(),
            maxActiveConnections);
        connection.close();
      } else {
        final SocketAddress remoteAddress = connection.remoteAddress();
        final int activeConnections = activeConnectionsCount.incrementAndGet();
        LOG.debug(
            "Opened connection from {}. Total of active connections: {}/{}",
            remoteAddress,
            activeConnections,
            maxActiveConnections);
        final AtomicBoolean released = new AtomicBoolean(false);
        // Holder so the lambda can pass itself to ConcurrentHashMap.remove(key, value) without
        // referencing the still-initializing local (javac: "might not have been initialized").
        final AtomicReference<Runnable> releaseRef = new AtomicReference<>();
        final Runnable releaseOnce =
            () -> {
              if (released.compareAndSet(false, true)) {
                connectionReleases.remove(remoteAddress, releaseRef.get());
                final int remainingConnections = activeConnectionsCount.decrementAndGet();
                LOG.debug(
                    "Connection closed from {}. Total of active connections: {}/{}",
                    remoteAddress,
                    remainingConnections,
                    maxActiveConnections);
              }
            };
        releaseRef.set(releaseOnce);
        connectionReleases.put(remoteAddress, releaseOnce);
        connection.closeHandler(c -> releaseOnce.run());
        connection.exceptionHandler(
            t -> {
              LOG.debug("Connection exception from {}: {}", remoteAddress, t.toString());
              releaseOnce.run();
            });
      }
    };
  }

  /**
   * Decrements the active-connection counter at most once per accepted TCP connection. Vert.x may
   * not fire {@link HttpConnection#closeHandler} on abrupt WebSocket resets; WS close / end /
   * exception handlers call this as a backstop.
   */
  private void releaseActiveConnection(final SocketAddress remoteAddress) {
    final Runnable releaseOnce = connectionReleases.get(remoteAddress);
    if (releaseOnce != null) {
      releaseOnce.run();
    }
  }

  private Handler<ServerWebSocketHandshake> webSocketHandshakeHandler() {
    return handshake -> {
      final String token =
          AuthenticationUtils.getJwtTokenFromAuthorizationHeaderValue(
              handshake.headers().get("Authorization"));
      if (token != null) {
        LOG.atTrace()
            .setMessage("JWT authentication token {}")
            .addArgument(() -> truncToken(token))
            .log();
      }

      if (!hostIsInAllowlist(
          Optional.ofNullable(handshake.headers().get("Host")).orElse("NOHOST"))) {
        handshake.reject(403);
        return;
      }

      if (authenticationService.isPresent()) {
        authenticationService
            .get()
            .authenticate(
                token,
                user -> {
                  if (user.isEmpty()) {
                    handshake.reject(403);
                  } else {
                    acceptWebSocketHandshake(handshake, user);
                  }
                });
      } else {
        acceptWebSocketHandshake(handshake, Optional.empty());
      }
    };
  }

  private void acceptWebSocketHandshake(
      final ServerWebSocketHandshake handshake, final Optional<User> user) {
    handshake
        .accept()
        .onSuccess(
            websocket -> {
              final SocketAddress socketAddress = websocket.remoteAddress();
              final String connectionId = websocket.textHandlerID();
              final WebSocketConnection connection =
                  new WebSocketConnection(vertx, websocket, connectionId);

              final Handler<Buffer> socketHandler = handlerForUser(socketAddress, connection, user);
              websocket.textMessageHandler(text -> socketHandler.handle(Buffer.buffer(text)));
              websocket.binaryMessageHandler(socketHandler);

              String addr = socketAddressAsString(socketAddress);
              LOG.debug("Websocket Connected ({})", addr);

              websocket.closeHandler(
                  v -> {
                    releaseActiveConnection(socketAddress);
                    LOG.debug("Websocket Disconnected ({})", socketAddressAsString(socketAddress));
                    vertx
                        .eventBus()
                        .publish(
                            SubscriptionManager.EVENTBUS_REMOVE_SUBSCRIPTIONS_ADDRESS,
                            connectionId);
                  });

              websocket.endHandler(v -> releaseActiveConnection(socketAddress));

              websocket.exceptionHandler(
                  t -> {
                    LOG.debug(
                        "Unrecoverable error on Websocket: {} ({})",
                        t.getMessage(),
                        socketAddressAsString(socketAddress));
                    releaseActiveConnection(socketAddress);
                    if (!websocket.isClosed()) {
                      websocket.close();
                    }
                  });
            })
        .onFailure(t -> LOG.debug("Failed to accept websocket handshake", t));
  }

  @NotNull
  private Handler<Buffer> handlerForUser(
      final SocketAddress socketAddress,
      final WebSocketConnection connection,
      final Optional<User> user) {
    return buffer -> {
      String addr = socketAddressAsString(socketAddress);
      LOG.debug("Received Websocket request (binary frame) {} ({})", buffer, addr);

      if (webSocketMessageHandler.isPresent()) {
        // if auth enabled and user empty will always 401
        webSocketMessageHandler.get().handle(connection, buffer, user);
      } else {
        LOG.error("No socket request handler configured");
      }
    };
  }

  private void validateConfig(final JsonRpcConfiguration config) {
    checkArgument(
        config.getPort() == 0 || NetworkUtility.isValidPort(config.getPort()),
        "Invalid port configuration.");
    checkArgument(config.getHost() != null, "Required host is not configured.");
    checkArgument(
        config.getMaxActiveConnections() >= 0, "Invalid max active connections configuration.");
    checkArgument(
        config.getMaxActiveRequestBytes() >= 0, "Invalid max active request bytes configuration.");
  }

  private Router buildRouter() {
    // Handle json rpc requests
    final Router router = Router.router(vertx);
    router.route().handler(this::createSpan);

    // Verify Host header to avoid rebind attack.
    router.route().handler(denyRouteToBlockedHost());
    router.errorHandler(403, new Logging403ErrorHandler());

    router
        .route()
        .handler(
            CorsHandler.create()
                .addOriginWithRegex(buildCorsRegexFromConfig())
                .allowedHeader("*")
                .allowedHeader("content-type"));
    final boolean headerAuthBeforeBody =
        authenticationService.isPresent() && config.getNoAuthRpcApis().isEmpty();
    if (headerAuthBeforeBody) {
      // The token travels in the Authorization header, so a request with a missing or invalid
      // token can be rejected before its body is buffered and before it takes an in-flight
      // request slot. Only possible when no API group is exempt from authentication, since an
      // exempt method could otherwise be called without a token.
      router.route("/").method(HttpMethod.POST).handler(this::authenticateBeforeBody);
      if (maxActiveRequestBytes > 0) {
        // Registered before the body handler so a request over the bound is turned away before
        // its body is buffered; an accepted request holds its reserved bytes until its response
        // ends and, when execution was already queued, until that execution finishes. Safe to
        // reserve from the declared Content-Length before the body only because every request
        // counted has already presented a valid token: an unauthenticated client must not be
        // able to pin the budget with bodies that never arrive.
        router.route("/").method(HttpMethod.POST).handler(this::limitActiveRequestBytes);
      }
    }
    // Only the JSON-RPC endpoint reads a request body, so only it gets a body handler: a body
    // sent on any other route is never buffered.
    router
        .route("/")
        .method(HttpMethod.POST)
        .handler(
            BodyHandler.create()
                .setUploadsDirectory(dataDir.resolve("uploads").toString())
                .setBodyLimit(config.getMaxRequestContentLength())
                .setDeleteUploadedFilesOnEnd(true));
    router.route("/").method(HttpMethod.GET).handler(this::handleEmptyRequest);
    router
        .route(HealthService.LIVENESS_PATH)
        .method(HttpMethod.GET)
        .handler(livenessService::handleRequest);
    router
        .route(HealthService.READINESS_PATH)
        .method(HttpMethod.GET)
        .handler(readinessService::handleRequest);
    Route mainRoute = router.route("/").method(HttpMethod.POST).produces(APPLICATION_JSON);
    if (headerAuthBeforeBody && maxActiveRequestBytes > 0) {
      mainRoute.handler(this::reconcileRequestBytes);
    }
    if (!headerAuthBeforeBody && maxActiveRequestBytes > 0) {
      // Without the header-only authentication step, reserving before the body would let an
      // unauthenticated client pin the budget with requests whose bodies never arrive; reserved
      // after the body instead, so only complete requests hold bytes.
      mainRoute.handler(this::limitActiveRequestBytes);
    }
    if (authenticationService.isPresent() && !config.getNoAuthRpcApis().isEmpty()) {
      mainRoute.handler(
          HandlerFactory.authentication(authenticationService.get(), config.getNoAuthRpcApis()));
    }
    mainRoute
        .handler(HandlerFactory.jsonRpcParser())
        .handler(HandlerFactory.timeout(new TimeoutOptions(config.getHttpTimeoutSec()), rpcMethods))
        .handler(this::markExecutionQueued);
    if (authenticationService.isPresent()) {
      mainRoute.blockingHandler(
          releasingRequestBytesAfter(
              HandlerFactory.jsonRpcExecutor(
                  new JsonRpcExecutor(
                      new AuthenticatedJsonRpcProcessor(
                          new TimedJsonRpcProcessor(
                              new TracedJsonRpcProcessor(new BaseJsonRpcProcessor(), metricsSystem),
                              requestTimer),
                          authenticationService.get(),
                          config.getNoAuthRpcApis()),
                      rpcMethods),
                  tracer,
                  config)),
          false);
    } else {
      mainRoute.blockingHandler(
          releasingRequestBytesAfter(
              HandlerFactory.jsonRpcExecutor(
                  new JsonRpcExecutor(
                      new TimedJsonRpcProcessor(
                          new TracedJsonRpcProcessor(new BaseJsonRpcProcessor(), metricsSystem),
                          requestTimer),
                      rpcMethods),
                  tracer,
                  config)),
          false);
    }

    if (authenticationService.isPresent()) {
      router
          .route("/login")
          .method(HttpMethod.POST)
          .produces(APPLICATION_JSON)
          .handler(authenticationService.get()::handleLogin);
    } else {
      router
          .route("/login")
          .method(HttpMethod.POST)
          .produces(APPLICATION_JSON)
          .handler(DefaultAuthenticationService::handleDisabledLogin);
    }
    return router;
  }

  private void authenticateBeforeBody(final RoutingContext routingContext) {
    final String token =
        AuthenticationUtils.getJwtTokenFromAuthorizationHeaderValue(
            routingContext.request().getHeader("Authorization"));
    if (token == null) {
      respondUnauthorized(routingContext);
      return;
    }
    authenticationService
        .orElseThrow()
        .authenticate(
            token,
            maybeUser -> {
              if (maybeUser.isPresent()) {
                routingContext.put(ContextKey.AUTHENTICATED_USER.name(), maybeUser);
                routingContext.next();
              } else {
                respondUnauthorized(routingContext);
              }
            });
  }

  private static void respondUnauthorized(final RoutingContext routingContext) {
    respondAndDiscardBody(
        routingContext,
        HttpResponseStatus.UNAUTHORIZED,
        Json.encode(new JsonRpcErrorResponse(null, RpcErrorType.UNAUTHORIZED)));
  }

  private static void respondAndDiscardBody(
      final RoutingContext routingContext, final HttpResponseStatus status, final String body) {
    final HttpServerResponse response = routingContext.response();
    if (response.closed()) {
      return;
    }
    response.setStatusCode(status.code());
    if (routingContext.request().version() != HttpVersion.HTTP_2) {
      // have Vert.x close the connection after the response, discarding the unread request
      // body; connection-specific headers are not allowed on HTTP/2
      response.putHeader(HttpHeaders.CONNECTION, HttpHeaders.CLOSE);
    }
    response.end(body);
  }

  private void limitActiveRequestBytes(final RoutingContext routingContext) {
    final long reservation = requestBodyBytes(routingContext);
    if (!tryReserveRequestBytes(reservation)) {
      rejectedRequestCount.inc();
      LOG.debug(
          "Rejecting request of {} bytes from {}. In-flight request body limit of {} bytes"
              + " reached.",
          reservation,
          routingContext.request().remoteAddress(),
          maxActiveRequestBytes);
      respondAndDiscardBody(
          routingContext,
          HttpResponseStatus.TOO_MANY_REQUESTS,
          Json.encode(
              new JsonRpcErrorResponse(null, RpcErrorType.EXCEEDS_RPC_MAX_ACTIVE_REQUEST_BYTES)));
    } else {
      routingContext.put(RESERVED_REQUEST_BYTES, new AtomicLong(reservation));
      // runs when the response ends, is closed or fails, so a client that disconnects
      // mid-request still frees its reserved bytes — unless execution was already queued, in
      // which case the buffered body and parsed request stay reachable until execution finishes
      // and releasingRequestBytesAfter frees them
      routingContext.addEndHandler(
          event -> {
            if (routingContext.get(EXECUTION_QUEUED) == null) {
              releaseRequestBytes(routingContext);
            }
          });
      routingContext.next();
    }
  }

  /** Commits the reservation only when it fits, so a doomed request cannot crowd out others. */
  private boolean tryReserveRequestBytes(final long reservation) {
    long current;
    do {
      current = activeRequestBytes.get();
      if (current + reservation > maxActiveRequestBytes) {
        return false;
      }
    } while (!activeRequestBytes.compareAndSet(current, current + reservation));
    return true;
  }

  /**
   * How many bytes of request body to count against the in-flight budget: the buffered body size
   * once the body has been read, otherwise the declared Content-Length, and the full per-request
   * body limit when no length is declared or the body arrives chunked. The HTTP framing never
   * buffers more than the declared length, and the body handler rejects anything over the
   * per-request limit, so the reservation is an upper bound of what the request can hold.
   */
  private long requestBodyBytes(final RoutingContext routingContext) {
    final Buffer bufferedBody = routingContext.body().buffer();
    if (bufferedBody != null) {
      return bufferedBody.length();
    }
    final String contentLength =
        routingContext.request().getHeader(HttpHeaders.CONTENT_LENGTH.toString());
    if (contentLength != null
        && routingContext.request().getHeader(HttpHeaders.TRANSFER_ENCODING.toString()) == null) {
      try {
        final long declared = Long.parseLong(contentLength);
        if (declared >= 0) {
          return Math.min(declared, config.getMaxRequestContentLength());
        }
      } catch (final NumberFormatException e) {
        // malformed length: fall through to the worst-case reservation
      }
    }
    return config.getMaxRequestContentLength();
  }

  /**
   * Shrinks a reservation made from the request headers down to the size of the body that actually
   * arrived, returning the difference to the budget. A chunked request reserves the full
   * per-request limit while its body streams in, but holds only its real size for the long tail of
   * queueing and execution.
   */
  private void reconcileRequestBytes(final RoutingContext routingContext) {
    final AtomicLong reservation = routingContext.get(RESERVED_REQUEST_BYTES);
    final Buffer bufferedBody = routingContext.body().buffer();
    if (reservation != null && bufferedBody != null) {
      final long reserved = reservation.get();
      final long actual = bufferedBody.length();
      if (actual < reserved && reservation.compareAndSet(reserved, actual)) {
        activeRequestBytes.addAndGet(actual - reserved);
      }
    }
    routingContext.next();
  }

  private void markExecutionQueued(final RoutingContext routingContext) {
    routingContext.put(EXECUTION_QUEUED, Boolean.TRUE);
    routingContext.next();
  }

  private Handler<RoutingContext> releasingRequestBytesAfter(
      final Handler<RoutingContext> executorHandler) {
    return routingContext -> {
      try {
        executorHandler.handle(routingContext);
      } finally {
        releaseRequestBytes(routingContext);
      }
    };
  }

  private void releaseRequestBytes(final RoutingContext routingContext) {
    final AtomicLong reservation = routingContext.get(RESERVED_REQUEST_BYTES);
    if (reservation != null) {
      activeRequestBytes.addAndGet(-reservation.getAndSet(0));
    }
  }

  private void createSpan(final RoutingContext routingContext) {
    final SocketAddress address = routingContext.request().connection().remoteAddress();

    Context parent =
        traceFormats.extract(Context.current(), routingContext.request(), requestAttributesGetter);
    final Span serverSpan =
        tracer
            .spanBuilder(address.host() + ":" + address.port())
            .setParent(parent)
            .setSpanKind(SpanKind.SERVER)
            .startSpan();
    routingContext.put(SPAN_CONTEXT, Context.current().with(serverSpan));

    routingContext.addEndHandler(
        event -> {
          if (event.failed()) {
            serverSpan.recordException(event.cause());
            serverSpan.setStatus(StatusCode.ERROR);
          }
          serverSpan.end();
        });
    routingContext.next();
  }

  private HttpServerOptions getHttpServerOptions() {
    final HttpServerOptions httpServerOptions =
        new HttpServerOptions()
            .setHost(config.getHost())
            .setPort(config.getPort())
            .setHandle100ContinueAutomatically(true)
            // Disable compression due performance degradation for large responses (e.g.,
            // getBlobsV2)
            .setCompressionSupported(false);

    httpServerOptions.setMaxWebSocketFrameSize(socketConfiguration.getMaxFrameSize());
    httpServerOptions.setMaxWebSocketMessageSize(socketConfiguration.getMaxFrameSize() * 4);

    applyTlsConfig(httpServerOptions);
    return httpServerOptions;
  }

  private void applyTlsConfig(final HttpServerOptions httpServerOptions) {
    final Optional<TlsConfiguration> maybeTlsConfig = config.getTlsConfiguration();
    if (maybeTlsConfig.isPresent()) {
      final TlsConfiguration tlsConfiguration = maybeTlsConfig.get();
      try {
        httpServerOptions
            .setSsl(true)
            .setKeyCertOptions(
                new PfxOptions()
                    .setPath(tlsConfiguration.getKeyStorePath().toString())
                    .setPassword(tlsConfiguration.getKeyStorePassword()))
            .setUseAlpn(true);

        tlsConfiguration
            .getSecureTransportProtocols()
            .ifPresent(httpServerOptions::setEnabledSecureTransportProtocols);

        tlsConfiguration
            .getCipherSuites()
            .ifPresent(
                cipherSuites -> {
                  for (String cs : cipherSuites) {
                    httpServerOptions.addEnabledCipherSuite(cs);
                  }
                });

        tlsConfiguration
            .getClientAuthConfiguration()
            .ifPresent(
                clientAuthConfiguration ->
                    TlsClientAuthOptions.apply(clientAuthConfiguration, httpServerOptions));
      } catch (final RuntimeException re) {
        throw new JsonRpcServiceException(
            String.format(
                "TLS options failed to initialize for Ethereum JSON-RPC listener: %s",
                re.getMessage()));
      }
    }
  }

  private String tlsLogMessage() {
    return config.getTlsConfiguration().isPresent() ? " with TLS enabled." : "";
  }

  private Throwable getFailureException(final Throwable listenFailure) {

    JsonRpcServiceException servFail =
        new JsonRpcServiceException(
            String.format(
                "Failed to bind Ethereum JSON-RPC listener to %s:%s: %s",
                config.getHost(), config.getPort(), listenFailure.getMessage()));
    servFail.initCause(listenFailure);

    return servFail;
  }

  private Handler<RoutingContext> denyRouteToBlockedHost() {
    return event -> {
      final Optional<String> hostHeader = getAndValidateHostHeader(event);
      if (config.getHostsAllowlist().contains("*")
          || (hostHeader.isPresent() && hostIsInAllowlist(hostHeader.get()))) {
        event.next();
      } else {
        final HttpServerResponse response = event.response();
        if (!response.closed()) {
          response
              .setStatusCode(403)
              .putHeader("Content-Type", "application/json; charset=utf-8")
              .end("{\"message\":\"Host not authorized.\"}");
        }
      }
    };
  }

  private Optional<String> getAndValidateHostHeader(final RoutingContext event) {
    final HostAndPort hostAndPort = event.request().authority();
    return Optional.ofNullable(hostAndPort).map(HostAndPort::host);
  }

  private boolean hostIsInAllowlist(final String hostHeader) {
    if (config.getHostsAllowlist().contains("*")
        || config.getHostsAllowlist().stream()
            .anyMatch(allowlistEntry -> allowlistEntry.equalsIgnoreCase(hostHeader))) {
      return true;
    } else {
      LOG.trace("Host not in allowlist: '{}'", hostHeader);
      return false;
    }
  }

  public InetSocketAddress socketAddress() {
    if (httpServer == null) {
      return EMPTY_SOCKET_ADDRESS;
    }
    return new InetSocketAddress(config.getHost(), httpServer.actualPort());
  }

  private String socketAddressAsString(final SocketAddress socketAddress) {
    return String.format("host=%s, port=%d", socketAddress.host(), socketAddress.port());
  }

  @VisibleForTesting
  public String url() {
    if (httpServer == null) {
      return "";
    }
    return NetworkUtility.urlForSocketAddress(getScheme(), socketAddress());
  }

  private String getScheme() {
    return config.getTlsConfiguration().isPresent() ? "https" : "http";
  }

  // Facilitate remote health-checks in AWS, inter alia.
  private void handleEmptyRequest(final RoutingContext routingContext) {
    routingContext.response().setStatusCode(201).end();
  }

  private String buildCorsRegexFromConfig() {
    if (config.getCorsAllowedDomains().isEmpty()) {
      return "";
    }
    if (config.getCorsAllowedDomains().contains("*")) {
      return ".*";
    } else {
      final StringJoiner stringJoiner = new StringJoiner("|");
      config.getCorsAllowedDomains().stream().filter(s -> !s.isEmpty()).forEach(stringJoiner::add);
      return stringJoiner.toString();
    }
  }
}
