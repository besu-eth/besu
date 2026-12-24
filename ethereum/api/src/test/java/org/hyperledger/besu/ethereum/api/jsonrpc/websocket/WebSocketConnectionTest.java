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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.core.http.WebSocketFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class WebSocketConnectionTest {

  private static final int TIMEOUT_MILLIS = 10_000;

  private Vertx vertx;
  private ServerWebSocket webSocket;
  private WebSocketConnection connection;

  @BeforeEach
  public void before() {
    vertx = Vertx.vertx();
    webSocket = mock(ServerWebSocket.class);
    when(webSocket.writeFrame(any(WebSocketFrame.class))).thenReturn(Future.succeededFuture());
    when(webSocket.writeFinalTextFrame(anyString())).thenReturn(Future.succeededFuture());
    connection = new WebSocketConnection(vertx, webSocket, "id");
  }

  @AfterEach
  public void closeVertx() {
    vertx.close();
  }

  @Test
  public void failureOfOneMessageDoesNotStopTheNext() throws Exception {
    when(webSocket.writeFinalTextFrame("first")).thenThrow(new IllegalStateException("expected"));
    final CompletableFuture<Throwable> failure = new CompletableFuture<>();

    connection.sendText("first");
    connection.sendBlocking(
        out -> {
          throw new IllegalArgumentException("expected");
        },
        failure::complete);
    connection.sendText("last");

    assertThat(failure.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS))
        .isInstanceOf(IllegalArgumentException.class);
    verify(webSocket, timeout(TIMEOUT_MILLIS)).writeFinalTextFrame("last");
    verify(webSocket, never()).close();
  }

  @Test
  public void closesAndDropsPendingMessagesWhenTheClientStopsReading() throws Exception {
    // the client reads the first frame only, and closing does not complete because it reads no more
    when(webSocket.writeQueueFull()).thenReturn(false, true);
    final CompletableFuture<Throwable> failure = new CompletableFuture<>();

    connection.sendBlocking(
        out -> {
          out.write('a');
          out.write('b');
          connection.sendText("pending");
          try {
            // an interrupt ends the wait in the same way as the drain timeout, without the delay
            Thread.currentThread().interrupt();
            out.write('c');
          } finally {
            Thread.interrupted();
          }
        },
        failure::complete);

    assertThat(failure.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isInstanceOf(IOException.class);
    connection.sendText("late");

    verify(webSocket).close();
    verify(webSocket, never()).writeFrame(argThat(WebSocketFrame::isFinal));
    verify(webSocket, after(300).never()).writeFinalTextFrame(anyString());
  }

  @Test
  public void closesConnectionWhenTooManyResponsesArePending() throws Exception {
    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch releaseFirst = new CountDownLatch(1);
    final AtomicInteger writersRun = new AtomicInteger();
    connection.sendBlocking(
        out -> {
          writersRun.incrementAndGet();
          firstStarted.countDown();
          releaseFirst.await();
          out.write('a');
        },
        failure -> {});
    assertThat(firstStarted.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isTrue();
    try {
      for (int i = 0; i <= WebSocketConnection.MAX_PENDING_RESPONSES; i++) {
        connection.sendBlocking(
            out -> {
              writersRun.incrementAndGet();
              out.write('b');
            },
            failure -> {});
      }
      verify(webSocket, timeout(TIMEOUT_MILLIS)).close();
      connection.sendText("late");
    } finally {
      releaseFirst.countDown();
    }

    verify(webSocket, after(300).never()).writeFinalTextFrame("late");
    assertThat(writersRun).hasValue(1);
  }
}
