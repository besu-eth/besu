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

import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.ServerWebSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A WebSocket connection that writes its outgoing messages one at a time.
 *
 * <p>A large message is sent as several frames, and RFC 6455 section 5.4 does not allow a frame of
 * another message between them. Responses, streaming methods and subscription notifications are
 * produced by different threads, so all of them have to be written through this class and never
 * directly to the {@link ServerWebSocket}.
 *
 * <p>No thread is held while a message waits for its turn, and at most one worker thread at a time
 * writes to a connection, however many responses a slow client has pending. Messages still waiting
 * when the connection closes are dropped.
 */
public class WebSocketConnection {

  private static final Logger LOG = LoggerFactory.getLogger(WebSocketConnection.class);

  static final int MAX_PENDING_RESPONSES = 1024;

  private record PendingWrite(Supplier<Future<Void>> write, boolean countsTowardsLimit) {}

  private final Vertx vertx;
  private final ServerWebSocket webSocket;
  private final String id;

  // Both guarded by this
  private final Queue<PendingWrite> pendingWrites = new ArrayDeque<>();
  private int pendingResponses = 0;
  private boolean writing = false;

  private volatile boolean abandoned = false;

  /**
   * Creates the connection. There must be only one for each WebSocket.
   *
   * @param vertx the vertx instance
   * @param webSocket the WebSocket to write to
   * @param id the id that subscriptions made on this connection are registered with
   */
  public WebSocketConnection(final Vertx vertx, final ServerWebSocket webSocket, final String id) {
    this.vertx = vertx;
    this.webSocket = webSocket;
    this.id = id;
  }

  String id() {
    return id;
  }

  boolean isClosed() {
    return webSocket.isClosed();
  }

  /**
   * Sends a text message in a single frame. It does not use a worker thread, not even while a slow
   * client delays the write.
   *
   * @param text the message
   */
  void sendText(final String text) {
    enqueue(() -> webSocket.writeFinalTextFrame(text), false);
  }

  /**
   * Runs a task that writes one message, on a worker thread because it may block until a slow
   * client reads.
   *
   * @param writer writes the whole message to the stream it is given
   * @param onFailure called if the writer throws
   */
  void sendBlocking(final MessageWriter writer, final Consumer<Throwable> onFailure) {
    final Callable<Void> task =
        () -> {
          final JsonResponseStreamer out = new JsonResponseStreamer(webSocket);
          try (out) {
            writer.writeTo(out);
          } finally {
            if (out.hasFailed()) {
              abandon();
            }
          }
          return null;
        };
    enqueue(() -> vertx.executeBlocking(task, false).onFailure(onFailure::accept), true);
  }

  /**
   * Gives up on the connection after a message that could not be completed, because no other
   * message may follow it. The WebSocket of a client that stopped reading remains open until the
   * close frame can be sent, so the messages still waiting are dropped without relying on it.
   */
  private void abandon() {
    abandoned = true;
    synchronized (this) {
      pendingWrites.clear();
      pendingResponses = 0;
    }
    if (!webSocket.isClosed()) {
      webSocket.close();
    }
  }

  private void enqueue(final Supplier<Future<Void>> write, final boolean countsTowardsLimit) {
    final boolean start;
    final boolean overflow;
    synchronized (this) {
      if (abandoned || webSocket.isClosed()) {
        return;
      }
      pendingWrites.add(new PendingWrite(write, countsTowardsLimit));
      if (countsTowardsLimit) {
        pendingResponses++;
      }
      overflow = pendingResponses > MAX_PENDING_RESPONSES;
      start = !writing;
      writing = true;
    }
    if (overflow) {
      // a client that does not read and keeps sending would otherwise grow the heap without bound
      abandon();
    } else if (start) {
      writeNext();
    }
  }

  private void writeNext() {
    final Supplier<Future<Void>> write;
    synchronized (this) {
      if (abandoned || webSocket.isClosed()) {
        pendingWrites.clear();
        pendingResponses = 0;
      }
      final PendingWrite pending = pendingWrites.poll();
      if (pending == null) {
        writing = false;
        return;
      }
      if (pending.countsTowardsLimit()) {
        pendingResponses--;
      }
      write = pending.write();
    }
    // compose turns an exception into a failed future, so that it cannot stop the queue
    Future.succeededFuture()
        .compose(ignored -> write.get())
        .onFailure(t -> LOG.debug("Failed to write to WebSocket {}", id, t))
        // a new event loop task and not a direct call, which would recurse for each pending message
        .onComplete(ignored -> vertx.runOnContext(v -> writeNext()));
  }

  /** Writes one message. */
  @FunctionalInterface
  interface MessageWriter {
    void writeTo(OutputStream out) throws Exception;
  }
}
