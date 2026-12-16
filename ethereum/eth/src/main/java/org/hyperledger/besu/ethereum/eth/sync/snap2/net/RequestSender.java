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
package org.hyperledger.besu.ethereum.eth.sync.snap2.net;

import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SyncRequest.Protocol;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/** Sends sync requests to peers. */
public interface RequestSender {

  /**
   * A decoded response and the peer that sent it.
   *
   * @param value the decoded response
   * @param peer the peer
   * @param <T> the response type
   */
  record Response<T>(T value, EthPeer peer) {}

  /**
   * Sends a request to one peer, never one of {@code excluded}, and fails it at once when only
   * those serve it. The future fails with a {@link RequestFailedException}, or with the exception
   * the code of the request threw. It may complete on a thread of the sender: its continuations
   * must not block.
   */
  <T> CompletableFuture<Response<T>> submit(SyncRequest<T> request, Set<EthPeer> excluded);

  /** Sends a request to one peer. */
  default <T> CompletableFuture<Response<T>> submit(final SyncRequest<T> request) {
    return submit(request, Set.of());
  }

  /**
   * Sends a request that only {@code peer} serves to that peer, and fails it with {@link
   * RequestFailedException.Reason#NO_PEER} once the peer disconnects before taking it. A sender
   * that does not queue requests sends it as {@link #submit(SyncRequest)} does.
   */
  default <T> CompletableFuture<Response<T>> submitTo(
      final SyncRequest<T> request, final EthPeer peer) {
    return submit(request);
  }

  /**
   * Sends a request until a peer answers it correctly, switching peer after each failure, and
   * starting over with every peer after a pause once all those that serve it failed it.
   */
  <T> CompletableFuture<Response<T>> submitWithRetries(SyncRequest<T> request, int attempts);

  /** The attempts of a request the sync cannot do without. */
  int DEFAULT_ATTEMPTS = 10;

  /** Sends a request the sync cannot do without, with the default number of attempts. */
  default <T> CompletableFuture<Response<T>> submitWithRetries(final SyncRequest<T> request) {
    return submitWithRetries(request, DEFAULT_ATTEMPTS);
  }

  /**
   * Sends a request the sync cannot do without as {@link #submitWithRetries(SyncRequest)} does,
   * leaving out {@code excluded} until only they serve it. A sender that does not choose among
   * peers ignores them.
   */
  default <T> CompletableFuture<Response<T>> submitWithRetries(
      final SyncRequest<T> request, final Set<EthPeer> excluded) {
    return submitWithRetries(request);
  }

  /** Returns the number of usable peers for a protocol. */
  int peerCount(Protocol protocol);

  /**
   * Returns the highest chain height that two usable peers reach, that of the only one if alone,
   * and 0 if no peer's height is known.
   */
  default long bestPeerHeight() {
    return 0;
  }

  /** Returns the requests the usable peers of a protocol take now, those in flight included. */
  int capacity(Protocol protocol);

  /**
   * Returns whether a usable peer serves the request, busy or not: a request no peer serves waits
   * until one connects or its queue timeout passes.
   */
  default boolean hasServer(final SyncRequest<?> request) {
    return true;
  }

  /** Returns the executor for CPU work that follows a response. */
  Executor workers();

  /** Stops sending requests. */
  default void stop() {}
}
