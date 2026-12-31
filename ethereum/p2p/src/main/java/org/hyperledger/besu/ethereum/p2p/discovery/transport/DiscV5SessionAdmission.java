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
package org.hyperledger.besu.ethereum.p2p.discovery.transport;

import static com.google.common.base.Preconditions.checkArgument;

import org.hyperledger.besu.plugin.services.metrics.Counter;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.apache.tuweni.bytes.Bytes;

/**
 * Limits how fast each source can make the discv5 library open sessions for new senders.
 *
 * <p>The library keeps a session for every (source node id, source address) it is contacted from,
 * so this keeps any one source from making it open sessions faster than a host plausibly needs.
 *
 * <p>A sender that was admitted recently passes freely. A new sender needs a token from its
 * source's bucket. The source is the IPv4 address, or the IPv6 /64 prefix, since one host commonly
 * holds a whole /64. Being per source, the limit cannot be used to lock out everyone else: packets
 * spoofed from one source only use up that source's tokens.
 *
 * <p>Thread safe: one instance is shared by the transport's channels.
 */
final class DiscV5SessionAdmission {
  /** New senders admitted per second from one source, well above what one host needs. */
  static final int DEFAULT_NEW_SENDERS_PER_SECOND = 10;

  /**
   * New senders that can be admitted at once from one source after a quiet period, enough for a
   * group of nodes sharing one public address, such as behind NAT or a cluster's egress.
   */
  static final int DEFAULT_BURST = 64;

  /** Matches the library's session lifetime, so an active sender stays admitted. */
  static final Duration ADMITTED_SENDER_IDLE_EXPIRY = Duration.ofMinutes(3);

  /** Bounds the memory spent remembering admitted senders. Older ones simply need a token again. */
  static final int MAX_ADMITTED_SENDERS = 65_536;

  /**
   * Bounds the memory spent on buckets. An evicted bucket comes back full, which only helps a
   * source that cycles through more addresses than this, and a per-source limit cannot hold such a
   * source back anyway.
   */
  static final int MAX_TRACKED_SOURCES = 65_536;

  private static final int IPV6_PREFIX_BYTES = 8;

  private final Cache<SenderKey, Boolean> admitted;
  private final Cache<InetAddress, Bucket> buckets;
  private final LongSupplier nanoTime;
  private final double tokensPerNano;
  private final double burst;
  private final Counter throttled;

  DiscV5SessionAdmission(final Counter throttled) {
    this(DEFAULT_NEW_SENDERS_PER_SECOND, DEFAULT_BURST, throttled, System::nanoTime);
  }

  DiscV5SessionAdmission(
      final int newSendersPerSecond,
      final int burst,
      final Counter throttled,
      final LongSupplier nanoTime) {
    checkArgument(newSendersPerSecond > 0, "newSendersPerSecond must be positive");
    checkArgument(burst > 0, "burst must be positive");
    this.nanoTime = nanoTime;
    this.tokensPerNano = newSendersPerSecond / (double) TimeUnit.SECONDS.toNanos(1);
    this.burst = burst;
    this.throttled = throttled;
    final Ticker ticker =
        new Ticker() {
          @Override
          public long read() {
            return nanoTime.getAsLong();
          }
        };
    this.admitted =
        CacheBuilder.newBuilder()
            .maximumSize(MAX_ADMITTED_SENDERS)
            .expireAfterAccess(ADMITTED_SENDER_IDLE_EXPIRY)
            .ticker(ticker)
            .build();
    // A bucket left idle long enough to refill completely is no different from a new one
    final long refillNanos = (long) Math.ceil(burst / tokensPerNano);
    this.buckets =
        CacheBuilder.newBuilder()
            .maximumSize(MAX_TRACKED_SOURCES)
            .expireAfterAccess(refillNanos, TimeUnit.NANOSECONDS)
            .ticker(ticker)
            .build();
  }

  /**
   * Whether a packet that would make the library look up or create a session for this sender may be
   * passed on.
   *
   * @param sourceNodeId the source node id from the packet's auth data (unauthenticated)
   * @param sender the packet's source address
   * @return true to pass the packet on, false to drop it
   */
  boolean tryAdmit(final Bytes sourceNodeId, final InetSocketAddress sender) {
    final SenderKey key = new SenderKey(sourceNodeId, sender);
    if (admitted.getIfPresent(key) != null) {
      return true;
    }
    if (!bucketFor(sender).tryTake(nanoTime.getAsLong())) {
      throttled.inc();
      return false;
    }
    admitted.put(key, Boolean.TRUE);
    return true;
  }

  private Bucket bucketFor(final InetSocketAddress sender) {
    try {
      return buckets.get(sourceOf(sender), () -> new Bucket(burst, nanoTime.getAsLong()));
    } catch (final ExecutionException e) {
      // Not reachable: creating a bucket cannot throw
      throw new IllegalStateException(e);
    }
  }

  /**
   * The source a sender's tokens are drawn from: its IPv4 address, or its IPv6 /64 prefix. An
   * IPv4-mapped IPv6 address counts as the IPv4 address, so one host gets one bucket whichever way
   * its packets arrive.
   *
   * @param sender the packet's source address
   * @return the source
   */
  static InetAddress sourceOf(final InetSocketAddress sender) {
    final InetAddress address = sender.getAddress();
    if (address instanceof Inet4Address) {
      return address;
    }
    try {
      final InetAddress unmapped = InetAddress.getByAddress(address.getAddress());
      if (unmapped instanceof Inet4Address) {
        return unmapped;
      }
      final byte[] prefix = address.getAddress();
      Arrays.fill(prefix, IPV6_PREFIX_BYTES, prefix.length, (byte) 0);
      return InetAddress.getByAddress(prefix);
    } catch (final UnknownHostException e) {
      // Not reachable: a 16-byte address is always a legal length
      return address;
    }
  }

  private final class Bucket {
    private double tokens;
    private long lastRefillNanos;

    private Bucket(final double tokens, final long now) {
      this.tokens = tokens;
      this.lastRefillNanos = now;
    }

    private synchronized boolean tryTake(final long now) {
      tokens = Math.min(burst, tokens + (now - lastRefillNanos) * tokensPerNano);
      lastRefillNanos = now;
      if (tokens < 1) {
        return false;
      }
      tokens -= 1;
      return true;
    }
  }

  private record SenderKey(Bytes sourceNodeId, InetSocketAddress sender) {}
}
