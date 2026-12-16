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

import org.hyperledger.besu.plugin.services.metrics.Counter;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.util.ReferenceCountUtil;

/**
 * Drops outbound datagrams while the discovery channel is not writable, so the packets waiting to
 * be sent stay within the channel's write buffer high water mark.
 *
 * <p>Neither discovery protocol waits for the channel to become writable before writing, so when
 * the socket cannot send as fast as replies are produced, every reply would otherwise be queued in
 * memory until it can be sent. Dropping a discovery packet is safe: both protocols retry or time
 * out a request that goes unanswered.
 *
 * <p>The drop fails the write's promise with one {@link OutboundBufferFullException}, reused and
 * without a stack trace, so a sustained overload does not also allocate one per packet.
 */
@ChannelHandler.Sharable
final class OutboundDatagramLimiter extends ChannelOutboundHandlerAdapter {

  /**
   * Bytes waiting to be sent at which the channel stops being writable. Discovery packets are at
   * most 1280 bytes, so this holds thousands of them, far more than normal traffic queues.
   */
  static final int HIGH_WATER_MARK = 1024 * 1024;

  /** Bytes waiting to be sent below which the channel is writable again. */
  static final int LOW_WATER_MARK = HIGH_WATER_MARK / 2;

  static final WriteBufferWaterMark WATER_MARK =
      new WriteBufferWaterMark(LOW_WATER_MARK, HIGH_WATER_MARK);

  private final Counter dropped;
  private final OutboundBufferFullException bufferFull = new OutboundBufferFullException();

  OutboundDatagramLimiter(final Counter dropped) {
    this.dropped = dropped;
  }

  @Override
  public void write(
      final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise) {
    if (ctx.channel().isWritable()) {
      ctx.write(msg, promise);
      return;
    }
    ReferenceCountUtil.release(msg);
    dropped.inc();
    promise.tryFailure(bufferFull);
  }
}
