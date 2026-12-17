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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.plugin.services.metrics.Counter;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicLong;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.socket.DatagramPacket;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OutboundDatagramLimiterTest {
  private static final InetSocketAddress RECIPIENT =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 30303);

  private final AtomicLong dropped = new AtomicLong();
  private EmbeddedChannel channel;

  @BeforeEach
  void setUp() {
    channel = new EmbeddedChannel(new OutboundDatagramLimiter(countingCounter(dropped)));
    // Each 100-byte packet counts as 100 bytes plus Netty's per-entry overhead, so two unflushed
    // packets take the channel over the high water mark
    channel.config().setWriteBufferWaterMark(new WriteBufferWaterMark(150, 300));
  }

  @AfterEach
  void tearDown() {
    channel.finishAndReleaseAll();
  }

  @Test
  void dropsWritesWhileTheChannelIsNotWritable() {
    channel.write(packet());
    channel.write(packet());
    assertThat(channel.isWritable()).isFalse();

    final DatagramPacket overflow = packet();
    final ChannelFuture result = channel.write(overflow);

    assertThat(result.cause()).isInstanceOf(OutboundBufferFullException.class);
    assertThat(overflow.refCnt()).as("a dropped packet is released").isZero();
    assertThat(dropped.get()).isEqualTo(1);

    channel.flush();
    assertThat(channel.outboundMessages()).hasSize(2);
  }

  @Test
  void passesWritesAgainOnceTheChannelHasDrained() {
    channel.write(packet());
    channel.write(packet());
    channel.write(packet());
    assertThat(dropped.get()).isEqualTo(1);

    channel.flush();
    assertThat(channel.isWritable()).isTrue();
    final ChannelFuture result = channel.writeAndFlush(packet());

    assertThat(result.isSuccess()).isTrue();
    assertThat(channel.outboundMessages()).hasSize(3);
    assertThat(dropped.get()).isEqualTo(1);
  }

  @Test
  void writesWithinTheHighWaterMarkAreNotDropped() {
    for (int i = 0; i < 10; i++) {
      assertThat(channel.writeAndFlush(packet()).isSuccess()).isTrue();
    }
    assertThat(channel.outboundMessages()).hasSize(10);
    assertThat(dropped.get()).isZero();
    channel.outboundMessages().forEach(ReferenceCountUtil::release);
    channel.outboundMessages().clear();
  }

  private static DatagramPacket packet() {
    return new DatagramPacket(Unpooled.wrappedBuffer(new byte[100]), RECIPIENT);
  }

  private static Counter countingCounter(final AtomicLong counter) {
    return new Counter() {
      @Override
      public void inc() {
        counter.incrementAndGet();
      }

      @Override
      public void inc(final long amount) {
        counter.addAndGet(amount);
      }
    };
  }
}
