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
package org.hyperledger.besu.ethereum.p2p.rlpx.connections.netty;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.p2p.peers.PeerTestHelper.createPeer;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection.PeerNotConnected;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnectionEventDispatcher;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.CapabilityMultiplexer;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.PeerInfo;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.WireMessageCodes;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.MessageToByteEncoder;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class NettyPeerConnectionTest {

  private static final int MESSAGE_SIZE = 1024 * 1024;
  private static final MessageData MESSAGE =
      new RawMessage(WireMessageCodes.PING, Bytes.wrap(new byte[MESSAGE_SIZE]));

  /** Enough messages to queue twice the high water mark if nothing stopped them. */
  private static final int MESSAGES_TO_SEND =
      2 * NettyPeerConnection.HIGH_WATER_MARK / MESSAGE_SIZE;

  private final PeerConnectionEventDispatcher dispatcher =
      mock(PeerConnectionEventDispatcher.class);

  private TestChannel channel;

  @AfterEach
  public void tearDown() {
    channel.finishAndReleaseAll();
  }

  @Test
  public void closesConnectionToPeerThatDoesNotRead() throws PeerNotConnected {
    channel = new TestChannel(false);
    final NettyPeerConnection connection = connection(channel);

    int sent = 0;
    while (sent < MESSAGES_TO_SEND && !connection.isDisconnected()) {
      connection.send(null, MESSAGE);
      sent++;
    }

    assertThat(connection.isDisconnected()).isTrue();
    assertThat(channel.isOpen()).isFalse();
    verify(dispatcher).dispatchDisconnect(connection, DisconnectReason.TIMEOUT, false);
    // The messages buffered before the close, plus the one refused, stay within the high water
    // mark plus one message.
    assertThat((long) sent * MESSAGE_SIZE)
        .isLessThanOrEqualTo(NettyPeerConnection.HIGH_WATER_MARK + 2L * MESSAGE_SIZE);
  }

  @Test
  public void keepsConnectionToPeerThatReads() throws PeerNotConnected {
    channel = new TestChannel(true);
    final NettyPeerConnection connection = connection(channel);

    for (int i = 0; i < MESSAGES_TO_SEND; i++) {
      connection.send(null, MESSAGE);
      channel.releaseOutbound();
    }

    assertThat(connection.isDisconnected()).isFalse();
    assertThat(channel.isOpen()).isTrue();
    verify(dispatcher, never())
        .dispatchDisconnect(eq(connection), eq(DisconnectReason.TIMEOUT), anyBoolean());
  }

  private NettyPeerConnection connection(final EmbeddedChannel channel) {
    return new NettyPeerConnection(
        channel.pipeline().firstContext(),
        createPeer(),
        new PeerInfo(5, "test", emptyList(), 0, Bytes.of(1)),
        mock(CapabilityMultiplexer.class),
        dispatcher,
        NoOpMetricsSystem.NO_OP_LABELLED_3_COUNTER,
        NoOpMetricsSystem.NO_OP_LABELLED_3_COUNTER,
        true);
  }

  /** Writes the payload of each message, standing in for the RLPx framer. */
  private static final class PayloadEncoder extends MessageToByteEncoder<OutboundMessage> {
    @Override
    protected void encode(
        final ChannelHandlerContext ctx, final OutboundMessage msg, final ByteBuf out) {
      out.writeBytes(msg.getData().getData().toArrayUnsafe());
    }
  }

  /**
   * An embedded channel with socket addresses whose peer either reads every flushed byte or none.
   */
  private static final class TestChannel extends EmbeddedChannel {
    private final boolean peerReads;

    TestChannel(final boolean peerReads) {
      super(new PayloadEncoder());
      this.peerReads = peerReads;
    }

    @Override
    protected void doWrite(final ChannelOutboundBuffer in) throws Exception {
      if (peerReads) {
        super.doWrite(in);
      }
    }

    @Override
    protected SocketAddress localAddress0() {
      return new InetSocketAddress(InetAddress.getLoopbackAddress(), 30303);
    }

    @Override
    protected SocketAddress remoteAddress0() {
      return new InetSocketAddress(InetAddress.getLoopbackAddress(), 30304);
    }
  }
}
