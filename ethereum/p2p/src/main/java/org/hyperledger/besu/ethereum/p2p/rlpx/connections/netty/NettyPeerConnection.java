/*
 * Copyright ConsenSys AG.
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

import static java.util.concurrent.TimeUnit.SECONDS;

import org.hyperledger.besu.ethereum.p2p.peers.Peer;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.AbstractPeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnectionEventDispatcher;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.CapabilityMultiplexer;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.PeerInfo;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;

import java.net.InetSocketAddress;
import java.util.concurrent.Callable;

import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.WriteBufferWaterMark;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class NettyPeerConnection extends AbstractPeerConnection {
  private static final Logger LOG = LoggerFactory.getLogger(NettyPeerConnection.class);

  /**
   * Bytes waiting to be sent to the peer at which the channel stops being writable. This holds
   * three messages of the default 10 MiB maximum size, so a peer that reads its socket does not
   * reach it, while a peer that stops reading cannot make the node buffer messages without bound.
   */
  static final int HIGH_WATER_MARK = 32 * 1024 * 1024;

  /** Bytes waiting to be sent below which the channel is writable again. */
  static final int LOW_WATER_MARK = HIGH_WATER_MARK / 2;

  private final ChannelHandlerContext ctx;

  public NettyPeerConnection(
      final ChannelHandlerContext ctx,
      final Peer peer,
      final PeerInfo peerInfo,
      final CapabilityMultiplexer multiplexer,
      final PeerConnectionEventDispatcher connectionEventDispatcher,
      final LabelledMetric<Counter> outboundMessagesCounter,
      final LabelledMetric<Counter> outboundBytesCounter,
      final boolean inboundInitiated) {
    super(
        peer,
        peerInfo,
        (InetSocketAddress) ctx.channel().localAddress(),
        (InetSocketAddress) ctx.channel().remoteAddress(),
        ctx.channel().id().asLongText(),
        multiplexer,
        connectionEventDispatcher,
        outboundMessagesCounter,
        outboundBytesCounter,
        inboundInitiated);

    this.ctx = ctx;
    ctx.channel()
        .config()
        .setWriteBufferWaterMark(new WriteBufferWaterMark(LOW_WATER_MARK, HIGH_WATER_MARK));
    ctx.channel()
        .closeFuture()
        .addListener(
            f ->
                terminateConnection(DisconnectMessage.DisconnectReason.TCP_SUBSYSTEM_ERROR, false));
  }

  @Override
  protected void doSendMessage(final Capability capability, final MessageData message) {
    if (!ctx.channel().isWritable()) {
      // The peer is not reading what was already sent. Close the connection instead of buffering
      // more: a disconnect message would only wait behind the unread bytes.
      LOG.atDebug()
          .setMessage("Outbound buffer to peer {} is full, disconnecting")
          .addArgument(getPeer().getLoggableId())
          .log();
      terminateConnection(DisconnectMessage.DisconnectReason.TIMEOUT, false);
      return;
    }
    ctx.channel().writeAndFlush(new OutboundMessage(capability, message));
  }

  @Override
  protected void closeConnectionImmediately() {
    ctx.close();
  }

  @Override
  protected void closeConnection() {
    ctx.channel().eventLoop().schedule((Callable<ChannelFuture>) ctx::close, 2L, SECONDS);
  }
}
