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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.EthProtocolVersion;
import org.hyperledger.besu.ethereum.eth.manager.EthMessage;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.eth.messages.NewPooledTransactionHashesMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class NewPooledTransactionHashesMessageHandlerTest {

  @Mock private NewPooledTransactionHashesMessageProcessor processor;
  @Mock private TransactionPoolMetrics metrics;
  @Mock private EthPeer peer;
  @Mock private PeerConnection peerConnection;

  private final EthProtocolConfiguration ethProtocolConfiguration =
      EthProtocolConfiguration.DEFAULT;
  private NewPooledTransactionHashesMessageHandler handler;

  @BeforeEach
  void setUp() {
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    handler =
        new NewPooledTransactionHashesMessageHandler(
            scheduler,
            processor,
            metrics,
            300,
            ethProtocolConfiguration.getMaxNewPooledTransactionHashesMessageSize());
    handler.setEnabled();
    when(peer.getConnection()).thenReturn(peerConnection);
    when(peerConnection.capability(EthProtocol.NAME))
        .thenReturn(EthProtocolVersion.V68.getCapability());
  }

  @Test
  void disconnectsPeerOnDecompressionFailure() {
    // Create a RawMessage with invalid compressed data that will throw FramingException
    final RawMessage badMessage = new RawMessage(0x08, new byte[] {0x01, 0x02, 0x03});
    final EthMessage ethMessage = new EthMessage(peer, badMessage);

    handler.exec(ethMessage);

    verify(peer).disconnect(eq(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED));
    verifyNoInteractions(processor);
  }

  @Test
  void disconnectsPeerOnOversizedMessageWithoutQueueingIt() {
    final int maxMessageSize = 16;
    final NewPooledTransactionHashesMessageHandler strictHandler =
        enabledHandlerWithMaxMessageSize(maxMessageSize);

    strictHandler.exec(new EthMessage(peer, announcementMessageOfSize(maxMessageSize + 1)));

    verify(peer).disconnect(eq(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED));
    verifyNoInteractions(processor);
  }

  @Test
  void dropsMessagesBeyondThePeerInFlightTaskLimit() {
    final int maxMessageSize = 16;
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    scheduler.disableAutoRun();
    final NewPooledTransactionHashesMessageHandler cappedHandler =
        new NewPooledTransactionHashesMessageHandler(
            scheduler, processor, metrics, 300, maxMessageSize);
    cappedHandler.setEnabled();

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER + 2; i++) {
      cappedHandler.exec(new EthMessage(peer, announcementMessageOfSize(maxMessageSize)));
    }

    assertThat(scheduler.getPendingFuturesCount())
        .isEqualTo(DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER);
    verify(metrics, times(2))
        .incrementDroppedMessages(NewPooledTransactionHashesMessageProcessor.METRIC_LABEL);
    scheduler.runPendingFutures();
    verify(processor, times(DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER))
        .processNewPooledTransactionHashesMessage(
            eq(peer), any(NewPooledTransactionHashesMessage.class), any(), any());
    verify(peer, never()).disconnect(any());
  }

  @Test
  void processesMessageAtMaxMessageSize() {
    final int maxMessageSize = 16;
    final NewPooledTransactionHashesMessageHandler strictHandler =
        enabledHandlerWithMaxMessageSize(maxMessageSize);

    // the size check runs before decoding, so the payload does not have to be valid RLP
    strictHandler.exec(new EthMessage(peer, announcementMessageOfSize(maxMessageSize)));

    verify(processor)
        .processNewPooledTransactionHashesMessage(
            eq(peer), any(NewPooledTransactionHashesMessage.class), any(), any());
  }

  private NewPooledTransactionHashesMessageHandler enabledHandlerWithMaxMessageSize(
      final int maxMessageSize) {
    final NewPooledTransactionHashesMessageHandler strictHandler =
        new NewPooledTransactionHashesMessageHandler(
            new DeterministicEthScheduler(), processor, metrics, 300, maxMessageSize);
    strictHandler.setEnabled();
    return strictHandler;
  }

  private static RawMessage announcementMessageOfSize(final int size) {
    return new RawMessage(
        EthProtocolMessages.NEW_POOLED_TRANSACTION_HASHES, Bytes.wrap(new byte[size]));
  }
}
