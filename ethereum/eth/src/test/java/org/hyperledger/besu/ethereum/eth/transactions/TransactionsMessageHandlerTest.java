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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.ethereum.eth.manager.EthMessage;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.eth.messages.TransactionsMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TransactionsMessageHandlerTest {

  private static final int MAX_MESSAGE_SIZE = 16;

  @Mock private TransactionsMessageProcessor processor;
  @Mock private TransactionPoolMetrics metrics;
  @Mock private EthPeer peer;
  @Mock private EthPeer otherPeer;

  @Test
  void dropsMessagesBeyondThePeerInFlightTaskLimit() {
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    scheduler.disableAutoRun();
    final TransactionsMessageHandler handler = enabledHandler(scheduler);

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER + 2; i++) {
      handler.exec(new EthMessage(peer, transactionsMessageOfSize(MAX_MESSAGE_SIZE)));
    }

    assertThat(scheduler.getPendingFuturesCount())
        .isEqualTo(DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER);
    verify(metrics, times(2)).incrementDroppedMessages(TransactionsMessageProcessor.METRIC_LABEL);
    scheduler.runPendingFutures();
    verify(processor, times(DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER))
        .processTransactionsMessage(eq(peer), any(TransactionsMessage.class), any(), any());
    verify(peer, never()).disconnect(any());
  }

  @Test
  void processesAnotherPeersMessageWhileOnePeerIsAtItsInFlightTaskLimit() {
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    scheduler.disableAutoRun();
    final TransactionsMessageHandler handler = enabledHandler(scheduler);

    for (int i = 0; i < DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER * 2; i++) {
      handler.exec(new EthMessage(peer, transactionsMessageOfSize(MAX_MESSAGE_SIZE)));
    }
    handler.exec(new EthMessage(otherPeer, transactionsMessageOfSize(MAX_MESSAGE_SIZE)));

    scheduler.runPendingFutures();
    verify(processor)
        .processTransactionsMessage(eq(otherPeer), any(TransactionsMessage.class), any(), any());
    verify(processor, times(DeterministicEthScheduler.MAX_IN_FLIGHT_TX_TASKS_PER_PEER))
        .processTransactionsMessage(eq(peer), any(TransactionsMessage.class), any(), any());
  }

  private TransactionsMessageHandler enabledHandler(final DeterministicEthScheduler scheduler) {
    final TransactionsMessageHandler handler =
        new TransactionsMessageHandler(scheduler, processor, metrics, 300, MAX_MESSAGE_SIZE);
    handler.setEnabled();
    return handler;
  }

  private static RawMessage transactionsMessageOfSize(final int size) {
    return new RawMessage(EthProtocolMessages.TRANSACTIONS, Bytes.wrap(new byte[size]));
  }
}
