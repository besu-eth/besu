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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.core.transactions.TransactionAnnouncements;
import org.hyperledger.besu.ethereum.eth.manager.ChainState;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.PeerReputation;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class PeerTransactionTrackerTest {
  private final EthPeers ethPeers = mock(EthPeers.class);
  private final EthScheduler ethScheduler = new DeterministicEthScheduler();
  private final EthPeer ethPeer1 = mockPeer();
  private final EthPeer ethPeer2 = mockPeer();
  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final Transaction transaction1 = generator.transaction();
  private final Transaction transaction2 = generator.transaction();
  private final Transaction transaction3 = generator.transaction();
  private final PeerTransactionTracker tracker =
      new PeerTransactionTracker(TransactionPoolConfiguration.DEFAULT, ethPeers, ethScheduler);
  private final PeerTransactionTracker forgetfulTracker =
      new PeerTransactionTracker(
          ImmutableTransactionPoolConfiguration.builder()
              .unstable(
                  ImmutableTransactionPoolConfiguration.Unstable.builder()
                      .peerTrackerForgetEvictedTxs(true)
                      .build())
              .build(),
          ethPeers,
          ethScheduler);
  private final PeerTransactionTracker shortMemoryTracker =
      new PeerTransactionTracker(
          ImmutableTransactionPoolConfiguration.builder()
              .unstable(
                  ImmutableTransactionPoolConfiguration.Unstable.builder()
                      .maxTrackedSeenTxs(2)
                      .build())
              .build(),
          ethPeers,
          ethScheduler);

  @BeforeEach
  void setUp() {
    when(ethPeers.getMaxPeers()).thenReturn(25);
    when(ethPeer1.isDisconnected()).thenReturn(false);
    when(ethPeer2.isDisconnected()).thenReturn(false);
    tracker.onPeerConnected(ethPeer1);
    tracker.onPeerConnected(ethPeer2);
    forgetfulTracker.onPeerConnected(ethPeer1);
    shortMemoryTracker.onPeerConnected(ethPeer1);
  }

  @Test
  public void shouldTrackTransactionsToSendToPeer() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1));
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction2));
    tracker.addToPeerSendQueue(ethPeer2, List.of(transaction3));

    assertThat(claimAllTransactionsToSend(tracker, ethPeer1))
        .containsOnly(transaction1, transaction2);
    assertThat(claimAllTransactionsToSend(tracker, ethPeer2)).containsOnly(transaction3);
  }

  @Test
  public void shouldTrackAnnouncementsWhoseHashesShareAHashCode() {
    final List<Hash> hashes = TransactionHashKeyTest.collidingHashes(4096);
    final List<TransactionAnnouncement> announcements =
        hashes.stream()
            .map(hash -> new TransactionAnnouncement(hash, TransactionType.EIP1559, 100L, null))
            .toList();

    assertThat(tracker.receivedAnnouncements(ethPeer1, announcements)).hasSize(hashes.size());
    assertThat(tracker.hasPeerSeenAnnouncement(ethPeer1, hashes.get(1))).isTrue();
    assertThat(tracker.hasPeerSeenAnnouncement(ethPeer2, hashes.get(1))).isFalse();

    tracker.markTransactionsAsSeen(ethPeer2, List.of(hashes.getFirst()));
    assertThat(tracker.alreadySeenTransaction(hashes.getFirst())).isTrue();
    assertThat(tracker.alreadySeenTransaction(hashes.get(1))).isFalse();

    final List<TransactionAnnouncement> claimed =
        tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, hashes.size(), Long.MAX_VALUE);
    assertThat(claimed).hasSize(hashes.size() - 1).doesNotContain(announcements.getFirst());
    // the claimed hashes are in progress, so a second peer announcing them gets nothing to request
    tracker.receivedAnnouncements(ethPeer2, announcements);
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer2, hashes.size(), Long.MAX_VALUE))
        .isEmpty();

    tracker.consumedAnnouncements(hashes);
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer2, hashes.size(), Long.MAX_VALUE))
        .hasSize(hashes.size() - 1);
  }

  @Test
  public void shouldTrackSeenTransactionStatePerPeer() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction2.getHash()));

    // tx2 marked as seen only for peer1
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction2)).isTrue();
    // not for peer2
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction2)).isFalse();
    // tx1 not seen for either peer
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isFalse();
  }

  @Test
  public void shouldStopTrackingSeenTransactionsWhenRemovalReasonSaysSo() {
    forgetfulTracker.markTransactionsAsSeen(ethPeer1, List.of(transaction2.getHash()));

    assertThat(forgetfulTracker.alreadySeenTransaction(transaction2.getHash())).isTrue();

    forgetfulTracker.onTransactionDropped(transaction2, createRemovalReason(true, false));

    assertThat(forgetfulTracker.alreadySeenTransaction(transaction2.getHash())).isFalse();
  }

  @Test
  public void shouldKeepTrackingSeenTransactionsWhenNotForgettingEvenIfRemovalReasonSaysSo() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction2.getHash()));

    assertThat(tracker.alreadySeenTransaction(transaction2.getHash())).isTrue();

    tracker.onTransactionDropped(transaction2, createRemovalReason(true, false));

    assertThat(tracker.alreadySeenTransaction(transaction2.getHash())).isTrue();
  }

  @Test
  public void shouldRemoveTheLastRecentSeenTransactionWhenTheCacheIsFull() {
    shortMemoryTracker.markTransactionsAsSeen(
        ethPeer1, List.of(transaction1.getHash(), transaction2.getHash()));

    assertThat(shortMemoryTracker.alreadySeenTransaction(transaction1.getHash())).isTrue();
    assertThat(shortMemoryTracker.alreadySeenTransaction(transaction2.getHash())).isTrue();

    // now the cache is full and the last recent entry is the transaction1
    // so it should be evicted when inserting transaction3
    shortMemoryTracker.markTransactionsAsSeen(ethPeer1, List.of(transaction3.getHash()));

    assertThat(shortMemoryTracker.alreadySeenTransaction(transaction1.getHash())).isFalse();
    assertThat(shortMemoryTracker.alreadySeenTransaction(transaction2.getHash())).isTrue();
    assertThat(shortMemoryTracker.alreadySeenTransaction(transaction3.getHash())).isTrue();
  }

  @Test
  public void shouldKeepTrackingSeenTransactionsWhenRemovalReasonSaysSo() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction2.getHash()));

    assertThat(tracker.alreadySeenTransaction(transaction2.getHash())).isTrue();

    tracker.onTransactionDropped(transaction2, createRemovalReason(false, false));

    assertThat(tracker.alreadySeenTransaction(transaction2.getHash())).isTrue();
  }

  @Test
  public void shouldTrackSeenTransactionStateForCollectionPerPeer() {
    tracker.markTransactionsAsSeen(
        ethPeer1, List.of(transaction1.getHash(), transaction2.getHash()));

    // both tx1 and tx2 marked as seen for peer1
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isTrue();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction2)).isTrue();
    // not for peer2
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction1)).isFalse();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction2)).isFalse();
  }

  @Test
  public void shouldClearDataWhenPeerDisconnects() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));

    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction2));
    tracker.addToPeerSendQueue(ethPeer2, List.of(transaction3));

    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
    tracker.onDisconnect(ethPeer1);

    // peer1's send queue cleared after disconnect
    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).isEmpty();
    // peer2 is unaffected
    assertThat(claimAllTransactionsToSend(tracker, ethPeer2)).containsOnly(transaction3);

    // Should have cleared data that ethPeer1 has already seen transaction1
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1));

    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).containsOnly(transaction1);
  }

  @Test
  public void shouldClearDataForAllDisconnectedPeers() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));
    tracker.markTransactionsAsSeen(ethPeer2, List.of(transaction2.getHash()));

    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
    tracker.onDisconnect(ethPeer1);

    // false because tracker removed for ethPeer1
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isFalse();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction2)).isTrue();

    // simulate a concurrent interaction: peer1 reconnects and is re-registered,
    // then immediately marks a transaction as seen before the tracker is fully reconciled
    tracker.onPeerConnected(ethPeer1);
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));
    // ethPeer1 is here again, due to the above interaction with the tracker
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isTrue();

    // disconnection of ethPeers2 will reconcile the tracker, removing also all the other
    // disconnected peers
    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of());
    tracker.onDisconnect(ethPeer2);

    // since no peers are connected, all the transaction trackers have been removed
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isFalse();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction2)).isFalse();
  }

  @Test
  public void shouldNotLetANewPeerInheritTheSeenStateOfTheSlotItReuses() {
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));
    tracker.receivedAnnouncements(ethPeer1, TransactionAnnouncements.create(List.of(transaction2)));
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isTrue();
    assertThat(tracker.hasPeerSeenAnnouncement(ethPeer1, transaction2.getHash())).isTrue();

    // peer1 leaves, which frees its slot index for the next peer to connect
    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
    tracker.onDisconnect(ethPeer1);

    final EthPeer ethPeer3 = mockPeer();
    tracker.onPeerConnected(ethPeer3);

    // peer3 took over peer1's slot index, but has seen nothing of its own
    assertThat(tracker.hasPeerSeenTransaction(ethPeer3, transaction1)).isFalse();
    assertThat(tracker.hasPeerSeenAnnouncement(ethPeer3, transaction2.getHash())).isFalse();
    assertThat(tracker.hasPeerSeenTransactionOrAnnouncement(ethPeer3, transaction1.getHash()))
        .isFalse();
    assertThat(tracker.hasPeerSeenTransactionOrAnnouncement(ethPeer3, transaction2.getHash()))
        .isFalse();

    // and the slot can record peer3's own seen state from scratch
    tracker.markTransactionsAsSeen(ethPeer3, List.of(transaction3.getHash()));
    assertThat(tracker.hasPeerSeenTransaction(ethPeer3, transaction3)).isTrue();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer3, transaction1)).isFalse();
  }

  @Test
  public void shouldNotTreatAPeerThatArrivedAfterABlockAsHavingSeenItsTransactions() {
    final Block block =
        generator.block(BlockDataGenerator.BlockOptions.create().addTransaction(transaction1));
    tracker.onBlockAdded(BlockAddedEvent.createForHeadAdvancement(block, List.of(), List.of()));

    // peers connected when the block was imported are not sent its transactions again
    assertThat(tracker.hasPeerSeenTransaction(ethPeer1, transaction1)).isTrue();
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction1)).isTrue();

    // a peer that connects afterwards has not seen them, whether or not it reuses a slot index
    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
    tracker.onDisconnect(ethPeer1);
    final EthPeer reusingPeer = mockPeer();
    final EthPeer freshPeer = mockPeer();
    tracker.onPeerConnected(reusingPeer);
    tracker.onPeerConnected(freshPeer);

    assertThat(tracker.hasPeerSeenTransaction(reusingPeer, transaction1)).isFalse();
    assertThat(tracker.hasPeerSeenTransaction(freshPeer, transaction1)).isFalse();
    // but the transaction is still recorded as recently confirmed
    assertThat(tracker.alreadySeenTransaction(transaction1.getHash())).isTrue();
  }

  @Test
  public void shouldKeepSeenStateIndependentAcrossRepeatedSlotReuse() {
    // churning one slot index must not let any tenant's seen state leak into another's
    EthPeer previous = ethPeer1;
    tracker.markTransactionsAsSeen(previous, List.of(transaction1.getHash()));

    for (int i = 0; i < 10; i++) {
      when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
      tracker.onDisconnect(previous);
      final EthPeer next = mockPeer();
      tracker.onPeerConnected(next);

      assertThat(tracker.hasPeerSeenTransaction(next, transaction1)).isFalse();
      tracker.markTransactionsAsSeen(next, List.of(transaction1.getHash()));
      assertThat(tracker.hasPeerSeenTransaction(next, transaction1)).isTrue();
      previous = next;
    }

    // the peer that never left still has its own state
    tracker.markTransactionsAsSeen(ethPeer2, List.of(transaction2.getHash()));
    assertThat(tracker.hasPeerSeenTransaction(ethPeer2, transaction2)).isTrue();
  }

  private RemovalReason createRemovalReason(
      final boolean stopTracking, final boolean stopBroadcasting) {
    return new RemovalReason() {

      @Override
      public String label() {
        return "";
      }

      @Override
      public boolean stopTracking() {
        return stopTracking;
      }

      @Override
      public boolean stopBroadcasting() {
        return stopBroadcasting;
      }
    };
  }

  @Test
  public void shouldRemoveConfirmedTransactionsFromAllQueuesOnBlockAdded() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1, transaction2));
    tracker.addToPeerAnnouncementsSendQueue(ethPeer1, List.of(transaction1, transaction3));
    tracker.receivedAnnouncements(ethPeer2, TransactionAnnouncements.create(List.of(transaction1)));

    final Block block =
        generator.block(BlockDataGenerator.BlockOptions.create().addTransaction(transaction1));
    tracker.onBlockAdded(BlockAddedEvent.createForHeadAdvancement(block, List.of(), List.of()));

    // transaction1 removed from full-tx send queue
    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).containsOnly(transaction2);
    // transaction1 removed from announcements send queue
    assertThat(claimAllAnnouncementsToSend(tracker, ethPeer1)).containsOnly(transaction3);
    // transaction1 removed from peer2's announcement request queue
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer2, 10, 100_000L)).isEmpty();
    // transaction1 recorded as recently confirmed
    assertThat(tracker.alreadySeenTransaction(transaction1.getHash())).isTrue();
    // unconfirmed transactions not affected
    assertThat(tracker.alreadySeenTransaction(transaction2.getHash())).isFalse();
  }

  @Test
  public void shouldNotRemoveTransactionFromSendQueuesWhenStopBroadcastingIsFalse() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1));
    tracker.addToPeerAnnouncementsSendQueue(ethPeer1, List.of(transaction1));

    // stopBroadcasting=false (e.g. RECONCILED): queues must not be cleared
    tracker.onTransactionDropped(transaction1, createRemovalReason(false, false));

    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).containsOnly(transaction1);
    assertThat(claimAllAnnouncementsToSend(tracker, ethPeer1)).containsOnly(transaction1);
  }

  @Test
  public void shouldRemoveTransactionFromSendQueuesWhenStopBroadcastingIsTrue() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1));
    tracker.addToPeerAnnouncementsSendQueue(ethPeer1, List.of(transaction1));

    tracker.onTransactionDropped(transaction1, createRemovalReason(false, true));

    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).isEmpty();
    assertThat(claimAllAnnouncementsToSend(tracker, ethPeer1)).isEmpty();
  }

  @Test
  public void claimAnnouncementsToRequestFromPeer_shouldLimitByCumulativeSize() {
    // MAX_SIZE check is at the START of each iteration, using the size accumulated so far.
    // With 3 announcements of 600KB and maxSize=1MB:
    //   iter 1: cumulative=0 < 1MB  → claim ann1 → cumulative=600KB
    //   iter 2: cumulative=600KB < 1MB → claim ann2 → cumulative=1200KB
    //   iter 3: cumulative=1200KB ≥ 1MB → exit
    // So the first call returns [ann1, ann2]; ann3 stays queued.
    final long annSize = 600_000L;
    final long maxSize = 1_000_000L;

    final TransactionAnnouncement ann1 =
        TransactionAnnouncements.create(transaction1.getHash(), transaction1.getType(), annSize);
    final TransactionAnnouncement ann2 =
        TransactionAnnouncements.create(transaction2.getHash(), transaction2.getType(), annSize);
    final TransactionAnnouncement ann3 =
        TransactionAnnouncements.create(transaction3.getHash(), transaction3.getType(), annSize);

    tracker.receivedAnnouncements(ethPeer1, List.of(ann1, ann2, ann3));

    final List<TransactionAnnouncement> firstBatch =
        tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 10, maxSize);
    assertThat(firstBatch).containsExactly(ann1, ann2);

    // ann3 is still in the queue; a second claim should return it
    final List<TransactionAnnouncement> secondBatch =
        tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 10, maxSize);
    assertThat(secondBatch).containsExactly(ann3);
  }

  @Test
  public void receivedAnnouncements_shouldReturnOnlyFreshAnnouncements() {
    // Pre-mark transaction1 as seen via a full-transaction receive
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));

    final var fresh =
        tracker.receivedAnnouncements(
            ethPeer1,
            TransactionAnnouncements.create(List.of(transaction1, transaction2, transaction3)));

    // transaction1 already seen — excluded from the fresh list
    assertThat(fresh)
        .extracting(TransactionAnnouncement::hash)
        .containsExactlyInAnyOrder(transaction2.getHash(), transaction3.getHash());

    // Only fresh ones are enqueued for retrieval
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 10, Long.MAX_VALUE))
        .extracting(TransactionAnnouncement::hash)
        .containsExactlyInAnyOrder(transaction2.getHash(), transaction3.getHash());
  }

  @Test
  public void markTransactionsAsSeen_shouldRemoveFromAllPeersRequestQueues() {
    // Both peers have transaction1 in their request queues
    tracker.receivedAnnouncements(
        ethPeer1, TransactionAnnouncements.create(List.of(transaction1, transaction2)));
    tracker.receivedAnnouncements(
        ethPeer2, TransactionAnnouncements.create(List.of(transaction1, transaction3)));

    // Mark transaction1 as seen (e.g. received as a full tx from ethPeer1)
    tracker.markTransactionsAsSeen(ethPeer1, List.of(transaction1.getHash()));

    // transaction1 must be removed from BOTH peers' request queues
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 10, Long.MAX_VALUE))
        .extracting(TransactionAnnouncement::hash)
        .containsOnly(transaction2.getHash())
        .doesNotContain(transaction1.getHash());
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer2, 10, Long.MAX_VALUE))
        .extracting(TransactionAnnouncement::hash)
        .containsOnly(transaction3.getHash())
        .doesNotContain(transaction1.getHash());
  }

  @Test
  public void shouldRemoveConfirmedTransactionsFromAllQueuesOnChainReorg() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1, transaction2));
    tracker.receivedAnnouncements(ethPeer2, TransactionAnnouncements.create(List.of(transaction1)));

    final Block block =
        generator.block(BlockDataGenerator.BlockOptions.create().addTransaction(transaction1));
    tracker.onBlockAdded(
        BlockAddedEvent.createForChainReorg(
            block,
            List.of(transaction1),
            List.of(),
            List.of(),
            List.of(),
            block.getHeader().getParentHash()));

    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).containsOnly(transaction2);
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer2, 10, Long.MAX_VALUE)).isEmpty();
    assertThat(tracker.alreadySeenTransaction(transaction1.getHash())).isTrue();
  }

  @Test
  public void shouldIgnoreForkBlockEvents() {
    tracker.addToPeerSendQueue(ethPeer1, List.of(transaction1));
    tracker.receivedAnnouncements(ethPeer1, TransactionAnnouncements.create(List.of(transaction2)));

    final Block block =
        generator.block(BlockDataGenerator.BlockOptions.create().addTransaction(transaction1));
    tracker.onBlockAdded(BlockAddedEvent.createForFork(block));

    // FORK events must not remove anything
    assertThat(claimAllTransactionsToSend(tracker, ethPeer1)).containsOnly(transaction1);
    assertThat(tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 10, Long.MAX_VALUE))
        .isNotEmpty();
    assertThat(tracker.alreadySeenTransaction(transaction1.getHash())).isFalse();
  }

  @Test
  public void claimAnnouncementsToRequestFromPeer_shouldLimitByMaxHashes() {
    final List<Transaction> transactions = new ArrayList<>(generator.transactions(5));
    tracker.receivedAnnouncements(ethPeer1, TransactionAnnouncements.create(transactions));

    // Claim at most 3 at a time
    final List<TransactionAnnouncement> firstBatch =
        tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 3, Long.MAX_VALUE);
    assertThat(firstBatch).hasSize(3);

    // The remaining 2 are still queued (not in-progress)
    final List<TransactionAnnouncement> secondBatch =
        tracker.claimAnnouncementsToRequestFromPeer(ethPeer1, 3, Long.MAX_VALUE);
    assertThat(secondBatch).hasSize(2);

    // All 5 unique hashes are covered across both batches
    assertThat(
            Stream.concat(firstBatch.stream(), secondBatch.stream())
                .map(TransactionAnnouncement::hash))
        .containsExactlyInAnyOrderElementsOf(
            transactions.stream().map(Transaction::getHash).toList());
  }

  @Test
  public void receivedAnnouncements_shouldAcceptBatchLargerThanQueueCap() {
    final int queueCap = 4;
    final PeerTransactionTracker smallQueueTracker =
        new PeerTransactionTracker(
            ImmutableTransactionPoolConfiguration.builder()
                .unstable(
                    ImmutableTransactionPoolConfiguration.Unstable.builder()
                        .maxSendQueueSizePerPeer(queueCap)
                        .build())
                .build(),
            ethPeers,
            ethScheduler);
    smallQueueTracker.onPeerConnected(ethPeer1);

    final List<Transaction> transactions = new ArrayList<>(generator.transactions(queueCap * 2));

    smallQueueTracker.receivedAnnouncements(
        ethPeer1, TransactionAnnouncements.create(transactions));

    final List<TransactionAnnouncement> claimed =
        smallQueueTracker.claimAnnouncementsToRequestFromPeer(
            ethPeer1, queueCap * 2, Long.MAX_VALUE);
    assertThat(claimed).hasSize(queueCap);
  }

  @Test
  public void shouldReserveProofGasUpToThePeersBudget() {
    assertThat(tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD - 1))
        .isTrue();
    assertThat(tracker.reserveProofGas(ethPeer1, 2)).isFalse();
    assertThat(tracker.reserveProofGas(ethPeer1, 1)).isTrue();
    assertThat(tracker.reserveProofGas(ethPeer1, 1)).isFalse();
    // another peer has a budget of its own
    assertThat(tracker.reserveProofGas(ethPeer2, PeerTransactionTracker.PROOF_GAS_PER_HEAD))
        .isTrue();
  }

  @Test
  public void shouldReserveReleasedProofGasAgain() {
    tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD);

    tracker.releaseProofGas(ethPeer1, 10);

    assertThat(tracker.reserveProofGas(ethPeer1, 11)).isFalse();
    assertThat(tracker.reserveProofGas(ethPeer1, 10)).isTrue();
  }

  @Test
  public void shouldRefillProofGasBudgetsOnANewHead() {
    tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD);

    tracker.onBlockAdded(BlockAddedEvent.createForFork(generator.block()));
    assertThat(tracker.reserveProofGas(ethPeer1, 1)).isFalse();

    tracker.onBlockAdded(
        BlockAddedEvent.createForHeadAdvancement(generator.block(), List.of(), List.of()));
    assertThat(tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD))
        .isTrue();
  }

  @Test
  public void shouldForgetTheProofGasOfADisconnectedPeer() {
    tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD);

    when(ethPeers.streamAllConnectedPeers()).thenReturn(Stream.of(ethPeer2));
    tracker.onDisconnect(ethPeer1);

    assertThat(tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD))
        .isTrue();
  }

  @Test
  public void shouldForgetProofGasOnReset() {
    tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD);

    tracker.reset();

    assertThat(tracker.reserveProofGas(ethPeer1, PeerTransactionTracker.PROOF_GAS_PER_HEAD))
        .isTrue();
  }

  private List<Transaction> claimAllAnnouncementsToSend(
      final PeerTransactionTracker tracker, final EthPeer peer) {
    final List<Transaction> result = new ArrayList<>();
    Transaction tx;
    while ((tx = tracker.claimAnnouncementToSendToPeer(peer)) != null) {
      result.add(tx);
    }
    return result;
  }

  private List<Transaction> claimAllTransactionsToSend(
      final PeerTransactionTracker tracker, final EthPeer peer) {
    final List<Transaction> result = new ArrayList<>();
    Transaction tx;
    while ((tx = tracker.claimTransactionToSendToPeer(peer)) != null) {
      result.add(tx);
    }
    return result;
  }

  private EthPeer mockPeer() {
    final EthPeer peer = mock(EthPeer.class);
    final ChainState chainState = new ChainState();
    chainState.updateHeightEstimate(0);
    chainState.statusReceived(Hash.EMPTY, Difficulty.of(0));
    when(peer.chainState()).thenReturn(chainState);
    when(peer.getReputation()).thenReturn(new PeerReputation());
    PeerConnection connection = mock(PeerConnection.class);
    when(peer.getConnection()).thenReturn(connection);
    return peer;
  }
}
