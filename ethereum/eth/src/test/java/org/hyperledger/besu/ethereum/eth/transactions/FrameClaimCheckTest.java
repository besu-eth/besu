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
import static org.hyperledger.besu.ethereum.eth.transactions.PeerTransactionTracker.PROOF_GAS_PER_HEAD;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BlockAddedEvent;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.precompile.LeanSphincsProtocolVerifier;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class FrameClaimCheckTest {

  private static final Address SENDER =
      Address.fromHexString("0x00000000000000000000000000000000000f4a3e");
  private static final ValidationResult<TransactionInvalidReason> REJECTED =
      ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW);

  @Mock private TransactionPool transactionPool;
  private final EthPeer peer = mock(EthPeer.class);
  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final PeerTransactionTracker tracker =
      new PeerTransactionTracker(
          TransactionPoolConfiguration.DEFAULT,
          mock(EthPeers.class),
          new DeterministicEthScheduler());
  private FrameClaimCheck frameClaimCheck;

  @BeforeEach
  void setUp() {
    frameClaimCheck = new FrameClaimCheck(transactionPool, tracker);
  }

  @Test
  void transactionsWithoutFramesAreAdmittedWithoutAskingThePool() {
    final List<Transaction> transactions =
        List.of(generator.transaction(), generator.transaction());

    final FrameClaimCheck.Outcome outcome = frameClaimCheck.check(peer, transactions);

    assertThat(outcome.hasFalseClaim()).isFalse();
    assertThat(outcome.admitted()).isEqualTo(transactions);
    assertThat(outcome.reserved()).isEmpty();
    verifyNoInteractions(transactionPool);
  }

  @Test
  void seenFrameTransactionsAreAdmittedUnverified() {
    final Transaction frameTransaction = secp256k1Transaction(0);
    final EthPeer otherPeer = mock(EthPeer.class);
    tracker.onPeerConnected(otherPeer);
    tracker.markTransactionsAsSeen(otherPeer, List.of(frameTransaction.getHash()));

    final FrameClaimCheck.Outcome outcome = frameClaimCheck.check(peer, List.of(frameTransaction));

    assertThat(outcome.admitted()).containsExactly(frameTransaction);
    assertThat(outcome.reserved()).isEmpty();
    verifyNoInteractions(transactionPool);
  }

  @Test
  void reportsAFalseClaimOfAnUnseenFrameTransaction() {
    final Transaction legacy = generator.transaction();
    final Transaction frameTransaction = secp256k1Transaction(0);
    when(transactionPool.hasFalseClaim(List.of(frameTransaction))).thenReturn(true);

    final FrameClaimCheck.Outcome outcome =
        frameClaimCheck.check(peer, List.of(legacy, frameTransaction));

    assertThat(outcome.hasFalseClaim()).isTrue();
    assertThat(outcome.reserved()).containsExactly(frameTransaction);
  }

  @Test
  void dropsFrameTransactionsOverThePeersBudgetUnverified() {
    tracker.reserveProofGas(peer, PROOF_GAS_PER_HEAD - Secp256k1ProtocolVerifier.GAS_COST + 1);
    final Transaction legacy = generator.transaction();

    final FrameClaimCheck.Outcome outcome =
        frameClaimCheck.check(peer, List.of(legacy, secp256k1Transaction(0)));

    assertThat(outcome.hasFalseClaim()).isFalse();
    assertThat(outcome.admitted()).containsExactly(legacy);
    assertThat(outcome.reserved()).isEmpty();
    verifyNoInteractions(transactionPool);
  }

  @Test
  void settleKeepsOnlyTheVerifiedProofsOfRejectedTransactionsCharged() {
    final Transaction added = secp256k1Transaction(0);
    final Transaction rejectedVerified = secp256k1Transaction(1);
    final Transaction rejectedUnverified = secp256k1Transaction(2);
    final Transaction notAdded = secp256k1Transaction(3);
    when(transactionPool.verifiedProofGas(rejectedVerified))
        .thenReturn(Secp256k1ProtocolVerifier.GAS_COST);
    when(transactionPool.verifiedProofGas(rejectedUnverified)).thenReturn(0L);
    final FrameClaimCheck.Outcome outcome =
        frameClaimCheck.check(peer, List.of(added, rejectedVerified, rejectedUnverified, notAdded));

    frameClaimCheck.settle(
        peer,
        outcome,
        Map.of(
            added.getHash(), ValidationResult.valid(),
            rejectedVerified.getHash(), REJECTED,
            rejectedUnverified.getHash(), REJECTED));

    final long left = PROOF_GAS_PER_HEAD - Secp256k1ProtocolVerifier.GAS_COST;
    assertThat(tracker.reserveProofGas(peer, left + 1)).isFalse();
    assertThat(tracker.reserveProofGas(peer, left)).isTrue();
  }

  @Test
  void aPeerResendingRejectedTransactionsWithValidProofsIsThrottledUntilTheNextHead() {
    final long proofGas = 4 * LeanSphincsProtocolVerifier.GAS_COST;
    when(transactionPool.verifiedProofGas(any()))
        .thenAnswer(invocation -> FrameTransactionPoolPolicy.proofGas(invocation.getArgument(0)));

    int verified = 0;
    for (int nonce = 0; nonce < 100; nonce++) {
      final Transaction transaction = leanSphincsTransaction(nonce);
      final FrameClaimCheck.Outcome outcome = frameClaimCheck.check(peer, List.of(transaction));
      verified += outcome.reserved().size();
      frameClaimCheck.settle(peer, outcome, Map.of(transaction.getHash(), REJECTED));
    }

    assertThat(verified).isEqualTo((int) (PROOF_GAS_PER_HEAD / proofGas));
    verify(transactionPool, times(verified)).hasFalseClaim(any());

    tracker.onBlockAdded(
        BlockAddedEvent.createForHeadAdvancement(generator.block(), List.of(), List.of()));
    assertThat(frameClaimCheck.check(peer, List.of(leanSphincsTransaction(100))).reserved())
        .hasSize(1);
  }

  private static Transaction secp256k1Transaction(final long nonce) {
    return frameTransaction(nonce, List.of(ProofFrames.secp256k1(SENDER)));
  }

  /** Four leanSPHINCS proofs, the most that fit in the validation prefix's gas. */
  private static Transaction leanSphincsTransaction(final long nonce) {
    final List<Frame> proofs = new ArrayList<>();
    for (int key = 1; key <= 4; key++) {
      proofs.add(ProofFrames.leanSphincs(Bytes.of(key)));
    }
    return frameTransaction(nonce, proofs);
  }

  /** The proofs are unsigned: the mocked pool judges their claims. */
  private static Transaction frameTransaction(final long nonce, final List<Frame> proofs) {
    final List<Frame> frames = new ArrayList<>(proofs);
    frames.add(
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            5_000L,
            0L,
            Wei.ZERO,
            Bytes.EMPTY));
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .sender(SENDER)
        .nonce(nonce)
        .maxPriorityFeePerGas(Wei.of(1))
        .maxFee(Wei.of(2))
        .frames(frames)
        .build();
  }
}
