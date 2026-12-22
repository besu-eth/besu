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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.eth.transactions.ProofGasBudget.PEER_GAS;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.LeanSphincsVerifier;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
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
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class FrameClaimCheckTest {

  private static final Address SENDER =
      Address.fromHexString("0x00000000000000000000000000000000000f4a3e");
  private static final Bytes PEER_ID = Bytes.of(1);
  private static final ValidationResult<TransactionInvalidReason> REJECTED =
      ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW);
  private static final ValidationResult<TransactionInvalidReason> FAILED_VERIFICATION =
      ValidationResult.invalid(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  private static final long SECP256K1_GAS = Secp256k1ProtocolVerifier.GAS_COST;
  private static final PrecompileContractRegistry ACCEPTING_VERIFIERS =
      ProofFrames.acceptingVerifiers();

  private final BlockDataGenerator generator = new BlockDataGenerator();
  private final PeerTransactionTracker tracker =
      new PeerTransactionTracker(
          TransactionPoolConfiguration.DEFAULT,
          mock(EthPeers.class),
          new DeterministicEthScheduler());
  private final ProofGasBudget budget = new ProofGasBudget(25, Set::of);
  private final List<List<Transaction>> handedToPool = new ArrayList<>();
  private EthPeer peer;
  private FrameClaimCheck frameClaimCheck;

  @BeforeEach
  void setUp() {
    peer = peerWithId(PEER_ID);
    frameClaimCheck = new FrameClaimCheck(tracker, budget);
  }

  @Test
  void handsTransactionsWithoutFramesOverWithoutReservingGas() {
    final List<Transaction> transactions =
        List.of(generator.transaction(), generator.transaction());

    assertThat(frameClaimCheck.admit(peer, transactions, pool(Map.of()))).isTrue();

    assertThat(handedToPool).containsExactly(transactions);
    assertGasLeft(PEER_GAS);
  }

  @Test
  void handsSeenFrameTransactionsOverWithoutReservingGas() {
    final Transaction frameTransaction = secp256k1Transaction(0);
    final EthPeer otherPeer = peerWithId(Bytes.of(2));
    tracker.onPeerConnected(otherPeer);
    tracker.markTransactionsAsSeen(otherPeer, List.of(frameTransaction.getPayloadHash()));
    budget.reserve(PEER_ID, Hash.ZERO, PEER_GAS);

    frameClaimCheck.admit(peer, List.of(frameTransaction), pool(Map.of()));

    assertThat(handedToPool).containsExactly(List.of(frameTransaction));
  }

  @Test
  void reportsAFalseClaimAndChargesItsProofs() {
    final Transaction added = verified(secp256k1Transaction(0));
    final Transaction falseClaim = secp256k1Transaction(1);
    final Transaction unverified = leanSphincsTransaction(2);

    assertThat(
            frameClaimCheck.admit(
                peer,
                List.of(added, falseClaim, unverified),
                pool(
                    Map.of(
                        added.getPayloadHash(), ValidationResult.valid(),
                        falseClaim.getPayloadHash(), FAILED_VERIFICATION,
                        unverified.getPayloadHash(), REJECTED))))
        .isFalse();

    assertGasLeft(PEER_GAS - SECP256K1_GAS);
  }

  @Test
  void doesNotTakeAVerifyFrameThatFailsOnStateForAFalseClaim() {
    final Transaction frameTransaction = verified(secp256k1Transaction(0));

    assertThat(
            frameClaimCheck.admit(
                peer,
                List.of(frameTransaction),
                pool(Map.of(frameTransaction.getPayloadHash(), FAILED_VERIFICATION))))
        .isTrue();

    assertGasLeft(PEER_GAS - SECP256K1_GAS);
  }

  @Test
  void dropsFrameTransactionsOverTheBudgetOfThePeersNodeIdUnverified() {
    budget.reserve(PEER_ID, Hash.ZERO, PEER_GAS - SECP256K1_GAS + 1);
    final EthPeer reconnected = peerWithId(PEER_ID);
    final Transaction legacy = generator.transaction();

    assertThat(
            frameClaimCheck.admit(
                reconnected, List.of(legacy, secp256k1Transaction(0)), pool(Map.of())))
        .isTrue();

    assertThat(handedToPool).containsExactly(List.of(legacy));
  }

  @Test
  void verifiesOneCopyOfATransactionInAMessage() {
    final Transaction frameTransaction = secp256k1Transaction(0);

    frameClaimCheck.admit(
        peer,
        List.of(frameTransaction, frameTransaction),
        pool(Map.of(frameTransaction.getPayloadHash(), ValidationResult.valid())));

    assertThat(handedToPool).containsExactly(List.of(frameTransaction));
  }

  @Test
  void chargesTheProofsThatHeldInTransactionsThePoolDidNotAdd() {
    final Transaction added = verified(secp256k1Transaction(0));
    final Transaction rejectedHeld = verified(secp256k1Transaction(1));
    final Transaction rejectedUnverified = secp256k1Transaction(2);
    final Transaction withoutResult = verified(secp256k1Transaction(3));

    frameClaimCheck.admit(
        peer,
        List.of(added, rejectedHeld, rejectedUnverified, withoutResult),
        pool(
            Map.of(
                added.getPayloadHash(), ValidationResult.valid(),
                rejectedHeld.getPayloadHash(), REJECTED,
                rejectedUnverified.getPayloadHash(), REJECTED)));

    assertGasLeft(PEER_GAS - 2 * SECP256K1_GAS);
  }

  @Test
  void givesBackTheGasOfAPeerThatDisconnectsBeforeThePoolAdd() {
    final Transaction frameTransaction = secp256k1Transaction(0);
    when(peer.isDisconnected()).thenReturn(true);

    frameClaimCheck.admit(
        peer,
        List.of(frameTransaction),
        admitted ->
            pool(Map.of()).apply(List.copyOf(tracker.receivedTransactions(peer, admitted))));

    assertThat(handedToPool).containsExactly(List.of());
    assertGasLeft(PEER_GAS);
  }

  @Test
  void verifiesAVariantWhileAnotherWithTheSameTransactionHashIsInFlight() {
    final Transaction transaction = secp256k1Transaction(0);
    final Transaction falseVariant =
        ProofFrames.withProof(transaction, 0, Bytes.repeat((byte) 1, 65));
    assertThat(falseVariant.getHash()).isEqualTo(transaction.getHash());

    // Reserved by payload hash: by transaction hash the second would be dropped as in flight.
    assertThat(
            frameClaimCheck.admit(
                peer,
                List.of(falseVariant, transaction),
                pool(
                    Map.of(
                        falseVariant.getPayloadHash(),
                        FAILED_VERIFICATION,
                        transaction.getPayloadHash(),
                        ValidationResult.valid()))))
        .isFalse();

    assertThat(handedToPool).containsExactly(List.of(falseVariant, transaction));
    assertGasLeft(PEER_GAS - SECP256K1_GAS);
  }

  @Test
  void settlesTheReservationsWhenThePoolThrows() {
    final Transaction frameTransaction = verified(secp256k1Transaction(0));

    assertThatThrownBy(
            () ->
                frameClaimCheck.admit(
                    peer,
                    List.of(frameTransaction),
                    transactions -> {
                      throw new IllegalStateException("simulated pool error");
                    }))
        .isInstanceOf(IllegalStateException.class);

    assertGasLeft(PEER_GAS - SECP256K1_GAS);
    assertThat(budget.reserve(Bytes.of(2), frameTransaction.getPayloadHash(), SECP256K1_GAS))
        .isTrue();
  }

  @Test
  void throttlesAPeerResendingRejectedTransactionsWithValidProofsUntilTheNextHead() {
    final long proofGas = 4 * LeanSphincsProtocolVerifier.GAS_COST;

    int verified = 0;
    for (int nonce = 0; nonce < 100; nonce++) {
      final Transaction transaction = verified(leanSphincsTransaction(nonce));
      frameClaimCheck.admit(
          peer, List.of(transaction), pool(Map.of(transaction.getPayloadHash(), REJECTED)));
      verified += handedToPool.getLast().size();
    }

    assertThat(verified).isEqualTo((int) (PEER_GAS / proofGas));

    budget.onBlockAdded(
        BlockAddedEvent.createForHeadAdvancement(generator.block(), List.of(), List.of()));
    frameClaimCheck.admit(peer, List.of(leanSphincsTransaction(100)), pool(Map.of()));
    assertThat(handedToPool.getLast()).hasSize(1);
  }

  // Records what the pool gets and answers with these results.
  private Function<List<Transaction>, Map<Hash, ValidationResult<TransactionInvalidReason>>> pool(
      final Map<Hash, ValidationResult<TransactionInvalidReason>> results) {
    return transactions -> {
      handedToPool.add(transactions);
      return results;
    };
  }

  // Leaves the memo the pool sets once every claim of the transaction holds.
  private static Transaction verified(final Transaction transaction) {
    assertThat(transaction.verifyProofs(ACCEPTING_VERIFIERS)).isEmpty();
    return transaction;
  }

  private void assertGasLeft(final long gas) {
    assertThat(budget.reserve(PEER_ID, Hash.ZERO, gas + 1)).isFalse();
    assertThat(budget.reserve(PEER_ID, Hash.ZERO, gas)).isTrue();
  }

  private static EthPeer peerWithId(final Bytes id) {
    final EthPeer peer = mock(EthPeer.class);
    lenient().when(peer.getId()).thenReturn(id);
    return peer;
  }

  private static Transaction secp256k1Transaction(final long nonce) {
    return frameTransaction(nonce, List.of(ProofFrames.secp256k1(SENDER)));
  }

  /** Four leanSPHINCS proofs, the most that fit in the validation prefix's gas. */
  private static Transaction leanSphincsTransaction(final long nonce) {
    final List<Frame> proofs = new ArrayList<>();
    for (int key = 1; key <= 4; key++) {
      proofs.add(
          ProofFrames.leanSphincs(Bytes.repeat((byte) key, LeanSphincsVerifier.PUBLIC_KEY_SIZE)));
    }
    return frameTransaction(nonce, proofs);
  }

  /** The proofs are unsigned: each test sets whether the pool found their claims to hold. */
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
