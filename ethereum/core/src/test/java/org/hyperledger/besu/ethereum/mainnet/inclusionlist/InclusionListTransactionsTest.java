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
package org.hyperledger.besu.ethereum.mainnet.inclusionlist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.crypto.Hash.keccak256;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class InclusionListTransactionsTest {

  private static final KeyPair KEY_PAIR = SignatureAlgorithmFactory.getInstance().generateKeyPair();

  private final Transaction tx1 = new TransactionTestFixture().nonce(0).createTransaction(KEY_PAIR);
  private final Transaction tx2 = new TransactionTestFixture().nonce(1).createTransaction(KEY_PAIR);

  @Test
  void transactionsAreDeduplicatedAndSortedByHash() {
    final InclusionListTransactions inclusionList =
        new InclusionListTransactions(List.of(tx2, tx1, tx2));

    assertThat(inclusionList.getTransactions())
        .extracting(Transaction::getHash)
        .containsExactlyElementsOf(
            List.of(tx1.getHash(), tx2.getHash()).stream()
                .sorted((h1, h2) -> h1.getBytes().compareTo(h2.getBytes()))
                .toList());
  }

  @Test
  void checksumIsTheHashOfThePerPositionHashesOfTheSortedTransactionHashes() {
    final InclusionListTransactions inclusionList =
        new InclusionListTransactions(List.of(tx1, tx2));

    final List<Bytes> sortedHashes =
        inclusionList.getTransactions().stream().map(tx -> tx.getHash().getBytes()).toList();
    assertThat(inclusionList.getChecksum())
        .isEqualTo(keccak256(keccak256(Bytes.concatenate(sortedHashes))));
  }

  @Test
  void checksumDependsOnThePositionOfTheTransactions() {
    assertThat(
            new InclusionListTransactions(List.of(List.of(tx1), List.of(tx2)), List.of())
                .getChecksum())
        .isNotEqualTo(
            new InclusionListTransactions(List.of(List.of(tx2), List.of(tx1)), List.of())
                .getChecksum())
        .isNotEqualTo(new InclusionListTransactions(List.of(tx1, tx2)).getChecksum());
  }

  @Test
  void checksumDoesNotDependOnTheOrderOfTheTransactions() {
    assertThat(new InclusionListTransactions(List.of(tx1, tx2)))
        .isEqualTo(new InclusionListTransactions(List.of(tx2, tx1)));
  }

  @Test
  void checksumDependsOnTheTransactions() {
    assertThat(new InclusionListTransactions(List.of(tx1)).getChecksum())
        .isNotEqualTo(new InclusionListTransactions(List.of(tx2)).getChecksum())
        .isNotEqualTo(InclusionListTransactions.EMPTY.getChecksum());
  }

  @Test
  void keepsTransactionsThatDifferOnlyInTheirAccessList() {
    final Transaction tx =
        new TransactionTestFixture().type(TransactionType.EIP1559).createTransaction(KEY_PAIR);
    final Transaction txWithAccessList =
        Transaction.builder()
            .copiedFrom(tx)
            .accessList(List.of(new AccessListEntry(Address.ZERO, List.of())))
            .sender(null)
            .build();
    // Transaction.equals ignores the access list, but they are different transactions
    assertThat(txWithAccessList).isEqualTo(tx);

    final InclusionListTransactions inclusionList =
        new InclusionListTransactions(List.of(tx, txWithAccessList));

    assertThat(inclusionList.getTransactions())
        .extracting(Transaction::getHash)
        .containsExactlyInAnyOrder(tx.getHash(), txWithAccessList.getHash());
    assertThat(inclusionList.getChecksum())
        .isNotEqualTo(new InclusionListTransactions(List.of(tx)).getChecksum());
  }

  @Test
  void emptyInclusionList() {
    assertThat(InclusionListTransactions.EMPTY.isEmpty()).isTrue();
    assertThat(InclusionListTransactions.EMPTY.getTransactions()).isEmpty();
    assertThat(new InclusionListTransactions(List.of())).isEqualTo(InclusionListTransactions.EMPTY);
  }

  @Test
  void checksumDependsOnTheOmissionClaims() {
    final InclusionListTransactions withoutClaims = new InclusionListTransactions(List.of(tx1));
    final InclusionListTransactions withClaim =
        new InclusionListTransactions(List.of(tx1), List.of(new OmissionClaim(tx1.getHash(), 0)));
    final InclusionListTransactions withOtherClaim =
        new InclusionListTransactions(List.of(tx1), List.of(new OmissionClaim(tx1.getHash(), 1)));

    assertThat(withClaim.getChecksum())
        .isNotEqualTo(withoutClaims.getChecksum())
        .isNotEqualTo(withOtherClaim.getChecksum());
  }

  @Test
  void checksumDoesNotDependOnTheOrderOfTheOmissionClaims() {
    final OmissionClaim claim1 = new OmissionClaim(tx1.getHash(), 1);
    final OmissionClaim claim2 = new OmissionClaim(tx2.getHash(), 2);

    assertThat(
            new InclusionListTransactions(List.of(tx1, tx2), List.of(claim1, claim2)).getChecksum())
        .isEqualTo(
            new InclusionListTransactions(List.of(tx1, tx2), List.of(claim2, claim1))
                .getChecksum());
  }

  @Test
  void omissionIsEvaluatedAtTheIndexOfTheClaimOfItsTransaction() {
    final InclusionListTransactions inclusionLists =
        new InclusionListTransactions(List.of(tx1), List.of(new OmissionClaim(tx1.getHash(), 2)));

    assertThat(inclusionLists.evaluationIndexOf(tx1.getHash(), 10)).isEqualTo(2);
  }

  @Test
  void claimsOfATransactionHashThatAppearsInSeveralClaimsAreIgnored() {
    final InclusionListTransactions inclusionLists =
        new InclusionListTransactions(
            List.of(tx1),
            List.of(new OmissionClaim(tx1.getHash(), 2), new OmissionClaim(tx1.getHash(), 4)));

    // without a remaining claim, the omission is evaluated at the end of the payload
    assertThat(inclusionLists.evaluationIndexOf(tx1.getHash(), 10)).isEqualTo(10);
  }

  @Test
  void omissionWithoutAClaimIsEvaluatedAtTheEndOfThePayload() {
    assertThat(new InclusionListTransactions(List.of(tx1)).evaluationIndexOf(tx1.getHash(), 7))
        .isEqualTo(7);
  }

  @Test
  void claimedEvaluationIndexIsBoundedByTheEndOfThePayload() {
    assertThat(
            new InclusionListTransactions(
                    List.of(tx1), List.of(new OmissionClaim(tx1.getHash(), 12)))
                .evaluationIndexOf(tx1.getHash(), 7))
        .isEqualTo(7);
    // the index is an unsigned 64-bit quantity: a value over Long.MAX_VALUE is still over the end
    assertThat(
            new InclusionListTransactions(
                    List.of(tx1), List.of(new OmissionClaim(tx1.getHash(), -1L)))
                .evaluationIndexOf(tx1.getHash(), 7))
        .isEqualTo(7);
  }

  @Test
  void notIncludedInDropsTheTransactionsOfTheBlock() {
    final Transaction ilTx = new TransactionTestFixture().nonce(0).createTransaction(KEY_PAIR);
    final Transaction otherIlTx = new TransactionTestFixture().nonce(1).createTransaction(KEY_PAIR);
    final Transaction otherBlockTx =
        new TransactionTestFixture().nonce(2).createTransaction(KEY_PAIR);

    assertThat(
            new InclusionListTransactions(List.of(ilTx, otherIlTx))
                .notIncludedIn(List.of(otherBlockTx, ilTx)))
        .containsExactly(otherIlTx);
  }

  @Test
  void notIncludedInKeepsATransactionThatDiffersFromABlockTransactionOnlyInItsAccessList() {
    final Transaction blockTx =
        new TransactionTestFixture().type(TransactionType.EIP1559).createTransaction(KEY_PAIR);
    // same signature, so it recovers a different sender
    final Transaction ilTxWithAccessList =
        Transaction.builder()
            .copiedFrom(blockTx)
            .accessList(List.of(new AccessListEntry(Address.ZERO, List.of())))
            .sender(null)
            .build();
    // Transaction.equals ignores the access list, but the bytes differ
    assertThat(ilTxWithAccessList).isEqualTo(blockTx);
    assertThat(ilTxWithAccessList.getHash()).isNotEqualTo(blockTx.getHash());

    assertThat(
            new InclusionListTransactions(List.of(ilTxWithAccessList))
                .notIncludedIn(List.of(blockTx)))
        .containsExactly(ilTxWithAccessList);
  }

  @Test
  void notIncludedInStopsLookingOnceAllTheTransactionsAreFound() {
    final Transaction ilTx = new TransactionTestFixture().nonce(0).createTransaction(KEY_PAIR);
    final Transaction notLookedAt = mock(Transaction.class);

    assertThat(
            new InclusionListTransactions(List.of(ilTx)).notIncludedIn(List.of(ilTx, notLookedAt)))
        .isEmpty();
    verify(notLookedAt, never()).getHash();
  }

  @Test
  void nothingIsNotIncludedForAnEmptyInclusionList() {
    final Transaction blockTx = mock(Transaction.class);

    assertThat(InclusionListTransactions.EMPTY.notIncludedIn(List.of(blockTx))).isEmpty();
    verifyNoInteractions(blockTx);
  }
}
