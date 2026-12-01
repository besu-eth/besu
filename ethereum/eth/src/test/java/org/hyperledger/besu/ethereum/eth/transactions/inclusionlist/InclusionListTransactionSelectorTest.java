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
package org.hyperledger.besu.ethereum.eth.transactions.inclusionlist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.eth.transactions.inclusionlist.InclusionListTransactionSelector.MAX_BYTES_PER_INCLUSION_LIST;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameSignature;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class InclusionListTransactionSelectorTest {

  private static final KeyPair KEY_PAIR = SignatureAlgorithmFactory.getInstance().generateKeyPair();
  private static final Address SENDER = Address.fromHexString("0x1234");

  private final InclusionListTransactionSelector selector = new InclusionListTransactionSelector();

  @Test
  void selectsUpToTheByteLimit() {
    final PendingTransaction tx1 = pending(legacyTransaction(0));
    final PendingTransaction tx2 = pending(legacyTransaction(1));

    final List<PendingTransaction> selected =
        selector.selectTransactions(
            List.of(List.of(tx1, tx2)),
            tx1.getTransaction().getSizeForAnnouncement()
                + tx2.getTransaction().getSizeForAnnouncement()
                - 1);

    assertThat(selected).containsExactly(tx1);
  }

  @Test
  void skipsBlobTransactions() {
    final PendingTransaction legacy = pending(legacyTransaction(0));

    final List<PendingTransaction> selected =
        selector.selectTransactions(
            List.of(List.of(pending(blobTransaction())), List.of(legacy)),
            MAX_BYTES_PER_INCLUSION_LIST);

    assertThat(selected).containsExactly(legacy);
  }

  @Test
  void skipsAFrameTransactionOverThePerTransactionVerifyBudget() {
    final PendingTransaction overBudget =
        pending(frameTransaction(InclusionListLimits.MAX_VERIFY_GAS_PER_TX));
    final PendingTransaction withinBudget = pending(frameTransaction(5_000L));

    final List<PendingTransaction> selected =
        selector.selectTransactions(
            List.of(List.of(overBudget), List.of(withinBudget)), MAX_BYTES_PER_INCLUSION_LIST);

    // the signature validation gas pushes the first one over the budget
    assertThat(selected).containsExactly(withinBudget);
  }

  @Test
  void fitsFrameTransactionsInTheListVerifyBudget() {
    // each consumes most of the per-transaction budget, so only four fit the list budget
    final long verifyGas = InclusionListLimits.MAX_VERIFY_GAS_PER_TX - 10_000L;
    final List<PendingTransaction> transactions =
        List.of(
            pending(frameTransaction(verifyGas)),
            pending(frameTransaction(verifyGas)),
            pending(frameTransaction(verifyGas)),
            pending(frameTransaction(verifyGas)),
            pending(frameTransaction(verifyGas)));

    final List<PendingTransaction> selected =
        selector.selectTransactions(
            transactions.stream().map(List::of).toList(), MAX_BYTES_PER_INCLUSION_LIST);

    assertThat(selected).containsExactlyElementsOf(transactions.subList(0, 4));
  }

  @Test
  void verifyBudgetsDoNotLimitOtherTransactionTypes() {
    final List<PendingTransaction> transactions =
        List.of(
            pending(legacyTransaction(0)), pending(legacyTransaction(1)),
            pending(legacyTransaction(2)), pending(legacyTransaction(3)),
            pending(legacyTransaction(4)), pending(legacyTransaction(5)));

    final List<PendingTransaction> selected =
        selector.selectTransactions(List.of(transactions), MAX_BYTES_PER_INCLUSION_LIST);

    assertThat(selected).containsExactlyElementsOf(transactions);
  }

  private static PendingTransaction pending(final Transaction transaction) {
    return PendingTransaction.newPendingTransaction(transaction, false, false, (byte) 0);
  }

  private static Transaction legacyTransaction(final long nonce) {
    return new TransactionTestFixture()
        .to(Optional.of(Address.ZERO))
        .type(TransactionType.FRONTIER)
        .chainId(Optional.of(BigInteger.valueOf(42)))
        .nonce(nonce)
        .gasPrice(Wei.of(100))
        .gasLimit(21_000)
        .createTransaction(KEY_PAIR);
  }

  private static Transaction blobTransaction() {
    return new TransactionTestFixture()
        .to(Optional.of(Address.ZERO))
        .type(TransactionType.BLOB)
        .chainId(Optional.of(BigInteger.valueOf(42)))
        .maxFeePerGas(Optional.of(Wei.of(100)))
        .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
        .maxFeePerBlobGas(Optional.of(Wei.of(1)))
        .versionedHashes(Optional.of(List.of(new VersionedHash((byte) 1, Hash.hash(Bytes.of(1))))))
        .createTransaction(KEY_PAIR);
  }

  /** A frame transaction whose only VERIFY frame has the given execution gas limit. */
  private static Transaction frameTransaction(final long verifyExecutionGasLimit) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.valueOf(42))
        .sender(SENDER)
        .nonce(0)
        .maxPriorityFeePerGas(Wei.of(1))
        .maxFee(Wei.of(1_000_000))
        .frames(
            List.of(
                new Frame(
                    Frame.MODE_VERIFY,
                    0,
                    Optional.empty(),
                    verifyExecutionGasLimit,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY),
                new Frame(
                    Frame.MODE_DEFAULT,
                    0,
                    Optional.of(Address.ZERO),
                    21_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)))
        .frameSignatures(
            List.of(
                new FrameSignature(
                    FrameSignature.SCHEME_SECP256K1,
                    SENDER.getBytes(),
                    Bytes.EMPTY,
                    Bytes.repeat((byte) 0x01, 65))))
        .build();
  }
}
