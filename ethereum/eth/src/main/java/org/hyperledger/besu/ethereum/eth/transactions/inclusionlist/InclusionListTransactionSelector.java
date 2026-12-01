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

import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default implementation of {@link InclusionListTransactionSelector} that selects transactions for
 * inclusion lists per EIP-7805. Transactions are prioritized by effective gas price (highest
 * first), time in pool (older first for ties), and nonce sequentiality per sender is enforced.
 *
 * <p>Besides the byte limit, the selection fits the VERIFY budgets of the FOCIL-and-Frames engine
 * API: an EIP-8141 frame transaction consumes its signature validation gas plus the execution
 * limits of its VERIFY frames, at most {@code MAX_VERIFY_GAS_PER_TX} per transaction and {@code
 * MAX_VERIFY_GAS_PER_IL} for the whole list. Other transaction types consume no VERIFY gas.
 */
public class InclusionListTransactionSelector {

  private static final Logger LOG = LoggerFactory.getLogger(InclusionListTransactionSelector.class);
  public static final int MAX_BYTES_PER_INCLUSION_LIST =
      InclusionListLimits.MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST;

  public List<PendingTransaction> selectTransactions(
      final List<List<PendingTransaction>> pendingTransactionsBySender, final int maxBytes) {

    final List<PendingTransaction> selected = new ArrayList<>();

    int totalBytes = 0;
    long totalVerifyGas = 0;
    boolean maxSizeReached = false;

    goToNextSender:
    for (List<PendingTransaction> senderPendingTransactions : pendingTransactionsBySender) {
      for (PendingTransaction pendingTransaction : senderPendingTransactions) {
        // EIP-7805: an inclusion list should not carry blobs. An EIP-8141 frame transaction
        // without blobs is a blob-capable type carrying none, so test the blobs, not the type.
        if (pendingTransaction.getTransaction().getBlobCount() > 0) {
          continue goToNextSender;
        }

        final long txVerifyGas = verifyGas(pendingTransaction.getTransaction());
        if (txVerifyGas > InclusionListLimits.MAX_VERIFY_GAS_PER_TX
            || totalVerifyGas + txVerifyGas > InclusionListLimits.MAX_VERIFY_GAS_PER_IL) {
          LOG.atDebug()
              .setMessage(
                  "Prioritized tx {} does not fit the inclusion list VERIFY budgets: {} gas, {} already used")
              .addArgument(pendingTransaction::toTraceLog)
              .addArgument(txVerifyGas)
              .addArgument(totalVerifyGas)
              .log();
          // the sender's later transactions need this one first
          continue goToNextSender;
        }

        final int txSize = pendingTransaction.getTransaction().getSizeForAnnouncement();

        // TODO: this can be optimized checking if the remaining space could fit a smaller tx
        if (totalBytes + txSize > maxBytes) {
          LOG.info(
              "Prioritized tx {}, which encoded size is {} bytes does not fit in the inclusion list already containing {} bytes",
              pendingTransaction.toTraceLog(),
              txSize,
              totalBytes);

          maxSizeReached = true;
          break;
        }

        selected.add(pendingTransaction);
        totalBytes += txSize;
        totalVerifyGas += txVerifyGas;

        LOG.info(
            "Prioritized tx {}, which encoded size is {} bytes added to the inclusion list which new total size is {} bytes",
            pendingTransaction.toTraceLog(),
            txSize,
            totalBytes);
      }

      if (maxSizeReached) {
        break;
      }
    }

    LOG.atInfo()
        .setMessage("IL selector: selected {} transactions ({} bytes) from {} candidates")
        .addArgument(selected.size())
        .addArgument(totalBytes)
        .addArgument(
            () -> pendingTransactionsBySender.stream().map(List::size).reduce(0, Integer::sum))
        .log();

    return selected;
  }

  /**
   * The VERIFY gas an EIP-8141 frame transaction consumes from the inclusion list budgets: its
   * signature validation gas plus the execution limits of its VERIFY frames, which form its
   * validation prefix. Other transaction types consume none.
   */
  private static long verifyGas(final Transaction transaction) {
    return transaction
        .getFrames()
        .map(
            frames ->
                frames.stream()
                        .filter(frame -> frame.mode() == Frame.MODE_VERIFY)
                        .mapToLong(Frame::executionGasLimit)
                        .sum()
                    + FrameTransactionGas.SECP256K1_SIGNATURE_GAS)
        .orElse(0L);
  }
}
