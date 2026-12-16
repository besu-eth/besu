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
package org.hyperledger.besu.ethereum.blockcreation.txselection;

import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransactionSelectionResults {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionSelectionResults.class);
  private static final long NO_ANCESTOR_RECORDED = Long.MAX_VALUE;

  private final List<Transaction> selectedTransactions = Lists.newArrayList();
  private final Map<TransactionType, List<Transaction>> transactionsByType =
      new EnumMap<>(TransactionType.class);
  private final List<TransactionReceipt> receipts = Lists.newArrayList();

  /**
   * Access to this field needs to be guarded, since it is possible to read it while another
   * processing thread is writing, when the selection time is over.
   */
  private final Map<Transaction, TransactionSelectionResult> notSelectedTransactions =
      new ConcurrentHashMap<>();

  // EIP-7778: Track two separate cumulative gas values
  // cumulativeExecutionGasUsed: For block gas limit enforcement (uses protocol-specific strategy)
  // cumulativeReceiptGasUsed: For receipt cumulativeGasUsed field (always post-refund)
  private long cumulativeExecutionGasUsed = 0;
  private long cumulativeReceiptGasUsed = 0;
  // EIP-8037: Track cumulative state gas used for multidimensional gas metering
  private long cumulativeStateGasUsed = 0;

  // Sum of per-tx evaluation time for txs that were actually included in the block.
  // Accumulated on commit so it excludes invalid, rejected, and timeout-killed txs.
  private long selectedTxsEvaluationTimeNanos = 0;

  private long oldestAccessedAncestor = NO_ANCESTOR_RECORDED;

  void updateSelected(
      final Transaction transaction,
      final TransactionReceipt receipt,
      final long blockGasUsed,
      final long receiptGasUsed,
      final long stateGasUsed,
      final long evaluationTimeNanos) {
    selectedTransactions.add(transaction);
    transactionsByType
        .computeIfAbsent(transaction.getType(), type -> new ArrayList<>())
        .add(transaction);
    receipts.add(receipt);
    cumulativeExecutionGasUsed += blockGasUsed;
    cumulativeReceiptGasUsed += receiptGasUsed;
    cumulativeStateGasUsed += stateGasUsed;
    selectedTxsEvaluationTimeNanos += evaluationTimeNanos;
    LOG.atTrace()
        .setMessage(
            "New selected transaction {}, total transactions {}, cumulative block gas {}, cumulative receipt gas {}, cumulative selection time {}ms")
        .addArgument(transaction::toTraceLog)
        .addArgument(selectedTransactions::size)
        .addArgument(cumulativeExecutionGasUsed)
        .addArgument(cumulativeReceiptGasUsed)
        .addArgument(() -> TimeUnit.NANOSECONDS.toMillis(selectedTxsEvaluationTimeNanos))
        .log();
  }

  void updateOldestAccessedAncestor(final long blockNumber) {
    oldestAccessedAncestor = Math.min(oldestAccessedAncestor, blockNumber);
  }

  public void updateNotSelected(
      final Transaction transaction, final TransactionSelectionResult res) {
    notSelectedTransactions.put(transaction, res);
  }

  /**
   * Number of the oldest ancestor a selected transaction accessed: the oldest one whose hash it
   * read with {@code BLOCKHASH}, or the parent.
   *
   * @return the block number, or empty if no ancestor number was recorded
   */
  public OptionalLong getOldestAccessedAncestor() {
    return oldestAccessedAncestor == NO_ANCESTOR_RECORDED
        ? OptionalLong.empty()
        : OptionalLong.of(oldestAccessedAncestor);
  }

  public List<Transaction> getSelectedTransactions() {
    return selectedTransactions;
  }

  public List<Transaction> getTransactionsByType(final TransactionType type) {
    return transactionsByType.getOrDefault(type, List.of());
  }

  public List<TransactionReceipt> getReceipts() {
    return receipts;
  }

  public long getCumulativeExecutionGasUsed() {
    return cumulativeExecutionGasUsed;
  }

  public long getCumulativeReceiptGasUsed() {
    return cumulativeReceiptGasUsed;
  }

  public long getCumulativeStateGasUsed() {
    return cumulativeStateGasUsed;
  }

  public long getSelectedTxsEvaluationTimeNanos() {
    return selectedTxsEvaluationTimeNanos;
  }

  public Map<Transaction, TransactionSelectionResult> getNotSelectedTransactions() {
    return Map.copyOf(notSelectedTransactions);
  }

  public void logSelectionStats() {
    if (LOG.isDebugEnabled()) {
      final var notSelectedTxs = getNotSelectedTransactions();
      final Map<TransactionSelectionResult, Long> notSelectedStats =
          notSelectedTxs.values().stream()
              .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

      LOG.debug(
          "Selection stats: Totals[Evaluated={}, Selected={}, NotSelected={}, Discarded={}]; Detailed[{}]",
          selectedTransactions.size() + notSelectedTxs.size(),
          selectedTransactions.size(),
          notSelectedTxs.size(),
          notSelectedStats.entrySet().stream()
              .filter(e -> e.getKey().discard())
              .map(Map.Entry::getValue)
              .mapToInt(Long::intValue)
              .sum(),
          notSelectedStats.entrySet().stream()
              .map(e -> e.getKey().toString() + "=" + e.getValue())
              .sorted()
              .collect(Collectors.joining(", ")));
    }
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    TransactionSelectionResults that = (TransactionSelectionResults) o;
    return cumulativeExecutionGasUsed == that.cumulativeExecutionGasUsed
        && cumulativeReceiptGasUsed == that.cumulativeReceiptGasUsed
        && cumulativeStateGasUsed == that.cumulativeStateGasUsed
        && selectedTransactions.equals(that.selectedTransactions)
        && notSelectedTransactions.equals(that.notSelectedTransactions)
        && receipts.equals(that.receipts);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        selectedTransactions,
        notSelectedTransactions,
        receipts,
        cumulativeExecutionGasUsed,
        cumulativeReceiptGasUsed,
        cumulativeStateGasUsed);
  }

  public String toTraceLog() {
    return "cumulativeExecutionGasUsed="
        + cumulativeExecutionGasUsed
        + ", cumulativeReceiptGasUsed="
        + cumulativeReceiptGasUsed
        + ", cumulativeStateGasUsed="
        + cumulativeStateGasUsed
        + ", selectedTransactions="
        + selectedTransactions.stream()
            .map(Transaction::getHash)
            .map(hash -> hash.getBytes().toHexString())
            .collect(Collectors.joining(", "))
        + ", notSelectedTransactions="
        + notSelectedTransactions.entrySet().stream()
            .collect(
                Collectors.groupingBy(
                    Map.Entry::getValue,
                    Collectors.mapping(e -> e.getKey().getHash(), Collectors.toList())))
            .entrySet()
            .stream()
            .map(e -> e.getKey() + ":" + e.getValue())
            .collect(Collectors.joining(", "));
  }
}
