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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor;

import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.tracing.TraceFrame;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.List;
import java.util.Optional;

public class TransactionTrace {

  private final Transaction transaction;
  private final TransactionProcessingResult result;
  private final List<TraceFrame> traceFrames;
  private final Optional<Block> block;
  private final int transactionIndex;
  private final WorldUpdater transactionUpdater;

  public TransactionTrace(final Optional<Block> block) {
    this.transaction = null;
    this.result = null;
    this.traceFrames = null;
    this.block = block;
    this.transactionIndex = -1;
    this.transactionUpdater = null;
  }

  public TransactionTrace(
      final Transaction transaction,
      final TransactionProcessingResult result,
      final List<TraceFrame> traceFrames) {
    this.transaction = transaction;
    this.result = result;
    this.traceFrames = traceFrames;
    this.block = Optional.empty();
    this.transactionIndex = -1;
    this.transactionUpdater = null;
  }

  public TransactionTrace(
      final Transaction transaction,
      final TransactionProcessingResult result,
      final List<TraceFrame> traceFrames,
      final Optional<Block> block,
      final int transactionIndex) {
    this(transaction, result, traceFrames, block, transactionIndex, null);
  }

  /**
   * A transaction trace that also carries the world updater the transaction was processed on.
   *
   * @param transaction the traced transaction
   * @param result the processing result
   * @param traceFrames the recorded trace frames
   * @param block the block the transaction is in
   * @param transactionIndex the index of the transaction in the block
   * @param transactionUpdater the updater the transaction was processed on, whose parent holds the
   *     state before the transaction
   */
  public TransactionTrace(
      final Transaction transaction,
      final TransactionProcessingResult result,
      final List<TraceFrame> traceFrames,
      final Optional<Block> block,
      final int transactionIndex,
      final WorldUpdater transactionUpdater) {
    this.transaction = transaction;
    this.result = result;
    this.traceFrames = traceFrames;
    this.block = block;
    this.transactionIndex = transactionIndex;
    this.transactionUpdater = transactionUpdater;
  }

  public TransactionTrace(final Transaction transaction, final Optional<Block> block) {
    this.transaction = transaction;
    this.result = null;
    this.traceFrames = null;
    this.block = block;
    this.transactionIndex = -1;
    this.transactionUpdater = null;
  }

  public Transaction getTransaction() {
    return transaction;
  }

  public long getGas() {
    return transaction.getGasLimit() - result.getGasRemaining();
  }

  public long getGasLimit() {
    return transaction.getGasLimit();
  }

  public TransactionProcessingResult getResult() {
    return result;
  }

  public List<TraceFrame> getTraceFrames() {
    return traceFrames;
  }

  public Optional<Block> getBlock() {
    return block;
  }

  /**
   * Ordinal position of the transaction in {@link #getBlock()}; {@code -1} when unknown.
   *
   * @return the transaction index
   */
  public int getTransactionIndex() {
    return transactionIndex;
  }

  /**
   * The world updater the transaction was processed on, when the trace was built by replaying it.
   * Its parent holds the state before the transaction, so it gives the state diff even when no
   * trace frame was recorded.
   *
   * @return the transaction-scope world updater, or empty when unknown
   */
  public Optional<WorldUpdater> getTransactionUpdater() {
    return Optional.ofNullable(transactionUpdater);
  }
}
