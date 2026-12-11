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
package org.hyperledger.besu.ethereum.core;

import org.hyperledger.besu.datatypes.LogsBloomFilter;

import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

public class SyncTransactionReceipt {

  private final Bytes rlpBytes;
  private final boolean isFormattedForRootCalculation;
  private final Optional<Bytes> frameTrieValue;
  private Bytes transactionTypeCode;
  private Bytes statusOrStateRoot;
  private Bytes cumulativeGasUsed;
  private LogsBloomFilter bloomFilter;
  private List<List<Bytes>> logs;

  public SyncTransactionReceipt(final Bytes rlpBytes) {
    this.rlpBytes = rlpBytes;
    isFormattedForRootCalculation = true;
    frameTrieValue = Optional.empty();
  }

  /**
   * An EIP-8141 frame transaction receipt, whose receipts trie value is not its encoding.
   *
   * @param rlpBytes the receipt's EIP-2718 encoding, {@code 0x06 || serialize(receipt)}
   * @param frameTrieValue its receipts trie value, {@code 0x06 || hash_tree_root(receipt)}
   */
  public SyncTransactionReceipt(final Bytes rlpBytes, final Bytes frameTrieValue) {
    this.rlpBytes = rlpBytes;
    isFormattedForRootCalculation = false;
    this.frameTrieValue = Optional.of(frameTrieValue);
  }

  public SyncTransactionReceipt(
      final Bytes rlpBytes,
      final Bytes transactionTypeCode,
      final Bytes statusOrStateRoot,
      final Bytes cumulativeGasUsed,
      final LogsBloomFilter bloomFilter,
      final List<List<Bytes>> logs) {
    this.rlpBytes = rlpBytes;
    isFormattedForRootCalculation = false;
    frameTrieValue = Optional.empty();
    this.transactionTypeCode = transactionTypeCode;
    this.statusOrStateRoot = statusOrStateRoot;
    this.cumulativeGasUsed = cumulativeGasUsed;
    this.bloomFilter = bloomFilter;
    this.logs = logs;
  }

  public Bytes getRlpBytes() {
    return rlpBytes;
  }

  public boolean isFormattedForRootCalculation() {
    return isFormattedForRootCalculation;
  }

  /**
   * The receipts trie value of an EIP-8141 frame transaction receipt.
   *
   * @return the trie value of a frame transaction receipt, or empty for any other receipt
   */
  public Optional<Bytes> getFrameTrieValue() {
    return frameTrieValue;
  }

  public Bytes getTransactionTypeCode() {
    return transactionTypeCode;
  }

  public Bytes getStatusOrStateRoot() {
    return statusOrStateRoot;
  }

  public Bytes getCumulativeGasUsed() {
    return cumulativeGasUsed;
  }

  public LogsBloomFilter getBloomFilter() {
    return bloomFilter;
  }

  public List<List<Bytes>> getLogs() {
    return logs;
  }

  /**
   * Clears all variables except rlpBytes and a frame receipt's trie value to allow garbage
   * collection immediately instead of after the receipt has been fully processed
   */
  public void clearSubVariables() {
    transactionTypeCode = null;
    statusOrStateRoot = null;
    cumulativeGasUsed = null;
    bloomFilter = null;
    logs = null;
  }
}
