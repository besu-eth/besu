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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * JSON-RPC representation of an EIP-8141 frame receipt. {@code gasUsed} is {@code executionGasUsed
 * + stateGasUsed}. {@code outcome} follows the draft execution-apis FrameReceipt schema.
 */
@JsonPropertyOrder({"status", "outcome", "gasUsed", "executionGasUsed", "stateGasUsed", "logs"})
public record FrameReceiptResult(
    @JsonProperty("status") String status,
    @JsonProperty("outcome") String outcome,
    @JsonProperty("gasUsed") String gasUsed,
    @JsonProperty("executionGasUsed") String executionGasUsed,
    @JsonProperty("stateGasUsed") String stateGasUsed,
    @JsonProperty("logs") List<TransactionReceiptLogResult> logs) {

  /** Outcome when the frame succeeded and its effects survived. */
  public static final String OUTCOME_SUCCEEDED = "succeeded";

  /** Outcome when the frame succeeded but an atomic-batch failure rolled its effects back. */
  public static final String OUTCOME_ROLLED_BACK = "rolledBack";

  /** Outcome when the frame failed. */
  public static final String OUTCOME_FAILED = "failed";

  /** Outcome when the frame was skipped after an atomic-batch failure. */
  public static final String OUTCOME_SKIPPED = "skipped";

  /**
   * Maps a stored frame status to the execution-apis outcome, using the transaction's frames to
   * detect atomic-batch rollback of a successful frame.
   *
   * @param frameIndex the index of this frame in the transaction
   * @param frames the transaction frames (for atomic-batch membership), or empty when unknown
   * @param receipts the stored frame receipts in frame order
   * @return the outcome string
   */
  public static String outcome(
      final int frameIndex, final List<Frame> frames, final List<FrameReceipt> receipts) {
    final int status = receipts.get(frameIndex).status();
    if (status == FrameReceipt.STATUS_FAILURE) {
      return OUTCOME_FAILED;
    }
    if (status == FrameReceipt.STATUS_SKIPPED) {
      return OUTCOME_SKIPPED;
    }
    if (status == FrameReceipt.STATUS_SUCCESS
        && !frames.isEmpty()
        && wasRolledBack(frameIndex, frames, receipts)) {
      return OUTCOME_ROLLED_BACK;
    }
    return OUTCOME_SUCCEEDED;
  }

  private static boolean wasRolledBack(
      final int frameIndex, final List<Frame> frames, final List<FrameReceipt> receipts) {
    for (int failedIndex = frameIndex; failedIndex < receipts.size(); failedIndex++) {
      if (receipts.get(failedIndex).status() != FrameReceipt.STATUS_FAILURE) {
        continue;
      }
      if (inCurrentBatch(frames, frameIndex, failedIndex)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether frame {@code j} belongs to the atomic batch that ends at {@code failedIndex}, matching
   * {@code FrameTransactionProcessor.jInCurrentBatch}.
   */
  private static boolean inCurrentBatch(
      final List<Frame> frames, final int j, final int failedIndex) {
    if (j > failedIndex || failedIndex >= frames.size()) {
      return false;
    }
    int start = failedIndex;
    while (start > 0 && frames.get(start - 1).isAtomicBatch()) {
      start--;
    }
    return j >= start && j <= failedIndex;
  }
}
