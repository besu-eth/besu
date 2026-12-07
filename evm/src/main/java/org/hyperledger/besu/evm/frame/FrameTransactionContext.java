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
package org.hyperledger.besu.evm.frame;

import org.hyperledger.besu.collections.undo.UndoScalar;
import org.hyperledger.besu.collections.undo.UndoTable;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import com.google.common.base.Suppliers;
import com.google.common.collect.TreeBasedTable;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * Transaction-scoped context of an EIP-8141 frame transaction, shared by all EVM call frames of
 * every frame of the transaction via {@link TxValues}.
 *
 * <p>The immutable inputs describe the transaction; the mutable approval context (payer, sender
 * approval), the per-frame state-gas receipts and the outstanding SSTORE charge owners are
 * journaled with the same global undo clock as the rest of {@link TxValues} so they roll back at
 * exactly the same boundaries as the state changes that produced them.
 */
public class FrameTransactionContext {

  /** DEFAULT frame mode: execute with ENTRY_POINT as caller. */
  public static final int MODE_DEFAULT = 0;

  /** VERIFY frame mode: execute statically as transaction validation. */
  public static final int MODE_VERIFY = 1;

  /** SENDER frame mode: execute with the transaction sender as caller. */
  public static final int MODE_SENDER = 2;

  /** PROOF frame mode: prove a claim with the verifier at the target, in the pure context. */
  public static final int MODE_PROOF = 3;

  /**
   * EIP-7906 ASSERT frame mode: assert the transaction's outcome. ASSERT frames execute statically
   * as a trailing suffix of the frames, and a failing one reverts the execution body.
   */
  public static final int MODE_ASSERT = 4;

  /** Approval scope bit for payment. */
  public static final int APPROVE_PAYMENT = 0x1;

  /** Approval scope bit for sender execution. */
  public static final int APPROVE_EXECUTION = 0x2;

  /** Mask of the valid approval scope bits. */
  public static final int APPROVE_SCOPE_MASK = 0x3;

  /** Flag bit marking a frame as atomically batched with its successor. */
  public static final int ATOMIC_BATCH_FLAG = 0x4;

  /** Frame receipt status: failure. */
  public static final int STATUS_FAILURE = 0;

  /** Frame receipt status: success. */
  public static final int STATUS_SUCCESS = 1;

  /** Frame receipt status: skipped because an atomic batch or an ASSERT frame failed. */
  public static final int STATUS_SKIPPED = 2;

  /** The EIP-8141 ENTRY_POINT caller address of DEFAULT and VERIFY frames. */
  public static final Address ENTRY_POINT = Address.fromHexString("0xaa");

  /**
   * Immutable description of one frame, with the target already resolved against the sender.
   *
   * @param mode the frame mode ({@link #MODE_DEFAULT}, {@link #MODE_VERIFY}, {@link #MODE_SENDER},
   *     {@link #MODE_PROOF} or {@link #MODE_ASSERT})
   * @param flags the frame flags
   * @param resolvedTarget the target address, already defaulted to the sender when absent
   * @param executionGasLimit the frame execution gas budget
   * @param stateGasLimit the frame state gas budget
   * @param value the wei transferred by a SENDER frame
   * @param data the frame calldata
   */
  public record FrameInfo(
      int mode,
      int flags,
      Address resolvedTarget,
      long executionGasLimit,
      long stateGasLimit,
      Wei value,
      Bytes data) {

    /**
     * Whether this is a proof frame.
     *
     * @return true in {@link #MODE_PROOF}
     */
    public boolean isProof() {
      return mode == MODE_PROOF;
    }
  }

  /**
   * A claim a proof frame proves, as HASCLAIM compares it: whole 32-byte words, with a zero msg
   * already resolved to the signature hash.
   *
   * @param verifier the verifier address, left-padded to 32 bytes
   * @param key the key
   * @param msg the message
   */
  private record Claim(Bytes32 verifier, Bytes32 key, Bytes32 msg) {}

  private final List<FrameInfo> frames;
  // The claims of the proof frames, built once: every claim of a valid transaction holds.
  private final Set<Claim> claims;
  private final Address sender;
  private final Bytes32 signatureHash;
  private final long nonce;
  private final List<UInt256> nonceKeys;
  private final long legacyNonce;
  private final Wei maxPriorityFeePerGas;
  private final Wei maxFee;
  private final Wei maxCost;

  private int currentFrameIndex = 0;

  // Frame receipt fields that are final once the frame completes.
  private final int[] frameStatuses;
  private final long[] frameExecutionGasUsed;

  // Frame receipt state gas stays live until the transaction ends: refills by later frames lower
  // it and rollbacks restore it, so it is journaled.
  private final List<UndoScalar<Long>> frameStateGasUsed;

  private final UndoScalar<Address> payer;
  private final UndoScalar<Boolean> senderApproved;

  // The frame that owns the outstanding SSTORE state charge per (address, slot). EIP-8037 refill
  // reattribution needs the owner so a cross-frame refill reduces the right receipt.
  private final UndoTable<Address, Bytes32, Integer> slotChargeOwners;

  // EIP-7906: what the assertion operations of the ASSERT frames read. Installed once, before the
  // first ASSERT frame, and not journaled: nothing an ASSERT frame does can change the diff.
  private Supplier<TransactionDiff> transactionDiff;

  /**
   * Creates the context.
   *
   * @param frames the transaction frames with resolved targets
   * @param sender the transaction sender
   * @param signatureHash the canonical transaction signature hash
   * @param nonce the transaction nonce sequence (EIP-8250 {@code nonce_seq})
   * @param nonceKeys the EIP-8250 nonce keys the transaction selects
   * @param legacyNonce the sender's account nonce before any frame executed
   * @param maxPriorityFeePerGas the max priority fee per gas
   * @param maxFee the total fee budget, in wei
   * @param maxCost the maximum wei cost collected from the payer at approval
   */
  public FrameTransactionContext(
      final List<FrameInfo> frames,
      final Address sender,
      final Bytes32 signatureHash,
      final long nonce,
      final List<UInt256> nonceKeys,
      final long legacyNonce,
      final Wei maxPriorityFeePerGas,
      final Wei maxFee,
      final Wei maxCost) {
    this.frames = frames;
    this.claims = new HashSet<>();
    for (final FrameInfo frame : frames) {
      if (frame.isProof()) {
        final Bytes32 msg = Bytes32.wrap(frame.data().slice(Bytes32.SIZE, Bytes32.SIZE));
        claims.add(
            new Claim(
                Bytes32.leftPad(frame.resolvedTarget().getBytes()),
                Bytes32.wrap(frame.data().slice(0, Bytes32.SIZE)),
                msg.isZero() ? signatureHash : msg));
      }
    }
    this.sender = sender;
    this.signatureHash = signatureHash;
    this.nonce = nonce;
    this.nonceKeys = nonceKeys;
    this.legacyNonce = legacyNonce;
    this.maxPriorityFeePerGas = maxPriorityFeePerGas;
    this.maxFee = maxFee;
    this.maxCost = maxCost;
    this.frameStatuses = new int[frames.size()];
    this.frameExecutionGasUsed = new long[frames.size()];
    this.frameStateGasUsed = new java.util.ArrayList<>(frames.size());
    for (int i = 0; i < frames.size(); i++) {
      this.frameStateGasUsed.add(new UndoScalar<>(0L));
    }
    this.payer = new UndoScalar<>(null);
    this.senderApproved = new UndoScalar<>(Boolean.FALSE);
    this.slotChargeOwners = UndoTable.of(TreeBasedTable.create());
  }

  /**
   * Rolls the journaled context back to the given global undo mark.
   *
   * @param mark the mark to roll back to
   */
  void undoChanges(final long mark) {
    payer.undo(mark);
    senderApproved.undo(mark);
    slotChargeOwners.undo(mark);
    for (final UndoScalar<Long> stateGas : frameStateGasUsed) {
      stateGas.undo(mark);
    }
  }

  /**
   * The transaction frames.
   *
   * @return the frames
   */
  public List<FrameInfo> frames() {
    return frames;
  }

  /**
   * Whether a proof frame proves the claim, as HASCLAIM tests it.
   *
   * @param verifier the verifier address, left-padded to 32 bytes
   * @param key the key
   * @param msg the message the verifier checked
   * @return true if some proof frame proves the claim
   */
  public boolean hasClaim(final Bytes32 verifier, final Bytes32 key, final Bytes32 msg) {
    return claims.contains(new Claim(verifier, key, msg));
  }

  /**
   * Whether frame data introspection may read a frame's data from the current frame: no frame reads
   * a proof frame's data, and a proof frame reads none.
   *
   * @param frameIndex the frame to read, already checked to be in range
   * @return true if the read is allowed; false if it must halt
   */
  public boolean canReadFrameData(final int frameIndex) {
    return !currentFrame().isProof() && !frames.get(frameIndex).isProof();
  }

  /**
   * Whether the currently executing frame is a proof frame, which runs in the pure context.
   *
   * @return true while a proof frame executes
   */
  public boolean isCurrentFrameProof() {
    return currentFrameIndex >= 0
        && currentFrameIndex < frames.size()
        && frames.get(currentFrameIndex).isProof();
  }

  /**
   * The transaction sender.
   *
   * @return the sender
   */
  public Address sender() {
    return sender;
  }

  /**
   * The canonical signature hash.
   *
   * @return the signature hash
   */
  public Bytes32 signatureHash() {
    return signatureHash;
  }

  /**
   * The transaction nonce sequence, shared by every selected nonce key.
   *
   * @return the nonce sequence
   */
  public long nonce() {
    return nonce;
  }

  /**
   * The EIP-8250 nonce keys the transaction selects.
   *
   * @return the nonce keys
   */
  public List<UInt256> nonceKeys() {
    return nonceKeys;
  }

  /**
   * The sender's account nonce in the transaction's pre-state, observed before any frame executed.
   *
   * @return the legacy nonce
   */
  public long legacyNonce() {
    return legacyNonce;
  }

  /**
   * The max priority fee per gas.
   *
   * @return the max priority fee per gas
   */
  public Wei maxPriorityFeePerGas() {
    return maxPriorityFeePerGas;
  }

  /**
   * The total fee budget: the most the transaction pays, in wei, for all of its execution, state
   * and blob gas.
   *
   * @return the max fee in wei
   */
  public Wei maxFee() {
    return maxFee;
  }

  /**
   * The maximum cost collected from the payer at approval.
   *
   * @return the max cost in wei
   */
  public Wei maxCost() {
    return maxCost;
  }

  /**
   * The index of the currently executing frame.
   *
   * @return the current frame index
   */
  public int currentFrameIndex() {
    return currentFrameIndex;
  }

  /**
   * Moves execution to the given frame.
   *
   * @param frameIndex the frame about to execute
   */
  public void setCurrentFrameIndex(final int frameIndex) {
    this.currentFrameIndex = frameIndex;
  }

  /**
   * The currently executing frame.
   *
   * @return the current frame info
   */
  public FrameInfo currentFrame() {
    return frames.get(currentFrameIndex);
  }

  /**
   * Whether the currently executing frame is an EIP-7906 ASSERT frame. This holds at every call
   * depth of the frame, and is false once the frame loop has moved past the last frame.
   *
   * @return true while an ASSERT frame executes
   */
  public boolean isCurrentFrameAssert() {
    return currentFrameIndex >= 0
        && currentFrameIndex < frames.size()
        && frames.get(currentFrameIndex).mode() == MODE_ASSERT;
  }

  /**
   * Installs what the EIP-7906 assertion operations read. The processor calls this once, before the
   * first ASSERT frame runs; the diff cannot change across the ASSERT suffix, so it is computed on
   * the first read and then reused.
   *
   * @param diff computes the transaction diff
   */
  public void installTransactionDiff(final Supplier<TransactionDiff> diff) {
    this.transactionDiff = Suppliers.memoize(diff::get);
  }

  /**
   * The transaction diff, computed on the first call.
   *
   * @return the diff, or empty when no ASSERT frame has started
   */
  public Optional<TransactionDiff> transactionDiff() {
    return transactionDiff == null ? Optional.empty() : Optional.of(transactionDiff.get());
  }

  /**
   * The recorded status of a completed frame.
   *
   * @param frameIndex the frame index
   * @return the status (0 failure, 1 success, 2 skipped)
   */
  public int frameStatus(final int frameIndex) {
    return frameStatuses[frameIndex];
  }

  /**
   * The recorded execution gas of a completed frame. Immutable once recorded.
   *
   * @param frameIndex the frame index
   * @return the execution gas used
   */
  public long frameExecutionGasUsed(final int frameIndex) {
    return frameExecutionGasUsed[frameIndex];
  }

  /**
   * The live attributed state gas of a frame's receipt.
   *
   * @param frameIndex the frame index
   * @return the state gas currently attributed to the frame
   */
  public long frameStateGasUsed(final int frameIndex) {
    return frameStateGasUsed.get(frameIndex).get();
  }

  /**
   * Records a completed frame's receipt.
   *
   * @param frameIndex the frame index
   * @param status the frame status
   * @param executionGasUsed the execution gas used
   * @param stateGasUsed the state gas attributed at frame exit
   */
  public void recordFrameCompletion(
      final int frameIndex,
      final int status,
      final long executionGasUsed,
      final long stateGasUsed) {
    frameStatuses[frameIndex] = status;
    frameExecutionGasUsed[frameIndex] = executionGasUsed;
    frameStateGasUsed.get(frameIndex).set(stateGasUsed);
  }

  /**
   * Marks a frame as skipped by a failed atomic batch or a failed ASSERT frame.
   *
   * @param frameIndex the frame index
   */
  public void recordFrameSkipped(final int frameIndex) {
    frameStatuses[frameIndex] = STATUS_SKIPPED;
    frameExecutionGasUsed[frameIndex] = 0L;
    frameStateGasUsed.get(frameIndex).set(0L);
  }

  /**
   * The payer, when approved.
   *
   * @return the payer or null
   */
  public Address payer() {
    return payer.get();
  }

  /**
   * Sets the payer.
   *
   * @param payerAddress the account paying the transaction fees
   */
  public void setPayer(final Address payerAddress) {
    payer.set(payerAddress);
  }

  /**
   * Whether sender execution has been approved.
   *
   * @return true once APPROVE_EXECUTION succeeded
   */
  public boolean senderApproved() {
    return senderApproved.get();
  }

  /** Marks sender execution as approved. */
  public void approveSender() {
    senderApproved.set(Boolean.TRUE);
  }

  /**
   * Records the current frame as owner of the outstanding SSTORE state charge for a slot.
   *
   * @param address the account address
   * @param slotKey the storage slot
   */
  public void recordSlotCharge(final Address address, final Bytes32 slotKey) {
    slotChargeOwners.put(address, slotKey, currentFrameIndex);
  }

  /**
   * Removes and returns the owner of the outstanding SSTORE charge for a slot.
   *
   * @param address the account address
   * @param slotKey the storage slot
   * @return the owning frame index, or null when no charge is outstanding
   */
  public Integer removeSlotCharge(final Address address, final Bytes32 slotKey) {
    return slotChargeOwners.remove(address, slotKey);
  }

  /**
   * Reattributes a cross-frame state-gas refill: reduces the owning frame's receipt without
   * crediting any spendable pool.
   *
   * @param ownerFrameIndex the frame that paid the outstanding charge
   * @param amount the refill amount
   */
  public void reduceFrameStateGasUsed(final int ownerFrameIndex, final long amount) {
    final UndoScalar<Long> receipt = frameStateGasUsed.get(ownerFrameIndex);
    receipt.set(receipt.get() - amount);
  }
}
