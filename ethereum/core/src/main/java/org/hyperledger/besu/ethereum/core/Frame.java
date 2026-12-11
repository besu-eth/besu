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
package org.hyperledger.besu.ethereum.core;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * A single execution frame of an EIP-8141 frame transaction.
 *
 * @param mode the execution mode ({@link #MODE_DEFAULT}, {@link #MODE_VERIFY}, {@link #MODE_SENDER}
 *     or {@link #MODE_PROOF})
 * @param flags the frame flags (bits 0-1 approval scope, bit 2 atomic batch)
 * @param target the destination address, or empty to target the transaction sender. EIP-8141
 *     encodes an absent target as the zero address, so the zero address is no target either.
 * @param executionGasLimit the maximum execution gas for the frame
 * @param stateGasLimit the maximum EIP-8037 state gas for the frame
 * @param value the wei transferred from the sender (SENDER mode only)
 * @param data the calldata for the top-level call of the frame
 */
public record Frame(
    int mode,
    int flags,
    Optional<Address> target,
    long executionGasLimit,
    long stateGasLimit,
    Wei value,
    Bytes data) {

  /** Maps the zero address to no target, as EIP-8141 defines it. */
  @SuppressWarnings("MethodInputParametersMustBeFinal") // none is final in a compact constructor
  public Frame {
    target = target.filter(address -> !Address.ZERO.equals(address));
  }

  /** Execute the frame with ENTRY_POINT as the caller. */
  public static final int MODE_DEFAULT = 0;

  /** Execute the frame statically as transaction validation; a failure invalidates the tx. */
  public static final int MODE_VERIFY = 1;

  /** Execute the frame with the transaction sender as the caller. */
  public static final int MODE_SENDER = 2;

  /** Proves a claim {@code (verifier, key, msg)} with the verifier at the target. */
  public static final int MODE_PROOF = 3;

  /** Flag bit approving payment ({@code APPROVE_PAYMENT}). */
  public static final int FLAG_APPROVE_PAYMENT = 0x1;

  /** Flag bit approving sender execution ({@code APPROVE_EXECUTION}). */
  public static final int FLAG_APPROVE_EXECUTION = 0x2;

  /** Mask covering the approval scope bits. */
  public static final int APPROVE_SCOPE_MASK = 0x3;

  /** Flag bit marking the frame as atomically batched with the following frame. */
  public static final int ATOMIC_BATCH_FLAG = 0x4;

  /** Size of a proof frame's claim, {@code key (32 bytes) || msg (32 bytes)}. */
  public static final int CLAIM_SIZE = 64;

  /**
   * Size of a proof frame's data: its claim followed by the length of its proof, a 4-byte
   * big-endian integer. The proof itself is the transaction's proof at the frame's index.
   */
  public static final int PROOF_DATA_SIZE = CLAIM_SIZE + Integer.BYTES;

  /** The most frames an EIP-8141 transaction holds, {@code MAX_FRAMES}. */
  public static final int MAX_FRAMES = 64;

  /**
   * The approval scope allowed by this frame's flags.
   *
   * @return flags masked to the approval scope bits
   */
  public int allowedApprovalScope() {
    return flags & APPROVE_SCOPE_MASK;
  }

  /**
   * Whether this frame is batched with the following frame.
   *
   * @return true when the atomic batch flag is set
   */
  public boolean isAtomicBatch() {
    return (flags & ATOMIC_BATCH_FLAG) != 0;
  }

  /**
   * Whether this is a proof frame.
   *
   * @return true in {@link #MODE_PROOF}
   */
  public boolean isProof() {
    return mode == MODE_PROOF;
  }

  /**
   * The claim of a proof frame, the first {@link #CLAIM_SIZE} bytes of its data.
   *
   * @return the claim, or all the data when it is shorter
   */
  public Bytes claim() {
    return data.slice(0, Math.min(CLAIM_SIZE, data.size()));
  }

  /**
   * The length a proof frame declares for its proof, the unsigned big-endian integer after its
   * claim. A statically valid transaction's proof at the frame's index has this length, and the
   * canonical signature hash commits to it, while the proof itself is elided.
   *
   * @return the declared proof length, or 0 when the data is not {@link #PROOF_DATA_SIZE} bytes
   */
  public long proofLength() {
    return data.size() == PROOF_DATA_SIZE ? Integer.toUnsignedLong(data.getInt(CLAIM_SIZE)) : 0L;
  }

  /**
   * The input a proof frame's verifier receives, {@code key || msg || proof}, with the canonical
   * signature hash in place of a zero msg.
   *
   * @param signatureHash the canonical signature hash
   * @param proof the frame's proof, the transaction's proof at the frame's index
   * @return the verifier input
   */
  public Bytes verifierInput(final Bytes32 signatureHash, final Bytes proof) {
    final Bytes msg = data.slice(Bytes32.SIZE, Bytes32.SIZE);
    return Bytes.concatenate(
        data.slice(0, Bytes32.SIZE), msg.isZero() ? signatureHash : msg, proof);
  }

  /**
   * The frame target resolved against the transaction sender.
   *
   * @param sender the transaction sender
   * @return the target address, or the sender when the target is absent
   */
  public Address resolvedTarget(final Address sender) {
    return target.orElse(sender);
  }
}
