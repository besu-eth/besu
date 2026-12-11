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

import static org.hyperledger.besu.evm.internal.Words.clampedAdd;
import static org.hyperledger.besu.evm.internal.Words.clampedMultiply;

import org.hyperledger.besu.datatypes.Address;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-8141 gas schedule: intrinsic cost, calldata floor and maximum gas of a frame transaction.
 * All values are pure functions of the transaction payload; state-dependent costs are charged at
 * runtime inside frame budgets.
 *
 * <p>A proof is priced by the length its proof frame declares, which the canonical signature hash
 * commits to. In a statically valid transaction that is the length of the proof itself, so these
 * values never depend on a proof's bytes.
 */
public final class FrameTransactionGas {

  /** Base intrinsic cost of a frame transaction. */
  public static final long FRAME_TX_INTRINSIC_COST = 12_000L;

  /** Additional intrinsic cost per frame. */
  public static final long FRAME_TX_PER_FRAME_COST = 475L;

  /** EIP-7976 weighted token cost applied to intrinsic calldata. */
  private static final long STANDARD_TOKEN_COST = 4L;

  /** Floor cost per byte of the frames and proofs as serialized, 4 EIP-7976 floor tokens. */
  private static final long FLOOR_GAS_PER_BYTE = 64L;

  /**
   * Serialized bytes of a frame other than its data: its offset in the frames list (4), its union
   * selector (1) and the fixed part of a {@code BasicFrame} (mode 1, flags 1, target 20, limits 16,
   * value 32 and the offset of its data 4).
   */
  private static final long FRAME_FIXED_BYTES = 79L;

  /** Serialized bytes of a proof other than the proof itself: its offset in the proofs list. */
  private static final long PROOF_OFFSET_BYTES = 4L;

  /** EIP-2780 cost of a top-level value transfer to an address other than the sender. */
  private static final long TX_VALUE_COST = 6_000L;

  private FrameTransactionGas() {}

  private static long tokensIn(final Bytes data) {
    int zeroBytes = 0;
    for (int i = 0; i < data.size(); i++) {
      if (data.get(i) == 0) {
        zeroBytes++;
      }
    }
    final long nonZeroBytes = (long) data.size() - zeroBytes;
    return zeroBytes + nonZeroBytes * 4;
  }

  private static long frameDataTokens(final Frame frame) {
    if (frame.isProof()) {
      return clampedAdd(tokensIn(frame.claim()), clampedMultiply(4L, frame.proofLength()));
    }
    return tokensIn(frame.data());
  }

  private static long valueCost(final Frame frame, final Address sender) {
    if (!frame.value().isZero()
        && frame.target().isPresent()
        && !frame.target().get().getBytes().equals(sender.getBytes())) {
      return TX_VALUE_COST;
    }
    return 0L;
  }

  /**
   * The intrinsic gas of a frame transaction in the sense of EIP-2780, charged entirely in the
   * execution dimension: the base cost, the per-frame cost, the weighted cost of the frame data and
   * the value transfer cost of each value-bearing frame with a target other than the sender.
   *
   * <p>The proof of a proof frame is priced as if all its bytes were non-zero.
   *
   * @param frames the transaction frames
   * @param sender the declared transaction sender
   * @return the intrinsic gas (saturating)
   */
  public static long intrinsicGas(final List<Frame> frames, final Address sender) {
    long gas =
        clampedAdd(
            FRAME_TX_INTRINSIC_COST, clampedMultiply(frames.size(), FRAME_TX_PER_FRAME_COST));
    for (final Frame frame : frames) {
      gas = clampedAdd(gas, clampedMultiply(STANDARD_TOKEN_COST, frameDataTokens(frame)));
      gas = clampedAdd(gas, valueCost(frame, sender));
    }
    return gas;
  }

  /**
   * The intrinsic gas of a frame transaction, see {@link #intrinsicGas(List, Address)}.
   *
   * @param transaction the frame transaction
   * @return the intrinsic gas (saturating)
   */
  public static long intrinsicGas(final Transaction transaction) {
    return intrinsicGas(transaction.getFrames().orElseThrow(), transaction.getSender());
  }

  /**
   * The calldata floor of a frame transaction, as ethereum/EIPs#12559 defines it over the SSZ
   * encoding: the base cost plus {@code FLOOR_GAS_PER_BYTE} for every serialized byte of the frames
   * and the proofs, list offsets and union selectors included. Blob versioned hashes, the per-frame
   * cost and value transfer costs are not part of it.
   *
   * @param frames the transaction frames
   * @return the calldata floor gas (saturating)
   */
  public static long calldataFloorGas(final List<Frame> frames) {
    long contentBytes = 0L;
    for (final Frame frame : frames) {
      contentBytes = clampedAdd(contentBytes, FRAME_FIXED_BYTES + frame.data().size());
      if (frame.isProof()) {
        contentBytes =
            clampedAdd(contentBytes, clampedAdd(PROOF_OFFSET_BYTES, frame.proofLength()));
      }
    }
    return clampedAdd(FRAME_TX_INTRINSIC_COST, clampedMultiply(FLOOR_GAS_PER_BYTE, contentBytes));
  }

  /**
   * The calldata floor of a frame transaction, see {@link #calldataFloorGas(List)}.
   *
   * @param transaction the frame transaction
   * @return the calldata floor gas (saturating)
   */
  public static long calldataFloorGas(final Transaction transaction) {
    return calldataFloorGas(transaction.getFrames().orElseThrow());
  }

  /**
   * The total declared execution gas of the frames.
   *
   * @param frames the transaction frames
   * @return the sum of frame execution gas limits (saturating)
   */
  public static long totalExecutionGasLimit(final List<Frame> frames) {
    long total = 0L;
    for (final Frame frame : frames) {
      total = clampedAdd(total, frame.executionGasLimit());
    }
    return total;
  }

  /**
   * The total declared state gas of the frames.
   *
   * @param frames the transaction frames
   * @return the sum of frame state gas limits (saturating)
   */
  public static long totalStateGasLimit(final List<Frame> frames) {
    long total = 0L;
    for (final Frame frame : frames) {
      total = clampedAdd(total, frame.stateGasLimit());
    }
    return total;
  }

  /**
   * The maximum gas the payer can be charged for: {@code max(standard_gas_limit, calldata_floor_gas
   * + total_state_gas)}.
   *
   * @param frames the transaction frames
   * @param sender the declared transaction sender
   * @return the transaction's max gas (saturating)
   */
  public static long maxGas(final List<Frame> frames, final Address sender) {
    final long totalStateGas = totalStateGasLimit(frames);
    final long standardGasLimit =
        clampedAdd(
            clampedAdd(intrinsicGas(frames, sender), totalExecutionGasLimit(frames)),
            totalStateGas);
    final long floorWithStateGas = clampedAdd(calldataFloorGas(frames), totalStateGas);
    return Math.max(standardGasLimit, floorWithStateGas);
  }
}
