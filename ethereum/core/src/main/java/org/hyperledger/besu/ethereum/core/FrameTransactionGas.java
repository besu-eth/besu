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
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionEncoder;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-8141 gas schedule: intrinsic cost, calldata floor and maximum gas of a frame transaction.
 * All values are pure functions of the transaction payload; state-dependent costs are charged at
 * runtime inside frame budgets.
 */
public final class FrameTransactionGas {

  /**
   * Base intrinsic cost of a frame transaction. This is the value of the hegota-devnet-1 reference
   * implementation and tests; EIP-8141 has since lowered it to 9,000.
   */
  public static final long FRAME_TX_INTRINSIC_COST = 12_000L;

  /** Additional intrinsic cost per frame. */
  public static final long FRAME_TX_PER_FRAME_COST = 475L;

  /** EIP-7976 weighted token cost applied to intrinsic calldata. */
  private static final long STANDARD_TOKEN_COST = 4L;

  /** EIP-7976 floor cost of a byte: 16 gas per token, 4 tokens per byte. */
  private static final long FLOOR_GAS_PER_BYTE = 64L;

  /**
   * EIP-8141 floor cost of a proof byte of a proof frame that targets a protocol verifier this EIP
   * defines.
   */
  private static final long PROOF_FLOOR_GAS_PER_BYTE = 48L;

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

  private static long floorTokensIn(final Bytes data) {
    return data.size() * 4L;
  }

  private static long frameDataTokens(final Frame frame) {
    if (frame.isProof()) {
      return clampedAdd(tokensIn(frame.claim()), floorTokensIn(frame.proof()));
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
   * execution dimension: the base cost, the per-frame cost, the value transfer cost of each
   * value-bearing frame with an explicit target other than the sender, and the frame data.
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
      gas = clampedAdd(gas, valueCost(frame, sender));
      gas = clampedAdd(gas, clampedMultiply(STANDARD_TOKEN_COST, frameDataTokens(frame)));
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
   * The calldata floor of a frame transaction: the base cost plus every byte of every frame, as
   * encoded in the transaction payload, at the floor price. The proof of a proof frame whose target
   * is the secp256k1 or leanSPHINCS protocol verifier is priced at {@code
   * PROOF_FLOOR_GAS_PER_BYTE}. The per-frame and value transfer costs are not part of it.
   *
   * @param frames the transaction frames
   * @return the calldata floor gas (saturating)
   */
  public static long calldataFloorGas(final List<Frame> frames) {
    long contentBytes = 0L;
    long proofBytes = 0L;
    for (final Frame frame : frames) {
      final long frameProofBytes = proofFloorBytes(frame);
      contentBytes =
          clampedAdd(contentBytes, FrameTransactionEncoder.encodedSize(frame) - frameProofBytes);
      proofBytes = clampedAdd(proofBytes, frameProofBytes);
    }
    return clampedAdd(
        clampedAdd(FRAME_TX_INTRINSIC_COST, clampedMultiply(FLOOR_GAS_PER_BYTE, contentBytes)),
        clampedMultiply(PROOF_FLOOR_GAS_PER_BYTE, proofBytes));
  }

  // EIP-8141 frame_floor_gas: a contract verifier may accept any input, so only the proofs of the
  // two
  // protocol verifiers, which accept one fixed length, take PROOF_FLOOR_GAS_PER_BYTE.
  private static long proofFloorBytes(final Frame frame) {
    if (frame.isProof()
        && frame
            .target()
            .filter(
                target ->
                    target.getBytes().equals(Address.SECP256K1_VERIFIER.getBytes())
                        || target.getBytes().equals(Address.LEANSPHINCS_VERIFIER.getBytes()))
            .isPresent()) {
      return frame.proof().size();
    }
    return 0L;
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
