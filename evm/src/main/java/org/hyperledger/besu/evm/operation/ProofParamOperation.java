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
package org.hyperledger.besu.evm.operation;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-8141 PROOFPARAM operation (0xb4): reads the claim of a proof frame. A transaction is
 * valid only if every claim holds, so the claim it returns is verified.
 */
public class ProofParamOperation extends AbstractOperation {

  /** The PROOFPARAM opcode. */
  public static final int OPCODE = 0xb4;

  private static final long GAS_COST = 2L;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public ProofParamOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "PROOFPARAM", 2, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final var maybeContext = frame.getFrameTransactionContext();
    if (maybeContext.isEmpty()) {
      return new OperationResult(GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);
    }
    final Bytes frameIndexWord = frame.popStackItem().trimLeadingZeros();
    final Bytes paramWord = frame.popStackItem().trimLeadingZeros();
    final Bytes result = proofParam(maybeContext.get(), frameIndexWord, paramWord);
    if (result == null) {
      return new OperationResult(GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);
    }
    frame.pushStackItem(result);
    return new OperationResult(GAS_COST, null);
  }

  /**
   * The claim parameter of a proof frame: 0 its key, 1 its verifier, 2 its msg, which is zero for
   * the canonical signature hash.
   *
   * @param context the frame transaction context
   * @param frameIndexWord the frame index, without leading zeros
   * @param paramWord the parameter, without leading zeros
   * @return the value, or null when the operation halts
   */
  public static Bytes proofParam(
      final FrameTransactionContext context, final Bytes frameIndexWord, final Bytes paramWord) {
    if (frameIndexWord.size() > 4 || paramWord.size() > 1) {
      return null;
    }
    final int frameIndex = frameIndexWord.isEmpty() ? 0 : frameIndexWord.toInt();
    // The proof frames are the first proofCount frames.
    if (frameIndex < 0 || frameIndex >= context.proofCount()) {
      return null;
    }
    final FrameTransactionContext.FrameInfo proofFrame = context.frames().get(frameIndex);
    final int param = paramWord.isEmpty() ? 0 : Byte.toUnsignedInt(paramWord.get(0));
    return switch (param) {
      case 0x00 -> proofFrame.data().slice(0, 32);
      case 0x01 -> proofFrame.resolvedTarget().getBytes();
      case 0x02 -> proofFrame.data().slice(32, 32);
      default -> null;
    };
  }
}
