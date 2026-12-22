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

import static org.hyperledger.besu.evm.internal.Words.clampedToLong;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The EIP-8141 HASCLAIM operation (0xb4): {@code HASCLAIM(verifier, offset, length)} pushes 1 when
 * a proof frame of the transaction proves the claim in the memory slice {@code [offset, offset +
 * length)} under the verifier, and 0 otherwise. The slice must be exactly one claim, and a message
 * of 32 or 40 zero bytes in it stands for the signature hash of that length.
 *
 * <p>A length outside the claim sizes costs {@link #MISS_GAS_COST} and pushes 0 without touching
 * memory. Otherwise the operation costs what {@code CALLDATACOPY} of the slice costs.
 */
public class HasClaimOperation extends AbstractOperation {

  /** The HASCLAIM opcode. */
  public static final int OPCODE = 0xb4;

  /** The cost of a length outside the claim sizes. */
  public static final long MISS_GAS_COST = 3L;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public HasClaimOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "HASCLAIM", 3, 1, gasCalculator);
  }

  /**
   * Whether a length is a claim size.
   *
   * @param length the slice length
   * @return true if a claim can have this length
   */
  public static boolean isClaimLength(final long length) {
    return length >= ProofClaim.MIN_SIZE && length <= ProofClaim.MAX_SIZE;
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final var maybeContext = frame.getFrameTransactionContext();
    if (maybeContext.isEmpty()) {
      return new OperationResult(MISS_GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);
    }
    final FrameTransactionContext context = maybeContext.get();
    final Bytes32 verifier = Bytes32.leftPad(frame.popStackItem());
    final long offset = clampedToLong(frame.popStackItem());
    final long length = clampedToLong(frame.popStackItem());
    if (!isClaimLength(length)) {
      frame.pushStackItem(Bytes.EMPTY);
      return new OperationResult(MISS_GAS_COST, null);
    }
    final long cost = gasCalculator().dataCopyOperationGasCost(frame, offset, length);
    if (frame.getRemainingGas() < cost) {
      return new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    final Bytes claim = frame.readMemory(offset, length);
    frame.pushStackItem(context.hasClaim(verifier, claim) ? Bytes.of(1) : Bytes.EMPTY);
    return new OperationResult(cost, null);
  }
}
