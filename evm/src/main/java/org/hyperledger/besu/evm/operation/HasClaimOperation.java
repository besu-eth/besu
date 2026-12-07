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
import org.apache.tuweni.bytes.Bytes32;

/**
 * The EIP-8141 HASCLAIM operation (0xb4): pushes 1 when a proof frame of the transaction proves the
 * claim {@code (verifier, key, msg)}, and 0 otherwise.
 */
public class HasClaimOperation extends AbstractOperation {

  /** The HASCLAIM opcode. */
  public static final int OPCODE = 0xb4;

  private static final long GAS_COST = 3L;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public HasClaimOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "HASCLAIM", 3, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final var maybeContext = frame.getFrameTransactionContext();
    if (maybeContext.isEmpty()) {
      return new OperationResult(GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);
    }
    final FrameTransactionContext context = maybeContext.get();
    final Bytes32 verifier = Bytes32.leftPad(frame.popStackItem());
    final Bytes32 key = Bytes32.leftPad(frame.popStackItem());
    final Bytes32 msg = Bytes32.leftPad(frame.popStackItem());
    frame.pushStackItem(context.hasClaim(verifier, key, msg) ? Bytes.of(1) : Bytes.EMPTY);
    return new OperationResult(GAS_COST, null);
  }
}
