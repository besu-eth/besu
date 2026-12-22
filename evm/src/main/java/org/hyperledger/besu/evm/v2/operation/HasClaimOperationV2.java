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
package org.hyperledger.besu.evm.v2.operation;

import static org.hyperledger.besu.evm.v2.operation.StackUtil.readBytes32At;
import static org.hyperledger.besu.evm.v2.operation.StackUtil.readClampedLongAt;
import static org.hyperledger.besu.evm.v2.operation.StackUtil.setLong;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.HasClaimOperation;

/**
 * The EIP-8141 HASCLAIM operation (0xb4): tests whether a proof frame proves the claim in a memory
 * slice.
 */
public class HasClaimOperationV2 extends AbstractOperationV2 {

  private static final OperationResult MISS =
      new OperationResult(HasClaimOperation.MISS_GAS_COST, null);
  private static final OperationResult INVALID =
      new OperationResult(HasClaimOperation.MISS_GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public HasClaimOperationV2(final GasCalculator gasCalculator) {
    super(HasClaimOperation.OPCODE, "HASCLAIM", 3, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final var maybeContext = frame.getFrameTransactionContext();
    if (maybeContext.isEmpty()) {
      return INVALID;
    }
    final FrameTransactionContext context = maybeContext.get();
    if (!frame.stackHasItemsV2(3)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final long offset = readClampedLongAt(stack, top, 1);
    final long length = readClampedLongAt(stack, top, 2);
    if (!HasClaimOperation.isClaimLength(length)) {
      setLong(0L, stack, top - 3);
      frame.setTopV2(top - 2);
      return MISS;
    }
    final long cost = gasCalculator().dataCopyOperationGasCost(frame, offset, length);
    if (frame.getRemainingGas() < cost) {
      return haltPopping(
          frame, 3, new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    final boolean proven =
        context.hasClaim(readBytes32At(stack, top, 0), frame.readMemory(offset, length));
    setLong(proven ? 1L : 0L, stack, top - 3);
    frame.setTopV2(top - 2);
    return new OperationResult(cost, null);
  }
}
