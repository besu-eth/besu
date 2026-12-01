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

import static org.hyperledger.besu.evm.v2.operation.StackUtil.readClampedIntAt;
import static org.hyperledger.besu.evm.v2.operation.StackUtil.setAddress;
import static org.hyperledger.besu.evm.v2.operation.StackUtil.setBytes32;

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.ProofParamOperation;

import org.apache.tuweni.bytes.Bytes32;

/** The EIP-8141 PROOFPARAM operation (0xb4): reads the claim of a proof frame. */
public class ProofParamOperationV2 extends AbstractOperationV2 {

  private static final long GAS_COST = 2L;
  private static final OperationResult SUCCESS = new OperationResult(GAS_COST, null);
  private static final OperationResult INVALID =
      new OperationResult(GAS_COST, ExceptionalHaltReason.INVALID_OPERATION);

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public ProofParamOperationV2(final GasCalculator gasCalculator) {
    super(ProofParamOperation.OPCODE, "PROOFPARAM", 2, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final var maybeContext = frame.getFrameTransactionContext();
    if (maybeContext.isEmpty()) {
      return INVALID;
    }
    final FrameTransactionContext context = maybeContext.get();
    if (!frame.stackHasItemsV2(2)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final int frameIndex = readClampedIntAt(stack, top, 0);
    final int param = readClampedIntAt(stack, top, 1);

    // The proof frames are the first proofCount frames.
    if (frameIndex >= context.proofCount()) {
      return haltPopping(frame, 2, INVALID);
    }
    final FrameTransactionContext.FrameInfo proofFrame = context.frames().get(frameIndex);
    final int slot = top - 2;
    switch (param) {
      case 0x00 -> setBytes32(Bytes32.wrap(proofFrame.data().slice(0, 32)), stack, slot);
      case 0x01 -> setAddress(proofFrame.resolvedTarget(), stack, slot);
      case 0x02 -> setBytes32(Bytes32.wrap(proofFrame.data().slice(32, 32)), stack, slot);
      default -> {
        return haltPopping(frame, 2, INVALID);
      }
    }
    frame.setTopV2(top - 1);
    return SUCCESS;
  }
}
