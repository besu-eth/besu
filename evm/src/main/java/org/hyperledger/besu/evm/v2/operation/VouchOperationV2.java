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

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.VouchOperation;

import org.apache.tuweni.bytes.Bytes32;

/** The EIP-8565 VOUCH operation. See {@link VouchOperation}. */
public class VouchOperationV2 extends AbstractOperationV2 {

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public VouchOperationV2(final GasCalculator gasCalculator) {
    super(VouchOperation.OPCODE, "VOUCH", 2, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    if (!frame.stackHasItemsV2(2)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    if (frame.getRemainingGas() < VouchOperation.VOUCH_GAS) {
      return haltPopping(
          frame,
          2,
          new OperationResult(VouchOperation.VOUCH_GAS, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    if (frame.isStatic()) {
      return haltPopping(
          frame,
          2,
          new OperationResult(frame.getRemainingGas(), ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
    }
    final Bytes32 key = readBytes32At(stack, top, 0);
    final Bytes32 value = readBytes32At(stack, top, 1);
    frame.setVouchStorageValue(frame.getRecipientAddress(), key, value);
    frame.setTopV2(top - 2);
    return new OperationResult(VouchOperation.VOUCH_GAS, null);
  }
}
