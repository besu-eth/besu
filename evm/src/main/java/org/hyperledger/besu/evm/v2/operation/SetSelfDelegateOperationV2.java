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

import static org.hyperledger.besu.evm.v2.operation.StackUtil.readAddressAt;
import static org.hyperledger.besu.evm.v2.operation.StackUtil.setLong;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.SetSelfDelegateOperation;

/**
 * The EIP-7851 SETSELFDELEGATE operation (0xA7). The delegation check is shared with {@link
 * SetSelfDelegateOperation}.
 */
public class SetSelfDelegateOperationV2 extends AbstractOperationV2 {

  private static final OperationResult SUCCESS =
      new OperationResult(SetSelfDelegateOperation.GAS_COST, null);

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SetSelfDelegateOperationV2(final GasCalculator gasCalculator) {
    super(SetSelfDelegateOperation.OPCODE, "SETSELFDELEGATE", 1, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    if (!frame.stackHasItemsV2(1)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    if (frame.isStatic()) {
      return haltPopping(
          frame, 1, new OperationResult(0, ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
    }
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final Address delegate = readAddressAt(stack, top, 0);
    if (frame.getRemainingGas() < SetSelfDelegateOperation.GAS_COST) {
      return haltPopping(
          frame,
          1,
          new OperationResult(
              SetSelfDelegateOperation.GAS_COST, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    if (!SetSelfDelegateOperation.holdsDelegation(getAccount(frame.getRecipientAddress(), frame))) {
      return haltPopping(
          frame,
          1,
          new OperationResult(
              SetSelfDelegateOperation.GAS_COST,
              ExceptionalHaltReason.SELF_DELEGATE_WITHOUT_DELEGATION));
    }
    if (delegate.equals(Address.ZERO)) {
      setLong(0L, stack, top - 1);
    } else {
      frame.setPendingDelegation(delegate);
      setLong(1L, stack, top - 1);
    }
    return SUCCESS;
  }
}
