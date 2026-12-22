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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.SetSelfDelegateOperation;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-7851 SETSELFDELEGATE operation (0xA7). The delegation check and the cost are shared with
 * {@link SetSelfDelegateOperation}.
 */
public class SetSelfDelegateOperationV2 extends AbstractOperationV2 {

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SetSelfDelegateOperationV2(final GasCalculator gasCalculator) {
    super(SetSelfDelegateOperation.OPCODE, "SETSELFDELEGATE", 1, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    if (!frame.stackHasItemsV2(1)) return haltPoppingAll(frame, UNDERFLOW_RESPONSE);
    if (frame.isStatic()) {
      return haltPopping(
          frame, 1, new OperationResult(0, ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
    }
    final int top = frame.stackTopV2();
    final Address delegate = readAddressAt(frame.stackDataV2(), top, 0);
    final long accessCost = gasCalculator().getWarmStorageReadCost();
    if (frame.getRemainingGas() < accessCost) {
      return haltPopping(
          frame, 1, new OperationResult(accessCost, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    final Account authority = getAccount(frame.getRecipientAddress(), frame);
    final boolean holdsDelegation = SetSelfDelegateOperation.holdsDelegation(authority);
    final boolean beingCreated = !holdsDelegation && SetSelfDelegateOperation.isBeingCreated(frame);
    if (!holdsDelegation && !beingCreated) {
      return haltPopping(
          frame,
          1,
          new OperationResult(accessCost, ExceptionalHaltReason.SELF_DELEGATE_WITHOUT_DELEGATION));
    }
    if (delegate.equals(Address.ZERO)) {
      return haltPopping(
          frame,
          1,
          new OperationResult(accessCost, ExceptionalHaltReason.SELF_DELEGATE_TO_ZERO_ADDRESS));
    }
    final long cost =
        beingCreated
            ? accessCost
            : SetSelfDelegateOperation.cost(gasCalculator(), frame, authority, delegate);
    if (frame.getRemainingGas() < cost) {
      return haltPopping(
          frame, 1, new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    frame.setTopV2(top - 1);
    frame.setPendingDelegation(delegate);
    frame.setOutputData(Bytes.EMPTY);
    frame.setState(MessageFrame.State.CODE_SUCCESS);
    return new OperationResult(cost, null);
  }
}
