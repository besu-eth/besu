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
package org.hyperledger.besu.evm.operation;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-7851 SETSELFDELEGATE operation, with which a delegated account sets its own delegate and
 * disables its ECDSA key.
 *
 * <p>It halts in a static context, when the raw code of the executing account is not a delegation
 * indicator and the account is not being created, or for the zero address. Otherwise it records
 * {@code 0xef0101 || delegate} as the account's pending delegation and ends the frame successfully
 * with empty output, as {@code RETURN} of an empty region does. The pending delegation is written
 * when the top-level frame ends successfully, so until then every observer, including later calls
 * into the account, sees the code it holds now. For an account that is being created, the creation
 * deposits the pending delegation as its code instead (see {@code ContractCreationProcessor}).
 *
 * <p>Every attempt costs a warm access. Recording an indicator that differs from the pending one,
 * or from the account's code if none is pending, also costs an account write (EIP-8038), except for
 * an account that is being created, whose deposit is charged as a code deposit.
 */
public class SetSelfDelegateOperation extends AbstractOperation {

  /** The SETSELFDELEGATE opcode. */
  public static final int OPCODE = 0xA7;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SetSelfDelegateOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "SETSELFDELEGATE", 1, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final Address delegate = Words.toAddress(frame.popStackItem());
    if (frame.isStatic()) {
      return new OperationResult(0, ExceptionalHaltReason.ILLEGAL_STATE_CHANGE);
    }
    final long accessCost = gasCalculator().getWarmStorageReadCost();
    if (frame.getRemainingGas() < accessCost) {
      return new OperationResult(accessCost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    final Account authority = getAccount(frame.getRecipientAddress(), frame);
    final boolean holdsDelegation = holdsDelegation(authority);
    final boolean beingCreated = !holdsDelegation && isBeingCreated(frame);
    if (!holdsDelegation && !beingCreated) {
      return new OperationResult(
          accessCost, ExceptionalHaltReason.SELF_DELEGATE_WITHOUT_DELEGATION);
    }
    if (delegate.equals(Address.ZERO)) {
      return new OperationResult(accessCost, ExceptionalHaltReason.SELF_DELEGATE_TO_ZERO_ADDRESS);
    }
    final long cost = beingCreated ? accessCost : cost(gasCalculator(), frame, authority, delegate);
    if (frame.getRemainingGas() < cost) {
      return new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    frame.setPendingDelegation(delegate);
    frame.setOutputData(Bytes.EMPTY);
    frame.setState(MessageFrame.State.CODE_SUCCESS);
    return new OperationResult(cost, null);
  }

  /**
   * Returns whether the raw code of the executing account, not the code it runs, is a delegation
   * indicator with either prefix. An account under construction holds no code yet.
   *
   * @param account the executing account, or null if it does not exist
   * @return true if SETSELFDELEGATE may run
   */
  public static boolean holdsDelegation(final Account account) {
    return account != null && CodeDelegationHelper.hasCodeDelegation(account.getCode());
  }

  /**
   * Returns whether the executing account is being created: a creation frame for it is still on the
   * frame stack. Its initcode frame and the frames that the initcode reaches through {@code
   * DELEGATECALL} or {@code CALLCODE} execute with it as their recipient (EIP-7851).
   *
   * @param frame the executing frame
   * @return true if the frame's recipient is being created
   */
  public static boolean isBeingCreated(final MessageFrame frame) {
    final Address authority = frame.getRecipientAddress();
    for (final MessageFrame ancestor : frame.getMessageFrameStack()) {
      if (ancestor.getType() == MessageFrame.Type.CONTRACT_CREATION
          && ancestor.getContractAddress().equals(authority)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the gas that recording the delegate costs: a warm access, plus an account write if the
   * indicator differs from the pending one, or from the account's code if none is pending.
   *
   * @param gasCalculator the gas calculator
   * @param frame the executing frame
   * @param authority the executing account, which holds a delegation indicator
   * @param delegate the new delegate
   * @return the gas cost
   */
  public static long cost(
      final GasCalculator gasCalculator,
      final MessageFrame frame,
      final Account authority,
      final Address delegate) {
    final long accessCost = gasCalculator.getWarmStorageReadCost();
    final Optional<Address> pending = frame.getPendingDelegation();
    final boolean changesIndicator =
        pending.isPresent()
            ? !pending.get().equals(delegate)
            : !authority
                .getCode()
                .equals(
                    Bytes.concatenate(
                        CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX,
                        delegate.getBytes()));
    return changesIndicator ? accessCost + gasCalculator.getAccountWriteGasCost() : accessCost;
  }
}
