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

import org.apache.tuweni.bytes.Bytes;

/**
 * The EIP-7851 SETSELFDELEGATE operation, with which a delegated account sets its own delegate and
 * disables its ECDSA key.
 *
 * <p>It halts in a static context, or when the raw code of the executing account is not a
 * delegation indicator. For the zero address it pushes 0 and changes nothing. Otherwise it records
 * {@code 0xef0101 || delegate} as the account's pending delegation and pushes 1. The pending
 * delegation is written when the top-level frame ends successfully, so until then every observer,
 * including later calls into the account, sees the code it holds now.
 */
public class SetSelfDelegateOperation extends AbstractOperation {

  /** The SETSELFDELEGATE opcode, provisional in EIP-7851. */
  public static final int OPCODE = 0xA7;

  /** The cost of every execution attempt: EIP-7702 PER_AUTH_BASE_COST less ECDSA recovery. */
  public static final long GAS_COST = 9_500L;

  private static final OperationResult SUCCESS = new OperationResult(GAS_COST, null);

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SetSelfDelegateOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "SETSELFDELEGATE", 1, 1, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final Address delegate = Words.toAddress(frame.popStackItem());
    if (frame.isStatic()) {
      return new OperationResult(0, ExceptionalHaltReason.ILLEGAL_STATE_CHANGE);
    }
    if (frame.getRemainingGas() < GAS_COST) {
      return new OperationResult(GAS_COST, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    if (!holdsDelegation(getAccount(frame.getRecipientAddress(), frame))) {
      return new OperationResult(GAS_COST, ExceptionalHaltReason.SELF_DELEGATE_WITHOUT_DELEGATION);
    }
    if (delegate.equals(Address.ZERO)) {
      frame.pushStackItem(Bytes.EMPTY);
    } else {
      frame.setPendingDelegation(delegate);
      frame.pushStackItem(BYTES_ONE);
    }
    return SUCCESS;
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
}
