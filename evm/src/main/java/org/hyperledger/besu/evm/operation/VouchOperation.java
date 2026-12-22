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

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import org.apache.tuweni.bytes.Bytes32;

/**
 * The EIP-8565 VOUCH operation, with which an account approves a single signature for the EIP-8151
 * ECRECOVER.
 *
 * <p>It works like TSTORE: it pops a key and then a value, and writes the value at the key in the
 * vouch storage of the executing account. It halts in a static context. The vouch storage is
 * separate from transient storage, no instruction reads it, and it lasts to the end of the
 * transaction, across the frames of an EIP-8141 frame transaction.
 */
public class VouchOperation extends AbstractOperation {

  /** The VOUCH opcode. */
  public static final int OPCODE = 0xA5;

  /** The cost of VOUCH, EIP-8565 {@code VOUCH_GAS}. */
  public static final long VOUCH_GAS = 100L;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public VouchOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "VOUCH", 2, 0, gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final Bytes32 key = Bytes32.leftPad(frame.popStackItem());
    final Bytes32 value = Bytes32.leftPad(frame.popStackItem());
    if (frame.getRemainingGas() < VOUCH_GAS) {
      return new OperationResult(VOUCH_GAS, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    if (frame.isStatic()) {
      return new OperationResult(
          frame.getRemainingGas(), ExceptionalHaltReason.ILLEGAL_STATE_CHANGE);
    }
    frame.setVouchStorageValue(frame.getRecipientAddress(), key, value);
    return new OperationResult(VOUCH_GAS, null);
  }
}
