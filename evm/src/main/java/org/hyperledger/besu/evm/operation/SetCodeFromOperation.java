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

import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.getTargetAddress;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.hasCodeDelegation;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;

/**
 * The SETCODEFROM operation (EIP-8298), which makes the executing account adopt the code of another
 * account.
 *
 * <p>The source must exist, hold code that does not start with {@code 0xEF}, and not have been
 * created in the current transaction. For a valid source the operation records the source's code as
 * the executing account's pending code and pushes 1; otherwise it changes nothing and pushes 0. The
 * pending code is written when the top-level frame ends successfully, or when the account's
 * creation completes, so until then every observer sees the account's old code.
 *
 * <p>The operation halts before any charge in a static frame, for a system contract, and in a frame
 * that does not execute the account's own code: its initcode in its creation frame, the code its
 * EIP-7702 delegation names, or the code it holds.
 */
public class SetCodeFromOperation extends AbstractOperation {

  /** The SETCODEFROM opcode. */
  public static final int OPCODE = 0xA7;

  /**
   * The contracts the protocol calls from the system address while processing a block, as fixed by
   * EIP-4788, EIP-2935, EIP-7002, EIP-7251 and EIP-8282. The deposit contract is not among them,
   * because it is never called.
   */
  private static final Set<Address> SYSTEM_CONTRACTS =
      Set.of(
          Address.fromHexString("0x000F3df6D732807Ef1319fB7B8bB8522d0Beac02"),
          Address.fromHexString("0x0000F90827F1C53a10cb7A02335B175320002935"),
          Address.fromHexString("0x00000961Ef480Eb55e80D19ad83579A64c007002"),
          Address.fromHexString("0x0000BBdDc7CE488642fb579F8B00f3a590007251"),
          Address.fromHexString("0x0000BFF46984E3725691FA540A8C7589300D8282"),
          Address.fromHexString("0x000064D678505AD48F8CCB093BC65613800E8282"));

  /**
   * Instantiates a new SETCODEFROM operation.
   *
   * @param gasCalculator the gas calculator
   */
  public SetCodeFromOperation(final GasCalculator gasCalculator) {
    super(OPCODE, "SETCODEFROM", 1, 1, gasCalculator);
  }

  /**
   * Returns the accounts whose code SETCODEFROM never replaces.
   *
   * @return the system contracts
   */
  public Set<Address> getSystemContracts() {
    return SYSTEM_CONTRACTS;
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final Optional<ExceptionalHaltReason> halt = haltReason(frame, SYSTEM_CONTRACTS);
    if (halt.isPresent()) {
      return new OperationResult(0, halt.get());
    }
    final Address source = Words.toAddress(frame.popStackItem());

    // Looking the source up and inspecting its code is paid before the source is accessed.
    final long accessCost = accessCost(frame, source, gasCalculator());
    if (frame.getRemainingGas() < accessCost) {
      return new OperationResult(accessCost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    frame.warmUpAddress(source);

    final Account sourceAccount = getAccount(source, frame);
    if (!isAdoptable(frame, source, sourceAccount)) {
      frame.pushStackItem(Bytes.EMPTY);
      return new OperationResult(accessCost, null);
    }

    // A valid source also pays to compare the code hashes, and to write when they differ.
    long cost = accessCost + gasCalculator().getWarmStorageReadCost();
    if (frame.getRemainingGas() < cost) {
      return new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS);
    }
    if (!replacedCodeHash(frame).equals(sourceAccount.getCodeHash())) {
      cost += gasCalculator().getAccountWriteGasCost();
      if (frame.getRemainingGas() < cost) {
        return new OperationResult(cost, ExceptionalHaltReason.INSUFFICIENT_GAS);
      }
      recordAdoption(frame, sourceAccount);
    }
    frame.pushStackItem(BYTES_ONE);
    return new OperationResult(cost, null);
  }

  /**
   * Returns why SETCODEFROM halts before charging anything: in a static frame, for a system
   * contract, or in a frame that does not execute the executing account's own code.
   *
   * @param frame the frame executing SETCODEFROM
   * @param systemContracts the accounts whose code SETCODEFROM never replaces
   * @return the halt reason, or empty if the operation proceeds
   */
  public static Optional<ExceptionalHaltReason> haltReason(
      final MessageFrame frame, final Set<Address> systemContracts) {
    if (frame.isStatic()) {
      return Optional.of(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE);
    }
    if (systemContracts.contains(frame.getRecipientAddress())) {
      return Optional.of(ExceptionalHaltReason.CODE_CHANGE_IN_SYSTEM_CONTRACT);
    }
    if (!executesOwnCode(frame)) {
      return Optional.of(ExceptionalHaltReason.CODE_CHANGE_IN_DELEGATED_CONTEXT);
    }
    return Optional.empty();
  }

  /**
   * Returns whether the frame executes the executing account's own code. For an account without
   * code that is its initcode, run in its creation frame. For an account with an EIP-7702
   * delegation it is the code of the delegate, and for any other account the code it holds. Code is
   * compared by hash, so a DELEGATECALL into an account's own code still qualifies.
   *
   * @param frame the frame executing SETCODEFROM
   * @return true if the frame executes the account's own code
   */
  public static boolean executesOwnCode(final MessageFrame frame) {
    final WorldUpdater world = frame.getWorldUpdater();
    final Account current = world.get(frame.getRecipientAddress());
    if (current == null || Hash.EMPTY.equals(current.getCodeHash())) {
      return frame.getType() == MessageFrame.Type.CONTRACT_CREATION;
    }
    final Hash ownCodeHash;
    if (hasCodeDelegation(current.getCode())) {
      final Account delegate = world.get(getTargetAddress(current.getCode()));
      ownCodeHash = delegate == null ? Hash.EMPTY : delegate.getCodeHash();
    } else {
      ownCodeHash = current.getCodeHash();
    }
    return ownCodeHash.equals(frame.getCode().getCodeHash());
  }

  /**
   * Returns the state-independent cost: the access to the source plus the inspection of its code.
   *
   * @param frame the frame executing SETCODEFROM
   * @param source the account whose code would be adopted
   * @param gasCalculator the gas calculator
   * @return the cost charged on every attempt
   */
  public static long accessCost(
      final MessageFrame frame, final Address source, final GasCalculator gasCalculator) {
    final boolean sourceIsWarm = frame.isAddressWarm(source) || gasCalculator.isPrecompile(source);
    return (sourceIsWarm
            ? gasCalculator.getWarmStorageReadCost()
            : gasCalculator.getColdAccountAccessCost())
        + gasCalculator.getWarmStorageReadCost();
  }

  /**
   * Returns whether the executing account can adopt the code of the source: the source exists,
   * holds code that does not start with {@code 0xEF}, and was not created in this transaction.
   *
   * @param frame the frame executing SETCODEFROM
   * @param source the address of the source
   * @param sourceAccount the source account, or null if it does not exist
   * @return true if the source is valid
   */
  public static boolean isAdoptable(
      final MessageFrame frame, final Address source, final Account sourceAccount) {
    return sourceAccount != null
        && !Hash.EMPTY.equals(sourceAccount.getCodeHash())
        && sourceAccount.getCode().get(0) != (byte) 0xEF
        && !frame.wasCreatedInTransaction(source);
  }

  /**
   * Returns the code hash that an adoption would replace: the executing account's pending code hash
   * if one is recorded, and the code hash it holds otherwise. The write cost is due only when the
   * source's code hash differs from it.
   *
   * @param frame the frame executing SETCODEFROM
   * @return the code hash an adoption would replace
   */
  public static Hash replacedCodeHash(final MessageFrame frame) {
    final Address current = frame.getRecipientAddress();
    return frame
        .getPendingCode(current)
        .map(Code::getCodeHash)
        .orElseGet(
            () -> {
              final Account account = frame.getWorldUpdater().get(current);
              return account == null ? Hash.EMPTY : account.getCodeHash();
            });
  }

  /**
   * Records the source's code as the executing account's pending code, replacing any code recorded
   * for it earlier.
   *
   * @param frame the frame executing SETCODEFROM
   * @param sourceAccount the valid source
   */
  public static void recordAdoption(final MessageFrame frame, final Account sourceAccount) {
    frame.setPendingCode(
        frame.getRecipientAddress(),
        new Code(sourceAccount.getCode(), sourceAccount.getCodeHash()));
  }
}
