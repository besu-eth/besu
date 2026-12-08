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
package org.hyperledger.besu.ethereum.eth.transactions;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.operation.DupNOperation;
import org.hyperledger.besu.evm.operation.ExchangeOperation;
import org.hyperledger.besu.evm.operation.SetCodeFromOperation;
import org.hyperledger.besu.evm.operation.SwapNOperation;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.tracing.TracedStack;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.util.Set;
import java.util.function.Predicate;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.jspecify.annotations.Nullable;

/**
 * Checks the validation trace rules of EIP-8141, EIP-8151 and EIP-8298 while the pool simulates a
 * validation prefix, and records the first violation.
 */
final class FrameValidationTracer implements OperationTracer {

  // EIP-8141 "Banned Opcodes", without the deploy frame exceptions.
  private static final Set<Integer> BANNED_OPCODES =
      Set.of(
          0x31, // BALANCE
          0x3A, // GASPRICE
          0x40, // BLOCKHASH
          0x41, // COINBASE
          0x43, // NUMBER
          0x44, // PREVRANDAO
          0x45, // GASLIMIT
          0x47, // SELFBALANCE
          0x48, // BASEFEE
          0x4A, // BLOBBASEFEE
          0x4B, // SLOTNUM
          0x55, // SSTORE
          0xF0, // CREATE
          0xF5, // CREATE2
          0xF6, // SETDELEGATE
          0xFE, // INVALID
          0xFF); // SELFDESTRUCT

  private static final int TIMESTAMP = 0x42;
  private static final int SLOAD = 0x54;
  private static final int GAS = 0x5A;
  // CALL, CALLCODE, DELEGATECALL and STATICCALL, with the target second on the stack.
  private static final Set<Integer> CALLS = Set.of(0xF1, 0xF2, 0xF4, 0xFA);
  // EXTCODESIZE, EXTCODECOPY and EXTCODEHASH, with the target on top of the stack.
  private static final Set<Integer> CODE_READS = Set.of(0x3B, 0x3C, 0x3F);
  private static final int PUSH1 = 0x60;
  private static final int PUSH32 = 0x7F;
  // The EIP-8024 instructions, each with a one-byte immediate.
  private static final Set<Integer> ONE_BYTE_IMMEDIATE =
      Set.of(DupNOperation.OPCODE, SwapNOperation.OPCODE, ExchangeOperation.OPCODE);

  private final Address sender;
  private final Predicate<Address> isPrecompile;
  private @Nullable String violation;

  /**
   * Creates the tracer for one simulation.
   *
   * @param sender the transaction sender, whose storage the prefix may read
   * @param isPrecompile whether an address is a precompile at the chain head
   */
  FrameValidationTracer(final Address sender, final Predicate<Address> isPrecompile) {
    this.sender = sender;
    this.isPrecompile = isPrecompile;
  }

  /**
   * Returns the first trace rule the simulation broke.
   *
   * @return the violation, or null if the trace kept every rule
   */
  @Nullable String violation() {
    return violation;
  }

  @Override
  public void tracePreExecution(final MessageFrame frame) {
    if (violation == null) {
      violation = check(frame);
    }
  }

  @Override
  public void tracePrecompileCall(
      final MessageFrame frame, final long gasRequirement, final Bytes output) {
    // An empty output may hide a refused account, so it counts too.
    if (violation == null
        && frame.getContractAddress().equals(Address.ECREC)
        && !Bytes32.leftPad(sender.getBytes()).equals(output)) {
      violation = "the validation prefix runs ECRECOVER without recovering the sender";
    }
  }

  private @Nullable String check(final MessageFrame frame) {
    final int opcode = frame.getCurrentOperation().getOpcode();
    final String name = frame.getCurrentOperation().getName();
    if (BANNED_OPCODES.contains(opcode)
        || (opcode == TIMESTAMP && !isCanonicalExpiryVerifierFrame(frame))
        || (opcode == GAS && !isFollowedByCall(frame))) {
      return "the validation prefix uses " + name;
    }
    if (opcode == SLOAD && !frame.getRecipientAddress().equals(sender)) {
      return "the validation prefix reads the storage of " + frame.getRecipientAddress();
    }
    if (CALLS.contains(opcode)) {
      return checkTarget(frame, name, 1);
    }
    if (CODE_READS.contains(opcode)) {
      return checkTarget(frame, name, 0);
    }
    return null;
  }

  // TIMESTAMP is allowed only in an expiry verifier frame running the canonical code.
  private static boolean isCanonicalExpiryVerifierFrame(final MessageFrame frame) {
    return frame.getDepth() == 0
        && frame.getRecipientAddress().equals(MainnetTransactionValidator.EXPIRY_VERIFIER)
        && frame
            .getCode()
            .getCodeHash()
            .equals(FrameTransactionPoolPolicy.EXPIRY_VERIFIER_CODE_HASH);
  }

  // GAS is allowed right before a call, the usual way to pass gas to it.
  private static boolean isFollowedByCall(final MessageFrame frame) {
    final Bytes code = frame.getCode().getBytes();
    final int next = frame.getPC() + 1;
    return next < code.size() && CALLS.contains(Byte.toUnsignedInt(code.get(next)));
  }

  // CALL* and EXTCODE* may reach only a precompile or a contract whose code cannot change.
  private @Nullable String checkTarget(
      final MessageFrame frame, final String name, final int stackOffset) {
    if (TracedStack.size(frame) <= stackOffset) {
      // The operation underflows and halts.
      return null;
    }
    // The low 20 bytes of the word, as the call reads its target.
    final Address target =
        Address.wrap(Bytes32.leftPad(TracedStack.item(frame, stackOffset)).slice(12));
    if (isPrecompile.test(target)) {
      return null;
    }
    final Account account = frame.getWorldUpdater().get(target);
    if (account == null
        || account.getCode().isEmpty()
        || CodeDelegationHelper.hasCodeDelegation(account.getCode())
        || containsSetCodeFrom(account.getCode())) {
      return "the validation prefix runs "
          + name
          + " on "
          + target
          + ", which is neither a precompile nor a contract whose code cannot change";
    }
    return null;
  }

  // EIP-8298: SETCODEFROM as an instruction, not inside PUSH data or another immediate.
  private static boolean containsSetCodeFrom(final Bytes code) {
    int pc = 0;
    while (pc < code.size()) {
      final int opcode = Byte.toUnsignedInt(code.get(pc));
      if (opcode == SetCodeFromOperation.OPCODE) {
        return true;
      }
      pc += 1 + immediateSize(opcode);
    }
    return false;
  }

  private static int immediateSize(final int opcode) {
    if (opcode >= PUSH1 && opcode <= PUSH32) {
      return opcode - PUSH1 + 1;
    }
    return ONE_BYTE_IMMEDIATE.contains(opcode) ? 1 : 0;
  }
}
