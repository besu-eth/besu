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
package org.hyperledger.besu.evm.precompile;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.util.Optional;

import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;

/**
 * The EIP-8151 account code restricted ECREC precompiled contract.
 *
 * <p>A successful recovery is charged an account access to the recovered address plus a warm code
 * read, warms the address, records it in the EIP-7928 block access list and reads its code. If the
 * account holds code other than an EIP-7702 delegation designation, the call succeeds with empty
 * output, unless the account vouches for this input: it holds a non-zero value in its own transient
 * storage at a slot derived from the input. A failed recovery costs only the base fee and touches
 * no state.
 */
public class AccountCodeRestrictedECRECPrecompiledContract extends ECRECPrecompiledContract {

  /** The domain prefix of a vouch slot: keccak256("EIP-8151 vouch"). */
  static final Bytes32 VOUCH_PREFIX =
      Bytes32.fromHexString("0x0a49df071b52ad385cf3b868cfb9a22dcb15cf05316eb181a1c94a3b7ef68e19");

  /**
   * The base cost, charged before recovery: 3000 minus two warm accesses, so that a call to a warm
   * signer costs the 3000 gas that ecrecover has always charged.
   */
  static final long BASE_GAS_COST = 2_800L;

  private static final int INPUT_LENGTH = 128;

  /**
   * Instantiates a new account code restricted ECREC precompiled contract.
   *
   * @param gasCalculator the gas calculator
   */
  public AccountCodeRestrictedECRECPrecompiledContract(final GasCalculator gasCalculator) {
    super(gasCalculator);
  }

  @Override
  public long gasRequirement(final Bytes input) {
    return BASE_GAS_COST;
  }

  @NotNull
  @Override
  public PrecompileContractResult computePrecompile(
      final Bytes input, @NotNull final MessageFrame messageFrame) {
    // The parent's result cache holds the raw recovery only: the restriction depends on state.
    final PrecompileContractResult recovery = super.computePrecompile(input, messageFrame);
    final Bytes output = recovery.output();
    if (output.isEmpty()) {
      return recovery;
    }
    final Address address = Address.wrap(output.slice(12));

    // EELS charges before warming or reading, so an out-of-gas call leaves no access behind.
    final boolean isWarm =
        messageFrame.isAddressWarm(address) || gasCalculator().isPrecompile(address);
    final long cost =
        (isWarm
                ? gasCalculator().getWarmStorageReadCost()
                : gasCalculator().getColdAccountAccessCost())
            + gasCalculator().getWarmStorageReadCost();
    if (messageFrame.getRemainingGas() < cost) {
      return PrecompileContractResult.halt(
          Bytes.EMPTY, Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
    }
    messageFrame.decrementRemainingGas(cost);
    messageFrame.warmUpAddress(address);
    messageFrame.getEip7928AccessList().ifPresent(t -> t.addTouchedAccount(address));
    if (messageFrame.isTracingEnabled()) {
      messageFrame.getOperationTracer().tracePrecompileAccountRead(messageFrame, address);
    }

    final Account account = messageFrame.getWorldUpdater().get(address);
    final Bytes code = account == null ? Bytes.EMPTY : account.getCode();
    if (code.isEmpty() || isEip7702Delegation(code) || vouches(messageFrame, address, input)) {
      return recovery;
    }
    return PrecompileContractResult.success(Bytes.EMPTY);
  }

  /**
   * The transient storage slot at which an account vouches for an input: keccak256(VOUCH_PREFIX ||
   * hash || v || r || s), over the four 32-byte words that recovery used. A short input is
   * zero-padded and a long one is cut, as recovery does.
   *
   * @param input the input of the call
   * @return the vouch slot
   */
  static Bytes32 vouchSlot(final Bytes input) {
    final MutableBytes preimage = MutableBytes.create(Bytes32.SIZE + INPUT_LENGTH);
    VOUCH_PREFIX.copyTo(preimage, 0);
    input.slice(0, Math.min(input.size(), INPUT_LENGTH)).copyTo(preimage, Bytes32.SIZE);
    return Hash.keccak256(preimage);
  }

  // Reading the slot costs no gas, warms nothing and adds nothing to the block access list.
  private static boolean vouches(
      final MessageFrame messageFrame, final Address address, final Bytes input) {
    return !messageFrame.getTransientStorageValue(address, vouchSlot(input)).isZero();
  }

  @Override
  public boolean readsState() {
    return true;
  }

  // EIP-8151 accepts exactly 0xef0100 || address, so EIP-7851's ECDSA-disabled 0xef0101 prefix
  // recovers nothing.
  private static boolean isEip7702Delegation(final Bytes code) {
    return code.size() == CodeDelegationHelper.DELEGATED_CODE_SIZE
        && code.slice(0, CodeDelegationHelper.CODE_DELEGATION_PREFIX.size())
            .equals(CodeDelegationHelper.CODE_DELEGATION_PREFIX);
  }
}
