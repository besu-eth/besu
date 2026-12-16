/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.consensus.common.bft;

import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;

import java.util.Objects;

/**
 * BFT {@code pertxgaslimit} override of {@link
 * StateGasCostCalculator#transactionExecutionGasLimit()}.
 *
 * <p>EIP-8037 keeps execution gas at {@code 2^24} even when {@code tx.gas} is larger. For BFT
 * private networks a positive {@code pertxgaslimit} must raise that runtime cap as well, so a
 * transaction that fits the configured limit can finish regardless of how the gas is spent.
 */
final class TransactionExecutionGasLimitOverrideStateGasCostCalculator
    implements StateGasCostCalculator {

  private final StateGasCostCalculator delegate;
  private final long transactionExecutionGasLimit;

  TransactionExecutionGasLimitOverrideStateGasCostCalculator(
      final StateGasCostCalculator delegate, final long transactionExecutionGasLimit) {
    this.delegate = Objects.requireNonNull(delegate);
    this.transactionExecutionGasLimit = transactionExecutionGasLimit;
  }

  @Override
  public long costPerStateByte() {
    return delegate.costPerStateByte();
  }

  @Override
  public long newContractStateGas() {
    return delegate.newContractStateGas();
  }

  @Override
  public long codeDepositStateGas(final int codeSize) {
    return delegate.codeDepositStateGas(codeSize);
  }

  @Override
  public long codeDepositHashGas(final int codeSize) {
    return delegate.codeDepositHashGas(codeSize);
  }

  @Override
  public long newAccountStateGas() {
    return delegate.newAccountStateGas();
  }

  @Override
  public long storageSetStateGas() {
    return delegate.storageSetStateGas();
  }

  @Override
  public long authBaseStateGas() {
    return delegate.authBaseStateGas();
  }

  @Override
  public long authBaseExecutionGas() {
    return delegate.authBaseExecutionGas();
  }

  @Override
  public long emptyAccountDelegationStateGas() {
    return delegate.emptyAccountDelegationStateGas();
  }

  @Override
  public long transactionExecutionGasLimit() {
    return transactionExecutionGasLimit;
  }

  @Override
  public boolean isActive() {
    return delegate.isActive();
  }
}
