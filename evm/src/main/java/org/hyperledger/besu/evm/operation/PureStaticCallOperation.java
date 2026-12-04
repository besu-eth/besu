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
package org.hyperledger.besu.evm.operation;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.util.Set;

/**
 * STATICCALL in the EIP-8141 pure context of a proof frame's verifier: a call to an account other
 * than an active precompile, or to a precompile that reads state, halts, so the verifier uses only
 * its own code and the precompiles.
 */
public class PureStaticCallOperation extends StaticCallOperation {

  private static final OperationResult NOT_A_PURE_PRECOMPILE =
      new OperationResult(0L, ExceptionalHaltReason.INVALID_OPERATION);

  private final Set<Address> statefulPrecompiles;

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   * @param statefulPrecompiles the active precompiles that read state
   */
  public PureStaticCallOperation(
      final GasCalculator gasCalculator, final Set<Address> statefulPrecompiles) {
    super(gasCalculator);
    this.statefulPrecompiles = statefulPrecompiles;
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    final Address to = to(frame);
    if (!gasCalculator().isPrecompile(to) || statefulPrecompiles.contains(to)) {
      return NOT_A_PURE_PRECOMPILE;
    }
    return super.execute(frame, evm);
  }
}
