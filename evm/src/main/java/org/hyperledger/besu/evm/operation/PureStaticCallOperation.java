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

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

/**
 * STATICCALL in the EIP-8141 pure context of a proof frame's verifier: a call to an account other
 * than an active precompile halts, so the verifier uses only its own code and the precompiles.
 */
public class PureStaticCallOperation extends StaticCallOperation {

  private static final OperationResult NOT_A_PRECOMPILE =
      new OperationResult(0L, ExceptionalHaltReason.INVALID_OPERATION);

  /**
   * Instantiates the operation.
   *
   * @param gasCalculator the gas calculator
   */
  public PureStaticCallOperation(final GasCalculator gasCalculator) {
    super(gasCalculator);
  }

  @Override
  public OperationResult execute(final MessageFrame frame, final EVM evm) {
    if (!gasCalculator().isPrecompile(to(frame))) {
      return NOT_A_PRECOMPILE;
    }
    return super.execute(frame, evm);
  }
}
