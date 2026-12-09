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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import org.junit.jupiter.api.Test;

class TransactionExecutionGasLimitOverrideTest {

  @Test
  void positiveOverrideRaisesExecutionGasLimit() {
    final GasCalculator amsterdam = new AmsterdamGasCalculator();
    final GasLimitCalculator override =
        new TransactionGasLimitOverrideGasLimitCalculator(
            mock(GasLimitCalculator.class), 40_000_000L);

    final GasCalculator wrapped = override.maybeOverrideGasCalculator(amsterdam);

    assertThat(wrapped.stateGasCostCalculator().transactionExecutionGasLimit())
        .isEqualTo(40_000_000L);
    assertThat(wrapped.stateGasCostCalculator().isActive()).isTrue();
    assertThat(wrapped.getMinimumTransactionCost())
        .isEqualTo(amsterdam.getMinimumTransactionCost());
  }

  @Test
  void zeroOverrideLeavesExecutionGasLimitOnFork() {
    final GasCalculator amsterdam = new AmsterdamGasCalculator();
    final GasLimitCalculator override =
        new TransactionGasLimitOverrideGasLimitCalculator(mock(GasLimitCalculator.class), 0L);

    final GasCalculator wrapped = override.maybeOverrideGasCalculator(amsterdam);

    assertThat(wrapped).isSameAs(amsterdam);
    assertThat(wrapped.stateGasCostCalculator().transactionExecutionGasLimit())
        .isEqualTo(16_777_216L);
  }

  @Test
  void delegateWithoutOverrideLeavesCalculatorUnchanged() {
    final GasCalculator amsterdam = new AmsterdamGasCalculator();
    final GasLimitCalculator delegate = mock(GasLimitCalculator.class);
    when(delegate.maybeOverrideGasCalculator(amsterdam)).thenCallRealMethod();

    assertThat(delegate.maybeOverrideGasCalculator(amsterdam)).isSameAs(amsterdam);
  }
}
