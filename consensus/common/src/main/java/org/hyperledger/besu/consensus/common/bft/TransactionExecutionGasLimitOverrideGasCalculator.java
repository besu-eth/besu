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

import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Objects;

/**
 * Wraps a {@link GasCalculator} so {@link GasCalculator#stateGasCostCalculator()} reports a BFT
 * {@code pertxgaslimit} as {@link StateGasCostCalculator#transactionExecutionGasLimit()}.
 *
 * <p>Implemented as a proxy so every other {@link GasCalculator} method keeps forwarding to the
 * fork calculator without a hand-maintained forwarder.
 */
final class TransactionExecutionGasLimitOverrideGasCalculator {

  private TransactionExecutionGasLimitOverrideGasCalculator() {}

  static GasCalculator wrap(final GasCalculator delegate, final long transactionExecutionGasLimit) {
    Objects.requireNonNull(delegate);
    final StateGasCostCalculator override =
        new TransactionExecutionGasLimitOverrideStateGasCostCalculator(
            delegate.stateGasCostCalculator(), transactionExecutionGasLimit);
    final InvocationHandler handler =
        (proxy, method, args) -> {
          if (method.getDeclaringClass() == Object.class) {
            return invokeObjectMethod(proxy, delegate, method, args);
          }
          if ("stateGasCostCalculator".equals(method.getName())
              && method.getParameterCount() == 0) {
            return override;
          }
          return method.invoke(delegate, args);
        };
    return (GasCalculator)
        Proxy.newProxyInstance(
            GasCalculator.class.getClassLoader(), new Class<?>[] {GasCalculator.class}, handler);
  }

  private static Object invokeObjectMethod(
      final Object proxy, final GasCalculator delegate, final Method method, final Object[] args) {
    return switch (method.getName()) {
      case "equals" -> proxy == args[0];
      case "hashCode" -> System.identityHashCode(proxy);
      case "toString" -> "TransactionExecutionGasLimitOverrideGasCalculator(" + delegate + ")";
      default -> throw new UnsupportedOperationException(method.getName());
    };
  }
}
