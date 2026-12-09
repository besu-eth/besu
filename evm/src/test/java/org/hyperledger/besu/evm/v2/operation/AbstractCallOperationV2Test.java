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
package org.hyperledger.besu.evm.v2.operation;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.fluent.SimpleWorld;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.Operation.OperationResult;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;

import java.math.BigInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AbstractCallOperationV2Test {

  private static final Address STATE_CONTEXT =
      Address.fromHexString("0x00000000000000000000000000ca110b15012381");
  private static final long INITIAL_GAS = 1_000_000L;

  private final GasCalculator gasCalculator = new AmsterdamGasCalculator();
  private final EVM evm =
      MainnetEVMs.amsterdam(gasCalculator, BigInteger.ONE, TestEvmConfigurations.EVM_V2);

  @Test
  void callThatIsNotEnteredReportsTheChildGasOfACallThatIsEntered() {
    final Address newAccount = Address.fromHexString("0x00000000000000000000000000000000000000c4");

    final MessageFrame entered = valueCall(Wei.ONE, newAccount, INITIAL_GAS);
    new CallOperationV2(gasCalculator).execute(entered, evm);
    final long enteredChildGas = entered.getMessageFrameStack().peek().getRemainingGas();

    final MessageFrame notEntered = valueCall(Wei.of(2), newAccount, INITIAL_GAS);
    final OperationResult result = new CallOperationV2(gasCalculator).execute(notEntered, evm);

    assertThat(result.getSoftFailureReason()).isPresent();
    assertThat(result.getGasAvailableForChildCall()).hasValue(enteredChildGas);
  }

  private MessageFrame valueCall(final Wei value, final Address to, final long gas) {
    final SimpleWorld world = new SimpleWorld();
    world.createAccount(STATE_CONTEXT, 1L, Wei.ONE);
    return new TestMessageFrameBuilderV2()
        .worldUpdater(world)
        .address(STATE_CONTEXT)
        .contract(STATE_CONTEXT)
        .initialGas(INITIAL_GAS)
        .pushStackItem(Bytes.EMPTY) // output size
        .pushStackItem(Bytes.EMPTY) // output offset
        .pushStackItem(Bytes.EMPTY) // input size
        .pushStackItem(Bytes.EMPTY) // input offset
        .pushStackItem(value)
        .pushStackItem(to.getBytes())
        .pushStackItem(Bytes.ofUnsignedLong(gas))
        .build();
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "0x07",
    "0x0100000000000000000000000000000000000000000000000000000000000000",
    "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
  })
  void readsTheValueOfACall(final String value) {
    assertThat(AbstractCallOperationV2.readCallValue(callStack(value), 3))
        .isEqualTo(Wei.wrap(Bytes32.fromHexStringLenient(value)));
  }

  @Test
  void readsNoValueAsTheSharedZero() {
    assertThat(AbstractCallOperationV2.readCallValue(callStack("0x00"), 3)).isSameAs(Wei.ZERO);
  }

  /** A stack whose third item from the top holds the value, and whose other items are not zero. */
  private static long[] callStack(final String value) {
    final long[] stack = new long[12];
    StackUtil.setBytes32(Bytes32.fromHexStringLenient(value), stack, 0);
    StackUtil.setBytes32(Bytes32.fromHexStringLenient("0xaa"), stack, 1);
    StackUtil.setBytes32(Bytes32.fromHexStringLenient("0xbb"), stack, 2);
    return stack;
  }
}
