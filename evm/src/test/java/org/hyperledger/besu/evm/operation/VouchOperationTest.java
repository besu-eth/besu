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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.fluent.SimpleWorld;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.internal.UnderflowException;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.processor.AbstractMessageProcessor;
import org.hyperledger.besu.evm.processor.ContractCreationProcessor;
import org.hyperledger.besu.evm.processor.MessageCallProcessor;
import org.hyperledger.besu.evm.testutils.FakeBlockValues;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.v2.operation.InvalidOperationV2;
import org.hyperledger.besu.evm.v2.operation.VouchOperationV2;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.math.BigInteger;
import java.util.Deque;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** EIP-8565 VOUCH on EVM v1 and v2. */
class VouchOperationTest {

  private static final Address ACCOUNT = Address.fromHexString("0xa0a0");
  private static final Bytes32 KEY = Bytes32.fromHexStringLenient("0x2a");
  private static final Bytes32 ONE = Bytes32.leftPad(Bytes.of(1));
  private static final long GAS = 1_000_000L;

  private static final GasCalculator GAS_CALCULATOR = new BogotaGasCalculator();

  private final WorldUpdater worldUpdater = new ToyWorld().updater();

  enum Interpreter {
    V1,
    V2
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void isDefinedFromBogota(final Interpreter interpreter) {
    final EVM amsterdam =
        MainnetEVMs.amsterdam(new AmsterdamGasCalculator(), BigInteger.ONE, evm(interpreter));
    assertThat(amsterdam.getOperationsUnsafe()[VouchOperation.OPCODE])
        .isInstanceOfAny(InvalidOperation.class, InvalidOperationV2.class);

    final Operation bogota = operation(interpreter);
    assertThat(bogota.getName()).isEqualTo("VOUCH");
    assertThat(bogota.getOpcode()).isEqualTo(0xA5);
    assertThat(bogota)
        .isInstanceOf(
            interpreter == Interpreter.V1 ? VouchOperation.class : VouchOperationV2.class);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void writesTheVouchStorageOfTheExecutingAccount(final Interpreter interpreter) {
    final MessageFrame frame = frame(interpreter, GAS, false, ONE, KEY);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(result.getGasCost()).isEqualTo(100L);
    assertThat(frame.getVouchStorageValue(ACCOUNT, KEY)).isEqualTo(ONE);
    assertThat(frame.getTransientStorageValue(ACCOUNT, KEY)).isEqualTo(Bytes32.ZERO);
    assertStackIsEmpty(interpreter, frame);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void aZeroValueClearsTheVouch(final Interpreter interpreter) {
    final MessageFrame frame = frame(interpreter, GAS, false, Bytes32.ZERO, KEY);
    frame.setVouchStorageValue(ACCOUNT, KEY, ONE);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(frame.getVouchStorageValue(ACCOUNT, KEY)).isEqualTo(Bytes32.ZERO);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void haltsInAStaticContext(final Interpreter interpreter) {
    final MessageFrame frame = frame(interpreter, GAS, true, ONE, KEY);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isEqualTo(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE);
    assertThat(frame.getVouchStorageValue(ACCOUNT, KEY)).isEqualTo(Bytes32.ZERO);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void haltsOneGasShortOfTheCost(final Interpreter interpreter) {
    final MessageFrame frame = frame(interpreter, 99L, false, ONE, KEY);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isEqualTo(ExceptionalHaltReason.INSUFFICIENT_GAS);
    assertThat(frame.getVouchStorageValue(ACCOUNT, KEY)).isEqualTo(Bytes32.ZERO);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void oneStackItemUnderflows(final Interpreter interpreter) {
    final MessageFrame frame = frame(interpreter, GAS, false, KEY);
    final Operation operation = operation(interpreter);

    switch (interpreter) {
      case V1 ->
          assertThatThrownBy(() -> operation.execute(frame, null))
              .isInstanceOf(UnderflowException.class);
      case V2 ->
          assertThat(operation.execute(frame, null).getHaltReason())
              .isEqualTo(ExceptionalHaltReason.INSUFFICIENT_STACK_ITEMS);
    }
  }

  /**
   * Initcode vouches for the account being created: the caller runs CREATE with initcode PUSH1 1
   * PUSH1 0x2a VOUCH STOP and returns the created address.
   */
  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void initcodeVouchesForTheAccountBeingCreated(final Interpreter interpreter) {
    final EVM evm = MainnetEVMs.bogota(GAS_CALCULATOR, BigInteger.ONE, evm(interpreter));
    // PUSH6 initcode PUSH0 MSTORE PUSH1 6 PUSH1 0x1a PUSH0 CREATE PUSH0 MSTORE PUSH1 0x20 PUSH0
    // RETURN
    final Bytes code = Bytes.fromHexString("0x656001602aa5005f526006601a5ff05f5260205ff3");
    final SimpleWorld world = new SimpleWorld();
    world.createAccount(ACCOUNT, 1, Wei.ONE).setCode(code);
    final MessageFrame frame =
        MessageFrame.builder()
            .enableEvmV2(evm.getEvmConfiguration().enableEvmV2())
            .type(MessageFrame.Type.MESSAGE_CALL)
            .worldUpdater(world.updater())
            .initialGas(GAS)
            .address(ACCOUNT)
            .originator(Address.ZERO)
            .gasPrice(Wei.ONE)
            .blobGasPrice(Wei.ONE)
            .inputData(Bytes.EMPTY)
            .sender(Address.ZERO)
            .value(Wei.ZERO)
            .apparentValue(Wei.ZERO)
            .contract(ACCOUNT)
            .code(new Code(code))
            .blockValues(new FakeBlockValues(1337))
            .completer(__ -> {})
            .miningBeneficiary(Address.ZERO)
            .blockHashLookup((__, number) -> Hash.hash(Words.longBytes(number)))
            .build();
    final AbstractMessageProcessor call =
        new MessageCallProcessor(evm, new PrecompileContractRegistry());
    final AbstractMessageProcessor create = new ContractCreationProcessor(evm, true, List.of(), 1);
    final Deque<MessageFrame> frames = frame.getMessageFrameStack();
    while (!frames.isEmpty()) {
      final MessageFrame next = frames.peekFirst();
      (next.getType() == MessageFrame.Type.CONTRACT_CREATION ? create : call).process(next);
    }

    assertThat(frame.getState()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    final Address created = Words.toAddress(Bytes32.wrap(frame.getOutputData()));
    assertThat(created).isNotEqualTo(Address.ZERO);
    assertThat(frame.getVouchStorageValue(created, KEY)).isEqualTo(ONE);
    assertThat(frame.getVouchStorageValue(ACCOUNT, KEY)).isEqualTo(Bytes32.ZERO);
  }

  private static void assertStackIsEmpty(final Interpreter interpreter, final MessageFrame frame) {
    switch (interpreter) {
      case V1 -> assertThat(frame.stackSize()).isZero();
      case V2 -> assertThat(frame.stackTopV2()).isZero();
    }
  }

  // Items are pushed in order, so the last one is on top.
  private MessageFrame frame(
      final Interpreter interpreter,
      final long gas,
      final boolean isStatic,
      final Bytes32... stack) {
    return switch (interpreter) {
      case V1 -> {
        final TestMessageFrameBuilder builder =
            new TestMessageFrameBuilder()
                .address(ACCOUNT)
                .contract(ACCOUNT)
                .worldUpdater(worldUpdater)
                .initialGas(gas)
                .isStatic(isStatic);
        for (final Bytes32 item : stack) {
          builder.pushStackItem(item);
        }
        yield builder.build();
      }
      case V2 -> {
        final TestMessageFrameBuilderV2 builder =
            new TestMessageFrameBuilderV2()
                .address(ACCOUNT)
                .contract(ACCOUNT)
                .worldUpdater(worldUpdater)
                .initialGas(gas)
                .isStatic(isStatic);
        for (final Bytes32 item : stack) {
          builder.pushStackItem(item);
        }
        yield builder.build();
      }
    };
  }

  private static EvmConfiguration evm(final Interpreter interpreter) {
    return switch (interpreter) {
      case V1 -> TestEvmConfigurations.EVM_V1;
      case V2 -> TestEvmConfigurations.EVM_V2;
    };
  }

  private static Operation operation(final Interpreter interpreter) {
    return MainnetEVMs.bogota(GAS_CALCULATOR, BigInteger.ONE, evm(interpreter))
        .getOperationsUnsafe()[VouchOperation.OPCODE];
  }
}
