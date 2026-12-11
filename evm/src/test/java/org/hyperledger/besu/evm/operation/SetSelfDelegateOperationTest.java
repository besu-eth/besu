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
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.CODE_DELEGATION_PREFIX;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.internal.UnderflowException;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.v2.operation.OperationsV2;
import org.hyperledger.besu.evm.v2.operation.SetSelfDelegateOperationV2;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.math.BigInteger;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** EIP-7851 SETSELFDELEGATE on EVM v1 and v2. */
class SetSelfDelegateOperationTest {

  private static final Address AUTHORITY = Address.fromHexString("0xa0a0");
  private static final Address OLD_DELEGATE = Address.fromHexString("0xd1");
  private static final Address NEW_DELEGATE = Address.fromHexString("0xd2");
  private static final Bytes ENABLED = delegation(CODE_DELEGATION_PREFIX, OLD_DELEGATE);
  private static final Bytes DISABLED =
      delegation(ECDSA_DISABLED_CODE_DELEGATION_PREFIX, OLD_DELEGATE);
  private static final long GAS = 1_000_000L;
  // EIP-8038 WARM_ACCESS and ACCOUNT_WRITE.
  private static final long WARM_ACCESS = 100L;
  private static final long ACCOUNT_WRITE = 9_000L;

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
        MainnetEVMs.amsterdam(
            new AmsterdamGasCalculator(), BigInteger.ONE, EvmConfiguration.DEFAULT);
    assertThat(amsterdam.getOperationsUnsafe()[SetSelfDelegateOperation.OPCODE])
        .isInstanceOf(InvalidOperation.class);

    final Operation bogota = operation(interpreter);
    assertThat(bogota.getName()).isEqualTo("SETSELFDELEGATE");
    assertThat(bogota.getOpcode()).isEqualTo(0xA7);
    assertThat(bogota)
        .isInstanceOf(
            interpreter == Interpreter.V1
                ? SetSelfDelegateOperation.class
                : SetSelfDelegateOperationV2.class);
  }

  static Stream<Arguments> delegations() {
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    Arguments.of(interpreter, "ECDSA-enabled", ENABLED),
                    Arguments.of(interpreter, "ECDSA-disabled", DISABLED)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("delegations")
  void defersAnEcdsaDisabledDelegationAndEndsTheFrame(
      final Interpreter interpreter, final String name, final Bytes code) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(code);
    final MessageFrame frame = frame(interpreter, NEW_DELEGATE, GAS, false);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(result.getGasCost()).isEqualTo(WARM_ACCESS + ACCOUNT_WRITE);
    assertEndsTheFrame(interpreter, frame);
    assertThat(frame.getPendingDelegation()).contains(NEW_DELEGATE);
    assertThat(worldUpdater.get(AUTHORITY).getCode()).isEqualTo(code);

    frame.writePendingDelegations(worldUpdater);

    assertThat(worldUpdater.get(AUTHORITY).getCode())
        .isEqualTo(delegation(ECDSA_DISABLED_CODE_DELEGATION_PREFIX, NEW_DELEGATE));
  }

  static Stream<Arguments> writeCharges() {
    final Bytes newDisabled = delegation(ECDSA_DISABLED_CODE_DELEGATION_PREFIX, NEW_DELEGATE);
    final Bytes newEnabled = delegation(CODE_DELEGATION_PREFIX, NEW_DELEGATE);
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    Arguments.of(
                        interpreter, "the code already holds it", newDisabled, null, WARM_ACCESS),
                    Arguments.of(
                        interpreter,
                        "the code holds the delegate under 0xef0100",
                        newEnabled,
                        null,
                        WARM_ACCESS + ACCOUNT_WRITE),
                    Arguments.of(
                        interpreter, "it is already pending", ENABLED, NEW_DELEGATE, WARM_ACCESS),
                    Arguments.of(
                        interpreter,
                        "another delegate is pending, though the code holds it",
                        newDisabled,
                        OLD_DELEGATE,
                        WARM_ACCESS + ACCOUNT_WRITE)));
  }

  /**
   * EIP-7851 charges the account write only when the indicator differs from the pending one, or
   * from the code if none is pending.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("writeCharges")
  void chargesTheWriteOnlyForANewIndicator(
      final Interpreter interpreter,
      final String name,
      final Bytes code,
      final Address pending,
      final long expectedCost) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(code);
    final MessageFrame frame = frame(interpreter, NEW_DELEGATE, GAS, false);
    if (pending != null) {
      frame.setPendingDelegation(pending);
    }

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(result.getGasCost()).isEqualTo(expectedCost);
    assertThat(frame.getPendingDelegation()).contains(NEW_DELEGATE);
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void aRolledBackFrameDropsItsPendingDelegation(final Interpreter interpreter) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(ENABLED);
    final MessageFrame frame = frame(interpreter, NEW_DELEGATE, GAS, false);
    operation(interpreter).execute(frame, null);

    frame.rollback();
    frame.writePendingDelegations(worldUpdater);

    assertThat(worldUpdater.get(AUTHORITY).getCode()).isEqualTo(ENABLED);
  }

  /** EIP-7851 reads the delegate from the low 160 bits of the word and ignores the rest. */
  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void ignoresTheUpperTwelveBytesOfTheWord(final Interpreter interpreter) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(ENABLED);
    final Bytes32 dirtyWord =
        Bytes32.wrap(Bytes.concatenate(Bytes.repeat((byte) 0xff, 12), NEW_DELEGATE.getBytes()));
    final MessageFrame frame = frame(interpreter, GAS, false, dirtyWord);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(frame.getPendingDelegation()).contains(NEW_DELEGATE);
  }

  /** Stack underflow takes precedence over the static-context halt, as for SSTORE and LOG. */
  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void anEmptyStackUnderflowsInAStaticContext(final Interpreter interpreter) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(ENABLED);
    final MessageFrame frame = frame(interpreter, GAS, true);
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

  static Stream<Arguments> nonDelegatedCode() {
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    Arguments.of(interpreter, "no account", null),
                    Arguments.of(interpreter, "no code, as under construction", Bytes.EMPTY),
                    Arguments.of(interpreter, "contract code", Bytes.fromHexString("0x60006000f3")),
                    Arguments.of(interpreter, "truncated delegation", ENABLED.slice(0, 22)),
                    Arguments.of(
                        interpreter,
                        "unknown delegation prefix",
                        delegation(Bytes.fromHexString("ef0102"), OLD_DELEGATE))));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("nonDelegatedCode")
  void haltsWithoutADelegation(final Interpreter interpreter, final String name, final Bytes code) {
    if (code != null) {
      worldUpdater.getOrCreate(AUTHORITY).setCode(code);
    }
    final MessageFrame frame = frame(interpreter, NEW_DELEGATE, GAS, false);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason())
        .isEqualTo(ExceptionalHaltReason.SELF_DELEGATE_WITHOUT_DELEGATION);
    assertThat(result.getGasCost()).isEqualTo(WARM_ACCESS);
    assertThat(frame.getPendingDelegation()).isEmpty();
  }

  static Stream<Arguments> haltsBeforeRecording() {
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    Arguments.of(
                        interpreter,
                        "static context",
                        NEW_DELEGATE,
                        GAS,
                        true,
                        ExceptionalHaltReason.ILLEGAL_STATE_CHANGE),
                    Arguments.of(
                        interpreter,
                        "zero address",
                        Address.ZERO,
                        GAS,
                        false,
                        ExceptionalHaltReason.SELF_DELEGATE_TO_ZERO_ADDRESS),
                    Arguments.of(
                        interpreter,
                        "one gas short of the access",
                        NEW_DELEGATE,
                        WARM_ACCESS - 1,
                        false,
                        ExceptionalHaltReason.INSUFFICIENT_GAS),
                    Arguments.of(
                        interpreter,
                        "one gas short of the write",
                        NEW_DELEGATE,
                        WARM_ACCESS + ACCOUNT_WRITE - 1,
                        false,
                        ExceptionalHaltReason.INSUFFICIENT_GAS)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("haltsBeforeRecording")
  void haltsBeforeRecording(
      final Interpreter interpreter,
      final String name,
      final Address delegate,
      final long gas,
      final boolean isStatic,
      final ExceptionalHaltReason expectedHalt) {
    worldUpdater.getOrCreate(AUTHORITY).setCode(ENABLED);
    final MessageFrame frame = frame(interpreter, delegate, gas, isStatic);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isEqualTo(expectedHalt);
    assertThat(frame.getPendingDelegation()).isEmpty();
  }

  private static Bytes delegation(final Bytes prefix, final Address delegate) {
    return Bytes.concatenate(prefix, delegate.getBytes());
  }

  private MessageFrame frame(
      final Interpreter interpreter,
      final Address delegate,
      final long gas,
      final boolean isStatic) {
    return frame(interpreter, gas, isStatic, Bytes32.leftPad(delegate.getBytes()));
  }

  private MessageFrame frame(
      final Interpreter interpreter,
      final long gas,
      final boolean isStatic,
      final Bytes32... stack) {
    return switch (interpreter) {
      case V1 -> {
        final TestMessageFrameBuilder builder =
            new TestMessageFrameBuilder()
                .address(AUTHORITY)
                .contract(AUTHORITY)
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
                .address(AUTHORITY)
                .contract(AUTHORITY)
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

  private static void assertEndsTheFrame(final Interpreter interpreter, final MessageFrame frame) {
    assertThat(frame.getState()).isEqualTo(MessageFrame.State.CODE_SUCCESS);
    assertThat(frame.getOutputData()).isEqualTo(Bytes.EMPTY);
    switch (interpreter) {
      case V1 -> assertThat(frame.stackSize()).isZero();
      case V2 -> assertThat(frame.stackTopV2()).isZero();
    }
  }

  private static Operation operation(final Interpreter interpreter) {
    final EVM evm = MainnetEVMs.bogota(GAS_CALCULATOR, BigInteger.ONE, EvmConfiguration.DEFAULT);
    final Operation[] operations = evm.getOperationsUnsafe();
    return switch (interpreter) {
      case V1 -> operations[SetSelfDelegateOperation.OPCODE];
      case V2 ->
          OperationsV2.of(operations, evm.getGasCalculator(), evm.getEvmVersion())[
              SetSelfDelegateOperation.OPCODE];
    };
  }
}
