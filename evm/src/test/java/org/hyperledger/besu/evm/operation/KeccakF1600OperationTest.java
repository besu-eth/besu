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

import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.internal.UnderflowException;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.v2.operation.KeccakF1600OperationV2;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;

import java.math.BigInteger;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8563 KECCAKF1600 on EVM v1 and v2, over the test cases of ethereum/EIPs#12961 (ecefb18d, with
 * the extra vectors of 038afec4).
 */
class KeccakF1600OperationTest {

  private static final Bytes ZERO_OUT =
      Bytes.fromHexString(
          "0x"
              + "e7dde140798f25f18a47c033f9ccd584eea95aa61e2698d54d49806f304715bd"
              + "57d05362054e288bd46f8e7f2da497ffc44746a4a0e5fe90762e19d60cda5b8c"
              + "9c05191bf7a630ad64fc8fd0b75a933035d617233fa95aeb0321710d26e6a6a9"
              + "5f55cfdb167ca58126c84703cd31b8439f56a5111a2ff20161aed9215a63e505"
              + "f270c98cf2febe641166c47b95703661cb0ed04f555a7cb8c832cf1c8ae83e8c"
              + "14263aae22790c94e409c5a224f94118c26504e72635f5163ba1307fe944f675"
              + "49a2ec5c7bfff1ea");

  private static final Bytes SHA3_256_BLOCK_OUT =
      Bytes.fromHexString(
          "0x"
              + "a7ffc6f8bf1ed76651c14756a061d662f580ff4de43b49fa82d80a4b80f8434a"
              + "5266beb7346bf3e26695ccca215987ff89bab376577bd9803b316afc55bdde28"
              + "cc8ee4f1193dac03e934e4c1ec3a1978791ee8af23a987c2331f6001e34a6821"
              + "5fe7099e467e2e28b8b682c2d21e7dd14e43afadd2e050f0b089a96afbf67553"
              + "1ef1fa3260b9c6c2b2a155f0d34d6863b2c28e988b3908d926d30b3e90103f91"
              + "1798474d6634fc3358de8f071a5c712b79973651927c0b145eebbdaaa7437385"
              + "e5707bfb0e6e1392");

  private static final Bytes CHAINED_OUT =
      Bytes.fromHexString(
          "0x"
              + "3ccb6ef94d955c2d6db55770d02c336a6c6bd770128d3d0994d06955b2d9208a"
              + "56f1e7e5994f9c4f38fb65daa2b957f90daf7512ae3d7785f710d8c347f2f4fa"
              + "59879af7e69e1b1f25b498ee0fccfee4a168ceb9b661ce684f978fbac466eade"
              + "f5b1af6e833dc433d9db1927045406e065128309f0a9f87c434717bfa64954fd"
              + "404b99d833addd9774e70b5dfcd5ea483cb0b755eec8b8e3e9429e646e22a091"
              + "7bddbae729310e90e8cca3fac59e2a20b63d1c4e4602345b59104ca4624e9f60"
              + "5cbf8f6ad26cd020");

  private static final long GAS = 1_000_000L;

  enum Interpreter {
    V1,
    V2
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void isDefinedFromBogota(final Interpreter interpreter) {
    final EVM amsterdam =
        MainnetEVMs.amsterdam(
            new AmsterdamGasCalculator(), BigInteger.ONE, configuration(interpreter));
    assertThat(amsterdam.getOperationsUnsafe()[KeccakF1600Operation.OPCODE].getName())
        .isEqualTo("INVALID");

    final Operation bogota = operation(interpreter);
    assertThat(bogota.getName()).isEqualTo("KECCAKF1600");
    assertThat(bogota.getOpcode()).isEqualTo(0x21);
    assertThat(bogota)
        .isInstanceOf(
            interpreter == Interpreter.V1
                ? KeccakF1600Operation.class
                : KeccakF1600OperationV2.class);
  }

  static Stream<Arguments> permutations() {
    final MutableBytes sha3Block = MutableBytes.create(160);
    sha3Block.set(0, (byte) 0x06);
    sha3Block.set(135, (byte) 0x80);
    final Bytes ffs = Bytes.repeat((byte) 0xff, 25);
    final Bytes chainedMemory = Bytes.concatenate(ffs, ZERO_OUT, Bytes.repeat((byte) 0xff, 31));
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    // Vector 1: all-zero state from empty memory
                    Arguments.of(
                        interpreter, "all-zero state", Bytes.EMPTY, 0L, false, 81L, 224, ZERO_OUT),
                    // Vector 1 in a static frame
                    Arguments.of(
                        interpreter, "static frame", Bytes.EMPTY, 0L, true, 81L, 224, ZERO_OUT),
                    // Vector 2: padded empty SHA3-256 block, memory expanded from 5 words to 7
                    Arguments.of(
                        interpreter,
                        "SHA3-256 block",
                        sha3Block,
                        0L,
                        false,
                        66L,
                        224,
                        SHA3_256_BLOCK_OUT),
                    // 038afec4 case 4: dense state at an unaligned offset in pre-expanded memory
                    Arguments.of(
                        interpreter,
                        "unaligned dense state",
                        chainedMemory,
                        25L,
                        false,
                        60L,
                        256,
                        CHAINED_OUT),
                    // Word boundary: offset 24 ends on a word, offset 25 needs one more
                    Arguments.of(
                        interpreter, "offset 24", Bytes.EMPTY, 24L, false, 81L, 224, ZERO_OUT),
                    Arguments.of(
                        interpreter, "offset 25", Bytes.EMPTY, 25L, false, 84L, 256, ZERO_OUT)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("permutations")
  void permutesTheStateInPlace(
      final Interpreter interpreter,
      final String name,
      final Bytes memory,
      final long offset,
      final boolean isStatic,
      final long expectedCost,
      final int expectedMemorySize,
      final Bytes expectedState) {
    final MessageFrame frame = frame(interpreter, memory, offset, GAS, isStatic);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isNull();
    assertThat(result.getGasCost()).isEqualTo(expectedCost);
    assertThat(frame.memoryByteSize()).isEqualTo(expectedMemorySize);
    // Zero-extended memory with the permuted state over it: the bytes around it are unchanged
    final MutableBytes expectedMemory = MutableBytes.create(expectedMemorySize);
    memory.copyTo(expectedMemory, 0);
    expectedState.copyTo(expectedMemory, (int) offset);
    assertThat(frame.readMemory(0, expectedMemorySize)).isEqualTo(expectedMemory);
    assertStackIsEmpty(interpreter, frame);
  }

  static Stream<Arguments> outOfGas() {
    final Bytes preExpanded = Bytes.repeat((byte) 0x5a, 224);
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                    Arguments.of(interpreter, "empty memory", Bytes.EMPTY, 80L),
                    Arguments.of(interpreter, "pre-expanded memory", preExpanded, 59L)));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("outOfGas")
  void haltsOneGasShortWithoutTouchingMemory(
      final Interpreter interpreter, final String name, final Bytes memory, final long gas) {
    final MessageFrame frame = frame(interpreter, memory, 0L, gas, false);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isEqualTo(ExceptionalHaltReason.INSUFFICIENT_GAS);
    assertThat(result.getGasCost()).isEqualTo(gas + 1);
    assertThat(frame.memoryByteSize()).isEqualTo(memory.size());
    assertThat(frame.readMemory(0, memory.size())).isEqualTo(memory);
  }

  static Stream<Arguments> overflowingOffsets() {
    final BigInteger twoTo256 = BigInteger.TWO.pow(256);
    return Stream.of(Interpreter.values())
        .flatMap(
            interpreter ->
                Stream.of(
                        BigInteger.TWO.pow(64).subtract(BigInteger.valueOf(200)),
                        twoTo256.subtract(BigInteger.valueOf(231)),
                        twoTo256.subtract(BigInteger.valueOf(201)),
                        twoTo256.subtract(BigInteger.valueOf(200)),
                        twoTo256.subtract(BigInteger.ONE))
                    .map(offset -> Arguments.of(interpreter, offset)));
  }

  @ParameterizedTest(name = "{0} offset {1}")
  @MethodSource("overflowingOffsets")
  void haltsOutOfGasOnAnOffsetBeyondAnyMemory(
      final Interpreter interpreter, final BigInteger offset) {
    final Bytes32 offsetWord = Bytes32.leftPad(Bytes.wrap(offset.toByteArray()).trimLeadingZeros());
    final MessageFrame frame = frame(interpreter, Bytes.EMPTY, offsetWord, GAS, false);

    final Operation.OperationResult result = operation(interpreter).execute(frame, null);

    assertThat(result.getHaltReason()).isEqualTo(ExceptionalHaltReason.INSUFFICIENT_GAS);
    assertThat(frame.memoryByteSize()).isZero();
  }

  @ParameterizedTest
  @EnumSource(Interpreter.class)
  void haltsOnAnEmptyStack(final Interpreter interpreter) {
    final Operation operation = operation(interpreter);
    switch (interpreter) {
      // EVM v1 reports the underflow by throwing, and its loop turns that into the halt
      case V1 ->
          assertThatThrownBy(() -> operation.execute(new TestMessageFrameBuilder().build(), null))
              .isInstanceOf(UnderflowException.class);
      case V2 ->
          assertThat(
                  operation.execute(new TestMessageFrameBuilderV2().build(), null).getHaltReason())
              .isEqualTo(ExceptionalHaltReason.INSUFFICIENT_STACK_ITEMS);
    }
  }

  private static MessageFrame frame(
      final Interpreter interpreter,
      final Bytes memory,
      final long offset,
      final long gas,
      final boolean isStatic) {
    return frame(interpreter, memory, Bytes32.leftPad(Bytes.ofUnsignedLong(offset)), gas, isStatic);
  }

  private static MessageFrame frame(
      final Interpreter interpreter,
      final Bytes memory,
      final Bytes32 offset,
      final long gas,
      final boolean isStatic) {
    return switch (interpreter) {
      case V1 ->
          new TestMessageFrameBuilder()
              .initialGas(gas)
              .memory(memory)
              .isStatic(isStatic)
              .pushStackItem(offset)
              .build();
      case V2 ->
          new TestMessageFrameBuilderV2()
              .initialGas(gas)
              .memory(memory)
              .isStatic(isStatic)
              .pushStackItem(offset)
              .build();
    };
  }

  private static void assertStackIsEmpty(final Interpreter interpreter, final MessageFrame frame) {
    switch (interpreter) {
      case V1 -> assertThat(frame.stackSize()).isZero();
      case V2 -> assertThat(frame.stackTopV2()).isZero();
    }
  }

  private static EvmConfiguration configuration(final Interpreter interpreter) {
    return switch (interpreter) {
      case V1 -> TestEvmConfigurations.EVM_V1;
      case V2 -> TestEvmConfigurations.EVM_V2;
    };
  }

  private static Operation operation(final Interpreter interpreter) {
    return MainnetEVMs.bogota(new BogotaGasCalculator(), BigInteger.ONE, configuration(interpreter))
        .getOperationsUnsafe()[KeccakF1600Operation.OPCODE];
  }
}
