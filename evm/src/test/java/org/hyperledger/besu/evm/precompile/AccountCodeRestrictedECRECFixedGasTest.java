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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.fluent.SimpleWorld;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.processor.MessageCallProcessor;
import org.hyperledger.besu.evm.testutils.FakeBlockValues;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;

import java.math.BigInteger;
import java.util.Deque;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8151 {@code ecRecover} called with a fixed gas amount, as bytecode on the Bogota EVM with the
 * Bogota precompiles. The base cost is {@code 3000 - 2 * WARM_ACCESS = 2800} so that a {@code
 * STATICCALL(3000, 1, ...)} still recovers a warm signer, while a cold signer needs 5900.
 */
class AccountCodeRestrictedECRECFixedGasTest {

  private static final Bytes INPUT =
      Bytes.fromHexString(
          "0x0049872459827432342344987245982743234234498724598274323423429943000000000000000000000000000000000000000000000000000000000000001be8359c341771db7f9ea3a662a1741d27775ce277961470028e054ed3285aab8e31f63eaac35c4e6178abbc2a1073040ac9bbb0b67f2bc89a2e9593ba9abe8c53");

  /** INPUT with a zero signature, which recovers nothing. */
  private static final Bytes UNRECOVERABLE_INPUT =
      Bytes.concatenate(INPUT.slice(0, 64), Bytes.wrap(new byte[64]));

  private static final Address SIGNER =
      Address.fromHexString("0x0c65a9d9ffc02c7c99e36e32ce0f950c7804ceda");
  private static final Address CALLER = Address.fromHexString("0xca11e4");

  private static final Bytes32 SIGNER_WORD = Bytes32.leftPad(SIGNER.getBytes());

  /** One call: the input, whether the signer is warmed first, and the gas the call forwards. */
  private record FixedGasCall(
      String name, Bytes input, boolean warmSigner, long gas, boolean succeeds, Bytes32 output) {
    @Override
    public String toString() {
      return name;
    }
  }

  static Stream<Arguments> fixedGasCalls() {
    final Stream<FixedGasCall> calls =
        Stream.of(
            new FixedGasCall("warm signer, 3000 gas", INPUT, true, 3_000L, true, SIGNER_WORD),
            new FixedGasCall("warm signer, 2999 gas", INPUT, true, 2_999L, false, Bytes32.ZERO),
            new FixedGasCall("cold signer, 3000 gas", INPUT, false, 3_000L, false, Bytes32.ZERO),
            new FixedGasCall("cold signer, 5899 gas", INPUT, false, 5_899L, false, Bytes32.ZERO),
            new FixedGasCall("cold signer, 5900 gas", INPUT, false, 5_900L, true, SIGNER_WORD),
            new FixedGasCall(
                "failed recovery, 2800 gas",
                UNRECOVERABLE_INPUT,
                false,
                2_800L,
                true,
                Bytes32.ZERO),
            new FixedGasCall(
                "failed recovery, 2799 gas",
                UNRECOVERABLE_INPUT,
                false,
                2_799L,
                false,
                Bytes32.ZERO));
    return calls.flatMap(
        call ->
            Stream.of(
                Arguments.of("EVM v1", TestEvmConfigurations.EVM_V1, call),
                Arguments.of("EVM v2", TestEvmConfigurations.EVM_V2, call)));
  }

  @ParameterizedTest(name = "{0}, {2}")
  @MethodSource("fixedGasCalls")
  void aFixedGasCallRecoversOnlyWhenTheGasCoversTheCodeCheck(
      final String evmName, final EvmConfiguration evmConfiguration, final FixedGasCall call) {
    final Bytes output = run(evmConfiguration, call.input(), call.warmSigner(), call.gas());

    assertThat(output.slice(0, 32)).isEqualTo(call.output());
    assertThat(output.slice(32, 32)).isEqualTo(Bytes32.leftPad(Bytes.of(call.succeeds() ? 1 : 0)));
  }

  /**
   * Runs the caller's code: BALANCE(SIGNER) to warm the signer if asked, then STATICCALL(gas, 0x01,
   * 0, 128, 0x80, 32) over the input, storing the success flag at 0xa0, then RETURN(0x80, 0x40).
   *
   * @return the word ecRecover returned, then the STATICCALL success flag
   */
  private static Bytes run(
      final EvmConfiguration evmConfiguration,
      final Bytes input,
      final boolean warmSigner,
      final long gas) {
    final StringBuilder code = new StringBuilder();
    if (warmSigner) {
      // PUSH20 SIGNER BALANCE POP
      code.append("73").append(SIGNER.getBytes().toUnprefixedHexString()).append("3150");
    }
    for (int word = 0; word < 4; word++) {
      // PUSH32 word PUSH1 offset MSTORE
      code.append("7f")
          .append(input.slice(word * 32, 32).toUnprefixedHexString())
          .append(String.format("60%02x52", word * 32));
    }
    // MSTORE(0x80, 0); STATICCALL(gas, 0x01, 0, 128, 0x80, 32); MSTORE(0xa0, success)
    code.append("5f608052")
        .append("602060806080")
        .append("5f")
        .append("6001")
        .append(String.format("61%04x", gas))
        .append("fa")
        .append("60a052");
    // RETURN(0x80, 0x40)
    code.append("60406080f3");

    final GasCalculator gasCalculator = new BogotaGasCalculator();
    final EVM evm = MainnetEVMs.bogota(gasCalculator, BigInteger.ONE, evmConfiguration);
    final MessageCallProcessor processor =
        new MessageCallProcessor(evm, MainnetPrecompiledContracts.bogota(gasCalculator));

    final SimpleWorld world = new SimpleWorld();
    world.createAccount(SIGNER, 1, Wei.ONE);
    final Bytes callerCode = Bytes.fromHexString(code.toString());
    world.createAccount(CALLER, 1, Wei.ONE).setCode(callerCode);
    final MessageFrame frame =
        MessageFrame.builder()
            .enableEvmV2(evmConfiguration.enableEvmV2())
            .type(MessageFrame.Type.MESSAGE_CALL)
            .worldUpdater(world.updater())
            .initialGas(1_000_000L)
            .address(CALLER)
            .originator(Address.ZERO)
            .gasPrice(Wei.ONE)
            .blobGasPrice(Wei.ONE)
            .inputData(Bytes.EMPTY)
            .sender(Address.ZERO)
            .value(Wei.ZERO)
            .apparentValue(Wei.ZERO)
            .contract(CALLER)
            .code(new Code(callerCode))
            .blockValues(new FakeBlockValues(1337))
            .completer(__ -> {})
            .miningBeneficiary(Address.ZERO)
            .blockHashLookup((__, number) -> Hash.hash(Words.longBytes(number)))
            .build();
    final Deque<MessageFrame> frames = frame.getMessageFrameStack();
    while (!frames.isEmpty()) {
      processor.process(frames.peekFirst());
    }
    assertThat(frame.getState()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    return frame.getOutputData();
  }
}
