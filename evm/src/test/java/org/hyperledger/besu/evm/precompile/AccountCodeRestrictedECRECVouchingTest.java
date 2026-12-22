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
 * EIP-8151 vouched signatures with the EIP-8565 VOUCH instruction, run as bytecode on the Bogota
 * EVM v1 and v2 with the Bogota precompiles: an account with contract code vouches, and another
 * account calls ECRECOVER.
 */
class AccountCodeRestrictedECRECVouchingTest {

  private static final Bytes INPUT =
      Bytes.fromHexString(
          "0x0049872459827432342344987245982743234234498724598274323423429943000000000000000000000000000000000000000000000000000000000000001be8359c341771db7f9ea3a662a1741d27775ce277961470028e054ed3285aab8e31f63eaac35c4e6178abbc2a1073040ac9bbb0b67f2bc89a2e9593ba9abe8c53");
  private static final Address SIGNER =
      Address.fromHexString("0x0c65a9d9ffc02c7c99e36e32ce0f950c7804ceda");
  private static final Address CALLER = Address.fromHexString("0xca11e4");
  private static final Address LIBRARY = Address.fromHexString("0x11b4a4");
  private static final String KEY =
      AccountCodeRestrictedECRECPrecompiledContract.vouchKey(INPUT).toUnprefixedHexString();

  // PUSH1 1 PUSH32 key VOUCH
  private static final String VOUCH = "60017f" + KEY + "a5";
  // PUSH0 PUSH32 key VOUCH
  private static final String CLEAR = "5f7f" + KEY + "a5";
  // PUSH1 1 PUSH32 key TSTORE
  private static final String TSTORE_KEY = "60017f" + KEY + "5d";
  private static final String STOP = "00";
  // PUSH0 PUSH0 REVERT
  private static final String REVERT = "5f5ffd";
  // CALL(GAS, SIGNER, 0, 0, 0, 0, 0) POP
  private static final String CALL_SIGNER =
      "5f5f5f5f5f73" + SIGNER.getBytes().toUnprefixedHexString() + "5af150";
  // STATICCALL(GAS, SIGNER, 0, 0, 0, 0) POP
  private static final String STATICCALL_SIGNER =
      "5f5f5f5f73" + SIGNER.getBytes().toUnprefixedHexString() + "5afa50";
  // DELEGATECALL(GAS, LIBRARY, 0, 0, 0, 0) POP
  private static final String DELEGATECALL_LIBRARY =
      "5f5f5f5f73" + LIBRARY.getBytes().toUnprefixedHexString() + "5af450";
  // The signer keeps its own record in transient slot 0: it vouches if the record is clear, and
  // clears the vouch and the record otherwise. PUSH0 TLOAD PUSH1 0x2e JUMPI VOUCH PUSH1 1 PUSH0
  // TSTORE STOP JUMPDEST CLEAR PUSH0 PUSH0 TSTORE STOP
  private static final String TOGGLE =
      "5f5c" + "602e" + "57" + VOUCH + "60015f5d" + STOP + "5b" + CLEAR + "5f5f5d" + STOP;

  private static final Bytes RECOVERED =
      Bytes.concatenate(Bytes32.leftPad(SIGNER.getBytes()), Bytes32.leftPad(Bytes.of(32)));
  private static final Bytes NOTHING = Bytes.wrap(new byte[64]);

  private final GasCalculator gasCalculator = new BogotaGasCalculator();

  static Stream<Arguments> cases() {
    final Stream<Arguments> cases =
        Stream.of(
            Arguments.of("a signer that has not vouched", STOP, ecrecover(), STOP, NOTHING),
            Arguments.of(
                "a signer that vouched", VOUCH + STOP, CALL_SIGNER + ecrecover(), STOP, RECOVERED),
            Arguments.of(
                "a vouch lasts for later calls in the transaction",
                VOUCH + STOP,
                CALL_SIGNER + ecrecover() + ecrecover(),
                STOP,
                RECOVERED),
            Arguments.of(
                "a reverted vouch", VOUCH + REVERT, CALL_SIGNER + ecrecover(), STOP, NOTHING),
            Arguments.of(
                "a cleared vouch", VOUCH + CLEAR + STOP, CALL_SIGNER + ecrecover(), STOP, NOTHING),
            Arguments.of(
                "the caller cannot vouch for the signer", STOP, VOUCH + ecrecover(), STOP, NOTHING),
            Arguments.of(
                "transient storage at the vouch key",
                TSTORE_KEY + STOP,
                CALL_SIGNER + ecrecover(),
                STOP,
                NOTHING),
            Arguments.of(
                "VOUCH halts in a static call",
                VOUCH + STOP,
                STATICCALL_SIGNER + ecrecover(),
                STOP,
                NOTHING),
            Arguments.of(
                "a library run through DELEGATECALL vouches for the signer",
                DELEGATECALL_LIBRARY + STOP,
                CALL_SIGNER + ecrecover(),
                VOUCH + STOP,
                RECOVERED),
            Arguments.of(
                "the signer vouches for the call it was meant for",
                TOGGLE,
                CALL_SIGNER + ecrecover(),
                STOP,
                RECOVERED),
            Arguments.of(
                "the signer withdraws its vouch after the call it was meant for",
                TOGGLE,
                CALL_SIGNER + ecrecover() + CALL_SIGNER + ecrecover(),
                STOP,
                NOTHING));
    return cases.flatMap(
        c ->
            Stream.of(TestEvmConfigurations.EVM_V1, TestEvmConfigurations.EVM_V2)
                .map(
                    evm -> {
                      final Object[] args = c.get();
                      return Arguments.of(
                          args[0] + (evm.enableEvmV2() ? " (EVM v2)" : " (EVM v1)"),
                          evm,
                          args[1],
                          args[2],
                          args[3],
                          args[4]);
                    }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cases")
  void ecrecoverReturnsTheSignerOnlyIfItVouched(
      final String name,
      final EvmConfiguration evmConfiguration,
      final String signerCode,
      final String callerCode,
      final String libraryCode,
      final Bytes expected) {
    assertThat(run(evmConfiguration, signerCode, callerCode, libraryCode)).isEqualTo(expected);
  }

  // Writes the input to memory, then STATICCALL(GAS, 0x01, 0, 128, 0x80, 32) POP, leaving the
  // returned word at 0x80 and RETURNDATASIZE at 0xa0. Clears 0x80 first, as an empty return
  // writes nothing.
  private static String ecrecover() {
    final StringBuilder code = new StringBuilder();
    for (int word = 0; word < 4; word++) {
      code.append("7f")
          .append(INPUT.slice(word * 32, 32).toUnprefixedHexString())
          .append(String.format("60%02x52", word * 32));
    }
    return code + "5f608052" + "602060806080" + "5f" + "6001" + "5afa50" + "3d60a052";
  }

  /**
   * Runs the caller's code, followed by RETURN(0x80, 0x40), in a world where the signer and the
   * library hold the given code.
   *
   * @return the word the last ECRECOVER returned, then its RETURNDATASIZE
   */
  private Bytes run(
      final EvmConfiguration evmConfiguration,
      final String signerCode,
      final String callerCode,
      final String libraryCode) {
    final EVM evm = MainnetEVMs.bogota(gasCalculator, BigInteger.ONE, evmConfiguration);
    final MessageCallProcessor processor =
        new MessageCallProcessor(evm, MainnetPrecompiledContracts.bogota(gasCalculator));
    final SimpleWorld world = new SimpleWorld();
    world.createAccount(SIGNER, 1, Wei.ONE).setCode(Bytes.fromHexString(signerCode));
    world.createAccount(LIBRARY, 1, Wei.ONE).setCode(Bytes.fromHexString(libraryCode));
    final Bytes code = Bytes.fromHexString(callerCode + "60406080f3");
    world.createAccount(CALLER, 1, Wei.ONE).setCode(code);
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
            .code(new Code(code))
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
