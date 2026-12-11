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
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.processor.MessageCallProcessor;
import org.hyperledger.besu.evm.testutils.FakeBlockValues;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;

import java.math.BigInteger;
import java.util.Deque;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

/**
 * EIP-8151 vouched signatures, run as bytecode on the Bogota EVM with the Bogota precompiles: an
 * account with contract code writes the vouch slot with TSTORE, and another account calls
 * ECRECOVER.
 */
class AccountCodeRestrictedECRECVouchingTest {

  private static final Bytes INPUT =
      Bytes.fromHexString(
          "0x0049872459827432342344987245982743234234498724598274323423429943000000000000000000000000000000000000000000000000000000000000001be8359c341771db7f9ea3a662a1741d27775ce277961470028e054ed3285aab8e31f63eaac35c4e6178abbc2a1073040ac9bbb0b67f2bc89a2e9593ba9abe8c53");
  private static final Address SIGNER =
      Address.fromHexString("0x0c65a9d9ffc02c7c99e36e32ce0f950c7804ceda");
  private static final Address CALLER = Address.fromHexString("0xca11e4");
  private static final String SLOT =
      AccountCodeRestrictedECRECPrecompiledContract.vouchSlot(INPUT).toUnprefixedHexString();

  // PUSH1 1 PUSH32 slot TSTORE
  private static final String VOUCH = "60017f" + SLOT + "5d";
  // PUSH0 PUSH32 slot TSTORE
  private static final String CLEAR = "5f7f" + SLOT + "5d";
  private static final String STOP = "00";
  // PUSH0 PUSH0 REVERT
  private static final String REVERT = "5f5ffd";
  // CALL(GAS, SIGNER, 0, 0, 0, 0, 0) POP
  private static final String CALL_SIGNER =
      "5f5f5f5f5f73" + SIGNER.getBytes().toUnprefixedHexString() + "5af150";

  private static final Bytes RECOVERED =
      Bytes.concatenate(Bytes32.leftPad(SIGNER.getBytes()), Bytes32.leftPad(Bytes.of(32)));
  private static final Bytes NOTHING = Bytes.wrap(new byte[64]);

  private final GasCalculator gasCalculator = new BogotaGasCalculator();
  private final EVM evm =
      MainnetEVMs.bogota(gasCalculator, BigInteger.ONE, TestEvmConfigurations.EVM_V1);
  private final MessageCallProcessor processor =
      new MessageCallProcessor(evm, MainnetPrecompiledContracts.bogota(gasCalculator));

  @Test
  void ecrecoverRefusesAContractSignerThatHasNotVouched() {
    assertThat(run(STOP, ecrecover())).isEqualTo(NOTHING);
  }

  @Test
  void ecrecoverReturnsAContractSignerThatVouched() {
    assertThat(run(VOUCH + STOP, CALL_SIGNER + ecrecover())).isEqualTo(RECOVERED);
  }

  /** While the vouch is set, every call with the same input recovers the signer. */
  @Test
  void aVouchLastsForLaterCallsInTheTransaction() {
    assertThat(run(VOUCH + STOP, CALL_SIGNER + ecrecover() + ecrecover())).isEqualTo(RECOVERED);
  }

  @Test
  void aRevertedVouchVouchesForNothing() {
    assertThat(run(VOUCH + REVERT, CALL_SIGNER + ecrecover())).isEqualTo(NOTHING);
  }

  @Test
  void aClearedVouchVouchesForNothing() {
    assertThat(run(VOUCH + CLEAR + STOP, CALL_SIGNER + ecrecover())).isEqualTo(NOTHING);
  }

  /** The caller writes the slot in its own transient storage, which vouches for nobody else. */
  @Test
  void theCallerCannotVouchForTheSigner() {
    assertThat(run(STOP, VOUCH + ecrecover())).isEqualTo(NOTHING);
  }

  /** The signer's code vouches when the slot is clear and clears it otherwise. */
  @Test
  void theSignerCanWithdrawItsVouchAfterTheCallItWasMeantFor() {
    // PUSH32 slot TLOAD PUSH1 0x4a JUMPI VOUCH STOP JUMPDEST CLEAR STOP
    final String toggle = "7f" + SLOT + "5c" + "604a" + "57" + VOUCH + STOP + "5b" + CLEAR + STOP;

    assertThat(run(toggle, CALL_SIGNER + ecrecover())).isEqualTo(RECOVERED);
    assertThat(run(toggle, CALL_SIGNER + ecrecover() + CALL_SIGNER + ecrecover()))
        .isEqualTo(NOTHING);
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
   * Runs the caller's code, followed by RETURN(0x80, 0x40), in a world where the signer holds the
   * given code.
   *
   * @return the word the last ECRECOVER returned, then its RETURNDATASIZE
   */
  private Bytes run(final String signerCode, final String callerCode) {
    final SimpleWorld world = new SimpleWorld();
    world.createAccount(SIGNER, 1, Wei.ONE).setCode(Bytes.fromHexString(signerCode));
    final Bytes code = Bytes.fromHexString(callerCode + "60406080f3");
    world.createAccount(CALLER, 1, Wei.ONE).setCode(code);
    final MessageFrame frame =
        MessageFrame.builder()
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
