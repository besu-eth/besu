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
package org.hyperledger.besu.evm.v2;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.precompile.AccountCodeRestrictedECRECPrecompiledContract;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;

import java.math.BigInteger;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The EVM of the EIP-8141 pure context, in which a proof frame's verifier runs statically. It runs
 * on the v1 interpreter only.
 */
class PureContextTest {

  private static final AmsterdamGasCalculator GAS_CALCULATOR = new AmsterdamGasCalculator();
  private static final EVM BOGOTA =
      MainnetEVMs.bogota(GAS_CALCULATOR, BigInteger.ONE, ProgramRun.V1);
  private static final EVM PURE = MainnetEVMs.pureContext(BOGOTA, precompiles());

  // The EIP-8151 ECRECOVER, which reads state.
  private static PrecompileContractRegistry precompiles() {
    final PrecompileContractRegistry registry = new PrecompileContractRegistry();
    registry.put(Address.ECREC, new AccountCodeRestrictedECRECPrecompiledContract(GAS_CALCULATOR));
    return registry;
  }

  private static ProgramRun.Outcome run(final EVM evm, final Bytes code) {
    return ProgramRun.run(evm, code, Bytes.EMPTY, Bytes.EMPTY, 100_000L, true, List.of());
  }

  /** Seven PUSH0, enough operands for any operation, then the operation. */
  private static Bytes withOperands(final int opcode) {
    return Bytes.concatenate(Bytes.repeat((byte) 0x5f, 7), Bytes.of(opcode));
  }

  /**
   * What reads the call's context, other accounts, the chain, the block or the transaction, CALL,
   * CALLCODE and DELEGATECALL, and the operations of EIP-8141 and of later EIPs.
   */
  @ParameterizedTest(name = "{0}")
  @ValueSource(
      strings = {
        "0x30", "0x31", "0x32", "0x33", "0x3a", "0x3b", "0x3c", "0x3f", "0x40", "0x41", "0x42",
        "0x43", "0x44", "0x45", "0x46", "0x47", "0x48", "0x49", "0x4a", "0x4b", "0x54", "0x5c",
        "0xf1", "0xf2", "0xf4", "0xa7", "0xaa", "0xb0", "0xb1", "0xb2", "0xb3", "0xb4", "0xb6",
        "0xb7"
      })
  void readsAndLaterOperationsHalt(final String opcode) {
    final ProgramRun.Outcome outcome = run(PURE, withOperands(Integer.decode(opcode)));

    assertThat(outcome.state()).isEqualTo(MessageFrame.State.COMPLETED_FAILED);
    assertThat(outcome.haltReason()).isEqualTo("INVALID_OPERATION");
  }

  @Test
  void aReadThatHaltsThereRunsInTheForkEvm() {
    // ADDRESS; STOP
    final Bytes code = Bytes.fromHexString("0x3000");

    assertThat(run(BOGOTA, code).state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    assertThat(run(PURE, code).state()).isEqualTo(MessageFrame.State.COMPLETED_FAILED);
  }

  @Test
  void computingOverTheInputAndGasCompletes() {
    // CALLDATASIZE PUSH0 PUSH0 CALLDATACOPY CALLDATASIZE PUSH0 KECCAK256 PUSH0 MSTORE CALLVALUE POP
    // GAS POP CODESIZE POP PUSH1 0x20 PUSH0 RETURN
    final Bytes code = Bytes.fromHexString("0x365f5f37365f205f5234505a50385060205ff3");

    assertThat(run(PURE, code).state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
  }

  @Test
  void staticCallReachesOnlyAPrecompile() {
    // PUSH0 PUSH0 PUSH0 PUSH0 PUSH1 0x04 GAS STATICCALL STOP: the identity precompile
    final Bytes toPrecompile = Bytes.fromHexString("0x5f5f5f5f60045afa00");
    // PUSH0 PUSH0 PUSH0 PUSH0 PUSH3 CALLEE GAS STATICCALL STOP
    final Bytes toContract = Bytes.fromHexString("0x5f5f5f5f62ca11ee5afa00");

    assertThat(run(PURE, toPrecompile).state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
    final ProgramRun.Outcome outcome = run(PURE, toContract);
    assertThat(outcome.state()).isEqualTo(MessageFrame.State.COMPLETED_FAILED);
    assertThat(outcome.haltReason()).isEqualTo("INVALID_OPERATION");
    assertThat(run(BOGOTA, toContract).state()).isEqualTo(MessageFrame.State.COMPLETED_SUCCESS);
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(
      strings = {
        // PUSH0 PUSH0 PUSH0 PUSH0 PUSH1 0x01 GAS STATICCALL STOP: ECRECOVER reads state
        "0x5f5f5f5f60015afa00",
        // PUSH0 PUSH0 PUSH0 PUSH0 PUSH2 0x81a1 GAS STATICCALL STOP: a protocol verifier
        "0x5f5f5f5f6181a15afa00"
      })
  void staticCallToAStatefulPrecompileOrAProtocolVerifierHalts(final String code) {
    final ProgramRun.Outcome outcome = run(PURE, Bytes.fromHexString(code));

    assertThat(outcome.state()).isEqualTo(MessageFrame.State.COMPLETED_FAILED);
    assertThat(outcome.haltReason()).isEqualTo("INVALID_OPERATION");
  }
}
