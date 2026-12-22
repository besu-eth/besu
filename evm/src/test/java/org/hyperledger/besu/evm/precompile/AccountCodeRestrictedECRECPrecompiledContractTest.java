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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.fluent.SimpleWorld;
import org.hyperledger.besu.evm.frame.BlockValues;
import org.hyperledger.besu.evm.frame.Eip7928AccessList;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.precompile.PrecompiledContract.PrecompileContractResult;
import org.hyperledger.besu.evm.testutils.FakeBlockValues;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;

/** EIP-8151 checks over a real {@link MessageFrame} and {@link SimpleWorld}. */
class AccountCodeRestrictedECRECPrecompiledContractTest {

  private static final Bytes INPUT =
      Bytes.fromHexString(
          "0x0049872459827432342344987245982743234234498724598274323423429943000000000000000000000000000000000000000000000000000000000000001be8359c341771db7f9ea3a662a1741d27775ce277961470028e054ed3285aab8e31f63eaac35c4e6178abbc2a1073040ac9bbb0b67f2bc89a2e9593ba9abe8c53");
  private static final Address SIGNER =
      Address.fromHexString("0x0c65a9d9ffc02c7c99e36e32ce0f950c7804ceda");
  private static final Bytes SIGNER_WORD = Bytes32.leftPad(SIGNER.getBytes());
  private static final Bytes DELEGATION =
      Bytes.concatenate(
          CodeDelegationHelper.CODE_DELEGATION_PREFIX,
          Address.fromHexString("0x00000000000000000000000000000000000000aa").getBytes());
  private static final long INITIAL_GAS = 10_000L;

  private final GasCalculator gasCalculator = new AmsterdamGasCalculator();
  private final AccountCodeRestrictedECRECPrecompiledContract contract =
      new AccountCodeRestrictedECRECPrecompiledContract(gasCalculator);
  private final Eip7928AccessList accessList = mock(Eip7928AccessList.class);
  private final long coldCost =
      gasCalculator.getColdAccountAccessCost() + gasCalculator.getWarmStorageReadCost();
  private final long warmCost = 2 * gasCalculator.getWarmStorageReadCost();

  @AfterEach
  void disableCaching() {
    AbstractPrecompiledContract.setPrecompileCaching(false);
  }

  @Test
  void chargesTheLoweredBaseCostWhereEcrecoverChargesTheFullOne() {
    assertThat(contract.gasRequirement(INPUT)).isEqualTo(2_800L);
    assertThat(new ECRECPrecompiledContract(gasCalculator).gasRequirement(INPUT)).isEqualTo(3_000L);
  }

  static Stream<Arguments> signerCode() {
    return Stream.of(
        Arguments.of("no account", null, true),
        Arguments.of("balance only", Bytes.EMPTY, true),
        Arguments.of("delegation designation", DELEGATION, true),
        Arguments.of("contract code", Bytes.fromHexString("0x60006000f3"), false),
        Arguments.of("truncated delegation", DELEGATION.slice(0, 22), false),
        Arguments.of(
            "delegation with a trailing byte", Bytes.concatenate(DELEGATION, Bytes.of(0)), false),
        Arguments.of("bare delegation prefix", CodeDelegationHelper.CODE_DELEGATION_PREFIX, false),
        // EIP-8151 permits exactly 0xef0100, so an EIP-7851 ECDSA-disabled delegation is refused.
        Arguments.of(
            "ECDSA-disabled delegation",
            Bytes.concatenate(Bytes.fromHexString("0xef0101"), DELEGATION.slice(3)),
            false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("signerCode")
  void chargesWarmsAndTouchesBeforeRestrictingOutput(
      final String name, final Bytes code, final boolean returnsSigner) {
    final SimpleWorld world = new SimpleWorld();
    if (code != null) {
      world.createAccount(SIGNER, 1, Wei.ONE).setCode(code);
    }
    final MessageFrame frame = frame(world, INITIAL_GAS);

    final PrecompileContractResult result = contract.computePrecompile(INPUT, frame);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.output()).isEqualTo(returnsSigner ? SIGNER_WORD : Bytes.EMPTY);
    assertThat(frame.getRemainingGas()).isEqualTo(INITIAL_GAS - coldCost);
    assertThat(frame.isAddressWarm(SIGNER)).isTrue();
    verify(accessList).addTouchedAccount(SIGNER);
  }

  static Stream<Arguments> accessGas() {
    return Stream.of(
        Arguments.of("cold, exact gas", false, 0L),
        Arguments.of("cold, one gas short", false, 1L),
        Arguments.of("warm, exact gas", true, 0L),
        Arguments.of("warm, one gas short", true, 1L));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("accessGas")
  void chargesAccessGasOrHaltsWithoutTouching(
      final String name, final boolean warm, final long shortfall) {
    final long cost = warm ? warmCost : coldCost;
    final long initialGas = cost - shortfall;
    final MessageFrame frame = frame(new SimpleWorld(), initialGas);
    if (warm) {
      frame.warmUpAddress(SIGNER);
    }

    final PrecompileContractResult result = contract.computePrecompile(INPUT, frame);

    if (shortfall == 0) {
      assertThat(result.isSuccessful()).isTrue();
      assertThat(result.output()).isEqualTo(SIGNER_WORD);
      assertThat(frame.getRemainingGas()).isZero();
      assertThat(frame.isAddressWarm(SIGNER)).isTrue();
      verify(accessList).addTouchedAccount(SIGNER);
    } else {
      assertThat(result.state()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
      assertThat(result.haltReason()).contains(ExceptionalHaltReason.INSUFFICIENT_GAS);
      assertThat(frame.getRemainingGas()).isEqualTo(initialGas);
      assertThat(frame.isAddressWarm(SIGNER)).isEqualTo(warm);
      verify(accessList, never()).addTouchedAccount(any());
    }
  }

  @Test
  void failedRecoveryChargesAndTouchesNothing() {
    final Bytes badSignature = Bytes.concatenate(INPUT.slice(0, 64), Bytes.wrap(new byte[64]));
    final MessageFrame frame = frame(new SimpleWorld(), INITIAL_GAS);

    final PrecompileContractResult result = contract.computePrecompile(badSignature, frame);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.output()).isEqualTo(Bytes.EMPTY);
    assertThat(frame.getRemainingGas()).isEqualTo(INITIAL_GAS);
    verify(accessList, never()).addTouchedAccount(any());
  }

  @Test
  void resultCacheHoldsTheUnrestrictedRecovery() {
    AbstractPrecompiledContract.setPrecompileCaching(true);
    final SimpleWorld withCode = new SimpleWorld();
    withCode.createAccount(SIGNER, 1, Wei.ONE).setCode(Bytes.fromHexString("0x00"));

    assertThat(contract.computePrecompile(INPUT, frame(withCode, INITIAL_GAS)).output())
        .isEqualTo(Bytes.EMPTY);
    assertThat(contract.computePrecompile(INPUT, frame(new SimpleWorld(), INITIAL_GAS)).output())
        .isEqualTo(SIGNER_WORD);
    assertThat(contract.computePrecompile(INPUT, frame(withCode, INITIAL_GAS)).output())
        .isEqualTo(Bytes.EMPTY);
  }

  @Test
  void vouchKeyIsTheHashOfTheFourInputWords() {
    assertThat(AccountCodeRestrictedECRECPrecompiledContract.vouchKey(INPUT))
        .isEqualTo(org.hyperledger.besu.crypto.Hash.keccak256(INPUT));
  }

  @Test
  void vouchKeyPadsAShortInputAndCutsALongOne() {
    final Bytes shortInput = INPUT.slice(0, 100);
    final Bytes padded = Bytes.concatenate(shortInput, Bytes.wrap(new byte[28]));
    assertThat(AccountCodeRestrictedECRECPrecompiledContract.vouchKey(shortInput))
        .isEqualTo(AccountCodeRestrictedECRECPrecompiledContract.vouchKey(padded));
    assertThat(
            AccountCodeRestrictedECRECPrecompiledContract.vouchKey(
                Bytes.concatenate(INPUT, Bytes.fromHexString("0xdeadbeef"))))
        .isEqualTo(AccountCodeRestrictedECRECPrecompiledContract.vouchKey(INPUT));
  }

  /** EIP-8565: transient storage no longer vouches, at the vouch key or at the EIP-8151 slot. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("transientSlots")
  void transientStorageVouchesForNothing(final String name, final Bytes32 slot) {
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS);
    frame.setTransientStorageValue(SIGNER, slot, Bytes32.leftPad(Bytes.of(1)));
    assertThat(contract.computePrecompile(INPUT, frame).output()).isEqualTo(Bytes.EMPTY);
  }

  static Stream<Arguments> transientSlots() {
    // keccak256("EIP-8151 vouch"), the domain prefix of the EIP-8151 transient storage slot.
    final Bytes prefix =
        org.hyperledger.besu.crypto.Hash.keccak256(
            Bytes.wrap("EIP-8151 vouch".getBytes(StandardCharsets.UTF_8)));
    return Stream.of(
        Arguments.of("vouch key", vouchKey(INPUT)),
        Arguments.of(
            "EIP-8151 slot",
            org.hyperledger.besu.crypto.Hash.keccak256(Bytes.concatenate(prefix, INPUT))));
  }

  /** A vouch is free: the call costs, warms and records exactly what a refused one does. */
  @Test
  void aVouchedSignatureReturnsTheSignerAtTheSameCost() {
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS);
    frame.setVouchStorageValue(SIGNER, vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));

    final PrecompileContractResult result = contract.computePrecompile(INPUT, frame);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.output()).isEqualTo(SIGNER_WORD);
    assertThat(frame.getRemainingGas()).isEqualTo(INITIAL_GAS - coldCost);
    assertThat(frame.isAddressWarm(SIGNER)).isTrue();
    verify(accessList).addTouchedAccount(SIGNER);
    verify(accessList, never()).addSlotAccessForAccount(any(), any());
  }

  @Test
  void aVouchedSignatureWithExtraInputBytesReturnsTheSigner() {
    final Bytes longInput = Bytes.concatenate(INPUT, Bytes.fromHexString("0xdeadbeef"));
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS);
    frame.setVouchStorageValue(SIGNER, vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));

    assertThat(contract.computePrecompile(longInput, frame).output()).isEqualTo(SIGNER_WORD);
  }

  @Test
  void aZeroVouchVouchesForNothing() {
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS);
    frame.setVouchStorageValue(SIGNER, vouchKey(INPUT), Bytes32.ZERO);

    assertThat(contract.computePrecompile(INPUT, frame).output()).isEqualTo(Bytes.EMPTY);
  }

  /** Only the recovered account's own vouch storage vouches for it. */
  @Test
  void anotherAccountCannotVouchForTheSigner() {
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS);
    frame.setVouchStorageValue(
        Address.fromHexString("0xbb"), vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));

    assertThat(contract.computePrecompile(INPUT, frame).output()).isEqualTo(Bytes.EMPTY);
  }

  /** A vouch covers one signature, not every signature over the same hash. */
  @Test
  void aVouchDoesNotCoverAnotherSignatureOfTheSameHash() {
    final SimpleWorld world = new SimpleWorld();
    final MessageFrame probe = frame(world, INITIAL_GAS);
    final Bytes otherSignature = otherSignatureOfTheSameHash();
    final Bytes otherSignerWord = contract.computePrecompile(otherSignature, probe).output();
    assertThat(otherSignerWord).isNotEqualTo(Bytes.EMPTY).isNotEqualTo(SIGNER_WORD);
    final Address otherSigner = Address.wrap(otherSignerWord.slice(12));
    world.createAccount(otherSigner, 1, Wei.ONE).setCode(Bytes.fromHexString("0x60006000f3"));

    // The other signer vouches for INPUT, which shares the hash but not v.
    final MessageFrame frame = frame(world, INITIAL_GAS);
    frame.setVouchStorageValue(otherSigner, vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));
    assertThat(contract.computePrecompile(otherSignature, frame).output()).isEqualTo(Bytes.EMPTY);

    frame.setVouchStorageValue(otherSigner, vouchKey(otherSignature), Bytes32.leftPad(Bytes.of(1)));
    assertThat(contract.computePrecompile(otherSignature, frame).output())
        .isEqualTo(otherSignerWord);
  }

  @Test
  void aVouchDoesNotWaiveTheCodeCheckCost() {
    final MessageFrame frame = frame(worldWithContractSigner(), coldCost - 1);
    frame.setVouchStorageValue(SIGNER, vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));

    final PrecompileContractResult result = contract.computePrecompile(INPUT, frame);

    assertThat(result.state()).isEqualTo(MessageFrame.State.EXCEPTIONAL_HALT);
    verify(accessList, never()).addTouchedAccount(any());
  }

  static Stream<Arguments> signersReadForTheTracer() {
    return Stream.of(
        Arguments.of("no account", null, false, SIGNER_WORD),
        Arguments.of("delegation designation", DELEGATION, false, SIGNER_WORD),
        Arguments.of(
            "contract code, refused", Bytes.fromHexString("0x60006000f3"), false, Bytes.EMPTY),
        Arguments.of(
            "contract code, vouched", Bytes.fromHexString("0x60006000f3"), true, SIGNER_WORD));
  }

  /**
   * A tracer learns of every paid read, whatever the code check decides: a refused signer's output
   * is empty, so only the read tells a tracer which account the result depends on.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("signersReadForTheTracer")
  void reportsThePaidReadToTheTracer(
      final String name, final Bytes code, final boolean vouched, final Bytes expectedOutput) {
    final SimpleWorld world = new SimpleWorld();
    if (code != null) {
      world.createAccount(SIGNER, 1, Wei.ONE).setCode(code);
    }
    final OperationTracer tracer = enabledTracer();
    final MessageFrame frame = frame(world, INITIAL_GAS, tracer);
    if (vouched) {
      frame.setVouchStorageValue(SIGNER, vouchKey(INPUT), Bytes32.leftPad(Bytes.of(1)));
    }

    final PrecompileContractResult result = contract.computePrecompile(INPUT, frame);

    assertThat(result.output()).isEqualTo(expectedOutput);
    final InOrder order = inOrder(accessList, tracer);
    order.verify(accessList).addTouchedAccount(SIGNER);
    order.verify(tracer).tracePrecompileAccountRead(frame, SIGNER);
    verify(tracer, times(1)).tracePrecompileAccountRead(any(), any());
  }

  static Stream<Arguments> callsThatReadNoAccount() {
    return Stream.of(
        Arguments.of(
            "failed recovery", Bytes.concatenate(INPUT.slice(0, 64), Bytes.wrap(new byte[64])), 0L),
        Arguments.of("code check one gas short", INPUT, 1L));
  }

  /** A call that reads no account reports no read: a failed recovery, or an unpaid code check. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("callsThatReadNoAccount")
  void reportsNoReadForACallThatReadsNoAccount(
      final String name, final Bytes input, final long shortfall) {
    final OperationTracer tracer = enabledTracer();
    final MessageFrame frame = frame(worldWithContractSigner(), coldCost - shortfall, tracer);

    contract.computePrecompile(input, frame);

    verify(tracer, never()).tracePrecompileAccountRead(any(), any());
  }

  /** A disabled tracer is never called, as for every other hook. */
  @Test
  void callsNoDisabledTracer() {
    final OperationTracer tracer = mock(OperationTracer.class);
    when(tracer.isEnabled()).thenReturn(false);
    final MessageFrame frame = frame(worldWithContractSigner(), INITIAL_GAS, tracer);

    assertThat(contract.computePrecompile(INPUT, frame).output()).isEqualTo(Bytes.EMPTY);

    verify(tracer, never()).tracePrecompileAccountRead(any(), any());
  }

  // INPUT with the other recovery id: the same hash, r and s recover a different address.
  private static Bytes otherSignatureOfTheSameHash() {
    final MutableBytes other = INPUT.mutableCopy();
    other.set(63, (byte) (INPUT.get(63) == 27 ? 28 : 27));
    return other;
  }

  private static OperationTracer enabledTracer() {
    final OperationTracer tracer = mock(OperationTracer.class);
    when(tracer.isEnabled()).thenReturn(true);
    return tracer;
  }

  private static Bytes32 vouchKey(final Bytes input) {
    return AccountCodeRestrictedECRECPrecompiledContract.vouchKey(input);
  }

  private static SimpleWorld worldWithContractSigner() {
    final SimpleWorld world = new SimpleWorld();
    world.createAccount(SIGNER, 1, Wei.ONE).setCode(Bytes.fromHexString("0x60006000f3"));
    return world;
  }

  private MessageFrame frame(final SimpleWorld world, final long gas) {
    return frame(world, gas, OperationTracer.NO_TRACING);
  }

  private MessageFrame frame(
      final SimpleWorld world, final long gas, final OperationTracer tracer) {
    final BlockValues blockValues = new FakeBlockValues(1337);
    return MessageFrame.builder()
        .type(MessageFrame.Type.MESSAGE_CALL)
        .worldUpdater(world)
        .initialGas(gas)
        .address(Address.ECREC)
        .originator(Address.ZERO)
        .gasPrice(Wei.ONE)
        .blobGasPrice(Wei.ONE)
        .inputData(INPUT)
        .sender(Address.ZERO)
        .value(Wei.ZERO)
        .apparentValue(Wei.ZERO)
        .contract(Address.ECREC)
        .code(Code.EMPTY_CODE)
        .blockValues(blockValues)
        .completer(__ -> {})
        .miningBeneficiary(Address.ZERO)
        .blockHashLookup((__, number) -> Hash.hash(Words.longBytes(number)))
        .eip7928AccessList(accessList)
        .operationTracer(tracer)
        .build();
  }
}
