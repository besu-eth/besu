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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.prestate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.debug.TraceOptions;
import org.hyperledger.besu.ethereum.debug.TracerType;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.EvmSpecVersion;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.CancunGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.BalanceOperation;
import org.hyperledger.besu.evm.operation.CallOperation;
import org.hyperledger.besu.evm.operation.Create2Operation;
import org.hyperledger.besu.evm.operation.CreateOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.SLoadOperation;
import org.hyperledger.besu.evm.operation.SelfDestructOperation;
import org.hyperledger.besu.evm.operation.SendAllOperation;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

/**
 * Unit tests for {@link PrestateTracer} covering behaviour the Geth-captured JSON-RPC specs cannot
 * reach directly: halted-opcode discard, EIP-6780 self-destruct semantics, config-key field
 * omission, and constructor validation.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class PrestateTracerTest {

  private static final Address SENDER = Address.fromHexString("0x1111");
  private static final Address CONTRACT_A = Address.fromHexString("0x2222");
  private static final Address RECIPIENT = Address.fromHexString("0x3333");

  private ProtocolSpec protocolSpec;
  private EVM evm;
  private WorldUpdater world;

  @BeforeEach
  void setUp() {
    protocolSpec = mock(ProtocolSpec.class);
    evm = mock(EVM.class);
    when(protocolSpec.getEvm()).thenReturn(evm);
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.CANCUN);
    when(evm.getMaxInitcodeSize()).thenReturn(0xC000);
    when(evm.isDelegationIndicator(any()))
        .thenAnswer(
            invocation ->
                CodeDelegationHelper.hasEcdsaEnabledCodeDelegation(invocation.getArgument(0)));
    when(protocolSpec.getGasCalculator()).thenReturn(new CancunGasCalculator());
    world = mock(WorldUpdater.class);
  }

  private PrestateTracer newTracer(final Map<String, Object> config) {
    return new PrestateTracer(
        new TraceOptions(TracerType.PRESTATE_TRACER, null, config), protocolSpec);
  }

  private void startTransaction(final PrestateTracer tracer, final Address to) {
    final Transaction tx = mock(Transaction.class);
    when(tx.getSender()).thenReturn(SENDER);
    when(tx.isContractCreation()).thenReturn(false);
    doReturn(Optional.of(to)).when(tx).getTo();
    doReturn(Optional.empty()).when(tx).getCodeDelegationList();
    tracer.tracePrepareTransaction(world, tx);
  }

  private Account mockAccount(
      final Address address, final Wei balance, final long nonce, final Bytes code) {
    final Account account = mock(Account.class);
    when(account.getAddress()).thenReturn(address);
    when(account.getBalance()).thenReturn(balance);
    when(account.getNonce()).thenReturn(nonce);
    when(account.getCode()).thenReturn(code);
    when(account.getCodeHash()).thenReturn(code.isEmpty() ? Hash.EMPTY : Hash.hash(code));
    return account;
  }

  private MessageFrame sloadFrame(final Address self, final UInt256 key) {
    final MessageFrame frame = mock(MessageFrame.class);
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    final SLoadOperation operation = new SLoadOperation(gasCalculator);
    when(frame.getCurrentOperation()).thenReturn(operation);
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(self);
    when(frame.stackSize()).thenReturn(1);
    when(frame.getStackItem(0)).thenReturn(key);
    return frame;
  }

  private MessageFrame selfDestructFrame(
      final Address self, final Address beneficiary, final Set<Address> selfDestructs) {
    return sweepFrame(new SelfDestructOperation(null), self, beneficiary, selfDestructs);
  }

  /** {@code selfDestructs} is the set the operation leaves tagged once it has executed. */
  private MessageFrame sweepFrame(
      final Operation operation,
      final Address self,
      final Address beneficiary,
      final Set<Address> selfDestructs) {
    final MessageFrame frame = mock(MessageFrame.class);
    when(frame.getCurrentOperation()).thenReturn(operation);
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(self);
    when(frame.stackSize()).thenReturn(1);
    doReturn(beneficiary.getBytes()).when(frame).getStackItem(0);
    doReturn(selfDestructs).when(frame).getSelfDestructs();
    return frame;
  }

  private MessageFrame createFrame(final Address self) {
    final MessageFrame frame = mock(MessageFrame.class);
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    final CreateOperation operation = new CreateOperation(gasCalculator);
    when(frame.getCurrentOperation()).thenReturn(operation);
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(self);
    when(frame.stackSize()).thenReturn(3);
    when(frame.getStackItem(0)).thenReturn(UInt256.ZERO);
    when(frame.getStackItem(1)).thenReturn(UInt256.ZERO);
    when(frame.getStackItem(2)).thenReturn(UInt256.ZERO);
    return frame;
  }

  private MessageFrame create2Frame(final Address self, final long size, final long remainingGas) {
    final MessageFrame frame = mock(MessageFrame.class);
    final Create2Operation operation = new Create2Operation(new CancunGasCalculator());
    when(frame.getCurrentOperation()).thenReturn(operation);
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(self);
    when(frame.stackSize()).thenReturn(4);
    when(frame.getStackItem(0)).thenReturn(UInt256.ZERO); // value
    when(frame.getStackItem(1)).thenReturn(UInt256.ZERO); // offset
    when(frame.getStackItem(2)).thenReturn(UInt256.valueOf(size)); // size
    when(frame.getStackItem(3)).thenReturn(UInt256.ZERO); // salt
    when(frame.getRemainingGas()).thenReturn(remainingGas);
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    return frame;
  }

  private MessageFrame create2FrameV2(
      final Address self, final long size, final long remainingGas) {
    final MessageFrame frame = mock(MessageFrame.class);
    final Create2Operation operation = new Create2Operation(new CancunGasCalculator());
    when(frame.getCurrentOperation()).thenReturn(operation);
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(self);
    when(frame.runsOnEvmV2()).thenReturn(true);
    when(frame.stackTopV2()).thenReturn(4);
    when(frame.stackItemV2(0)).thenReturn(UInt256.ZERO); // value
    when(frame.stackItemV2(1)).thenReturn(UInt256.ZERO); // offset
    when(frame.stackItemV2(2)).thenReturn(UInt256.valueOf(size)); // size
    when(frame.stackItemV2(3)).thenReturn(UInt256.ZERO); // salt
    when(frame.getStackItem(anyInt())).thenThrow(new IllegalStateException("v1 stack read"));
    when(frame.stackSize()).thenThrow(new IllegalStateException("v1 stack read"));
    when(frame.getRemainingGas()).thenReturn(remainingGas);
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    return frame;
  }

  private void endTransaction(final PrestateTracer tracer) {
    tracer.traceEndTransaction(
        world, mock(Transaction.class), true, Bytes.EMPTY, List.of(), 0L, java.util.Set.of(), 0L);
  }

  @Test
  void haltedOpcodeDoesNotRecordLookup() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);
    final Account contractA = mockAccount(CONTRACT_A, Wei.of(5), 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractA);
    when(contractA.getStorageValue(UInt256.ONE)).thenReturn(UInt256.valueOf(7));

    // Halted SLOAD: snapshot read but discarded
    MessageFrame frame = sloadFrame(CONTRACT_A, UInt256.ONE);
    when(frame.getState()).thenReturn(MessageFrame.State.EXCEPTIONAL_HALT);
    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);

    final PrestateTracerResult.Prestate halted =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    // The discarded snapshot means CONTRACT_A was never recorded at all
    assertThat(halted.accounts()).doesNotContainKey(CONTRACT_A.toHexString());

    // Re-run with a committing SLOAD on a fresh tracer
    final PrestateTracer committingTracer = newTracer(Map.of());
    startTransaction(committingTracer, RECIPIENT);
    final Account contractAAgain = mockAccount(CONTRACT_A, Wei.of(5), 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAAgain);
    when(contractAAgain.getStorageValue(UInt256.ONE)).thenReturn(UInt256.valueOf(7));
    frame = sloadFrame(CONTRACT_A, UInt256.ONE);
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    committingTracer.tracePreExecution(frame);
    committingTracer.tracePostExecution(frame, null);

    final PrestateTracerResult.Prestate committed =
        (PrestateTracerResult.Prestate) committingTracer.buildResult();
    assertThat(committed.accounts().get(CONTRACT_A.toHexString()).storage())
        .containsEntry(UInt256.ONE.toHexString(), UInt256.valueOf(7).toHexString());
  }

  @Test
  void selfDestructOmitsFromPostOnlyWhenDeleted() {
    // (a) Cancun, contract A not created in tx: SELFDESTRUCT marks it deleted only via balance diff
    PrestateTracer tracer = newTracer(Map.of("diffMode", true));
    final Account contractAInitial = mockAccount(CONTRACT_A, Wei.of(10), 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAInitial);
    startTransaction(tracer, CONTRACT_A);

    final MessageFrame selfDestruct = selfDestructFrame(CONTRACT_A, SENDER, Set.of());
    when(selfDestruct.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    tracer.tracePreExecution(selfDestruct);
    tracer.tracePostExecution(selfDestruct, null);
    final Account contractAFinal = mockAccount(CONTRACT_A, Wei.ZERO, 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAFinal);
    endTransaction(tracer);

    PrestateTracerResult.Diff diff = (PrestateTracerResult.Diff) tracer.buildResult();
    assertThat(diff.post()).containsKey(CONTRACT_A.toHexString());
    assertThat(diff.post().get(CONTRACT_A.toHexString()).balance()).isEqualTo("0x0");

    // (b) Cancun, account B created in tx then self-destructed: deleted -> absent from post,
    // empty at snapshot -> pruned from pre
    tracer = newTracer(Map.of("diffMode", true));
    final Account contractAForCreate = mockAccount(CONTRACT_A, Wei.ZERO, 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAForCreate);
    startTransaction(tracer, CONTRACT_A);

    final MessageFrame create = createFrame(CONTRACT_A);
    when(create.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    final Address createdAddress =
        Address.contractAddress(CONTRACT_A, contractAForCreate.getNonce());
    tracer.tracePreExecution(create);
    tracer.tracePostExecution(create, null);

    final MessageFrame selfDestructB =
        selfDestructFrame(createdAddress, SENDER, Set.of(createdAddress));
    when(selfDestructB.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    tracer.tracePreExecution(selfDestructB);
    tracer.tracePostExecution(selfDestructB, null);
    final Account createdAccount = mockAccount(createdAddress, Wei.of(3), 1, Bytes.of(0x60, 0x00));
    when(world.get(createdAddress)).thenReturn(createdAccount);
    endTransaction(tracer);

    diff = (PrestateTracerResult.Diff) tracer.buildResult();
    assertThat(diff.post()).doesNotContainKey(createdAddress.toHexString());
    assertThat(diff.pre()).doesNotContainKey(createdAddress.toHexString());

    // (c) Pre-Cancun (Shanghai): SELFDESTRUCT always deletes
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.SHANGHAI);
    tracer = newTracer(Map.of("diffMode", true));
    final Account contractAPreCancun = mockAccount(CONTRACT_A, Wei.of(10), 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAPreCancun);
    startTransaction(tracer, CONTRACT_A);

    final MessageFrame selfDestructA = selfDestructFrame(CONTRACT_A, SENDER, Set.of(CONTRACT_A));
    when(selfDestructA.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    tracer.tracePreExecution(selfDestructA);
    tracer.tracePostExecution(selfDestructA, null);
    final Account contractAPreCancunFinal = mockAccount(CONTRACT_A, Wei.of(10), 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractAPreCancunFinal);
    endTransaction(tracer);

    diff = (PrestateTracerResult.Diff) tracer.buildResult();
    assertThat(diff.post()).doesNotContainKey(CONTRACT_A.toHexString());
    assertThat(diff.pre()).containsKey(CONTRACT_A.toHexString());
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.CANCUN);
  }

  static Stream<Arguments> createdAndSweptAccount() {
    return Stream.of(
        // EIP-6780: SELFDESTRUCT tags an account created in the same transaction
        Arguments.of(
            EvmSpecVersion.AMSTERDAM,
            new SelfDestructOperation(new CancunGasCalculator(), true),
            true),
        // EIP-4758: SENDALL never tags the account
        Arguments.of(
            EvmSpecVersion.BOGOTA, new SendAllOperation(new CancunGasCalculator()), false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("createdAndSweptAccount")
  void createdAndSweptAccountLeavesPostOnlyWhenTagged(
      final EvmSpecVersion fork, final Operation sweep, final boolean tagged) {
    when(evm.getEvmVersion()).thenReturn(fork);
    final PrestateTracer tracer = newTracer(Map.of("diffMode", true));
    final Account creator = mockAccount(CONTRACT_A, Wei.ZERO, 1, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(creator);
    startTransaction(tracer, CONTRACT_A);

    final MessageFrame create = createFrame(CONTRACT_A);
    when(create.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    final Address createdAddress = Address.contractAddress(CONTRACT_A, creator.getNonce());
    tracer.tracePreExecution(create);
    tracer.tracePostExecution(create, null);

    final MessageFrame frame =
        sweepFrame(sweep, createdAddress, SENDER, tagged ? Set.of(createdAddress) : Set.of());
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);
    final Bytes code = Bytes.of(0x60, 0x00);
    final Account sweptAccount = mockAccount(createdAddress, Wei.ZERO, 1, code);
    when(world.get(createdAddress)).thenReturn(sweptAccount);
    endTransaction(tracer);

    final PrestateTracerResult.Diff diff = (PrestateTracerResult.Diff) tracer.buildResult();
    if (tagged) {
      assertThat(diff.post()).doesNotContainKey(createdAddress.toHexString());
      assertThat(diff.pre()).doesNotContainKey(createdAddress.toHexString());
      return;
    }
    assertThat(diff.post()).containsKey(createdAddress.toHexString());
    final PrestateTracerResult.Account post = diff.post().get(createdAddress.toHexString());
    assertThat(post.nonce()).isEqualTo(1L);
    assertThat(post.code()).isEqualTo(code.toHexString());
  }

  @Test
  void disableStorageAndDisableCodeOmitFields() {
    final PrestateTracer tracer = newTracer(Map.of("disableStorage", true, "disableCode", true));
    final Account contractA = mockAccount(CONTRACT_A, Wei.of(1), 0, Bytes.of(0x60, 0x00));
    when(world.get(CONTRACT_A)).thenReturn(contractA);
    startTransaction(tracer, CONTRACT_A);

    final MessageFrame sload = sloadFrame(CONTRACT_A, UInt256.ONE);
    when(sload.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);
    tracer.tracePreExecution(sload); // disableStorage: no-op
    tracer.tracePostExecution(sload, null);
    endTransaction(tracer);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    final PrestateTracerResult.Account account = result.accounts().get(CONTRACT_A.toHexString());
    assertThat(account).isNotNull();
    assertThat(account.code()).isNull();
    assertThat(account.storage()).isNull();
    // Emptiness computed before code dropped: non-empty (code + balance) so not pruned,
    // and the code hash is still reported.
    assertThat(account.codeHash()).isEqualTo(Hash.hash(Bytes.of(0x60, 0x00)).toHexString());
    assertThat(account.balance()).isEqualTo("0x1");
  }

  @Test
  void includeEmptyKeepsEmptyAccounts() {
    final PrestateTracer tracer = newTracer(Map.of("includeEmpty", true));
    when(world.get(RECIPIENT)).thenReturn(null);
    startTransaction(tracer, RECIPIENT);
    endTransaction(tracer);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    final PrestateTracerResult.Account account = result.accounts().get(RECIPIENT.toHexString());
    assertThat(account).isNotNull();
    assertThat(account.balance()).isEqualTo("0x0");
    assertThat(account.nonce()).isNull();
    assertThat(account.code()).isNull();
    assertThat(account.codeHash()).isNull();
    assertThat(account.storage()).isNull();
  }

  @Test
  void balanceOpcodeLooksUpTarget() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);
    final Account contractA = mockAccount(CONTRACT_A, Wei.of(9), 0, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractA);

    final MessageFrame frame = mock(MessageFrame.class);
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    when(frame.getCurrentOperation()).thenReturn(new BalanceOperation(gasCalculator));
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(RECIPIENT);
    when(frame.stackSize()).thenReturn(1);
    doReturn(CONTRACT_A.getBytes()).when(frame).getStackItem(0);
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);

    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts().get(CONTRACT_A.toHexString()).balance()).isEqualTo("0x9");
  }

  private static final Address SIGNER = Address.fromHexString("0x8151");
  private static final Bytes SIGNER_CODE = Bytes.fromHexString("0x60006000f3");

  private MessageFrame precompileFrame() {
    final MessageFrame frame = mock(MessageFrame.class);
    when(frame.getWorldUpdater()).thenReturn(world);
    return frame;
  }

  /**
   * EIP-8151 ecRecover returns empty output for a signer with contract code, so the output does not
   * name the signer. The read is what puts its code in the prestate, so a replay refuses it too.
   */
  @Test
  void precompileAccountReadRecordsTheSignerWithItsCode() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);
    final Account signer = mockAccount(SIGNER, Wei.of(3), 2, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(signer);

    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    endTransaction(tracer);

    final PrestateTracerResult.Account account =
        ((PrestateTracerResult.Prestate) tracer.buildResult()).accounts().get(SIGNER.toHexString());
    assertThat(account).isNotNull();
    assertThat(account.code()).isEqualTo(SIGNER_CODE.toHexString());
    assertThat(account.codeHash()).isEqualTo(Hash.hash(SIGNER_CODE).toHexString());
    assertThat(account.balance()).isEqualTo("0x3");
    assertThat(account.nonce()).isEqualTo(2L);
  }

  /** A signer without an account reads as empty code, which a replay reproduces without it. */
  @ParameterizedTest(name = "includeEmpty: {0}")
  @ValueSource(booleans = {false, true})
  void precompileAccountReadOfAMissingSignerIsEmpty(final boolean includeEmpty) {
    final PrestateTracer tracer = newTracer(Map.of("includeEmpty", includeEmpty));
    startTransaction(tracer, RECIPIENT);
    when(world.get(SIGNER)).thenReturn(null);

    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    endTransaction(tracer);

    final Map<String, PrestateTracerResult.Account> accounts =
        ((PrestateTracerResult.Prestate) tracer.buildResult()).accounts();
    if (includeEmpty) {
      assertThat(accounts.get(SIGNER.toHexString()).balance()).isEqualTo("0x0");
    } else {
      assertThat(accounts).doesNotContainKey(SIGNER.toHexString());
    }
  }

  /** The first read of an account fixes its prestate, as for an opcode. */
  @Test
  void precompileAccountReadKeepsTheFirstSnapshot() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);
    final Account firstRead = mockAccount(SIGNER, Wei.of(3), 2, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(firstRead);
    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);

    final Account secondRead = mockAccount(SIGNER, Wei.of(4), 2, Bytes.EMPTY);
    when(world.get(SIGNER)).thenReturn(secondRead);
    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    endTransaction(tracer);

    final PrestateTracerResult.Account account =
        ((PrestateTracerResult.Prestate) tracer.buildResult()).accounts().get(SIGNER.toHexString());
    assertThat(account.code()).isEqualTo(SIGNER_CODE.toHexString());
    assertThat(account.balance()).isEqualTo("0x3");
  }

  /** In diffMode a signer that was only read is unchanged, so it appears in neither side. */
  @Test
  void diffModeOmitsASignerThatWasOnlyRead() {
    final PrestateTracer tracer = newTracer(Map.of("diffMode", true));
    startTransaction(tracer, RECIPIENT);
    final Account signer = mockAccount(SIGNER, Wei.of(3), 2, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(signer);

    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    endTransaction(tracer);

    final PrestateTracerResult.Diff diff = (PrestateTracerResult.Diff) tracer.buildResult();
    assertThat(diff.pre()).doesNotContainKey(SIGNER.toHexString());
    assertThat(diff.post()).doesNotContainKey(SIGNER.toHexString());
  }

  /** In diffMode a signer the transaction later changes keeps the code it had when read. */
  @Test
  void diffModeReportsTheChangeOfASignerReadBeforeIt() {
    final PrestateTracer tracer = newTracer(Map.of("diffMode", true));
    startTransaction(tracer, RECIPIENT);
    final Account signerBefore = mockAccount(SIGNER, Wei.of(3), 2, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(signerBefore);

    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    final Account signerAfter = mockAccount(SIGNER, Wei.of(8), 2, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(signerAfter);
    endTransaction(tracer);

    final PrestateTracerResult.Diff diff = (PrestateTracerResult.Diff) tracer.buildResult();
    assertThat(diff.pre().get(SIGNER.toHexString()).code()).isEqualTo(SIGNER_CODE.toHexString());
    assertThat(diff.pre().get(SIGNER.toHexString()).balance()).isEqualTo("0x3");
    assertThat(diff.post().get(SIGNER.toHexString()).balance()).isEqualTo("0x8");
    assertThat(diff.post().get(SIGNER.toHexString()).code()).isNull();
  }

  @Test
  void disableCodeOmitsTheSignerCodeButKeepsItsHash() {
    final PrestateTracer tracer = newTracer(Map.of("disableCode", true));
    startTransaction(tracer, RECIPIENT);
    final Account signer = mockAccount(SIGNER, Wei.ZERO, 0, SIGNER_CODE);
    when(world.get(SIGNER)).thenReturn(signer);

    tracer.tracePrecompileAccountRead(precompileFrame(), SIGNER);
    endTransaction(tracer);

    final PrestateTracerResult.Account account =
        ((PrestateTracerResult.Prestate) tracer.buildResult()).accounts().get(SIGNER.toHexString());
    assertThat(account.code()).isNull();
    assertThat(account.codeHash()).isEqualTo(Hash.hash(SIGNER_CODE).toHexString());
  }

  @Test
  void delegationTargetLookedUpForTxLevelTo() {
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.PRAGUE);
    final PrestateTracer tracer = newTracer(Map.of());
    final Bytes delegatedCode =
        Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, CONTRACT_A.getBytes());
    final Account recipientAccount = mockAccount(RECIPIENT, Wei.ZERO, 1, delegatedCode);
    when(world.get(RECIPIENT)).thenReturn(recipientAccount);
    final Account contractA = mockAccount(CONTRACT_A, Wei.of(3), 0, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractA);

    startTransaction(tracer, RECIPIENT);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts().get(CONTRACT_A.toHexString()).balance()).isEqualTo("0x3");
  }

  @Test
  void delegationTargetLookedUpForCallTarget() {
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.PRAGUE);
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);
    final Bytes delegatedCode =
        Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, CONTRACT_A.getBytes());
    final Account recipientAccount = mockAccount(RECIPIENT, Wei.ZERO, 1, delegatedCode);
    when(world.get(RECIPIENT)).thenReturn(recipientAccount);
    final Account contractA = mockAccount(CONTRACT_A, Wei.of(4), 0, Bytes.EMPTY);
    when(world.get(CONTRACT_A)).thenReturn(contractA);

    final MessageFrame frame = mock(MessageFrame.class);
    final GasCalculator gasCalculator = mock(GasCalculator.class);
    when(frame.getCurrentOperation()).thenReturn(new CallOperation(gasCalculator));
    when(frame.getWorldUpdater()).thenReturn(world);
    when(frame.getRecipientAddress()).thenReturn(SENDER);
    when(frame.stackSize()).thenReturn(7);
    doReturn(RECIPIENT.getBytes()).when(frame).getStackItem(1);
    when(frame.getState()).thenReturn(MessageFrame.State.CODE_EXECUTING);

    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts().get(CONTRACT_A.toHexString()).balance()).isEqualTo("0x4");
  }

  @Test
  void authorizationListAuthoritiesLookedUp() {
    when(evm.getEvmVersion()).thenReturn(EvmSpecVersion.PRAGUE);
    final PrestateTracer tracer = newTracer(Map.of());
    final Address authority = Address.fromHexString("0x4444");
    final Account authorityAccount = mockAccount(authority, Wei.of(2), 5, Bytes.EMPTY);
    when(world.get(authority)).thenReturn(authorityAccount);
    final Account recipientAccount = mockAccount(RECIPIENT, Wei.ZERO, 0, Bytes.EMPTY);
    when(world.get(RECIPIENT)).thenReturn(recipientAccount);

    final Transaction tx = mock(Transaction.class);
    when(tx.getSender()).thenReturn(SENDER);
    when(tx.isContractCreation()).thenReturn(false);
    doReturn(Optional.of(RECIPIENT)).when(tx).getTo();
    final org.hyperledger.besu.datatypes.CodeDelegation authorization =
        mock(org.hyperledger.besu.datatypes.CodeDelegation.class);
    when(authorization.authorizer()).thenReturn(Optional.of(authority));
    doReturn(Optional.of(List.of(authorization))).when(tx).getCodeDelegationList();
    tracer.tracePrepareTransaction(world, tx);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts().get(authority.toHexString()).balance()).isEqualTo("0x2");
  }

  @Test
  void create2SkipsShadowReadWhenInitcodeExceedsMaxSize() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);

    final MessageFrame frame = create2Frame(RECIPIENT, 0xC001, Long.MAX_VALUE);
    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);

    verify(frame, never()).shadowReadMemory(anyLong(), anyLong());
    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts()).containsOnlyKeys(SENDER.toHexString(), RECIPIENT.toHexString());
  }

  @Test
  void create2SkipsShadowReadWhenGasInsufficient() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);

    // Cost is txCreateCost (32000) + createKeccakCost + initcodeCost for a 32-byte initcode,
    // comfortably above 1_000 remaining gas.
    final MessageFrame frame = create2Frame(RECIPIENT, 32, 1_000L);
    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);

    verify(frame, never()).shadowReadMemory(anyLong(), anyLong());
    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts()).containsOnlyKeys(SENDER.toHexString(), RECIPIENT.toHexString());
  }

  @Test
  void create2SnapshotsTargetWhenAffordable() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);

    final Bytes initCode = Bytes.repeat((byte) 0x60, 32);
    final MessageFrame frame = create2Frame(RECIPIENT, 32, 100_000L);
    when(frame.shadowReadMemory(0, 32)).thenReturn(initCode);

    final Bytes32 create2Hash =
        Bytes32.wrap(
            Hash.hash(
                    Bytes.concatenate(
                        Bytes.of((byte) 0xff),
                        RECIPIENT.getBytes(),
                        Bytes32.ZERO,
                        Hash.hash(initCode).getBytes()))
                .getBytes());
    final Address expected = Address.extract(create2Hash);
    final Account expectedAccount = mockAccount(expected, Wei.of(3), 0, Bytes.EMPTY);
    when(world.get(expected)).thenReturn(expectedAccount);

    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);
    endTransaction(tracer);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts()).containsKey(expected.toHexString());
    assertThat(result.accounts().get(expected.toHexString()).balance()).isEqualTo("0x3");
  }

  @Test
  void create2ReadsTheStackOfAFrameEvmV2Runs() {
    final PrestateTracer tracer = newTracer(Map.of());
    startTransaction(tracer, RECIPIENT);

    final Bytes initCode = Bytes.repeat((byte) 0x60, 32);
    final MessageFrame frame = create2FrameV2(RECIPIENT, 32, 100_000L);
    when(frame.shadowReadMemory(0, 32)).thenReturn(initCode);

    final Address expected =
        Address.extract(
            Bytes32.wrap(
                Hash.hash(
                        Bytes.concatenate(
                            Bytes.of((byte) 0xff),
                            RECIPIENT.getBytes(),
                            Bytes32.ZERO,
                            Hash.hash(initCode).getBytes()))
                    .getBytes()));
    final Account expectedAccount = mockAccount(expected, Wei.of(3), 0, Bytes.EMPTY);
    when(world.get(expected)).thenReturn(expectedAccount);

    tracer.tracePreExecution(frame);
    tracer.tracePostExecution(frame, null);
    endTransaction(tracer);

    final PrestateTracerResult.Prestate result =
        (PrestateTracerResult.Prestate) tracer.buildResult();
    assertThat(result.accounts()).containsKey(expected.toHexString());
  }
}
