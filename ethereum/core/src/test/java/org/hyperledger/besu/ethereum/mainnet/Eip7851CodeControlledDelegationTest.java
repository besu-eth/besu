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
package org.hyperledger.besu.ethereum.mainnet;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.StubGenesisConfigOptions;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.CodeDelegation;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.SetSelfDelegateOperation;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** EIP-7851 SETSELFDELEGATE and ECDSA-disabled delegations in Bogota transactions. */
class Eip7851CodeControlledDelegationTest {

  private static final SignatureAlgorithm ALGO = SignatureAlgorithmFactory.getInstance();
  private static final BigInteger CHAIN_ID = BigInteger.ONE;
  private static final Wei BASE_FEE = Wei.of(7);

  private static final Address AUTHORITY_WALLET =
      Address.fromHexString("0x1000000000000000000000000000000000000001");
  private static final Address NEW_DELEGATE =
      Address.fromHexString("0x2000000000000000000000000000000000000002");
  private static final Address COINBASE =
      Address.fromHexString("0x4200000000000000000000000000000000000042");

  private static final Address OTHER_DELEGATE =
      Address.fromHexString("0x3000000000000000000000000000000000000003");

  // PUSH1 1 PUSH0 SSTORE STOP: stores 1 in slot 0.
  private static final Bytes STORE_ONE_CODE = Bytes.fromHexString("0x60015f5500");
  private static final Bytes STOP = Bytes.of(0x00);

  private final KeyPair senderKeys = ALGO.generateKeyPair();
  private final Address sender = Address.extract(senderKeys.getPublicKey());
  private final KeyPair authorityKeys = ALGO.generateKeyPair();
  private final Address authority = Address.extract(authorityKeys.getPublicKey());

  private ProtocolSchedule protocolSchedule;
  private BlockHeader blockHeader;
  private MutableWorldState worldState;

  @BeforeEach
  void setUp() {
    blockHeader =
        new BlockHeaderTestFixture()
            .number(10)
            .timestamp(1000)
            .gasLimit(30_000_000L)
            .baseFeePerGas(BASE_FEE)
            .buildHeader();
    worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(sender, 0, Wei.fromEth(10));
    setup.createAccount(authority, 0, Wei.fromEth(10));
    setup.commit();
  }

  /** Runs the transactions on EVM v1, or on EVM v2 and its journaled world updater. */
  private void useEvm(final boolean evmV2) {
    useEvm(new StubGenesisConfigOptions().bogotaTime(0), evmV2);
  }

  private void useEvm(final StubGenesisConfigOptions forks, final boolean evmV2) {
    protocolSchedule =
        MainnetProtocolSchedule.fromConfig(
            forks.chainId(CHAIN_ID),
            Optional.of(false),
            Optional.of(
                new EvmConfiguration(
                    32_000L, EvmConfiguration.WorldUpdaterMode.STACKED, true, evmV2)),
            MiningConfiguration.newDefault(),
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
  }

  /** The wallet the authority delegates to: PUSH0 CALLDATALOAD SETSELFDELEGATE. */
  private static final Bytes FORWARDING_WALLET = Bytes.fromHexString("0x5f35a7");

  /**
   * Calls {@code target} with {@code delegate} as a 32-byte word of call data and ignores the
   * result.
   *
   * <pre>
   * PUSH20 delegate PUSH0 MSTORE
   * PUSH0 PUSH0 PUSH1 0x20 PUSH0 PUSH0 PUSH20 target GAS CALL POP
   * </pre>
   */
  private static Bytes callWith(final Address target, final Address delegate) {
    return Bytes.concatenate(
        Bytes.of(0x73),
        delegate.getBytes(),
        Bytes.fromHexString("0x5f525f5f60205f5f73"),
        target.getBytes(),
        Bytes.fromHexString("0x5af150"));
  }

  private static Bytes delegation(final String prefix, final Address delegate) {
    return Bytes.concatenate(Bytes.fromHexString(prefix), delegate.getBytes());
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void writesTheDelegationWhenTheTransactionEndsAndNotBefore(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    deploy(NEW_DELEGATE, STORE_ONE_CODE);
    deploy(
        CALLER_CONTRACT,
        Bytes.concatenate(
            callWith(authority, NEW_DELEGATE), callWith(authority, OTHER_DELEGATE), STOP));

    final TransactionProcessingResult result =
        process(
            callFromSender(0, CALLER_CONTRACT), Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    // The second call ran the wallet again, not the pending delegate, and replaced the delegate.
    assertThat(worldState.get(authority).getCode())
        .isEqualTo(delegation("0xef0101", OTHER_DELEGATE));
    assertThat(worldState.get(authority).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ZERO);
    // The block access list records the deferred write as the authority's new code.
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .filteredOn(changes -> changes.getAddress().equals(authority))
        .singleElement()
        .extracting(PartialBlockAccessView.AccountChanges::getNewCode)
        .isEqualTo(Optional.of(delegation("0xef0101", OTHER_DELEGATE)));
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void aRevertedTransactionDropsTheDelegation(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    // The call records the delegation; then the transaction's frame reverts.
    deploy(
        CALLER_CONTRACT,
        Bytes.concatenate(callWith(authority, NEW_DELEGATE), Bytes.fromHexString("0x5f5ffd")));

    final TransactionProcessingResult result = process(callFromSender(0, CALLER_CONTRACT));

    assertThat(result.isFailed()).isTrue();
    assertThat(worldState.get(authority).getCode())
        .isEqualTo(delegation("0xef0100", AUTHORITY_WALLET));
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void theNextTransactionRunsTheNewDelegate(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    deploy(NEW_DELEGATE, STORE_ONE_CODE);
    deploy(CALLER_CONTRACT, Bytes.concatenate(callWith(authority, NEW_DELEGATE), STOP));

    assertThat(process(callFromSender(0, CALLER_CONTRACT)).isSuccessful()).isTrue();
    assertThat(process(callFromSender(1, authority)).isSuccessful()).isTrue();

    assertThat(worldState.get(authority).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void anEcdsaDisabledAuthoritySignsNoTransaction(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0101", AUTHORITY_WALLET));
    final Transaction transaction = eip1559Builder(0, NEW_DELEGATE).signAndBuild(authorityKeys);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.TX_SENDER_NOT_AUTHORIZED);
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void anEcdsaDisabledAuthoritySignsNoAuthorization(final boolean evmV2) {
    useEvm(evmV2);
    final Bytes disabled = delegation("0xef0101", AUTHORITY_WALLET);
    deploy(authority, disabled);
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.DELEGATE_CODE)
            .chainId(CHAIN_ID)
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(1))
            .maxFeePerGas(Wei.of(1_000))
            .gasLimit(200_000)
            .to(NEW_DELEGATE)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .codeDelegations(
                List.of(
                    CodeDelegation.builder()
                        .chainId(CHAIN_ID)
                        .address(NEW_DELEGATE)
                        .nonce(0)
                        .signAndBuild(authorityKeys)))
            .signAndBuild(senderKeys);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(worldState.get(authority).getCode()).isEqualTo(disabled);
    assertThat(worldState.get(authority).getNonce()).isZero();
  }

  /** Records {@code OTHER_DELEGATE} for the authority, then reverts. */
  private static final Address REVERTER =
      Address.fromHexString("0x6000000000000000000000000000000000000006");

  static Stream<Arguments> pendingDelegationSequences() {
    return Stream.of(false, true)
        .flatMap(
            evmV2 ->
                Stream.of(
                    Arguments.of(
                        evmV2,
                        "a second call replaces the first",
                        List.of(NEW_DELEGATE, OTHER_DELEGATE),
                        OTHER_DELEGATE),
                    Arguments.of(
                        evmV2,
                        "a zero delegate halts and keeps the pending delegation",
                        List.of(NEW_DELEGATE, Address.ZERO),
                        NEW_DELEGATE),
                    Arguments.of(
                        evmV2,
                        "a reverted call restores the earlier delegation",
                        List.of(NEW_DELEGATE, REVERTER),
                        NEW_DELEGATE)));
  }

  @ParameterizedTest(name = "evmV2={0}: {1}")
  @MethodSource("pendingDelegationSequences")
  void writesTheDelegationPendingWhenTheTransactionEnds(
      final boolean evmV2,
      final String name,
      final List<Address> calls,
      final Address expectedDelegate) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    deploy(
        REVERTER,
        Bytes.concatenate(callWith(authority, OTHER_DELEGATE), Bytes.fromHexString("0x5f5ffd")));
    // REVERTER stands for a call through it; any other address for a call to the authority.
    final Bytes[] program = new Bytes[calls.size() + 1];
    for (int i = 0; i < calls.size(); i++) {
      final Address call = calls.get(i);
      program[i] =
          call.equals(REVERTER) ? callWith(REVERTER, OTHER_DELEGATE) : callWith(authority, call);
    }
    program[calls.size()] = STOP;
    deploy(CALLER_CONTRACT, Bytes.concatenate(program));

    assertThat(process(callFromSender(0, CALLER_CONTRACT)).isSuccessful()).isTrue();

    assertThat(worldState.get(authority).getCode())
        .isEqualTo(delegation("0xef0101", expectedDelegate));
  }

  private static final Address CALLER_CONTRACT =
      Address.fromHexString("0x5000000000000000000000000000000000000005");

  /** PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 PUSH20 target GAS CALL PUSH0 SSTORE STOP */
  private static Bytes callAndStoreSuccess(final Address target) {
    return Bytes.concatenate(
        Bytes.fromHexString("0x5f5f5f5f5f73"),
        target.getBytes(),
        Bytes.fromHexString("0x5af15f5500"));
  }

  static Stream<Arguments> ecdsaDisabledDelegationForks() {
    return Stream.of(false, true)
        .flatMap(
            evmV2 ->
                Stream.of(
                    Arguments.of(
                        evmV2, "Amsterdam", new StubGenesisConfigOptions().amsterdamTime(0), false),
                    Arguments.of(
                        evmV2, "Bogota", new StubGenesisConfigOptions().bogotaTime(0), true)));
  }

  /**
   * Before Bogota, 0xef0101 || address is ordinary code that halts on 0xef, for a top-level call
   * and for a CALL alike. From Bogota both follow it to the delegate.
   */
  @ParameterizedTest(name = "evmV2={0}: {1}")
  @MethodSource("ecdsaDisabledDelegationForks")
  void onlyBogotaFollowsAnEcdsaDisabledDelegation(
      final boolean evmV2,
      final String fork,
      final StubGenesisConfigOptions forks,
      final boolean follows) {
    useEvm(forks, evmV2);
    deploy(authority, delegation("0xef0101", NEW_DELEGATE));
    deploy(NEW_DELEGATE, STORE_ONE_CODE);
    deploy(CALLER_CONTRACT, callAndStoreSuccess(authority));
    final UInt256 stored = follows ? UInt256.ONE : UInt256.ZERO;

    assertThat(process(callFromSender(0, authority)).isSuccessful()).isEqualTo(follows);
    assertThat(worldState.get(authority).getStorageValue(UInt256.ZERO)).isEqualTo(stored);

    assertThat(process(callFromSender(1, CALLER_CONTRACT)).isSuccessful()).isTrue();
    assertThat(worldState.get(CALLER_CONTRACT).getStorageValue(UInt256.ZERO)).isEqualTo(stored);
  }

  /** PUSH20 delegate SETSELFDELEGATE */
  private static Bytes selfDelegate(final Address delegate) {
    return Bytes.concatenate(Bytes.of(0x73), delegate.getBytes(), Bytes.of(0xa7));
  }

  /**
   * Runs {@code FORWARDING_WALLET} at {@code AUTHORITY_WALLET} through DELEGATECALL with {@code
   * delegate} as call data, then runs {@code tail}.
   *
   * <pre>
   * PUSH20 delegate PUSH0 MSTORE
   * PUSH0 PUSH0 PUSH1 0x20 PUSH0 PUSH20 AUTHORITY_WALLET GAS DELEGATECALL POP
   * </pre>
   */
  private static Bytes selfDelegateThroughLibrary(final Address delegate, final Bytes tail) {
    return Bytes.concatenate(
        Bytes.of(0x73),
        delegate.getBytes(),
        Bytes.fromHexString("0x5f525f5f60205f73"),
        AUTHORITY_WALLET.getBytes(),
        Bytes.fromHexString("0x5af450"),
        tail);
  }

  static Stream<Arguments> selfDelegatingInitcodes() {
    return Stream.of(false, true)
        .flatMap(
            evmV2 ->
                Stream.of(
                    Arguments.of(evmV2, "in the initcode frame", selfDelegate(NEW_DELEGATE)),
                    Arguments.of(
                        evmV2,
                        "in a library the initcode runs through DELEGATECALL",
                        selfDelegateThroughLibrary(NEW_DELEGATE, STOP)),
                    Arguments.of(
                        evmV2,
                        "twice, the second replacing the first",
                        selfDelegateThroughLibrary(
                            OTHER_DELEGATE, selfDelegateThroughLibrary(NEW_DELEGATE, STOP)))));
  }

  @ParameterizedTest(name = "evmV2={0}: {1}")
  @MethodSource("selfDelegatingInitcodes")
  void aCreationDepositsTheDelegationItsInitcodeRecords(
      final boolean evmV2, final String name, final Bytes initcode) {
    useEvm(evmV2);
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    final Address created = Address.contractAddress(sender, 0);
    final List<Long> selfDelegateCosts = new ArrayList<>();

    final TransactionProcessingResult result =
        process(creationFromSender(0, initcode), selfDelegateCostTracer(selfDelegateCosts));

    assertThat(result.isSuccessful()).isTrue();
    // The 23-byte indicator is deposited although it starts with 0xef (EIP-3541).
    assertThat(worldState.get(created).getCode()).isEqualTo(delegation("0xef0101", NEW_DELEGATE));
    // An account that is being created pays no account write; its deposit is charged instead.
    assertThat(selfDelegateCosts).isNotEmpty().containsOnly(100L);
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void aCreationThatReturnsDataWhileADelegationIsPendingFails(final boolean evmV2) {
    useEvm(evmV2);
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    final Address created = Address.contractAddress(sender, 0);
    // PUSH1 1 PUSH0 RETURN: returns one byte after the library recorded the delegation.
    final Bytes initcode =
        selfDelegateThroughLibrary(NEW_DELEGATE, Bytes.fromHexString("0x60015ff3"));

    final TransactionProcessingResult result = process(creationFromSender(0, initcode));

    assertThat(result.isFailed()).isTrue();
    assertThat(worldState.get(created)).isNull();
  }

  static Stream<Arguments> failingNestedInitcodeEndings() {
    return Stream.of(false, true)
        .flatMap(
            evmV2 ->
                Stream.of(
                    // PUSH0 PUSH0 REVERT: only the rollback of the creation clears the entry.
                    Arguments.of(evmV2, "reverts", Bytes.fromHexString("0x5f5ffd")),
                    // PUSH1 1 PUSH0 RETURN: the deposit takes the entry, then fails.
                    Arguments.of(evmV2, "returns data", Bytes.fromHexString("0x60015ff3"))));
  }

  /**
   * A nested creation that fails after its initcode recorded a delegation discards it with its
   * other state changes, so the write at the end of the top-level frame, which still succeeds, sets
   * no code.
   */
  @ParameterizedTest(name = "evmV2={0}: the initcode {1}")
  @MethodSource("failingNestedInitcodeEndings")
  void aFailedNestedCreationLeavesNoDelegationForTheTopLevelWrite(
      final boolean evmV2, final String name, final Bytes initcodeEnding) {
    useEvm(evmV2);
    deploy(AUTHORITY_WALLET, FORWARDING_WALLET);
    deploy(CALLER_CONTRACT, CREATE_AND_CALL_FACTORY);
    final Address wouldBeCreated =
        Address.contractAddress(CALLER_CONTRACT, worldState.get(CALLER_CONTRACT).getNonce());
    final Transaction transaction =
        eip1559Builder(0, CALLER_CONTRACT)
            .payload(selfDelegateThroughLibrary(NEW_DELEGATE, initcodeEnding))
            .signAndBuild(senderKeys);

    assertThat(process(transaction).isSuccessful()).isTrue();

    // CREATE pushed 0, which the factory stored.
    assertThat(worldState.get(CALLER_CONTRACT).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
    final var account = worldState.get(wouldBeCreated);
    assertThat(account == null ? Bytes.EMPTY : account.getCode()).isEqualTo(Bytes.EMPTY);
  }

  /**
   * Creates a contract from its call data, calls it, and stores its address in slot 0.
   *
   * <pre>
   * CALLDATASIZE PUSH0 PUSH0 CALLDATACOPY CALLDATASIZE PUSH0 PUSH0 CREATE
   * PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 DUP6 GAS CALL POP PUSH0 SSTORE STOP
   * </pre>
   */
  private static final Bytes CREATE_AND_CALL_FACTORY =
      Bytes.fromHexString("0x365f5f37365f5ff05f5f5f5f5f855af1505f5500");

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void theCreatedAccountRunsItsDelegateOnceTheCreationCompletes(final boolean evmV2) {
    useEvm(evmV2);
    deploy(NEW_DELEGATE, STORE_ONE_CODE);
    deploy(CALLER_CONTRACT, CREATE_AND_CALL_FACTORY);
    final Transaction transaction =
        eip1559Builder(0, CALLER_CONTRACT)
            .payload(selfDelegate(NEW_DELEGATE))
            .signAndBuild(senderKeys);

    assertThat(process(transaction).isSuccessful()).isTrue();

    final Address created =
        Address.wrap(worldState.get(CALLER_CONTRACT).getStorageValue(UInt256.ZERO).slice(12));
    assertThat(worldState.get(created).getCode()).isEqualTo(delegation("0xef0101", NEW_DELEGATE));
    // The call in the same transaction already ran the delegate in the created account.
    assertThat(worldState.get(created).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
  }

  private Transaction creationFromSender(final long nonce, final Bytes initcode) {
    return eip1559Builder(nonce, null).payload(initcode).signAndBuild(senderKeys);
  }

  /** Records the gas cost of every SETSELFDELEGATE that runs. */
  private static OperationTracer selfDelegateCostTracer(final List<Long> costs) {
    return new OperationTracer() {
      @Override
      public void tracePostExecution(
          final MessageFrame frame, final Operation.OperationResult operationResult) {
        if (frame.getCurrentOperation().getOpcode() == SetSelfDelegateOperation.OPCODE) {
          costs.add(operationResult.getGasCost());
        }
      }
    };
  }

  private Transaction callFromSender(final long nonce, final Address to) {
    return eip1559Builder(nonce, to).signAndBuild(senderKeys);
  }

  private static Transaction.Builder eip1559Builder(final long nonce, final Address to) {
    return Transaction.builder()
        .type(TransactionType.EIP1559)
        .chainId(CHAIN_ID)
        .nonce(nonce)
        .maxPriorityFeePerGas(Wei.of(1))
        .maxFeePerGas(Wei.of(1_000))
        .gasLimit(500_000)
        .to(to)
        .value(Wei.ZERO)
        .payload(Bytes.EMPTY);
  }

  private void deploy(final Address address, final Bytes code) {
    final WorldUpdater setup = worldState.updater();
    setup.getOrCreate(address).setCode(code);
    setup.commit();
  }

  private TransactionProcessingResult process(final Transaction transaction) {
    return process(transaction, Optional.empty());
  }

  private TransactionProcessingResult process(
      final Transaction transaction, final OperationTracer tracer) {
    return process(transaction, tracer, Optional.empty());
  }

  private TransactionProcessingResult process(
      final Transaction transaction, final Optional<AccessLocationTracker> accessList) {
    return process(transaction, OperationTracer.NO_TRACING, accessList);
  }

  private TransactionProcessingResult process(
      final Transaction transaction,
      final OperationTracer tracer,
      final Optional<AccessLocationTracker> accessList) {
    // Stacked, as in block processing, where the block access list reads the changes.
    final WorldUpdater root = worldState.updater();
    final WorldUpdater updater = root.updater();
    final TransactionProcessingResult result =
        protocolSchedule
            .getByBlockHeader(blockHeader)
            .getTransactionProcessor()
            .processTransaction(
                updater,
                blockHeader,
                transaction,
                COINBASE,
                tracer,
                (frame, number) -> Hash.ZERO,
                TransactionValidationParams.processingBlock(),
                Wei.ZERO,
                accessList);
    if (!result.isInvalid()) {
      updater.commit();
      root.commit();
    }
    return result;
  }
}
