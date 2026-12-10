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
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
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

  // PUSH1 1 PUSH0 SSTORE STOP: stores 1 in slot 0.
  private static final Bytes STORE_ONE_CODE = Bytes.fromHexString("0x60015f5500");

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

  /**
   * The wallet the authority delegates to. Called from outside, it sets NEW_DELEGATE, then calls
   * the authority again; called by the authority itself, it stores 2 in slot 1.
   *
   * <pre>
   * 00 CALLER ADDRESS EQ PUSH1 0x27 JUMPI
   * 06 PUSH20 NEW_DELEGATE SETSELFDELEGATE POP
   * 1d PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 ADDRESS GAS CALL POP STOP
   * 27 JUMPDEST PUSH1 2 PUSH1 1 SSTORE STOP
   * </pre>
   */
  private static Bytes walletCode() {
    return Bytes.concatenate(
        Bytes.fromHexString("0x33301460275773"),
        NEW_DELEGATE.getBytes(),
        Bytes.fromHexString("0xa7505f5f5f5f5f305af150005b600260015500"));
  }

  /** PUSH20 NEW_DELEGATE SETSELFDELEGATE POP PUSH0 PUSH0 REVERT */
  private static Bytes revertingWalletCode() {
    return Bytes.concatenate(
        Bytes.of(0x73), NEW_DELEGATE.getBytes(), Bytes.fromHexString("0xa7505f5ffd"));
  }

  private static Bytes delegation(final String prefix, final Address delegate) {
    return Bytes.concatenate(Bytes.fromHexString(prefix), delegate.getBytes());
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void writesTheDelegationWhenTheTransactionEndsAndNotBefore(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, walletCode());
    deploy(NEW_DELEGATE, STORE_ONE_CODE);

    final TransactionProcessingResult result =
        process(callFromSender(0, authority), Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(worldState.get(authority).getCode()).isEqualTo(delegation("0xef0101", NEW_DELEGATE));
    // The call back into the authority ran the wallet again, not the pending delegate.
    assertThat(worldState.get(authority).getStorageValue(UInt256.ONE))
        .isEqualTo(UInt256.valueOf(2));
    assertThat(worldState.get(authority).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ZERO);
    // The block access list records the deferred write as the authority's new code.
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .filteredOn(changes -> changes.getAddress().equals(authority))
        .singleElement()
        .extracting(PartialBlockAccessView.AccountChanges::getNewCode)
        .isEqualTo(Optional.of(delegation("0xef0101", NEW_DELEGATE)));
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void aRevertedTransactionDropsTheDelegation(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, revertingWalletCode());

    final TransactionProcessingResult result = process(callFromSender(0, authority));

    assertThat(result.isFailed()).isTrue();
    assertThat(worldState.get(authority).getCode())
        .isEqualTo(delegation("0xef0100", AUTHORITY_WALLET));
  }

  @ParameterizedTest(name = "evmV2={0}")
  @ValueSource(booleans = {false, true})
  void theNextTransactionRunsTheNewDelegate(final boolean evmV2) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, walletCode());
    deploy(NEW_DELEGATE, STORE_ONE_CODE);

    assertThat(process(callFromSender(0, authority)).isSuccessful()).isTrue();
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

  private static final Address OTHER_DELEGATE =
      Address.fromHexString("0x3000000000000000000000000000000000000003");

  /** PUSH20 delegate SETSELFDELEGATE POP */
  private static Bytes setSelfDelegate(final Address delegate) {
    return Bytes.concatenate(Bytes.of(0x73), delegate.getBytes(), Bytes.fromHexString("0xa750"));
  }

  /**
   * Sets NEW_DELEGATE, then calls the authority again, which sets OTHER_DELEGATE and reverts.
   *
   * <pre>
   * 00 CALLER ADDRESS EQ PUSH1 0x27 JUMPI
   * 06 PUSH20 NEW_DELEGATE SETSELFDELEGATE POP
   * 1d PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 ADDRESS GAS CALL POP STOP
   * 27 JUMPDEST PUSH20 OTHER_DELEGATE SETSELFDELEGATE POP PUSH0 PUSH0 REVERT
   * </pre>
   */
  private static Bytes innerRevertWalletCode() {
    return Bytes.concatenate(
        Bytes.fromHexString("0x333014602757"),
        setSelfDelegate(NEW_DELEGATE),
        Bytes.fromHexString("0x5f5f5f5f5f305af150005b"),
        setSelfDelegate(OTHER_DELEGATE),
        Bytes.fromHexString("0x5f5ffd"));
  }

  static Stream<Arguments> pendingDelegationSequences() {
    final Bytes stop = Bytes.of(0x00);
    return Stream.of(false, true)
        .flatMap(
            evmV2 ->
                Stream.of(
                    Arguments.of(
                        evmV2,
                        "a second call replaces the first",
                        Bytes.concatenate(
                            setSelfDelegate(NEW_DELEGATE), setSelfDelegate(OTHER_DELEGATE), stop),
                        OTHER_DELEGATE),
                    Arguments.of(
                        evmV2,
                        "the zero address keeps the pending delegation",
                        Bytes.concatenate(
                            setSelfDelegate(NEW_DELEGATE), setSelfDelegate(Address.ZERO), stop),
                        NEW_DELEGATE),
                    Arguments.of(
                        evmV2,
                        "a reverted inner call restores the outer delegation",
                        innerRevertWalletCode(),
                        NEW_DELEGATE)));
  }

  @ParameterizedTest(name = "evmV2={0}: {1}")
  @MethodSource("pendingDelegationSequences")
  void writesTheDelegationPendingWhenTheTransactionEnds(
      final boolean evmV2, final String name, final Bytes wallet, final Address expectedDelegate) {
    useEvm(evmV2);
    deploy(authority, delegation("0xef0100", AUTHORITY_WALLET));
    deploy(AUTHORITY_WALLET, wallet);

    assertThat(process(callFromSender(0, authority)).isSuccessful()).isTrue();

    assertThat(worldState.get(authority).getCode())
        .isEqualTo(delegation("0xef0101", expectedDelegate));
  }

  private static final Address CALLER_CONTRACT =
      Address.fromHexString("0x3000000000000000000000000000000000000003");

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
      final Transaction transaction, final Optional<AccessLocationTracker> accessList) {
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
                OperationTracer.NO_TRACING,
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
