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
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.internal.EvmConfiguration.WorldUpdaterMode;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * From Bogota, an EIP-8141 protocol verifier is an address, not an account: no call resolves code
 * from the state at it, on either EVM. Before Bogota the same address is an ordinary account.
 */
class ProtocolVerifierCodeResolutionTest {

  private static final SignatureAlgorithm ALGO = SignatureAlgorithmFactory.getInstance();
  private static final KeyPair SENDER_KEYS =
      ALGO.createKeyPair(ALGO.createPrivateKey(BigInteger.valueOf(0x8141)));
  private static final BigInteger CHAIN_ID = BigInteger.ONE;
  private static final long GAS_LIMIT = 1_000_000L;

  private static final Address VERIFIER = Address.SECP256K1_VERIFIER;
  private static final Address PLAIN_VERIFIER = Address.P256_VERIFIER;
  private static final Address CALLER = Address.fromHexString("0xca11");
  private static final Address PLAIN_VERIFIER_CALLER = Address.fromHexString("0xca12");
  private static final Address DELEGATE = Address.fromHexString("0xde1e");
  private static final Address AUTHORITY = Address.fromHexString("0xa0");
  private static final Address COINBASE = Address.fromHexString("0xc0");

  // SSTORE(0, 1); STOP
  private static final Bytes STORE_ONE = Bytes.fromHexString("0x60015f5500");
  // What callStoringResult stores: the CALL result plus one, so zero means it never ran.
  private static final UInt256 CALL_FAILED = UInt256.ONE;
  private static final UInt256 CALL_SUCCEEDED = UInt256.valueOf(2);

  private ProtocolSchedule protocolSchedule;
  private MutableWorldState worldState;
  private long nonce;

  private final BlockHeader blockHeader =
      new BlockHeaderTestFixture()
          .number(10)
          .timestamp(1000)
          .gasLimit(30_000_000L)
          .baseFeePerGas(Wei.of(7))
          .buildHeader();

  static Stream<Arguments> evms() {
    return Stream.of(
        Arguments.of("v1", EvmConfiguration.DEFAULT),
        Arguments.of("v2", new EvmConfiguration(32_000L, WorldUpdaterMode.STACKED, true, true)));
  }

  /**
   * A call to a verifier holding a delegation fails as any call to it does: the delegate is neither
   * charged, nor recorded, nor run in the verifier's account.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void aCallFollowsNoDelegationStoredAtAVerifier(final String evmName, final EvmConfiguration evm) {
    start(new StubGenesisConfigOptions().bogotaTime(0), evm);
    deploy(DELEGATE, STORE_ONE);
    deploy(VERIFIER, delegationTo(DELEGATE));
    deploy(CALLER, callStoringResult(VERIFIER));
    deploy(PLAIN_VERIFIER_CALLER, callStoringResult(PLAIN_VERIFIER));

    final TransactionProcessingResult toDelegated = process(CALLER);
    final TransactionProcessingResult toPlain = process(PLAIN_VERIFIER_CALLER);

    assertThat(storedResult(CALLER)).isEqualTo(CALL_FAILED);
    assertThat(storedResult(VERIFIER)).isEqualTo(UInt256.ZERO);
    assertThat(accessedAccounts(toDelegated)).contains(VERIFIER).doesNotContain(DELEGATE);
    // The same gas as a call to a verifier without a delegation: no access to the delegate.
    assertThat(toDelegated.getEstimateGasUsedByTransaction())
        .isEqualTo(toPlain.getEstimateGasUsedByTransaction());
  }

  /** A transaction sent to a verifier holding a delegation fails without resolving it. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void aTransactionFollowsNoDelegationStoredAtAVerifier(
      final String evmName, final EvmConfiguration evm) {
    start(new StubGenesisConfigOptions().bogotaTime(0), evm);
    deploy(DELEGATE, STORE_ONE);
    deploy(VERIFIER, delegationTo(DELEGATE));

    final TransactionProcessingResult result = process(VERIFIER);

    assertThat(result.isFailed()).isTrue();
    assertThat(storedResult(VERIFIER)).isEqualTo(UInt256.ZERO);
    assertThat(accessedAccounts(result)).contains(VERIFIER).doesNotContain(DELEGATE);
  }

  /**
   * A delegation to a verifier runs no code, as one to a precompile, even with code at the
   * verifier: a call or a transaction to the delegating account succeeds and writes nothing.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void aDelegationToAVerifierRunsNoCode(final String evmName, final EvmConfiguration evm) {
    start(new StubGenesisConfigOptions().bogotaTime(0), evm);
    deploy(VERIFIER, STORE_ONE);
    deploy(AUTHORITY, delegationTo(VERIFIER));
    deploy(CALLER, callStoringResult(AUTHORITY));

    assertThat(process(CALLER).isSuccessful()).isTrue();
    assertThat(process(AUTHORITY).isSuccessful()).isTrue();

    assertThat(storedResult(CALLER)).isEqualTo(CALL_SUCCEEDED);
    assertThat(storedResult(AUTHORITY)).isEqualTo(UInt256.ZERO);
  }

  /** Before Bogota a verifier address is an ordinary account, whose delegations are followed. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("evms")
  void beforeBogotaTheVerifierAddressIsAnOrdinaryAccount(
      final String evmName, final EvmConfiguration evm) {
    start(new StubGenesisConfigOptions().amsterdamTime(0), evm);
    deploy(DELEGATE, STORE_ONE);
    deploy(VERIFIER, delegationTo(DELEGATE));
    deploy(CALLER, callStoringResult(VERIFIER));

    final TransactionProcessingResult result = process(CALLER);

    assertThat(storedResult(CALLER)).isEqualTo(CALL_SUCCEEDED);
    assertThat(storedResult(VERIFIER)).isEqualTo(UInt256.ONE);
    assertThat(accessedAccounts(result)).contains(VERIFIER, DELEGATE);
  }

  static Stream<Arguments> forksWithVerifiers() {
    return Stream.of(
        Arguments.of("bogota", new StubGenesisConfigOptions().bogotaTime(0)),
        Arguments.of("future_eips", new StubGenesisConfigOptions().futureEipsTime(0)),
        Arguments.of("experimental_eips", new StubGenesisConfigOptions().experimentalEipsTime(0)));
  }

  /**
   * The gas calculator and the precompile registry name the same protocol verifiers, in Bogota and
   * in the forks built on it.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("forksWithVerifiers")
  void theGasCalculatorNamesTheVerifiersOfTheRegistry(
      final String fork, final StubGenesisConfigOptions genesis) {
    start(genesis, EvmConfiguration.DEFAULT);
    final ProtocolSpec spec = protocolSchedule.getByBlockHeader(blockHeader);
    final PrecompileContractRegistry registry = spec.getPrecompileContractRegistry();

    assertThat(registry.getPrecompileAddresses())
        .filteredOn(address -> registry.get(address) instanceof ProtocolVerifier)
        .containsExactlyInAnyOrder(VERIFIER, PLAIN_VERIFIER, Address.LEANSPHINCS_VERIFIER)
        .allMatch(spec.getGasCalculator()::isProtocolVerifier);
  }

  private void start(final StubGenesisConfigOptions genesis, final EvmConfiguration evm) {
    protocolSchedule =
        MainnetProtocolSchedule.fromConfig(
            genesis.chainId(CHAIN_ID),
            Optional.of(false),
            Optional.of(evm),
            MiningConfiguration.newDefault(),
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(Address.extract(SENDER_KEYS.getPublicKey()), 0, Wei.fromEth(1));
    setup.commit();
  }

  private void deploy(final Address address, final Bytes code) {
    final WorldUpdater setup = worldState.updater();
    setup.getOrCreate(address).setCode(code);
    setup.commit();
  }

  /** Runs an EIP-1559 transaction to {@code to}, in a stacked updater as block processing does. */
  private TransactionProcessingResult process(final Address to) {
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(CHAIN_ID)
            .nonce(nonce++)
            .maxPriorityFeePerGas(Wei.ONE)
            .maxFeePerGas(Wei.of(100))
            .gasLimit(GAS_LIMIT)
            .to(to)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .signAndBuild(SENDER_KEYS);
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
                Optional.of(new AccessLocationTracker(1, false)));
    assertThat(result.isInvalid()).as(result.getValidationResult().toString()).isFalse();
    updater.commit();
    root.commit();
    return result;
  }

  private static Bytes delegationTo(final Address target) {
    return Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, target.getBytes());
  }

  /** SSTORE(0, CALL(200000, target, 0, 0, 0, 0, 0) + 1); STOP */
  private static Bytes callStoringResult(final Address target) {
    return Bytes.concatenate(
        Bytes.fromHexString("0x5f5f5f5f5f73"),
        target.getBytes(),
        Bytes.fromHexString("0x62030d40f1" + "600101" + "5f55" + "00"));
  }

  private UInt256 storedResult(final Address account) {
    return worldState.get(account).getStorageValue(UInt256.ZERO);
  }

  private static List<Address> accessedAccounts(final TransactionProcessingResult result) {
    return result.getPartialBlockAccessView().orElseThrow().accountChanges().stream()
        .map(PartialBlockAccessView.AccountChanges::getAddress)
        .toList();
  }
}
