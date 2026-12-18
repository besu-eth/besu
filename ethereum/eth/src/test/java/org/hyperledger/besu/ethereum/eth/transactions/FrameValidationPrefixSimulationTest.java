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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.StubGenesisConfigOptions;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.DefaultCode;
import org.hyperledger.besu.ethereum.mainnet.MainnetProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The pool simulates the validation prefix of a sender with code on the Bogota processor. */
class FrameValidationPrefixSimulationTest {

  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();
  // Fixed keys: ECDSA signing is deterministic, so the signatures are the same every run.
  private static final KeyPair SENDER_KEYS = keys("0x" + "11".repeat(32));
  private static final KeyPair OTHER_KEYS = keys("0x" + "22".repeat(32));
  private static final Address SENDER = Address.extract(SENDER_KEYS.getPublicKey());
  private static final Address OTHER_ADDRESS = Address.extract(OTHER_KEYS.getPublicKey());
  private static final Bytes32 MESSAGE = Bytes32.fromHexString("0x" + "42".repeat(32));
  // STOP
  private static final Address HELPER =
      Address.fromHexString("0x2000000000000000000000000000000000000002");
  // PUSH0 SLOAD STOP
  private static final Address STORAGE_READER =
      Address.fromHexString("0x3000000000000000000000000000000000000003");
  // A delegation to HELPER.
  private static final Address DELEGATED =
      Address.fromHexString("0x4000000000000000000000000000000000000004");
  // An EIP-7851 ECDSA-disabled delegation to HELPER: SETSELFDELEGATE can still change it.
  private static final Address ECDSA_DISABLED_DELEGATED =
      Address.fromHexString("0x8000000000000000000000000000000000000008");
  // APPROVE(0, 0, sender and payment)
  private static final Address APPROVER =
      Address.fromHexString("0x5000000000000000000000000000000000000005");
  private static final Address NO_CODE =
      Address.fromHexString("0x6000000000000000000000000000000000000006");
  // TIMESTAMP PUSH0 SSTORE
  private static final Address TIMESTAMP_WRITER =
      Address.fromHexString("0x7000000000000000000000000000000000000007");
  // ECRECOVER of the sender's signature, then APPROVE(0, 0, sender and payment).
  private static final Address SENDER_RECOVERER =
      Address.fromHexString("0xa00000000000000000000000000000000000000a");

  private static final long HEAD_TIMESTAMP = 1_000L;
  private static final String APPROVE = "60035f5faa";
  private static final Bytes CANONICAL_EXPIRY_VERIFIER_CODE =
      Bytes.fromHexString("0x60083614600a575f5ffd5b5f3560c01c4211601657005b5f5ffd");

  private ProtocolSpec spec;
  private BlockHeader chainHead;
  private MutableWorldState worldState;

  @BeforeEach
  void setUp() {
    chainHead =
        new BlockHeaderTestFixture()
            .number(10)
            .timestamp(HEAD_TIMESTAMP)
            .gasLimit(30_000_000L)
            .baseFeePerGas(Wei.of(7))
            .buildHeader();
    spec =
        MainnetProtocolSchedule.fromConfig(
                new StubGenesisConfigOptions().bogotaTime(0).chainId(BigInteger.ONE),
                Optional.of(false),
                Optional.of(EvmConfiguration.DEFAULT),
                MiningConfiguration.newDefault(),
                new BadBlockManager(),
                false,
                BalConfiguration.DEFAULT,
                new NoOpMetricsSystem())
            .getByBlockHeader(chainHead);
    worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(SENDER, 0, Wei.fromEth(10));
    setup.getOrCreate(HELPER).setCode(Bytes.fromHexString("0x00"));
    setup.getOrCreate(STORAGE_READER).setCode(Bytes.fromHexString("0x5f5400"));
    setup
        .getOrCreate(DELEGATED)
        .setCode(Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, HELPER.getBytes()));
    setup
        .getOrCreate(ECDSA_DISABLED_DELEGATED)
        .setCode(
            Bytes.concatenate(
                CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX, HELPER.getBytes()));
    setup.getOrCreate(APPROVER).setCode(Bytes.fromHexString(APPROVE));
    setup.getOrCreate(TIMESTAMP_WRITER).setCode(Bytes.fromHexString("0x425f55"));
    setup
        .getOrCreate(SENDER_RECOVERER)
        .setCode(Bytes.fromHexString(ecrecover(SENDER_KEYS) + APPROVE));
    setup
        .getOrCreate(MainnetTransactionValidator.EXPIRY_VERIFIER)
        .setCode(CANONICAL_EXPIRY_VERIFIER_CODE);
    setup.commit();
  }

  static Stream<Arguments> admittedCode() {
    return Stream.of(
        Arguments.of("approving at once", ""),
        // PUSH0 SLOAD POP
        Arguments.of("reading its own storage", "5f5450"),
        // STATICCALL(GAS, 0x04, 0, 0, 0, 0) POP
        Arguments.of("passing gas to a precompile", "5f5f5f5f60045afa50"),
        Arguments.of("passing gas to a contract", staticCall(HELPER)),
        // EXTCODESIZE(HELPER) POP
        Arguments.of("reading the code size of a contract", "73" + hex(HELPER) + "3b50"));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("admittedCode")
  void aPrefixKeepingTheTraceRulesIsAdmitted(final String name, final String beforeApprove) {
    assertThat(simulate(beforeApprove + APPROVE)).isEqualTo(ValidationResult.valid());
  }

  static Stream<Arguments> brokenTraceRules() {
    return Stream.of(
        Arguments.of("reading GAS without a call", "5a50", "uses GAS"),
        Arguments.of("reading TIMESTAMP", "4250", "uses TIMESTAMP"),
        Arguments.of("reading NUMBER", "4350", "uses NUMBER"),
        // BALANCE(ADDRESS) POP
        Arguments.of("reading its BALANCE", "303150", "uses BALANCE"),
        Arguments.of("reading SELFBALANCE", "4750", "uses SELFBALANCE"),
        // PUSH0 SETSELFDELEGATE
        Arguments.of("setting its own delegation", "5fa7", "uses SETSELFDELEGATE"),
        Arguments.of(
            "calling a contract that reads its own storage",
            staticCall(STORAGE_READER),
            "reads the storage of " + STORAGE_READER),
        Arguments.of(
            "calling an account without code",
            staticCall(NO_CODE),
            "runs STATICCALL on " + NO_CODE),
        Arguments.of(
            "calling a delegated account",
            staticCall(DELEGATED),
            "runs STATICCALL on " + DELEGATED),
        Arguments.of(
            "calling an ECDSA-disabled delegated account",
            staticCall(ECDSA_DISABLED_DELEGATED),
            "runs STATICCALL on " + ECDSA_DISABLED_DELEGATED),
        Arguments.of("recovering another account", ecrecover(OTHER_KEYS), "runs ECRECOVER without"),
        // EIP-8151: the sender holds code, so ECRECOVER refuses it.
        Arguments.of(
            "recovering the sender while it holds code",
            ecrecover(SENDER_KEYS),
            "runs ECRECOVER without"),
        // STATICCALL(GAS, 0x01, 0, 0, 0, 0) POP
        Arguments.of("a failed recovery", "5f5f5f5f60015afa50", "runs ECRECOVER without"),
        // PUSH2 2000 as the STATICCALL gas, under the 3000 base cost.
        Arguments.of(
            "a recovery that runs out of gas",
            ecrecover(SENDER_KEYS, "6107d0"),
            "runs ECRECOVER, which halts"),
        // EXTCODEHASH(NO_CODE) POP
        Arguments.of(
            "reading the code hash of an account without code",
            "73" + hex(NO_CODE) + "3f50",
            "runs EXTCODEHASH on " + NO_CODE),
        // MSTORE(0, 2^64 - 1 << 192), then STATICCALL(GAS, EXPIRY_VERIFIER, 0, 8, 0, 0) POP
        Arguments.of(
            "calling the expiry verifier",
            "67ffffffffffffffff60c01b5f52"
                + "5f5f60085f73"
                + hex(MainnetTransactionValidator.EXPIRY_VERIFIER)
                + "5afa50",
            "uses TIMESTAMP"));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("brokenTraceRules")
  void aPrefixBreakingATraceRuleIsRejected(
      final String name, final String beforeApprove, final String violation) {
    final ValidationResult<TransactionInvalidReason> result = simulate(beforeApprove + APPROVE);
    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
    assertThat(result.getErrorMessage()).contains(violation);
  }

  @Test
  void aPrefixThatDoesNotApprovePaymentIsRejected() {
    // APPROVE(0, 0, execution)
    final ValidationResult<TransactionInvalidReason> result = simulate("60025f5faa");
    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_PAYMENT_NOT_APPROVED);
  }

  @Test
  void aRevertingPrefixIsRejected() {
    // REVERT(0, 0)
    final ValidationResult<TransactionInvalidReason> result = simulate("5f5ffd");
    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  }

  /** The tracer would reject TIMESTAMP and SSTORE, so the body frame did not run. */
  @Test
  void theSimulationStopsAfterTheValidationPrefix() {
    final Frame body =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(TIMESTAMP_WRITER),
            50_000L,
            100_000L,
            Wei.ZERO,
            Bytes.EMPTY);
    assertThat(simulate(Bytes.fromHexString(APPROVE), List.of(selfVerify(), body)))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  void anExpiryVerifierFrameReadsTheTimestamp() {
    final Frame expiry =
        new Frame(
            Frame.MODE_VERIFY,
            0,
            Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
            5_000L,
            0L,
            Wei.ZERO,
            Bytes.ofUnsignedLong(HEAD_TIMESTAMP + 100L));
    assertThat(simulate(Bytes.fromHexString(APPROVE), List.of(expiry, selfVerify())))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  void aDelegatedSenderRunsItsDelegateInTheSimulation() {
    final Bytes delegation =
        Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, APPROVER.getBytes());
    assertThat(simulate(delegation, List.of(selfVerify()))).isEqualTo(ValidationResult.valid());
  }

  /** EIP-8151: recovering the sender adds no dependency on another account. */
  @Test
  void aDelegatedSenderMayRecoverItsOwnKey() {
    final Bytes delegation =
        Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, SENDER_RECOVERER.getBytes());
    assertThat(simulate(delegation, List.of(selfVerify()))).isEqualTo(ValidationResult.valid());
  }

  /** The prefix of a keyed account is simulated: the default code reads the key in its storage. */
  @Test
  void aKeyedSenderApprovesWithAProofOfItsStoredKey() {
    assertThat(checkKeyedSender(OTHER_KEYS)).isEqualTo(ValidationResult.valid());
  }

  @Test
  void aKeyedSenderCannotApproveWithAProofOfItsAddressKey() {
    assertThat(checkKeyedSender(SENDER_KEYS).getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  }

  // The sender is keyed with OTHER_ADDRESS's secp256k1 key, and the signer proves its own key.
  private ValidationResult<TransactionInvalidReason> checkKeyedSender(final KeyPair signer) {
    // verifier || 32 || key, right-padded to two words
    final Bytes key =
        Bytes.concatenate(
            Address.SECP256K1_VERIFIER.getBytes(),
            Bytes.of(Bytes32.SIZE),
            Bytes32.leftPad(OTHER_ADDRESS.getBytes()),
            Bytes.wrap(new byte[11]));
    final WorldUpdater setup = worldState.updater();
    setup
        .getAccount(SENDER)
        .setStorageValue(DefaultCode.KEY_SLOT, UInt256.fromBytes(key.slice(0, Bytes32.SIZE)));
    setup
        .getAccount(SENDER)
        .setStorageValue(
            DefaultCode.KEY_SLOT.add(1), UInt256.fromBytes(key.slice(Bytes32.SIZE, Bytes32.SIZE)));
    setup.commit();
    final Transaction tx =
        ProofFrames.sign(
            deployAndBuild(
                defaultCodeDelegation(CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX),
                List.of(
                    ProofFrames.secp256k1(Address.extract(signer.getPublicKey())), selfVerify())),
            0,
            signer);
    return check(tx, worldState.updater());
  }

  /** An account with 0xef0100 || DEFAULT_ACCOUNT keeps its ECDSA key, which is checked directly. */
  @Test
  void anEcdsaDelegationToTheDefaultCodeIsEvaluatedDirectly() {
    final Bytes delegation = defaultCodeDelegation(CodeDelegationHelper.CODE_DELEGATION_PREFIX);
    final Transaction signed =
        ProofFrames.sign(
            deployAndBuild(delegation, List.of(ProofFrames.secp256k1(SENDER), selfVerify())),
            0,
            SENDER_KEYS);

    assertThat(check(signed, worldState.updater())).isEqualTo(ValidationResult.valid());
    final ValidationResult<TransactionInvalidReason> unproven =
        simulate(delegation, List.of(selfVerify()));
    assertThat(unproven.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
    assertThat(unproven.getErrorMessage()).contains("no proof frame proves");
  }

  private static Bytes defaultCodeDelegation(final Bytes prefix) {
    return Bytes.concatenate(prefix, DefaultCode.DEFAULT_ACCOUNT.getBytes());
  }

  @Test
  void theSimulationLeavesTheChainHeadStateUnchanged() {
    final WorldUpdater updater = worldState.updater();
    final Transaction tx = deployAndBuild(Bytes.fromHexString(APPROVE), List.of(selfVerify()));

    assertThat(check(tx, updater)).isEqualTo(ValidationResult.valid());

    // APPROVE incremented the nonce and took the fee escrow only in the simulation's own layers.
    assertThat(updater.get(SENDER).getNonce()).isZero();
    assertThat(updater.get(SENDER).getBalance()).isEqualTo(Wei.fromEth(10));
  }

  private ValidationResult<TransactionInvalidReason> simulate(final String senderCode) {
    return simulate(Bytes.fromHexString(senderCode), List.of(selfVerify()));
  }

  private ValidationResult<TransactionInvalidReason> simulate(
      final Bytes senderCode, final List<Frame> frames) {
    return check(deployAndBuild(senderCode, frames), worldState.updater());
  }

  private Transaction deployAndBuild(final Bytes senderCode, final List<Frame> frames) {
    final WorldUpdater setup = worldState.updater();
    setup.getAccount(SENDER).setCode(senderCode);
    setup.commit();
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(0)
        .sender(SENDER)
        .frames(new ArrayList<>(frames))
        .maxPriorityFeePerGas(Wei.ONE)
        .maxFee(Wei.fromEth(1))
        .build();
  }

  private ValidationResult<TransactionInvalidReason> check(
      final Transaction tx, final WorldUpdater updater) {
    return FrameTransactionPoolPolicy.checkValidationPrefix(
        tx,
        worldState.get(SENDER),
        spec.getTransactionProcessor(),
        spec.getGasCalculator(),
        updater,
        chainHead);
  }

  private static Frame selfVerify() {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        50_000L,
        0L,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  private static KeyPair keys(final String privateKey) {
    return SIGNATURE_ALGORITHM.createKeyPair(
        SIGNATURE_ALGORITHM.createPrivateKey(Bytes32.fromHexString(privateKey)));
  }

  // MSTORE the input MESSAGE, v, r, s at 0, then STATICCALL(GAS, 0x01, 0, 128, 0, 32) POP
  private static String ecrecover(final KeyPair keys) {
    return ecrecover(keys, "5a");
  }

  // As above, with the given code pushing the STATICCALL gas.
  private static String ecrecover(final KeyPair keys, final String pushGas) {
    final SECPSignature signature = SIGNATURE_ALGORITHM.sign(MESSAGE, keys);
    return "7f"
        + MESSAGE.toUnprefixedHexString()
        + "5f52"
        + "7f"
        + UInt256.valueOf(27 + signature.getRecId()).toUnprefixedHexString()
        + "602052"
        + "7f"
        + UInt256.valueOf(signature.getR()).toUnprefixedHexString()
        + "604052"
        + "7f"
        + UInt256.valueOf(signature.getS()).toUnprefixedHexString()
        + "606052"
        + "60205f60805f6001"
        + pushGas
        + "fa50";
  }

  // STATICCALL(GAS, target, 0, 0, 0, 0) POP
  private static String staticCall(final Address target) {
    return "5f5f5f5f73" + hex(target) + "5afa50";
  }

  private static String hex(final Address address) {
    return address.getBytes().toUnprefixedHexString();
  }
}
