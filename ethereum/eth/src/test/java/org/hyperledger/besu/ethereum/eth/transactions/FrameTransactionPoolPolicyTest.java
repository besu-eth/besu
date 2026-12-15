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
import static org.hyperledger.besu.ethereum.core.Frame.APPROVE_SCOPE_MASK;
import static org.hyperledger.besu.ethereum.core.Frame.ATOMIC_BATCH_FLAG;
import static org.hyperledger.besu.ethereum.core.Frame.FLAG_APPROVE_EXECUTION;
import static org.hyperledger.besu.ethereum.core.Frame.FLAG_APPROVE_PAYMENT;
import static org.hyperledger.besu.ethereum.core.Frame.MODE_DEFAULT;
import static org.hyperledger.besu.ethereum.core.Frame.MODE_SENDER;
import static org.hyperledger.besu.ethereum.core.Frame.MODE_VERIFY;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration.Implementation;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.fluent.SimpleAccount;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.precompile.LeanSphincsProtocolVerifier;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldView;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class FrameTransactionPoolPolicyTest {

  private static final GasCalculator GAS_CALCULATOR = new AmsterdamGasCalculator();
  private static final Address SENDER =
      Address.fromHexString("0x1000000000000000000000000000000000000001");
  private static final Address OTHER =
      Address.fromHexString("0x2000000000000000000000000000000000000002");
  // EIP-8272 recent root contract, EELS RECENT_ROOT_ADDRESS.
  private static final Address RECENT_ROOT_ADDRESS =
      Address.fromHexString("0x8272d9679689ea2f307140cdf9002d27dc00ffff");
  private static final long NONCE = 7L;
  private static final Wei MAX_FEE = Wei.fromEth(1);
  // EIP-8141 MAX_VERIFY_GAS less the 3,100 limit of the secp256k1 proof frame.
  private static final long MAX_SELF_VERIFY_EXECUTION_GAS = 96_900L;
  private static final long HEAD_TIMESTAMP = 1_000L;
  private static final long MIN_DEADLINE = HEAD_TIMESTAMP + 24L;
  // The frame entry's cold access to the verifier, 3,000 since EIP-8038, plus the canonical
  // code's 51 gas.
  private static final long MIN_EXPIRY_EXECUTION_GAS = 3_051L;
  private static final Bytes CANONICAL_EXPIRY_VERIFIER_CODE =
      Bytes.fromHexString("0x60083614600a575f5ffd5b5f3560c01c4211601657005b5f5ffd");
  private static final long NEW_ACCOUNT_STATE_GAS =
      GAS_CALCULATOR.stateGasCostCalculator().newAccountStateGas();

  private static final Frame SELF_VERIFY = selfVerify(Optional.empty(), 5_000L, 0L);
  private static final Frame USER_OP = frame(MODE_SENDER, 0, Optional.of(OTHER), 50_000L);
  private static final Frame POST_OP = frame(MODE_DEFAULT, 0, Optional.of(OTHER), 50_000L);
  private static final Frame SENDER_PROOF = ProofFrames.secp256k1(SENDER);
  private static final Bytes32 EXPLICIT_MSG = Bytes32.leftPad(Bytes.of(1));
  private static final Frame EXPIRY_VERIFY = expiryVerify(5_000L, MIN_DEADLINE);

  static Stream<Arguments> admittedShapes() {
    return Stream.of(
        Arguments.of("self_verify", List.of(SELF_VERIFY)),
        Arguments.of("self_verify, user_op", List.of(SELF_VERIFY, USER_OP)),
        Arguments.of("self_verify, user_op x3", List.of(SELF_VERIFY, USER_OP, USER_OP, USER_OP)),
        Arguments.of("self_verify, post_op", List.of(SELF_VERIFY, POST_OP)),
        Arguments.of(
            "batched user_ops after the prefix",
            List.of(
                SELF_VERIFY,
                frame(MODE_SENDER, ATOMIC_BATCH_FLAG, Optional.of(OTHER), 50_000L),
                USER_OP)),
        Arguments.of(
            "explicit sender target", List.of(selfVerify(Optional.of(SENDER), 5_000L, 0L))),
        Arguments.of(
            "warm access execution limit", List.of(selfVerify(Optional.empty(), 100L, 0L))),
        Arguments.of(
            "execution limit at the cap",
            List.of(selfVerify(Optional.empty(), MAX_SELF_VERIFY_EXECUTION_GAS, 0L))),
        Arguments.of(
            "state limit at the cap", List.of(selfVerify(Optional.empty(), 5_000L, 500_000L))),
        Arguments.of("expiry_verify, self_verify", List.of(EXPIRY_VERIFY, SELF_VERIFY)),
        Arguments.of(
            "spamoor default: expiry_verify, self_verify, user_op",
            List.of(EXPIRY_VERIFY, SELF_VERIFY, USER_OP)),
        Arguments.of(
            "expiry deadline 2^64 - 1", List.of(expiryVerify(5_000L, -1L), SELF_VERIFY, USER_OP)),
        Arguments.of(
            "expiry execution limit at the canonical cost",
            List.of(expiryVerify(MIN_EXPIRY_EXECUTION_GAS, MIN_DEADLINE), SELF_VERIFY)));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("admittedShapes")
  void staticAndDefaultCodeChecksAdmitDirectlyEvaluableShape(
      final String name, final List<Frame> frames) {
    final Transaction tx = frameTxWithSenderProof(frames);
    assertThat(checkStatic(tx)).isEqualTo(valid());
    assertThat(FrameTransactionPoolPolicy.checkDefaultCode(tx)).isEqualTo(valid());
  }

  static Stream<Arguments> rejectedShapes() {
    return Stream.of(
        Arguments.of(
            "expiry verifier after self_verify", List.of(SELF_VERIFY, EXPIRY_VERIFY, USER_OP)),
        Arguments.of(
            "two expiry verifier frames", List.of(EXPIRY_VERIFY, EXPIRY_VERIFY, SELF_VERIFY)),
        Arguments.of("expiry verifier alone", List.of(EXPIRY_VERIFY)),
        Arguments.of("expiry verifier before user_op", List.of(EXPIRY_VERIFY, USER_OP)),
        Arguments.of(
            "expiry deadline below the margin",
            List.of(expiryVerify(5_000L, MIN_DEADLINE - 1), SELF_VERIFY)),
        Arguments.of(
            "expiry deadline at the head",
            List.of(expiryVerify(5_000L, HEAD_TIMESTAMP), SELF_VERIFY)),
        Arguments.of(
            "expiry execution limit below the canonical cost",
            List.of(expiryVerify(MIN_EXPIRY_EXECUTION_GAS - 1, MIN_DEADLINE), SELF_VERIFY)),
        Arguments.of(
            "expiry verifier with flags",
            List.of(
                frame(
                    MODE_VERIFY,
                    FLAG_APPROVE_PAYMENT,
                    Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
                    5_000L,
                    Bytes.ofUnsignedLong(MIN_DEADLINE)),
                SELF_VERIFY)),
        Arguments.of(
            "expiry verifier with state gas",
            List.of(
                new Frame(
                    MODE_VERIFY,
                    0,
                    Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
                    5_000L,
                    1L,
                    Wei.ZERO,
                    Bytes.ofUnsignedLong(MIN_DEADLINE)),
                SELF_VERIFY)),
        Arguments.of(
            "expiry verifier with 7 data bytes",
            List.of(
                frame(
                    MODE_VERIFY,
                    0,
                    Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
                    5_000L,
                    Bytes.ofUnsignedLong(MIN_DEADLINE).slice(1)),
                SELF_VERIFY)),
        Arguments.of(
            "recent-root verifier first",
            List.of(frame(MODE_VERIFY, 0, Optional.of(RECENT_ROOT_ADDRESS), 5_000L), SELF_VERIFY)),
        Arguments.of(
            "deploy first",
            List.of(frame(MODE_DEFAULT, 0, Optional.of(OTHER), 50_000L), SELF_VERIFY)),
        Arguments.of(
            "only_verify, pay",
            List.of(
                frame(MODE_VERIFY, FLAG_APPROVE_EXECUTION, Optional.empty(), 5_000L),
                frame(MODE_VERIFY, FLAG_APPROVE_PAYMENT, Optional.of(OTHER), 5_000L))),
        Arguments.of(
            "VERIFY after the prefix",
            List.of(SELF_VERIFY, USER_OP, frame(MODE_VERIFY, 0, Optional.of(OTHER), 5_000L))),
        Arguments.of("user_op first", List.of(USER_OP, SELF_VERIFY)),
        Arguments.of(
            "flags 1", List.of(frame(MODE_VERIFY, FLAG_APPROVE_PAYMENT, Optional.empty(), 5_000L))),
        Arguments.of(
            "flags 2",
            List.of(frame(MODE_VERIFY, FLAG_APPROVE_EXECUTION, Optional.empty(), 5_000L))),
        Arguments.of(
            "flags 7",
            List.of(
                frame(
                    MODE_VERIFY, APPROVE_SCOPE_MASK | ATOMIC_BATCH_FLAG, Optional.empty(), 5_000L),
                USER_OP)),
        Arguments.of(
            "foreign target",
            List.of(frame(MODE_VERIFY, APPROVE_SCOPE_MASK, Optional.of(OTHER), 5_000L))),
        Arguments.of(
            "execution limit above the cap",
            List.of(selfVerify(Optional.empty(), MAX_SELF_VERIFY_EXECUTION_GAS + 1, 0L))),
        Arguments.of("execution limit of 2^64 - 1", List.of(selfVerify(Optional.empty(), -1L, 0L))),
        Arguments.of(
            "execution limit below the warm access",
            List.of(selfVerify(Optional.empty(), 99L, 0L))),
        Arguments.of(
            "state limit of 500_001", List.of(selfVerify(Optional.empty(), 5_000L, 500_001L))),
        Arguments.of(
            "state limit of 2^64 - 1", List.of(selfVerify(Optional.empty(), 5_000L, -1L))));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("rejectedShapes")
  void staticCheckRejectsOtherShapes(final String name, final List<Frame> frames) {
    assertViolation(checkStatic(frameTxWithSenderProof(frames)));
  }

  // The proof frame's 3,100 and the expiry and self_verify execution limits must not exceed
  // MAX_VERIFY_GAS, 100,000.
  static Stream<Arguments> prefixExecutionLimits() {
    return Stream.of(
        Arguments.of("expiry 5,000, self_verify 5,000", 5_000L, 5_000L, true),
        Arguments.of("expiry 5,000, self_verify 91,900: at the cap", 5_000L, 91_900L, true),
        Arguments.of("expiry 5,000, self_verify 91,901: 1 above", 5_000L, 91_901L, false),
        Arguments.of("expiry 91,900, self_verify 5,000: at the cap", 91_900L, 5_000L, true),
        Arguments.of("expiry 91,901, self_verify 5,000: 1 above", 91_901L, 5_000L, false),
        Arguments.of(
            "expiry 3,051, self_verify 93,849: at the cap",
            MIN_EXPIRY_EXECUTION_GAS,
            93_849L,
            true),
        Arguments.of(
            "expiry 3,051, self_verify 93,850: 1 above", MIN_EXPIRY_EXECUTION_GAS, 93_850L, false),
        Arguments.of("expiry 2^64 - 1", -1L, 5_000L, false),
        Arguments.of("self_verify 2^64 - 1", 5_000L, -1L, false),
        Arguments.of("both 2^64 - 1", -1L, -1L, false),
        Arguments.of("limits whose 64-bit sum wraps to 1,000", -4_000L, 5_000L, false));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("prefixExecutionLimits")
  void staticCheckBoundsPrefixExecutionLimitsByMaxVerifyGas(
      final String name,
      final long expiryExecutionGas,
      final long selfVerifyExecutionGas,
      final boolean admitted) {
    final List<Frame> frames =
        List.of(
            expiryVerify(expiryExecutionGas, MIN_DEADLINE),
            selfVerify(Optional.empty(), selfVerifyExecutionGas, 0L));
    assertAdmitted(checkStatic(frameTxWithSenderProof(frames)), admitted);
  }

  /** Every proof frame's verifier is a protocol verifier, whose claim needs no state. */
  static Stream<Arguments> admittedProofs() {
    return Stream.of(
        Arguments.of(
            "a leanSPHINCS proof",
            List.of(
                SENDER_PROOF,
                proof(Address.LEANSPHINCS_VERIFIER, OTHER, 21_300L, 5_682),
                SELF_VERIFY)),
        Arguments.of(
            "an expiry verifier after two proofs",
            List.of(
                SENDER_PROOF,
                proof(Address.LEANSPHINCS_VERIFIER, OTHER, 21_300L, 5_682),
                EXPIRY_VERIFY,
                SELF_VERIFY)),
        Arguments.of(
            "the claims of one key at two verifiers",
            List.of(
                SENDER_PROOF,
                proof(Address.LEANSPHINCS_VERIFIER, SENDER, 21_300L, 5_682),
                SELF_VERIFY)),
        Arguments.of(
            "a leanSPHINCS proof over an explicit msg",
            List.of(
                SENDER_PROOF,
                proof(Address.LEANSPHINCS_VERIFIER, OTHER, EXPLICIT_MSG, 21_300L, 5_682),
                SELF_VERIFY)));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("admittedProofs")
  void staticCheckAdmitsProofsAtProtocolVerifiers(final String name, final List<Frame> frames) {
    assertThat(checkStatic(frameTx(frames))).isEqualTo(valid());
  }

  /** A proof frame needs a protocol verifier and an execution limit that covers it. */
  static Stream<Arguments> rejectedVerifiers() {
    return Stream.of(
        Arguments.of("a contract verifier", List.of(proof(OTHER, SENDER, 3_100L, 65), SELF_VERIFY)),
        Arguments.of(
            "the address of the removed P-256 verifier",
            List.of(
                proof(Address.fromHexString("0x81a2"), SENDER, 7_000L, 128),
                SENDER_PROOF,
                SELF_VERIFY)),
        Arguments.of(
            "a proof limit below the access and the verifier",
            List.of(proof(Address.SECP256K1_VERIFIER, SENDER, 3_099L, 65), SELF_VERIFY)));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("rejectedVerifiers")
  void staticCheckRejectsProofsAtOtherVerifiers(final String name, final List<Frame> frames) {
    assertViolation(checkStatic(frameTx(frames)));
  }

  @Test
  void staticCheckRejectsAClaimProvedTwice() {
    final ValidationResult<TransactionInvalidReason> result =
        checkStatic(frameTx(List.of(SENDER_PROOF, SENDER_PROOF, SELF_VERIFY)));

    assertViolation(result);
    assertThat(result.getErrorMessage())
        .isEqualTo("proof frame 1 repeats the claim of an earlier proof frame");
  }

  @Test
  void proofGasSumsTheGasOfTheVerifiersTheProofFramesName() {
    final Transaction transaction =
        frameTx(
            List.of(
                SENDER_PROOF,
                proof(Address.LEANSPHINCS_VERIFIER, OTHER, 21_300L, 5_682),
                SELF_VERIFY));

    assertThat(FrameTransactionPoolPolicy.proofGas(transaction))
        .isEqualTo(Secp256k1ProtocolVerifier.GAS_COST + LeanSphincsProtocolVerifier.GAS_COST);
  }

  /** The default code approves only with the sender's secp256k1 proof over the signature hash. */
  static Stream<Arguments> rejectedProofs() {
    return Stream.of(
        Arguments.of("no proof frame", List.of(SELF_VERIFY)),
        Arguments.of(
            "the proof of another key",
            List.of(proof(Address.SECP256K1_VERIFIER, OTHER, 3_100L, 65), SELF_VERIFY)),
        Arguments.of(
            "a proof over an explicit msg",
            List.of(
                proof(Address.SECP256K1_VERIFIER, SENDER, EXPLICIT_MSG, 3_100L, 65), SELF_VERIFY)),
        Arguments.of(
            "a leanSPHINCS proof of the sender",
            List.of(proof(Address.LEANSPHINCS_VERIFIER, SENDER, 21_300L, 5_682), SELF_VERIFY)),
        Arguments.of(
            "self_verify with data",
            List.of(
                SENDER_PROOF,
                new Frame(
                    MODE_VERIFY,
                    APPROVE_SCOPE_MASK,
                    Optional.empty(),
                    5_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.of(0)))));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("rejectedProofs")
  void defaultCodeCheckRejectsProofsTheDefaultCodeCannotUse(
      final String name, final List<Frame> frames) {
    final Transaction tx = frameTx(frames);
    // The code of a sender could use these proofs, so the static check admits them.
    assertThat(checkStatic(tx)).isEqualTo(valid());
    assertViolation(FrameTransactionPoolPolicy.checkDefaultCode(tx));
  }

  private static final SignatureAlgorithm SECP256K1 = SignatureAlgorithmFactory.getInstance();
  private static final KeyPair KEYS =
      SECP256K1.createKeyPair(SECP256K1.createPrivateKey(BigInteger.valueOf(0x8141)));

  /** A transaction from the keys' address, with its proof frame signed by them. */
  private static Transaction signedTransaction() {
    final Address signer = Address.extract(KEYS.getPublicKey());
    final Transaction unsigned =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.valueOf(1337))
            .sender(signer)
            .nonce(NONCE)
            .maxPriorityFeePerGas(Wei.of(500))
            .maxFee(MAX_FEE)
            .frames(List.of(ProofFrames.secp256k1(signer), SELF_VERIFY))
            .build();
    return ProofFrames.sign(unsigned, 0, KEYS);
  }

  private static PrecompileContractRegistry protocolVerifiers() {
    final PrecompileContractRegistry precompiles = new PrecompileContractRegistry();
    precompiles.put(Address.SECP256K1_VERIFIER, new Secp256k1ProtocolVerifier(GAS_CALCULATOR));
    return precompiles;
  }

  private static ValidationResult<TransactionInvalidReason> checkClaims(final Transaction tx) {
    return FrameTransactionPoolPolicy.checkClaims(tx, protocolVerifiers());
  }

  /** The same signature, under fees that change the signature hash. */
  private static Transaction signedOverAnotherHash() {
    return Transaction.builder().copiedFrom(signedTransaction()).maxFee(MAX_FEE.add(1)).build();
  }

  @Test
  void claimsCheckAdmitsASignatureOverTheSignatureHash() {
    assertThat(checkClaims(signedTransaction())).isEqualTo(valid());
  }

  @Test
  void claimsCheckRejectsASignatureOverAnotherHash() {
    final ValidationResult<TransactionInvalidReason> result = checkClaims(signedOverAnotherHash());

    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
    assertThat(result.getErrorMessage()).isEqualTo("the claim of proof frame 0 does not hold");
  }

  @Test
  void claimsCheckReportsAVerifierTheChainHeadLacksAsAPolicyViolation() {
    final ValidationResult<TransactionInvalidReason> result =
        FrameTransactionPoolPolicy.checkClaims(
            signedTransaction(), new PrecompileContractRegistry());

    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
    assertThat(result.getErrorMessage())
        .isEqualTo("the chain head has no protocol verifier for proof frame 0");
  }

  @Test
  void claimsCheckReportsALaterVerifierTheChainHeadLacksAsAPolicyViolation() {
    final Address signer = Address.extract(KEYS.getPublicKey());
    final Transaction unsigned =
        Transaction.builder()
            .copiedFrom(signedTransaction())
            .frames(
                List.of(
                    ProofFrames.secp256k1(signer),
                    proof(Address.LEANSPHINCS_VERIFIER, OTHER, 21_300L, 5_682),
                    SELF_VERIFY))
            .build();

    final ValidationResult<TransactionInvalidReason> result =
        checkClaims(ProofFrames.sign(unsigned, 0, KEYS));

    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
    assertThat(result.getErrorMessage())
        .isEqualTo("the chain head has no protocol verifier for proof frame 1");
  }

  @Test
  void staticCheckRejectsBlobs() {
    final Transaction tx =
        frameTxBuilderWithSenderProof(List.of(SELF_VERIFY))
            .versionedHashes(List.of(new VersionedHash(VersionedHash.SHA256_VERSION_ID, Hash.ZERO)))
            .build();
    assertViolation(checkStatic(tx));
  }

  @Test
  void staticCheckRejectsSequencedPool() {
    final Transaction tx = frameTxWithSenderProof(List.of(SELF_VERIFY));
    assertViolation(
        FrameTransactionPoolPolicy.checkStatic(
            tx, Implementation.SEQUENCED, GAS_CALCULATOR, HEAD_TIMESTAMP));
  }

  static Stream<Arguments> expiryVerifierStates() {
    final SimpleAccount canonical =
        new SimpleAccount(MainnetTransactionValidator.EXPIRY_VERIFIER, 1L, Wei.ZERO);
    canonical.setCode(CANONICAL_EXPIRY_VERIFIER_CODE);
    final SimpleAccount modified =
        new SimpleAccount(MainnetTransactionValidator.EXPIRY_VERIFIER, 1L, Wei.ZERO);
    modified.setCode(Bytes.fromHexString("0x00"));
    return Stream.of(
        Arguments.of("canonical code", List.of(EXPIRY_VERIFY, SELF_VERIFY), canonical, true),
        Arguments.of("other code", List.of(EXPIRY_VERIFY, SELF_VERIFY), modified, false),
        Arguments.of("no account", List.of(EXPIRY_VERIFY, SELF_VERIFY), null, false),
        Arguments.of("no expiry verifier frame", List.of(SELF_VERIFY), null, true));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("expiryVerifierStates")
  void expiryVerifierCheckNeedsCanonicalCode(
      final String name, final List<Frame> frames, final Account verifier, final boolean admitted) {
    final WorldView worldView =
        address -> address.equals(MainnetTransactionValidator.EXPIRY_VERIFIER) ? verifier : null;
    assertAdmitted(
        FrameTransactionPoolPolicy.checkExpiryVerifier(frameTxWithSenderProof(frames), worldView),
        admitted);
  }

  static Stream<Arguments> expiryDeadlines() {
    return Stream.of(
        Arguments.of(
            "expiry verifier after the proof", List.of(EXPIRY_VERIFY, SELF_VERIFY), MIN_DEADLINE),
        Arguments.of("unsigned deadline", List.of(expiryVerify(5_000L, -1L), SELF_VERIFY), -1L),
        Arguments.of("no expiry verifier frame", List.of(SELF_VERIFY), null),
        Arguments.of(
            "expiry verifier after self_verify", List.of(SELF_VERIFY, EXPIRY_VERIFY), null));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("expiryDeadlines")
  void expiryDeadlineReadsTheFirstFrameAfterTheProofs(
      final String name, final List<Frame> frames, final Long deadline) {
    assertThat(FrameTransactionPoolPolicy.expiryDeadline(frameTxWithSenderProof(frames)))
        .isEqualTo(deadline == null ? OptionalLong.empty() : OptionalLong.of(deadline));
  }

  static Stream<Arguments> senderStates() {
    final SimpleAccount coded = account(NONCE, MAX_FEE);
    coded.setCode(Bytes.fromHexString("0x60006000f3"));
    final SimpleAccount delegated = account(NONCE, MAX_FEE);
    delegated.setCode(
        Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, OTHER.getBytes()));
    return Stream.of(
        Arguments.of("codeless, balance equal to max_fee", account(NONCE, MAX_FEE), true),
        Arguments.of("codeless, balance above max_fee", account(NONCE, MAX_FEE.add(1)), true),
        // A sender with code or a delegation reaches the simulation of its validation prefix.
        Arguments.of("contract code", coded, true),
        Arguments.of("EIP-7702 delegation", delegated, true),
        Arguments.of("nonce gap of 1", account(NONCE - 1, MAX_FEE), false),
        Arguments.of("nonce already used", account(NONCE + 1, MAX_FEE), false),
        Arguments.of("balance of max_fee - 1", account(NONCE, MAX_FEE.subtract(1)), false),
        Arguments.of("no account", null, false));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("senderStates")
  void senderCheckNeedsFundedSenderAtTheTransactionNonce(
      final String name, final Account senderAccount, final boolean admitted) {
    final Transaction tx = frameTxWithSenderProof(List.of(SELF_VERIFY));
    final ValidationResult<TransactionInvalidReason> result =
        FrameTransactionPoolPolicy.checkSender(tx, senderAccount, GAS_CALCULATOR);
    assertAdmitted(result, admitted);
  }

  static Stream<Arguments> zeroFeeSenderStates() {
    return Stream.of(
        Arguments.of("no account, state limit 0", null, 0L, 0L, List.of(), false),
        Arguments.of(
            "no account, state limit below new account",
            null,
            0L,
            NEW_ACCOUNT_STATE_GAS - 1,
            List.of(),
            false),
        Arguments.of(
            "no account, state limit covers new account",
            null,
            0L,
            NEW_ACCOUNT_STATE_GAS,
            List.of(),
            true),
        Arguments.of(
            "empty account, state limit 0", account(0L, Wei.ZERO), 0L, 0L, List.of(), false),
        Arguments.of(
            "empty account, state limit covers new account",
            account(0L, Wei.ZERO),
            0L,
            NEW_ACCOUNT_STATE_GAS,
            List.of(),
            true),
        Arguments.of(
            "account with a nonce, state limit 0",
            account(NONCE, Wei.ZERO),
            NONCE,
            0L,
            List.of(),
            true),
        Arguments.of(
            "expiry shape, no account, state limit below new account",
            null,
            0L,
            NEW_ACCOUNT_STATE_GAS - 1,
            List.of(EXPIRY_VERIFY),
            false),
        Arguments.of(
            "expiry shape, no account, state limit covers new account",
            null,
            0L,
            NEW_ACCOUNT_STATE_GAS,
            List.of(EXPIRY_VERIFY),
            true));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("zeroFeeSenderStates")
  void senderCheckNeedsStateLimitToCreateMissingSender(
      final String name,
      final Account senderAccount,
      final long txNonce,
      final long stateGasLimit,
      final List<Frame> prefix,
      final boolean admitted) {
    final List<Frame> frames =
        Stream.concat(
                prefix.stream(), Stream.of(selfVerify(Optional.empty(), 5_000L, stateGasLimit)))
            .toList();
    final Transaction tx =
        frameTxBuilderWithSenderProof(frames)
            .nonce(txNonce)
            .maxFee(Wei.ZERO)
            .maxPriorityFeePerGas(Wei.ZERO)
            .build();
    assertAdmitted(
        FrameTransactionPoolPolicy.checkSender(tx, senderAccount, GAS_CALCULATOR), admitted);
  }

  private static void assertAdmitted(
      final ValidationResult<TransactionInvalidReason> result, final boolean admitted) {
    if (admitted) {
      assertThat(result).isEqualTo(valid());
    } else {
      assertViolation(result);
    }
  }

  private static ValidationResult<TransactionInvalidReason> checkStatic(final Transaction tx) {
    return FrameTransactionPoolPolicy.checkStatic(
        tx, Implementation.LAYERED, GAS_CALCULATOR, HEAD_TIMESTAMP);
  }

  private static ValidationResult<TransactionInvalidReason> valid() {
    return ValidationResult.valid();
  }

  private static void assertViolation(final ValidationResult<TransactionInvalidReason> result) {
    assertThat(result.isValid()).isFalse();
    assertThat(result.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
  }

  private static SimpleAccount account(final long nonce, final Wei balance) {
    return new SimpleAccount(SENDER, nonce, balance);
  }

  /** A self_verify frame, whose default code takes no data. */
  private static Frame selfVerify(
      final Optional<Address> target, final long executionGasLimit, final long stateGasLimit) {
    return new Frame(
        MODE_VERIFY,
        APPROVE_SCOPE_MASK,
        target,
        executionGasLimit,
        stateGasLimit,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  /** A proof frame over the signature hash, with a zero proof of the given size. */
  private static Frame proof(
      final Address verifier, final Address key, final long executionGasLimit, final int size) {
    return proof(verifier, key, Bytes32.ZERO, executionGasLimit, size);
  }

  /** A proof frame over the given msg, with a zero proof of the given size. */
  private static Frame proof(
      final Address verifier,
      final Address key,
      final Bytes32 msg,
      final long executionGasLimit,
      final int size) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(verifier),
        executionGasLimit,
        0L,
        Wei.ZERO,
        Bytes.concatenate(Bytes32.leftPad(key.getBytes()), msg, Bytes.wrap(new byte[size])));
  }

  private static Frame expiryVerify(final long executionGasLimit, final long deadline) {
    return frame(
        MODE_VERIFY,
        0,
        Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
        executionGasLimit,
        Bytes.ofUnsignedLong(deadline));
  }

  private static Frame frame(
      final int mode, final int flags, final Optional<Address> target, final long executionGas) {
    return frame(mode, flags, target, executionGas, Bytes.EMPTY);
  }

  private static Frame frame(
      final int mode,
      final int flags,
      final Optional<Address> target,
      final long executionGas,
      final Bytes data) {
    return new Frame(mode, flags, target, executionGas, 0L, Wei.ZERO, data);
  }

  /** A transaction with the sender's secp256k1 proof frame before the given frames. */
  private static Transaction frameTxWithSenderProof(final List<Frame> frames) {
    return frameTxBuilderWithSenderProof(frames).build();
  }

  private static Transaction.Builder frameTxBuilderWithSenderProof(final List<Frame> frames) {
    return frameTxBuilder(Stream.concat(Stream.of(SENDER_PROOF), frames.stream()).toList());
  }

  private static Transaction frameTx(final List<Frame> frames) {
    return frameTxBuilder(frames).build();
  }

  private static Transaction.Builder frameTxBuilder(final List<Frame> frames) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.valueOf(1337))
        .sender(SENDER)
        .nonce(NONCE)
        .maxPriorityFeePerGas(Wei.of(500))
        .maxFee(MAX_FEE)
        .frames(frames);
  }
}
