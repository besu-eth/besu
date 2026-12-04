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
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.FrameSignature;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.KeyedNonces;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.evm.worldstate.WorldView;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** End-to-end EIP-8141 frame transaction execution against a real Bogota protocol spec. */
class FrameTransactionProcessorTest {

  private static final SignatureAlgorithm ALGO = SignatureAlgorithmFactory.getInstance();
  private static final BigInteger CHAIN_ID = BigInteger.ONE;
  private static final Wei BASE_FEE = Wei.of(7);
  // A budget large enough to pay the full tip on every unit of gas.
  private static final Wei MAX_FEE = Wei.fromEth(1);
  private static final Wei PRIORITY_FEE = Wei.of(1);
  private static final long EXEC_LIMIT = 100_000L;
  private static final long STATE_LIMIT = 200_000L;
  private static final long NEW_ACCOUNT_STATE_GAS = 120L * 1530L;

  private static final Bytes REVERTING_CODE = Bytes.fromHexString("0x5f5ffd");
  // SSTORE(0, 1); STOP
  private static final Bytes STORE_ONE_CODE = Bytes.fromHexString("0x60015f5500");
  // APPROVE(offset=0, length=0, scope=APPROVE_PAYMENT)
  private static final Bytes PAYMASTER_CODE = Bytes.fromHexString("0x60015f5faa");

  private final KeyPair senderKeys = ALGO.generateKeyPair();
  private final Address sender =
      Address.extract(
          Bytes32.wrap(Hash.hash(senderKeys.getPublicKey().getEncodedBytes()).getBytes()));
  private final Address recipient =
      Address.fromHexString("0x1000000000000000000000000000000000000001");
  private final Address contractAddress =
      Address.fromHexString("0x2000000000000000000000000000000000000002");
  private final Address secondContractAddress =
      Address.fromHexString("0x3000000000000000000000000000000000000003");
  private final Address coinbase =
      Address.fromHexString("0x4200000000000000000000000000000000000042");

  private ProtocolSchedule protocolSchedule;
  private BlockHeader blockHeader;
  private MutableWorldState worldState;

  @SuppressWarnings("UnnecessaryLambda")
  private final BlockHashLookup blockHashLookup = (frame, number) -> Hash.ZERO;

  @BeforeEach
  void setUp() {
    protocolSchedule =
        MainnetProtocolSchedule.fromConfig(
            new StubGenesisConfigOptions().bogotaTime(0).chainId(CHAIN_ID),
            Optional.of(false),
            Optional.of(EvmConfiguration.DEFAULT),
            MiningConfiguration.newDefault(),
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    blockHeader =
        new BlockHeaderTestFixture()
            .number(10)
            .timestamp(1000)
            .gasLimit(30_000_000L)
            .baseFeePerGas(BASE_FEE)
            .buildHeader();
    worldState = InMemoryKeyValueStorageProvider.createInMemoryWorldState();
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(sender, 0, Wei.of(10).multiply(Wei.of(10).pow(18)));
    setup.commit();
  }

  private MainnetTransactionProcessor processor() {
    return protocolSchedule.getByBlockHeader(blockHeader).getTransactionProcessor();
  }

  private TransactionProcessingResult process(final Transaction transaction) {
    return process(transaction, TransactionValidationParams.processingBlock());
  }

  private TransactionProcessingResult process(
      final Transaction transaction, final TransactionValidationParams validationParams) {
    return process(transaction, validationParams, OperationTracer.NO_TRACING);
  }

  private TransactionProcessingResult process(
      final Transaction transaction,
      final TransactionValidationParams validationParams,
      final OperationTracer operationTracer) {
    final WorldUpdater updater = worldState.updater();
    final TransactionProcessingResult result =
        processor()
            .processTransaction(
                updater,
                blockHeader,
                transaction,
                coinbase,
                operationTracer,
                blockHashLookup,
                validationParams,
                Wei.ZERO,
                Optional.empty());
    if (result.isSuccessful()) {
      updater.commit();
    }
    return result;
  }

  private Transaction buildFrameTransaction(
      final long nonce, final List<Frame> frames, final List<FrameSignature> signatures) {
    return buildFrameTransaction(nonce, frames, signatures, MAX_FEE, PRIORITY_FEE);
  }

  private Transaction buildFrameTransaction(
      final long nonce,
      final List<Frame> frames,
      final List<FrameSignature> signatures,
      final Wei maxFee,
      final Wei maxPriorityFeePerGas) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonce(nonce)
        .sender(sender)
        .frames(frames)
        .frameSignatures(signatures)
        .maxPriorityFeePerGas(maxPriorityFeePerGas)
        .maxFee(maxFee)
        .build();
  }

  /** Builds and canonically signs a frame transaction with a single SECP256K1 entry. */
  private Transaction signedFrameTransaction(final long nonce, final List<Frame> frames) {
    return signedFrameTransaction(nonce, frames, MAX_FEE, PRIORITY_FEE);
  }

  private Transaction signedFrameTransaction(
      final long nonce,
      final List<Frame> frames,
      final Wei maxFee,
      final Wei maxPriorityFeePerGas) {
    final FrameSignature placeholder =
        new FrameSignature(
            FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, Bytes.repeat((byte) 0, 65));
    final Transaction unsigned =
        buildFrameTransaction(nonce, frames, List.of(placeholder), maxFee, maxPriorityFeePerGas);
    final SECPSignature signature =
        ALGO.sign(Bytes32.wrap(unsigned.getFrameSignatureHash().getBytes()), senderKeys);
    final Bytes rawSignature =
        Bytes.concatenate(
            Bytes.of(signature.getRecId()),
            UInt256.valueOf(signature.getR()),
            UInt256.valueOf(signature.getS()));
    return buildFrameTransaction(
        nonce,
        frames,
        List.of(
            new FrameSignature(
                FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, rawSignature)),
        maxFee,
        maxPriorityFeePerGas);
  }

  private static Frame selfVerifyFrame() {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        EXEC_LIMIT,
        STATE_LIMIT,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  private static Frame senderFrame(final Address target, final Wei value) {
    return new Frame(
        Frame.MODE_SENDER, 0, Optional.of(target), EXEC_LIMIT, STATE_LIMIT, value, Bytes.EMPTY);
  }

  @Test
  void transferWithDefaultCodePaysFromSenderAndCreatesRecipient() {
    final Wei transferValue = Wei.of(123_456);
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(selfVerifyFrame(), senderFrame(recipient, transferValue)));

    final Wei senderBalanceBefore = worldState.get(sender).getBalance();
    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    final var outcome = result.getFrameTransactionOutcome().orElseThrow();
    assertThat(outcome.payer().getBytes()).isEqualTo(sender.getBytes());
    assertThat(outcome.frameReceipts()).hasSize(2);

    final FrameReceipt verifyReceipt = outcome.frameReceipts().get(0);
    assertThat(verifyReceipt.status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The sender is pre-warmed, so the default code's only charge is a warm entry access.
    assertThat(verifyReceipt.executionGasUsed()).isEqualTo(100L);
    assertThat(verifyReceipt.stateGasUsed()).isZero();

    final FrameReceipt senderReceipt = outcome.frameReceipts().get(1);
    assertThat(senderReceipt.status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // Cold entry access for the recipient.
    assertThat(senderReceipt.executionGasUsed()).isEqualTo(3000L);
    // The value transfer materialised the recipient account.
    assertThat(senderReceipt.stateGasUsed()).isEqualTo(NEW_ACCOUNT_STATE_GAS);

    assertThat(worldState.get(recipient).getBalance()).isEqualTo(transferValue);
    assertThat(worldState.get(sender).getNonce()).isEqualTo(1L);

    // Fee accounting: gasUsed = intrinsic + frame gas at the effective price of baseFee+priority.
    final long intrinsicGas = FrameTransactionGas.intrinsicGas(transaction);
    final long calldataFloorGas = FrameTransactionGas.calldataFloorGas(transaction);
    // The EIP-7623/7976 calldata floor binds the execution dimension when it exceeds the actual
    // execution gas (the 65 signature bytes price higher on the floor).
    final long expectedGasUsed =
        Math.max(intrinsicGas + 100L + 3000L, calldataFloorGas) + NEW_ACCOUNT_STATE_GAS;
    assertThat(result.getEstimateGasUsedByTransaction()).isEqualTo(expectedGasUsed);
    assertThat(result.getStateGasUsed()).isEqualTo(NEW_ACCOUNT_STATE_GAS);

    final Wei effectivePrice = BASE_FEE.add(PRIORITY_FEE);
    final Wei expectedFee = effectivePrice.multiply(expectedGasUsed);
    assertThat(worldState.get(sender).getBalance())
        .isEqualTo(senderBalanceBefore.subtract(transferValue).subtract(expectedFee));
    assertThat(worldState.get(coinbase).getBalance())
        .isEqualTo(PRIORITY_FEE.multiply(expectedGasUsed));
  }

  @Test
  void paymasterContractPaysForTheTransaction() {
    final WorldUpdater setup = worldState.updater();
    final MutableAccount paymaster =
        setup.createAccount(contractAddress, 0, Wei.of(10).multiply(Wei.of(10).pow(18)));
    paymaster.setCode(PAYMASTER_CODE);
    setup.commit();
    final Wei paymasterBalanceBefore = worldState.get(contractAddress).getBalance();
    final Wei senderBalanceBefore = worldState.get(sender).getBalance();

    final Frame onlyVerify =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.FLAG_APPROVE_EXECUTION,
            Optional.empty(),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Frame payFrame =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.FLAG_APPROVE_PAYMENT,
            Optional.of(contractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Frame userOp = senderFrame(recipient, Wei.of(1000));
    final Transaction transaction =
        signedFrameTransaction(0, List.of(onlyVerify, payFrame, userOp));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    final var outcome = result.getFrameTransactionOutcome().orElseThrow();
    assertThat(outcome.payer().getBytes()).isEqualTo(contractAddress.getBytes());
    assertThat(outcome.frameReceipts())
        .allMatch(receipt -> receipt.status() == FrameReceipt.STATUS_SUCCESS);

    // The paymaster covered the fees; the sender only paid the transferred value.
    assertThat(worldState.get(sender).getBalance())
        .isEqualTo(senderBalanceBefore.subtract(Wei.of(1000)));
    assertThat(worldState.get(contractAddress).getBalance()).isLessThan(paymasterBalanceBefore);
    assertThat(worldState.get(sender).getNonce()).isEqualTo(1L);
  }

  @Test
  void atomicBatchFailureRollsBackExecutedFramesAndSkipsRemaining() {
    final WorldUpdater setup = worldState.updater();
    final MutableAccount store = setup.createAccount(contractAddress, 0, Wei.ZERO);
    store.setCode(STORE_ONE_CODE);
    final MutableAccount reverter = setup.createAccount(secondContractAddress, 0, Wei.ZERO);
    reverter.setCode(REVERTING_CODE);
    setup.commit();

    final Frame batchedStore =
        new Frame(
            Frame.MODE_DEFAULT,
            Frame.ATOMIC_BATCH_FLAG,
            Optional.of(contractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Frame batchedRevert =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(secondContractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), batchedStore, batchedRevert));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    final var outcome = result.getFrameTransactionOutcome().orElseThrow();
    assertThat(outcome.frameReceipts().get(1).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The unrolled frame retains its execution gas but its state gas and logs are discarded.
    assertThat(outcome.frameReceipts().get(1).executionGasUsed()).isGreaterThan(0L);
    assertThat(outcome.frameReceipts().get(1).stateGasUsed()).isZero();
    assertThat(outcome.frameReceipts().get(2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);

    // The batched store was rolled back.
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void crossFrameStorageRefillReattributesStateGasToTheChargingFrame() {
    // One contract whose code toggles slot 0: sets it to 1 when zero, clears it when set. Frame 1
    // therefore charges the SSTORE state gas and frame 2 triggers the refill of frame 1's charge.
    final Bytes toggleCode = Bytes.fromHexString("0x5f54600114600d5760015f55005b5f5f5500");
    final WorldUpdater setup = worldState.updater();
    final MutableAccount toggle = setup.createAccount(contractAddress, 0, Wei.ZERO);
    toggle.setCode(toggleCode);
    setup.commit();

    final Frame setFrame =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(contractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Frame clearFrame =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(contractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), setFrame, clearFrame));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    final var outcome = result.getFrameTransactionOutcome().orElseThrow();
    assertThat(outcome.frameReceipts().get(1).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    assertThat(outcome.frameReceipts().get(2).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The cross-frame refill removed the outstanding SSTORE charge from frame 1's receipt without
    // crediting frame 2's pool.
    assertThat(outcome.frameReceipts().get(1).stateGasUsed()).isZero();
    assertThat(outcome.frameReceipts().get(2).stateGasUsed()).isZero();
    assertThat(result.getStateGasUsed()).isZero();
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void introspectionOpcodesExposeTransactionAndFrameContext() {
    // SSTORE(0, TXPARAM(0x00)); SSTORE(1, FRAMEPARAM(frameIndex=0, param=0x02 mode)); STOP
    final Bytes introspectingCode = Bytes.fromHexString("0x5fb05f5560025fb360015500");
    final WorldUpdater setup = worldState.updater();
    final MutableAccount introspector = setup.createAccount(contractAddress, 0, Wei.ZERO);
    introspector.setCode(introspectingCode);
    setup.commit();

    final Frame introspectingFrame =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(contractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), introspectingFrame));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    // TXPARAM(0x00) returns the frame transaction type.
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.valueOf(6));
    // FRAMEPARAM(0, 0x02) returns frame 0's mode (VERIFY).
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ONE))
        .isEqualTo(UInt256.valueOf(Frame.MODE_VERIFY));
  }

  // GASPRICE; PUSH0; SSTORE; PUSH1 0x04; TXPARAM; PUSH1 1; SSTORE; STOP
  private static final Bytes FEE_INTROSPECTION_CODE = Bytes.fromHexString("0x3a5f556004b060015500");

  // PUSH1 3; PUSH0; PUSH0; APPROVE: approves execution and payment.
  private static final Bytes APPROVE_BOTH_CODE = Bytes.fromHexString("0x60035f5faa");

  private static final Wei LARGE_TIP = Wei.of(1_000);

  /**
   * A transaction whose sender approves both scopes from its own code. Without signature entries,
   * whose random bytes are priced as calldata, its max_gas does not depend on its fees.
   */
  private Transaction codeApprovedTransaction(
      final Frame body, final Wei maxFee, final Wei maxPriorityFeePerGas) {
    return buildFrameTransaction(
        0, List.of(selfVerifyFrame(), body), List.of(), maxFee, maxPriorityFeePerGas);
  }

  /**
   * The EIP-8141 fee budget, as tests-bogota-devnet@v2.0.0 test_fee_budget.py exercises it. The
   * payer escrows max_gas at the base fee plus the largest tip the rest of max_fee allows. GASPRICE
   * reports the base fee plus that tip spread over max_gas. Settlement burns the gas used at the
   * base fee and pays the coinbase the tip on the gas used, capped by what the escrow still holds.
   * The expected values follow EELS calculate_frame_transaction_fees and disburse_frame_gas_fees.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("feeBudgets")
  void feeBudgetSetsTheEscrowGasPriceAndSettlement(
      final String name,
      final Wei tip,
      final BiFunction<BigInteger, BigInteger, BigInteger> budget) {
    deploy(sender, APPROVE_BOTH_CODE);
    deploy(contractAddress, FEE_INTROSPECTION_CODE);
    final Frame body = bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress);
    final BigInteger maxGas =
        BigInteger.valueOf(codeApprovedTransaction(body, Wei.ZERO, tip).getGasLimit());
    final BigInteger baseFee = BASE_FEE.getAsBigInteger();
    final BigInteger required = maxGas.multiply(baseFee);
    final BigInteger maxFee = required.add(budget.apply(maxGas, tip.getAsBigInteger()));
    final Transaction transaction = codeApprovedTransaction(body, Wei.of(maxFee), tip);
    final Wei senderBalanceBefore = worldState.get(sender).getBalance();

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    final BigInteger maxPriorityFee =
        tip.getAsBigInteger().multiply(maxGas).min(maxFee.subtract(required));
    final BigInteger maxCost = required.add(maxPriorityFee);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.valueOf(baseFee.add(maxPriorityFee.divide(maxGas))));
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ONE))
        .isEqualTo(UInt256.valueOf(maxFee));

    final BigInteger gasUsed = BigInteger.valueOf(result.getEstimateGasUsedByTransaction());
    final BigInteger baseFeePaid = gasUsed.multiply(baseFee);
    final BigInteger priorityFeePaid =
        tip.getAsBigInteger().multiply(gasUsed).min(maxCost.subtract(baseFeePaid));
    assertThat(worldState.get(coinbase).getBalance()).isEqualTo(Wei.of(priorityFeePaid));
    assertThat(worldState.get(sender).getBalance())
        .isEqualTo(senderBalanceBefore.subtract(Wei.of(baseFeePaid.add(priorityFeePaid))));
  }

  static Stream<Arguments> feeBudgets() {
    return Stream.of(
        Arguments.of(
            "surplus budget, full tip",
            LARGE_TIP,
            (BiFunction<BigInteger, BigInteger, BigInteger>)
                (maxGas, tip) -> tip.multiply(maxGas).add(BigInteger.valueOf(12_345))),
        Arguments.of(
            "partial tip",
            LARGE_TIP,
            (BiFunction<BigInteger, BigInteger, BigInteger>)
                (maxGas, tip) -> tip.multiply(maxGas).divide(BigInteger.valueOf(4))),
        Arguments.of(
            "no headroom caps the tip at settlement",
            LARGE_TIP,
            (BiFunction<BigInteger, BigInteger, BigInteger>) (maxGas, tip) -> BigInteger.ZERO),
        Arguments.of(
            "tip of 2^256-1",
            Wei.MAX_WEI,
            (BiFunction<BigInteger, BigInteger, BigInteger>)
                (maxGas, tip) -> BigInteger.valueOf(1_000)));
  }

  @Test
  void maxFeeBelowTheRequiredFeeInvalidatesTheTransaction() {
    deploy(sender, APPROVE_BOTH_CODE);
    final Frame body = senderFrame(recipient, Wei.ZERO);
    final long maxGas = codeApprovedTransaction(body, Wei.ZERO, PRIORITY_FEE).getGasLimit();
    final Transaction transaction =
        codeApprovedTransaction(body, BASE_FEE.multiply(maxGas).subtract(1), PRIORITY_FEE);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE);
    assertThat(result.getValidationResult().getErrorMessage())
        .startsWith("gasPrice is less than the current BaseFee");
  }

  @Test
  void expiryVerifierFrameAcceptsFutureDeadlineAndRejectsPastDeadline() {
    // The canonical EIP-8141 expiry verifier, as it appears in genesis.
    final Address expiryVerifier = MainnetTransactionValidator.EXPIRY_VERIFIER;
    final Bytes expiryVerifierCode =
        Bytes.fromHexString("0x60083614600a575f5ffd5b5f3560c01c4211601657005b5f5ffd");
    final WorldUpdater setup = worldState.updater();
    final MutableAccount verifier = setup.createAccount(expiryVerifier, 1, Wei.ZERO);
    verifier.setCode(expiryVerifierCode);
    setup.commit();

    // Block timestamp is 1000; a deadline of 2000 passes, a deadline of 500 fails.
    final Transaction valid =
        signedFrameTransaction(
            0,
            List.of(
                expiryFrame(expiryVerifier, 2000L),
                selfVerifyFrame(),
                senderFrame(recipient, Wei.ZERO)));
    assertThat(process(valid).isSuccessful()).isTrue();

    final Transaction expired =
        signedFrameTransaction(
            1,
            List.of(
                expiryFrame(expiryVerifier, 500L),
                selfVerifyFrame(),
                senderFrame(recipient, Wei.ZERO)));
    final TransactionProcessingResult result = process(expired);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  }

  private static Frame expiryFrame(final Address expiryVerifier, final long deadline) {
    return new Frame(
        Frame.MODE_VERIFY,
        0,
        Optional.of(expiryVerifier),
        EXEC_LIMIT,
        0L,
        Wei.ZERO,
        Bytes.ofUnsignedLong(deadline));
  }

  @Test
  void senderFrameWithoutApprovalInvalidatesTheTransaction() {
    final Transaction transaction =
        signedFrameTransaction(0, List.of(senderFrame(recipient, Wei.ZERO)));
    final TransactionProcessingResult result = process(transaction);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_SENDER_NOT_APPROVED);
  }

  @Test
  void aTransactionFoundInvalidAfterItsTraceStartedEndsItsTrace() {
    final Frame defaultFrame =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(recipient),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    // one invalid return inside the frame loop, one after it
    for (final Transaction transaction :
        List.of(
            signedFrameTransaction(0, List.of(senderFrame(recipient, Wei.ZERO))),
            signedFrameTransaction(0, List.of(defaultFrame)))) {
      final TransactionTraceCounter tracer = new TransactionTraceCounter();

      final TransactionProcessingResult result =
          process(transaction, TransactionValidationParams.processingBlock(), tracer);

      assertThat(result.isInvalid()).isTrue();
      assertThat(tracer.starts).isEqualTo(1);
      assertThat(tracer.ends).isEqualTo(1);
    }
  }

  /** Counts the transaction starts and ends a tracer sees. */
  private static final class TransactionTraceCounter implements OperationTracer {
    private int starts;
    private int ends;

    @Override
    public void traceStartTransaction(
        final WorldView worldView, final org.hyperledger.besu.datatypes.Transaction transaction) {
      starts++;
    }

    @Override
    public void traceEndTransaction(
        final WorldView worldView,
        final org.hyperledger.besu.datatypes.Transaction transaction,
        final boolean status,
        final Bytes output,
        final List<Log> logs,
        final long gasUsed,
        final Set<Address> selfDestructs,
        final long timeNs) {
      ends++;
    }
  }

  @Test
  void missingPaymentApprovalInvalidatesTheTransaction() {
    final Frame defaultFrame =
        new Frame(
            Frame.MODE_DEFAULT,
            0,
            Optional.of(recipient),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction = signedFrameTransaction(0, List.of(defaultFrame));
    final TransactionProcessingResult result = process(transaction);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_PAYMENT_NOT_APPROVED);
  }

  @Test
  void failingVerifyFrameInvalidatesTheTransaction() {
    final WorldUpdater setup = worldState.updater();
    final MutableAccount reverter = setup.createAccount(secondContractAddress, 0, Wei.ZERO);
    reverter.setCode(REVERTING_CODE);
    setup.commit();

    final Frame failingVerify =
        new Frame(
            Frame.MODE_VERIFY,
            0,
            Optional.of(secondContractAddress),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), failingVerify));
    final TransactionProcessingResult result = process(transaction);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  }

  @Test
  void malformedSignatureEntryInvalidatesTheTransaction() {
    final FrameSignature badSignature =
        new FrameSignature(
            FrameSignature.SCHEME_SECP256K1,
            Bytes.EMPTY,
            Bytes.EMPTY,
            Bytes.concatenate(Bytes.of(0), UInt256.valueOf(1), UInt256.valueOf(1)));
    final Transaction transaction =
        buildFrameTransaction(0, List.of(selfVerifyFrame()), List.of(badSignature));
    final TransactionProcessingResult result = process(transaction);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INVALID_TRANSACTION_FORMAT);
  }

  /**
   * EIP-8141 with EIP-8250: a transaction invalid in two ways reports the failure the reference
   * implementation checks first: the signature entries, then the fee budget, then the nonce.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("twoFaults")
  void aTransactionWithTwoFaultsReportsTheOneCheckedFirst(
      final String name,
      final boolean invalidSignature,
      final boolean feeShortfall,
      final boolean nonceMismatch,
      final TransactionInvalidReason expectedReason) {
    final List<Frame> frames = List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO));
    final long nonce = nonceMismatch ? 5 : 0;
    final Wei maxFee = feeShortfall ? Wei.ONE : MAX_FEE;
    final Transaction transaction =
        invalidSignature
            ? buildFrameTransaction(
                nonce,
                frames,
                List.of(
                    new FrameSignature(
                        FrameSignature.SCHEME_SECP256K1,
                        Bytes.EMPTY,
                        Bytes.EMPTY,
                        Bytes.concatenate(Bytes.of(0), UInt256.ZERO, UInt256.ONE))),
                maxFee,
                PRIORITY_FEE)
            : signedFrameTransaction(nonce, frames, maxFee, PRIORITY_FEE);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason()).isEqualTo(expectedReason);
  }

  static Stream<Arguments> twoFaults() {
    return Stream.of(
        Arguments.of(
            "signature before fee budget",
            true,
            true,
            false,
            TransactionInvalidReason.INVALID_SIGNATURE),
        Arguments.of(
            "signature before nonce",
            true,
            false,
            true,
            TransactionInvalidReason.INVALID_SIGNATURE),
        Arguments.of(
            "fee budget before nonce",
            false,
            true,
            true,
            TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE));
  }

  /**
   * EIP-8250: the empty key set requires the account nonce to equal the sequence. The messages are
   * asserted verbatim, because the reference-test exception mapping matches them.
   */
  @ParameterizedTest(name = "account nonce {0}, transaction nonce {1}")
  @CsvSource({
    "0, 5, NONCE_TOO_HIGH, transaction nonce 5 does not match sender account nonce 0",
    "3, 1, NONCE_TOO_LOW, transaction nonce 1 below sender account nonce 3"
  })
  void wrongNonceInvalidatesTheTransaction(
      final long accountNonce,
      final long transactionNonce,
      final TransactionInvalidReason expectedReason,
      final String expectedMessage) {
    setSenderNonce(accountNonce);
    final Transaction transaction =
        signedFrameTransaction(
            transactionNonce, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)));
    assertThat(transaction.getNonceKeys()).contains(KeyedNonces.LEGACY_NONCE_KEYS);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason()).isEqualTo(expectedReason);
    assertThat(result.getValidationResult().getErrorMessage()).isEqualTo(expectedMessage);
  }

  /**
   * EIP-8250: the zero key is an ordinary keyed nonce. It reads and advances its nonce manager slot
   * and ignores the account nonce.
   */
  @Test
  void theZeroKeyIgnoresTheAccountNonce() {
    // Genesis deploys the nonce manager; as an empty account its slot writes would be cleared.
    deploy(KeyedNonces.NONCE_MANAGER, STOP_CODE);
    deploy(sender, APPROVE_BOTH_CODE);
    setSenderNonce(3);
    final List<UInt256> zeroKey = List.of(UInt256.ZERO);

    final TransactionProcessingResult atAccountNonce = process(keyedTransaction(zeroKey, 3));
    assertThat(atAccountNonce.isInvalid()).isTrue();
    assertThat(atAccountNonce.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_HIGH);
    // The zero key renders as a quantity, 0x0, not as the empty 0x.
    assertThat(atAccountNonce.getValidationResult().getErrorMessage())
        .isEqualTo("transaction nonce 3 above nonce key 0x0 sequence 0");

    final TransactionProcessingResult atKeySequence = process(keyedTransaction(zeroKey, 0));
    assertThat(atKeySequence.isSuccessful()).isTrue();
    assertThat(
            worldState
                .get(KeyedNonces.NONCE_MANAGER)
                .getStorageValue(KeyedNonces.nonceSlot(sender, UInt256.ZERO)))
        .isEqualTo(UInt256.ONE);
    assertThat(worldState.get(sender).getNonce()).isEqualTo(3L);
  }

  /**
   * EIP-8250: a keyed transaction at MAX_NONCE_SEQ is single-use. It needs every selected key to be
   * unused and exhausts each one, so a used key, or a replay, is "too low".
   */
  @Test
  void aSingleUseTransactionExhaustsEveryKey() {
    deploy(KeyedNonces.NONCE_MANAGER, STOP_CODE);
    deploy(sender, APPROVE_BOTH_CODE);
    final List<UInt256> keys = List.of(UInt256.ONE, UInt256.valueOf(2));

    final TransactionProcessingResult first =
        process(keyedTransaction(keys, KeyedNonces.MAX_NONCE_SEQ));
    assertThat(first.isSuccessful()).isTrue();
    for (final UInt256 key : keys) {
      assertThat(
              worldState
                  .get(KeyedNonces.NONCE_MANAGER)
                  .getStorageValue(KeyedNonces.nonceSlot(sender, key)))
          .isEqualTo(KeyedNonces.unsigned(KeyedNonces.MAX_NONCE_SEQ));
    }

    final TransactionProcessingResult replay =
        process(keyedTransaction(keys, KeyedNonces.MAX_NONCE_SEQ));
    assertThat(replay.isInvalid()).isTrue();
    assertThat(replay.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);
    assertThat(replay.getValidationResult().getErrorMessage())
        .isEqualTo(
            "transaction nonce 18446744073709551615 below nonce key 0x1 sequence"
                + " 18446744073709551615");
  }

  @Test
  void aSingleUseTransactionWithOneUsedKeyIsTooLow() {
    deploy(KeyedNonces.NONCE_MANAGER, STOP_CODE);
    deploy(sender, APPROVE_BOTH_CODE);
    assertThat(process(keyedTransaction(List.of(UInt256.valueOf(2)), 0)).isSuccessful()).isTrue();

    final TransactionProcessingResult result =
        process(
            keyedTransaction(List.of(UInt256.ONE, UInt256.valueOf(2)), KeyedNonces.MAX_NONCE_SEQ));

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("transaction nonce 18446744073709551615 below nonce key 0x2 sequence 1");
  }

  @Test
  void allowFutureNonceAcceptsAnAccountNonceBelowTheTransactionNonce() {
    final Transaction transaction =
        signedFrameTransaction(5, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)));

    assertThat(process(transaction).getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_HIGH);

    final TransactionProcessingResult result =
        process(
            transaction,
            ImmutableTransactionValidationParams.builder()
                .from(TransactionValidationParams.processingBlock())
                .isAllowFutureNonce(true)
                .build());

    assertThat(result.isSuccessful()).isTrue();
    // APPROVE increments the account nonce, as a non-frame transaction does.
    assertThat(worldState.get(sender).getNonce()).isEqualTo(1L);
  }

  @Test
  void allowPastNonceAcceptsAnAccountNonceAboveTheTransactionNonce() {
    setSenderNonce(5);
    final Transaction transaction =
        signedFrameTransaction(2, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)));

    assertThat(process(transaction).getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);
    // Each flag relaxes only its own direction.
    assertThat(
            process(
                    transaction,
                    ImmutableTransactionValidationParams.builder()
                        .from(TransactionValidationParams.processingBlock())
                        .isAllowFutureNonce(true)
                        .build())
                .getValidationResult()
                .getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);

    final TransactionProcessingResult result =
        process(
            transaction,
            ImmutableTransactionValidationParams.builder()
                .from(TransactionValidationParams.processingBlock())
                .isAllowPastNonce(true)
                .build());

    assertThat(result.isSuccessful()).isTrue();
    assertThat(worldState.get(sender).getNonce()).isEqualTo(6L);
  }

  @Test
  void simulationParamsAcceptAFutureAccountNonce() {
    final Transaction transaction =
        signedFrameTransaction(5, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)));

    assertThat(
            process(transaction, TransactionValidationParams.transactionSimulatorAllowFutureNonce())
                .isSuccessful())
        .isTrue();
  }

  @Test
  void nonceFlagsDoNotRelaxAKeyedNonceSet() {
    deploy(KeyedNonces.NONCE_MANAGER, STOP_CODE);
    deploy(sender, APPROVE_BOTH_CODE);
    final List<UInt256> keys = List.of(UInt256.valueOf(5));
    setKeyedSequence(keys.getFirst(), 3);
    final TransactionValidationParams relaxed =
        ImmutableTransactionValidationParams.builder()
            .from(TransactionValidationParams.processingBlock())
            .isAllowFutureNonce(true)
            .isAllowPastNonce(true)
            .build();

    assertThat(process(keyedTransaction(keys, 4), relaxed).getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_HIGH);
    assertThat(process(keyedTransaction(keys, 2), relaxed).getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);
    assertThat(
            worldState
                .get(KeyedNonces.NONCE_MANAGER)
                .getStorageValue(KeyedNonces.nonceSlot(sender, keys.getFirst())))
        .isEqualTo(UInt256.valueOf(3));
  }

  private void setKeyedSequence(final UInt256 key, final long sequence) {
    final WorldUpdater setup = worldState.updater();
    setup
        .getAccount(KeyedNonces.NONCE_MANAGER)
        .setStorageValue(KeyedNonces.nonceSlot(sender, key), UInt256.valueOf(sequence));
    setup.commit();
  }

  private Transaction keyedTransaction(final List<UInt256> nonceKeys, final long nonce) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonceKeys(nonceKeys)
        .nonce(nonce)
        .sender(sender)
        .frames(List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)))
        .frameSignatures(List.of())
        .maxPriorityFeePerGas(PRIORITY_FEE)
        .maxFee(MAX_FEE)
        .build();
  }

  private void setSenderNonce(final long nonce) {
    final WorldUpdater setup = worldState.updater();
    setup.getAccount(sender).setNonce(nonce);
    setup.commit();
  }

  private static final Bytes STOP_CODE = Bytes.fromHexString("0x00");

  private void deploy(final Address address, final Bytes code) {
    final WorldUpdater setup = worldState.updater();
    setup.getOrCreate(address).setCode(code);
    setup.commit();
  }

  private static Frame bodyFrame(final int mode, final int flags, final Address target) {
    return new Frame(
        mode, flags, Optional.of(target), EXEC_LIMIT, STATE_LIMIT, Wei.ZERO, Bytes.EMPTY);
  }
}
