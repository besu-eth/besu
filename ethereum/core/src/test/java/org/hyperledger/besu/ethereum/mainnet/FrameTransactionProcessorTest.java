/*
 * Copyright contributors to Hyperledger Besu.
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
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.KeyedNonces;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.ethereum.leanpq.SphincsSecretKey;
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
          org.apache.tuweni.bytes.Bytes32.wrap(
              Hash.hash(senderKeys.getPublicKey().getEncodedBytes()).getBytes()));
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
            new org.hyperledger.besu.config.StubGenesisConfigOptions()
                .bogotaTime(0)
                .chainId(CHAIN_ID),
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
    return process(transaction, Optional.empty());
  }

  private TransactionProcessingResult process(
      final Transaction transaction, final Optional<AccessLocationTracker> accessList) {
    // Stacked, as in block processing, where the block access list reads the changes.
    final WorldUpdater root = worldState.updater();
    final WorldUpdater updater = root.updater();
    final TransactionProcessingResult result =
        processor()
            .processTransaction(
                updater,
                blockHeader,
                transaction,
                coinbase,
                OperationTracer.NO_TRACING,
                blockHashLookup,
                TransactionValidationParams.processingBlock(),
                Wei.ZERO,
                accessList);
    if (result.isSuccessful()) {
      updater.commit();
      root.commit();
    }
    return result;
  }

  private Transaction buildFrameTransaction(
      final long nonce,
      final List<Frame> frames,
      final Wei maxFee,
      final Wei maxPriorityFeePerGas) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonce(nonce)
        .sender(sender)
        .frames(frames)
        .maxPriorityFeePerGas(maxPriorityFeePerGas)
        .maxFee(maxFee)
        .build();
  }

  /**
   * Builds a frame transaction whose first frame proves the sender's secp256k1 signature over the
   * canonical signature hash, which the default code of {@link #selfVerifyFrame()} tests.
   */
  private Transaction signedFrameTransaction(final long nonce, final List<Frame> frames) {
    return signedFrameTransaction(nonce, frames, MAX_FEE, PRIORITY_FEE);
  }

  private Transaction signedFrameTransaction(
      final long nonce,
      final List<Frame> frames,
      final Wei maxFee,
      final Wei maxPriorityFeePerGas) {
    final List<Frame> withProof = new ArrayList<>();
    withProof.add(ProofFrames.secp256k1(sender));
    withProof.addAll(frames);
    return ProofFrames.sign(
        buildFrameTransaction(nonce, withProof, maxFee, maxPriorityFeePerGas), 0, senderKeys);
  }

  /** A self_verify frame whose default code tests the sender's secp256k1 claim. */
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
    assertThat(outcome.frameReceipts()).hasSize(3);

    final FrameReceipt verifyReceipt = outcome.frameReceipts().get(1);
    assertThat(verifyReceipt.status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The sender is pre-warmed, so the default code's only charge is a warm entry access.
    assertThat(verifyReceipt.executionGasUsed()).isEqualTo(100L);
    assertThat(verifyReceipt.stateGasUsed()).isZero();

    final FrameReceipt senderReceipt = outcome.frameReceipts().get(2);
    assertThat(senderReceipt.status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // Cold entry access for the recipient.
    assertThat(senderReceipt.executionGasUsed()).isEqualTo(3000L);
    // The value transfer materialised the recipient account.
    assertThat(senderReceipt.stateGasUsed()).isEqualTo(NEW_ACCOUNT_STATE_GAS);

    assertThat(worldState.get(recipient).getBalance()).isEqualTo(transferValue);
    assertThat(worldState.get(sender).getNonce()).isEqualTo(1L);

    // Fee accounting: gasUsed = intrinsic + frame gas at the effective price of baseFee+priority.
    final long intrinsicGas =
        org.hyperledger.besu.ethereum.core.FrameTransactionGas.intrinsicGas(transaction);
    final long calldataFloorGas =
        org.hyperledger.besu.ethereum.core.FrameTransactionGas.calldataFloorGas(transaction);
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
    assertThat(outcome.frameReceipts().get(2).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The unrolled frame retains its execution gas but its state gas and logs are discarded.
    assertThat(outcome.frameReceipts().get(2).executionGasUsed()).isGreaterThan(0L);
    assertThat(outcome.frameReceipts().get(2).stateGasUsed()).isZero();
    assertThat(outcome.frameReceipts().get(3).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);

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
    assertThat(outcome.frameReceipts().get(2).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    assertThat(outcome.frameReceipts().get(3).status()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    // The cross-frame refill removed the outstanding SSTORE charge from frame 1's receipt without
    // crediting frame 2's pool.
    assertThat(outcome.frameReceipts().get(2).stateGasUsed()).isZero();
    assertThat(outcome.frameReceipts().get(3).stateGasUsed()).isZero();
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
    // FRAMEPARAM(0, 0x02) returns frame 0's mode (PROOF).
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ONE))
        .isEqualTo(UInt256.valueOf(Frame.MODE_PROOF));
  }

  /**
   * TXPARAM 0x0B is the frame's state gas left; 0x10, past the EIP-8250 parameters, is undefined.
   */
  @Test
  void txParamReadsTheStateGasLeftAtItsNewIndex() {
    // SSTORE(0, TXPARAM(0x0B)); STOP
    deploy(contractAddress, Bytes.fromHexString("0x600bb05f5500"));
    // PUSH1 0x10; TXPARAM; STOP
    deploy(secondContractAddress, Bytes.fromHexString("0x6010b000"));
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress),
                bodyFrame(Frame.MODE_DEFAULT, 0, secondContractAddress)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 0);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.valueOf(STATE_LIMIT));
    assertThat(receipt(result, 3).executionGasUsed()).isEqualTo(EXEC_LIMIT);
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
    return buildFrameTransaction(0, List.of(selfVerifyFrame(), body), maxFee, maxPriorityFeePerGas);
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
  void aProofThatDoesNotHoldInvalidatesTheTransaction() {
    // A proof of the same length keeps the signature hash, so only the claim changes outcome.
    final Transaction transaction =
        ProofFrames.withProof(
            signedFrameTransaction(0, List.of(selfVerifyFrame())), 0, INVALID_SECP256K1_PROOF);
    final TransactionProcessingResult result = process(transaction);
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
  }

  // r = s = 1 lies in range but recovers no signer.
  private static final Bytes INVALID_SECP256K1_PROOF =
      Bytes.concatenate(Bytes.of(0), UInt256.ONE, UInt256.ONE);

  /**
   * EIP-8141 with EIP-8250: a transaction invalid in two ways reports the failure the reference
   * implementation checks first: the fee budget, then the nonce, then the claims, which only hold
   * or fail once the proof frames execute.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("twoFaults")
  void aTransactionWithTwoFaultsReportsTheOneCheckedFirst(
      final String name,
      final boolean invalidProof,
      final boolean feeShortfall,
      final boolean nonceMismatch,
      final TransactionInvalidReason expectedReason) {
    final List<Frame> frames = List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO));
    final long nonce = nonceMismatch ? 5 : 0;
    final Wei maxFee = feeShortfall ? Wei.ONE : MAX_FEE;
    final Transaction signed = signedFrameTransaction(nonce, frames, maxFee, PRIORITY_FEE);
    final Transaction transaction =
        invalidProof ? ProofFrames.withProof(signed, 0, INVALID_SECP256K1_PROOF) : signed;

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason()).isEqualTo(expectedReason);
  }

  static Stream<Arguments> twoFaults() {
    return Stream.of(
        Arguments.of(
            "fee budget before claim",
            true,
            true,
            false,
            TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE),
        Arguments.of(
            "nonce before claim", true, false, true, TransactionInvalidReason.NONCE_TOO_HIGH),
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

  private Transaction keyedTransaction(final List<UInt256> nonceKeys, final long nonce) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(CHAIN_ID)
        .nonceKeys(nonceKeys)
        .nonce(nonce)
        .sender(sender)
        .frames(List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)))
        .maxPriorityFeePerGas(PRIORITY_FEE)
        .maxFee(MAX_FEE)
        .build();
  }

  private void setSenderNonce(final long nonce) {
    final WorldUpdater setup = worldState.updater();
    setup.getAccount(sender).setNonce(nonce);
    setup.commit();
  }

  // EIP-7906 ASSERT frames.

  private static final Address ASSERTION =
      Address.fromHexString("0x5000000000000000000000000000000000000005");
  private static final Address SECOND_ASSERTION =
      Address.fromHexString("0x6000000000000000000000000000000000000006");
  // SSTORE(0, 1); LOG0(0, 0); STOP
  private static final Bytes WRITE_AND_LOG_CODE = Bytes.fromHexString("0x60015f555f5fa000");
  private static final Bytes STOP_CODE = Bytes.fromHexString("0x00");
  private static final Bytes INVALID_CODE = Bytes.fromHexString("0xfe");

  // EIP-8141 proof frames.

  // PUSH0 PUSH0 RETURN: a verifier that accepts every claim, for 4 gas.
  private static final Bytes ACCEPT_CODE = Bytes.fromHexString("0x5f5ff3");

  private static final Bytes32 CLAIM_KEY = Bytes32.leftPad(Bytes.of(0x0c));

  // An accepting verifier, which a delegation points to.
  private static final Address DELEGATE =
      Address.fromHexString("0x5000000000000000000000000000000000000005");

  /** A proof frame proving a claim over the canonical signature hash with the given verifier. */
  private static Frame proofFrame(final Address verifier, final long executionGasLimit) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(verifier),
        executionGasLimit,
        0L,
        Wei.ZERO,
        Bytes.concatenate(CLAIM_KEY, Bytes32.ZERO, Bytes.of(0x99)));
  }

  @Test
  void aContractVerifierProvesAClaimAndIsChargedItsFullLimit() {
    deploy(contractAddress, ACCEPT_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(proofFrame(contractAddress, EXEC_LIMIT), selfVerifyFrame()));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1);
    // Whatever the verifiers consume, a proof frame's usage is its limit.
    assertThat(receipt(result, 0).executionGasUsed()).isEqualTo(ProofFrames.SECP256K1_PROOF_GAS);
    assertThat(receipt(result, 1).executionGasUsed()).isEqualTo(EXEC_LIMIT);
  }

  /** A claim holds only if its verifier, code that cannot change, succeeds in the pure context. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("claimsThatDoNotHold")
  void aClaimThatDoesNotHoldInvalidatesTheTransaction(final String name, final Bytes verifierCode) {
    if (!verifierCode.isEmpty()) {
      deploy(contractAddress, verifierCode);
    }
    deploy(DELEGATE, ACCEPT_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(proofFrame(contractAddress, EXEC_LIMIT), selfVerifyFrame()));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("the claim of PROOF frame 1 does not hold");
  }

  static Stream<Arguments> claimsThatDoNotHold() {
    return Stream.of(
        Arguments.of("a reverting verifier", Bytes.fromHexString("0x5f5ffd")),
        // PUSH0 SLOAD STOP
        Arguments.of("a verifier reading storage", Bytes.fromHexString("0x5f5400")),
        // CALLER STOP
        Arguments.of("a verifier reading its context", Bytes.fromHexString("0x3300")),
        Arguments.of("an account without code", Bytes.EMPTY),
        // A delegation to an accepting contract: the delegated code could change.
        Arguments.of(
            "a delegation",
            Bytes.concatenate(Bytes.fromHexString("0xef0100"), DELEGATE.getBytes())));
  }

  /**
   * A proof frame has its own access sets, holding only the precompiles: the coinbase is warm from
   * the start of the transaction, yet as a verifier it is charged the 3,000 gas of a cold access.
   */
  @Test
  void aVerifierIsChargedAColdAccessEvenWhenItIsWarm() {
    deploy(coinbase, ACCEPT_CODE);

    final Transaction warmPriced =
        signedFrameTransaction(0, List.of(proofFrame(coinbase, 3_003L), selfVerifyFrame()));
    assertThat(process(warmPriced).isInvalid()).isTrue();

    final Transaction coldPriced =
        signedFrameTransaction(0, List.of(proofFrame(coinbase, 3_004L), selfVerifyFrame()));
    assertThat(process(coldPriced).isSuccessful()).isTrue();
  }

  /**
   * A protocol verifier is warm in a proof frame, and its claim holds only if the remaining gas
   * covers its cost: 100 for the access and 3,000 for secp256k1.
   */
  @Test
  void aProtocolVerifierClaimNeedsItsGasCovered() {
    // An invalid transaction leaves the nonce, so both run at nonce 0.
    assertClaimOfFrameZeroDoesNotHold(
        process(secp256k1Transfer(ProofFrames.SECP256K1_PROOF_GAS - 1)));
    assertThat(process(secp256k1Transfer(ProofFrames.SECP256K1_PROOF_GAS)).isSuccessful()).isTrue();
  }

  /** A signed transfer whose secp256k1 proof frame has the given execution limit. */
  private Transaction secp256k1Transfer(final long proofGasLimit) {
    final Frame proof = ProofFrames.secp256k1(sender);
    final Frame limited =
        new Frame(
            proof.mode(), proof.flags(), proof.target(), proofGasLimit, 0L, Wei.ZERO, proof.data());
    return ProofFrames.sign(
        buildFrameTransaction(
            0,
            List.of(limited, selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)),
            MAX_FEE,
            PRIORITY_FEE),
        0,
        senderKeys);
  }

  /** Native evaluation reads no state, so the protocol verifier is not in the block access list. */
  @Test
  void aProtocolVerifierIsNotInTheBlockAccessList() {
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ZERO)));
    final TransactionProcessingResult result =
        processor()
            .processTransaction(
                worldState.updater().updater(),
                blockHeader,
                transaction,
                coinbase,
                OperationTracer.NO_TRACING,
                blockHashLookup,
                TransactionValidationParams.processingBlock(),
                Wei.ZERO,
                Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .contains(recipient)
        .doesNotContain(Address.SECP256K1_VERIFIER);
  }

  /** An active precompile does not take a claim, and some accept any input: the frame halts. */
  @Test
  void aProofFrameTargetingAnActivePrecompileHalts() {
    final Transaction transaction =
        signedFrameTransaction(0, List.of(proofFrame(Address.ID, EXEC_LIMIT), selfVerifyFrame()));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("the claim of PROOF frame 1 does not hold");
  }

  /** Only a proof frame evaluates a protocol verifier: another frame targeting it halts. */
  @Test
  void aBodyFrameTargetingAProtocolVerifierHalts() {
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, Address.P256_VERIFIER)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 0);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(EXEC_LIMIT);
  }

  /** A delegation to a protocol verifier runs no code, even with code stored at the verifier. */
  @Test
  void aFrameTargetingADelegationToAProtocolVerifierRunsNoCode() {
    deploy(Address.P256_VERIFIER, STORE_ONE_CODE);
    deploy(
        contractAddress,
        Bytes.concatenate(Bytes.fromHexString("0xef0100"), Address.P256_VERIFIER.getBytes()));

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0, List.of(selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress))));

    assertThat(statuses(result)).containsExactly(1, 1, 1);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
  }

  /**
   * A call to a protocol verifier halts in the callee, whatever its balance, as a call to code that
   * halts does: the caller gets 0 and goes on, the value goes back, the access is cold and
   * recorded.
   */
  @Test
  void aCallToAProtocolVerifierFailsInTheCallee() {
    final Address haltingCode = Address.fromHexString("0xfe00");
    final WorldUpdater setup = worldState.updater();
    setup.getOrCreate(haltingCode).setCode(Bytes.of(0xfe));
    setup.getOrCreate(Address.SECP256K1_VERIFIER).setBalance(Wei.ONE);
    setup.getOrCreate(contractAddress).setCode(callWithOneWei(Address.SECP256K1_VERIFIER));
    setup.getOrCreate(contractAddress).setBalance(Wei.ONE);
    setup.getOrCreate(secondContractAddress).setCode(callWithOneWei(haltingCode));
    setup.getOrCreate(secondContractAddress).setBalance(Wei.ONE);
    setup.commit();

    final TransactionProcessingResult toVerifier =
        process(
            signedFrameTransaction(
                0, List.of(selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress))),
            Optional.of(new AccessLocationTracker(1, false)));
    final TransactionProcessingResult toHaltingCode =
        process(
            signedFrameTransaction(
                1,
                List.of(
                    selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, secondContractAddress))));

    assertThat(statuses(toVerifier)).containsExactly(1, 1, 1);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ONE);
    assertThat(worldState.get(contractAddress).getBalance()).isEqualTo(Wei.ONE);
    assertThat(worldState.get(Address.SECP256K1_VERIFIER).getBalance()).isEqualTo(Wei.ONE);
    // Not prewarmed: the same gas as a cold call to code that halts.
    assertThat(receipt(toVerifier, 2).executionGasUsed())
        .isEqualTo(receipt(toHaltingCode, 2).executionGasUsed());
    assertThat(toVerifier.getPartialBlockAccessView().orElseThrow().accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .contains(Address.SECP256K1_VERIFIER);
  }

  /** SSTORE(0, CALL(10000, target, 1, 0, 0, 0, 0) + 1); STOP */
  private static Bytes callWithOneWei(final Address target) {
    return Bytes.concatenate(
        Bytes.fromHexString("0x5f5f5f5f600173"),
        target.getBytes(),
        Bytes.fromHexString("0x612710f1" + "600101" + "5f55" + "00"));
  }

  /**
   * The default code takes no data, and needs the sender's own signature, not another account's.
   */
  @Test
  void defaultCodeNeedsEmptyDataAndTheSenderSignature() {
    final Frame withData =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            Bytes.of(0));
    assertVerifyFrameOneFails(process(signedFrameTransaction(0, List.of(withData))));

    final KeyPair otherKeys = ALGO.createKeyPair(ALGO.createPrivateKey(BigInteger.valueOf(0x8142)));
    final Address other = Address.extract(otherKeys.getPublicKey());
    final Transaction signedByOther =
        ProofFrames.sign(
            buildFrameTransaction(
                0, List.of(ProofFrames.secp256k1(other), selfVerifyFrame()), MAX_FEE, PRIORITY_FEE),
            0,
            otherKeys);
    assertVerifyFrameOneFails(process(signedByOther));
  }

  private static void assertVerifyFrameOneFails(final TransactionProcessingResult result) {
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getErrorMessage()).isEqualTo("VERIFY frame 1 failed");
  }

  /**
   * HASCLAIM tests the claim of a proof frame by its verifier, key and msg, the canonical signature
   * hash for a zero msg, which a zero operand does not stand for. No later frame reads a proof
   * frame's data.
   */
  @Test
  void laterFramesTestTheClaimsButReadNoProof() {
    deploy(contractAddress, ACCEPT_CODE);
    final Bytes pushVerifier = Bytes.concatenate(Bytes.of(0x73), contractAddress.getBytes());
    deploy(
        secondContractAddress,
        Bytes.concatenate(
            // SSTORE(0, HASCLAIM(verifier, CLAIM_KEY, TXPARAM(0x08)))
            Bytes.fromHexString("0x6008b0600c"),
            pushVerifier,
            Bytes.fromHexString("0xb45f55"),
            // SSTORE(1, HASCLAIM(verifier, CLAIM_KEY, 0)); STOP
            Bytes.fromHexString("0x5f600c"),
            pushVerifier,
            Bytes.fromHexString("0xb4600155" + "00")));
    // PUSH0 PUSH1 1 FRAMEDATALOAD STOP
    deploy(DELEGATE, Bytes.fromHexString("0x5f6001b100"));
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                proofFrame(contractAddress, EXEC_LIMIT),
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_DEFAULT, 0, secondContractAddress),
                bodyFrame(Frame.MODE_DEFAULT, 0, DELEGATE)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    final var storage = worldState.get(secondContractAddress);
    assertThat(storage.getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
    assertThat(storage.getStorageValue(UInt256.ONE)).isEqualTo(UInt256.ZERO);
  }

  private static final class CountingVerifier extends ProtocolVerifier {
    private final ProtocolVerifier delegate;
    private int calls;

    CountingVerifier(final ProtocolVerifier delegate) {
      super("COUNTING_VERIFIER", new BogotaGasCalculator(), delegate.gasCost());
      this.delegate = delegate;
    }

    @Override
    public boolean verify(final Bytes input) {
      calls++;
      return delegate.verify(input);
    }
  }

  private CountingVerifier countSecp256k1Verifications(
      final PrecompileContractRegistry precompiles) {
    final CountingVerifier verifier =
        new CountingVerifier((ProtocolVerifier) precompiles.get(Address.SECP256K1_VERIFIER));
    precompiles.put(Address.SECP256K1_VERIFIER, verifier);
    return verifier;
  }

  @Test
  void theProcessorVerifiesAProofNotYetVerified() {
    final CountingVerifier verifier =
        countSecp256k1Verifications(
            protocolSchedule.getByBlockHeader(blockHeader).getPrecompileContractRegistry());

    assertThat(process(signedFrameTransaction(0, List.of(selfVerifyFrame()))).isSuccessful())
        .isTrue();
    assertThat(verifier.calls).isEqualTo(1);
  }

  @Test
  void aProofVerifiedUnderTheSamePrecompilesIsNotVerifiedAgain() {
    final PrecompileContractRegistry precompiles =
        protocolSchedule.getByBlockHeader(blockHeader).getPrecompileContractRegistry();
    final CountingVerifier verifier = countSecp256k1Verifications(precompiles);
    final Transaction transaction = signedFrameTransaction(0, List.of(selfVerifyFrame()));

    assertThat(transaction.verifyProofs(precompiles)).isEmpty();
    assertThat(process(transaction).isSuccessful()).isTrue();
    assertThat(verifier.calls).isEqualTo(1);
  }

  // A leanSPHINCS account approves a proof by its key over the signature hash.

  @Test
  void aLeanSphincsAccountSendsWithAProofOverTheSignatureHash() {
    try (SphincsSecretKey key = ProofFrames.leanSphincsKey()) {
      final Transaction transaction =
          ProofFrames.signLeanSphincs(leanSphincsTransfer(key, 1000), 0, key);

      final TransactionProcessingResult result = process(transaction);

      assertThat(result.isSuccessful()).isTrue();
      assertThat(statuses(result)).containsExactly(1, 1, 1);
      assertThat(receipt(result, 0).executionGasUsed())
          .isEqualTo(ProofFrames.LEANSPHINCS_PROOF_GAS);
      assertThat(worldState.get(recipient).getBalance()).isEqualTo(Wei.of(1000));
    }
  }

  @Test
  void aLeanSphincsProofWithAFlippedBitDoesNotHold() {
    try (SphincsSecretKey key = ProofFrames.leanSphincsKey()) {
      final Transaction signed =
          ProofFrames.signLeanSphincs(leanSphincsTransfer(key, 1000), 0, key);
      final byte[] proof = signed.getFrames().orElseThrow().getFirst().proof().toArray();
      proof[0] ^= 0x01;

      assertClaimOfFrameZeroDoesNotHold(
          process(ProofFrames.withProof(signed, 0, Bytes.wrap(proof))));
    }
  }

  @Test
  void aLeanSphincsProofOfAnotherTransactionDoesNotHold() {
    try (SphincsSecretKey key = ProofFrames.leanSphincsKey()) {
      final Transaction signed =
          ProofFrames.signLeanSphincs(leanSphincsTransfer(key, 1000), 0, key);
      final Bytes proofOfAnother = signed.getFrames().orElseThrow().getFirst().proof();

      assertClaimOfFrameZeroDoesNotHold(
          process(ProofFrames.withProof(leanSphincsTransfer(key, 2000), 0, proofOfAnother)));
    }
  }

  /** A transfer by the leanSPHINCS account, with a zero proof until it is signed. */
  private Transaction leanSphincsTransfer(final SphincsSecretKey key, final long value) {
    final Bytes32 publicKey = Bytes32.wrap(key.publicKey());
    deploy(sender, ProofFrames.leanSphincsAccountCode(publicKey));
    return buildFrameTransaction(
        0,
        List.of(
            ProofFrames.leanSphincs(publicKey),
            selfVerifyFrame(),
            senderFrame(recipient, Wei.of(value))),
        MAX_FEE,
        PRIORITY_FEE);
  }

  private static void assertClaimOfFrameZeroDoesNotHold(final TransactionProcessingResult result) {
    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_VERIFICATION_FAILED);
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("the claim of PROOF frame 0 does not hold");
  }

  private void deploy(final Address address, final Bytes code) {
    final WorldUpdater setup = worldState.updater();
    setup.getOrCreate(address).setCode(code);
    setup.commit();
  }

  private static Frame assertFrame(final Address target) {
    return new Frame(
        Frame.MODE_ASSERT, 0, Optional.of(target), EXEC_LIMIT, 0L, Wei.ZERO, Bytes.EMPTY);
  }

  private static Frame bodyFrame(final int mode, final int flags, final Address target) {
    return new Frame(
        mode, flags, Optional.of(target), EXEC_LIMIT, STATE_LIMIT, Wei.ZERO, Bytes.EMPTY);
  }

  /** The body of the ASSERT tests: a 1000 wei transfer to a new account and a write with a log. */
  private List<Frame> bodyThen(final Frame... assertFrames) {
    deploy(contractAddress, WRITE_AND_LOG_CODE);
    final List<Frame> frames = new java.util.ArrayList<>();
    frames.add(selfVerifyFrame());
    frames.add(senderFrame(recipient, Wei.of(1000)));
    frames.add(bodyFrame(Frame.MODE_SENDER, 0, contractAddress));
    frames.addAll(List.of(assertFrames));
    return frames;
  }

  private static List<Integer> statuses(final TransactionProcessingResult result) {
    return result.getFrameTransactionOutcome().orElseThrow().frameReceipts().stream()
        .map(FrameReceipt::status)
        .toList();
  }

  private static FrameReceipt receipt(final TransactionProcessingResult result, final int frame) {
    return result.getFrameTransactionOutcome().orElseThrow().frameReceipts().get(frame);
  }

  /** The gas the payer was charged for, from the receipts, as the EIP-8141 settlement takes it. */
  private static long expectedGasUsed(
      final Transaction transaction, final TransactionProcessingResult result) {
    final List<FrameReceipt> receipts =
        result.getFrameTransactionOutcome().orElseThrow().frameReceipts();
    final long execution = receipts.stream().mapToLong(FrameReceipt::executionGasUsed).sum();
    final long state = receipts.stream().mapToLong(FrameReceipt::stateGasUsed).sum();
    return Math.max(
            org.hyperledger.besu.ethereum.core.FrameTransactionGas.intrinsicGas(transaction)
                + execution,
            org.hyperledger.besu.ethereum.core.FrameTransactionGas.calldataFloorGas(transaction))
        + state;
  }

  @Test
  void passingAssertFramesKeepTheBody() {
    deploy(ASSERTION, STOP_CODE);
    final Transaction transaction =
        signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION), assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1, 1);
    // a cold entry, then a warm one: a passing ASSERT frame keeps its warmth for the next
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(3000L);
    assertThat(receipt(result, 5).executionGasUsed()).isEqualTo(100L);
    assertThat(receipt(result, 4).stateGasUsed()).isZero();
    assertThat(worldState.get(recipient).getBalance()).isEqualTo(Wei.of(1000));
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ONE);
    // the EIP-7708 transfer log and the LOG0
    assertThat(result.getLogs()).hasSize(2);
    assertThat(result.getStateGasUsed()).isGreaterThan(0L);
  }

  @Test
  void aRevertingAssertFrameRevertsTheBodyAndSkipsTheRest() {
    deploy(ASSERTION, REVERTING_CODE);
    deploy(SECOND_ASSERTION, STOP_CODE);
    final Transaction transaction =
        signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION), assertFrame(SECOND_ASSERTION)));
    final Wei senderBalanceBefore = worldState.get(sender).getBalance();

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0, 2);
    // the body keeps its status and execution gas, and loses its logs and state gas
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(3000L);
    assertThat(receipt(result, 2).logs()).isEmpty();
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(receipt(result, 3).logs()).isEmpty();
    assertThat(receipt(result, 3).stateGasUsed()).isZero();
    // a cold entry, PUSH0, PUSH0 and a REVERT that keeps the rest of the budget
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(3004L);
    assertThat(receipt(result, 5).executionGasUsed()).isZero();
    assertThat(receipt(result, 5).stateGasUsed()).isZero();
    assertThat(result.getLogs()).isEmpty();
    assertThat(result.getStateGasUsed()).isZero();
    // the body's transfer and write are gone; the prefix's nonce and the payment stay
    assertThat(worldState.get(recipient)).isNull();
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
    assertThat(worldState.get(sender).getNonce()).isEqualTo(1L);
    final long gasUsed = result.getEstimateGasUsedByTransaction();
    assertThat(gasUsed).isEqualTo(expectedGasUsed(transaction, result));
    assertThat(worldState.get(sender).getBalance())
        .isEqualTo(senderBalanceBefore.subtract(BASE_FEE.add(PRIORITY_FEE).multiply(gasUsed)));
  }

  @Test
  void anExceptionalHaltInAnAssertFrameUsesItsWholeBudget() {
    deploy(ASSERTION, INVALID_CODE);
    final Transaction transaction = signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(EXEC_LIMIT);
    assertThat(worldState.get(recipient)).isNull();
  }

  @Test
  void anEarlierPassingAssertFrameKeepsItsReceipt() {
    deploy(ASSERTION, STOP_CODE);
    deploy(SECOND_ASSERTION, REVERTING_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0,
            bodyThen(
                assertFrame(ASSERTION), assertFrame(SECOND_ASSERTION), assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1, 0, 2);
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(3000L);
    assertThat(worldState.get(recipient)).isNull();
  }

  @Test
  void anAssertFrameWithoutAPayerLeavesTheTransactionInvalid() {
    deploy(ASSERTION, STOP_CODE);
    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(assertFrame(ASSERTION))));

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.FRAME_PAYMENT_NOT_APPROVED);
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("no frame approved payment for the transaction");
  }

  @Test
  void aFailingAssertFrameRevertsACommittedBodyBatch() {
    deploy(ASSERTION, REVERTING_CODE);
    deploy(contractAddress, WRITE_AND_LOG_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_SENDER, Frame.ATOMIC_BATCH_FLAG, contractAddress),
                senderFrame(recipient, Wei.of(1000)),
                assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
    assertThat(worldState.get(recipient)).isNull();
  }

  @Test
  void anAssertFrameObservesAnUnrolledBodyBatch() {
    deploy(secondContractAddress, REVERTING_CODE);
    // reverts unless BALANCE(recipient) == 0
    deploy(
        ASSERTION,
        Bytes.fromHexString(
            "0x73" + recipient.getBytes().toUnprefixedHexString() + "3115601d575f5ffd5b00"));
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                new Frame(
                    Frame.MODE_SENDER,
                    Frame.ATOMIC_BATCH_FLAG,
                    Optional.of(recipient),
                    EXEC_LIMIT,
                    STATE_LIMIT,
                    Wei.of(1000),
                    Bytes.EMPTY),
                bodyFrame(Frame.MODE_DEFAULT, 0, secondContractAddress),
                assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 0, 1);
    assertThat(receipt(result, 2).logs()).isEmpty();
    assertThat(worldState.get(recipient)).isNull();
  }

  @Test
  void anAssertFrameIsStatic() {
    deploy(ASSERTION, STORE_ONE_CODE);
    final Transaction transaction = signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(EXEC_LIMIT);
    assertThat(worldState.get(ASSERTION).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ZERO);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void approveHaltsInAnAssertFrameEvenWithApprovalFlags() {
    // a sponsor whose APPROVE(PAYMENT) would pay, targeted by an ASSERT frame allowed to approve
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(ASSERTION, 0, Wei.of(10).pow(18)).setCode(PAYMASTER_CODE);
    setup.commit();
    final Frame approvingAssert =
        new Frame(
            Frame.MODE_ASSERT,
            Frame.FLAG_APPROVE_PAYMENT,
            Optional.of(ASSERTION),
            EXEC_LIMIT,
            0L,
            Wei.ZERO,
            Bytes.EMPTY);
    final Transaction transaction = signedFrameTransaction(0, bodyThen(approvingAssert));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(EXEC_LIMIT);
    assertThat(result.getFrameTransactionOutcome().orElseThrow().payer()).isEqualTo(sender);
    assertThat(worldState.get(ASSERTION).getBalance()).isEqualTo(Wei.of(10).pow(18));
  }

  @Test
  void approveHaltsInACallFromAnAssertFrame() {
    deploy(secondContractAddress, PAYMASTER_CODE);
    // CALL(50000, second contract, 0, 0, 0, 0, 0); reverts unless the call failed; STOP
    deploy(
        ASSERTION,
        Bytes.fromHexString(
            "0x5f5f5f5f5f73"
                + secondContractAddress.getBytes().toUnprefixedHexString()
                + "61c350f1156025575f5ffd5b00"));
    final Transaction transaction = signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1);
    // the callee halted and used all 50000 it was given
    assertThat(receipt(result, 4).executionGasUsed()).isGreaterThan(53_000L);
  }

  @Test
  void anAssertFrameIsCalledFromTheEntryPoint() {
    // reverts unless CALLER == ORIGIN == 0xaa
    deploy(ASSERTION, Bytes.fromHexString("0x3360aa143260aa1416600f575f5ffd5b00"));
    final Transaction transaction = signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION)));

    assertThat(statuses(process(transaction))).containsExactly(1, 1, 1, 1, 1);
  }

  @Test
  void aCodelessAssertTargetSucceeds() {
    final Transaction transaction =
        signedFrameTransaction(0, bodyThen(assertFrame(secondContractAddress)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1);
    assertThat(receipt(result, 4).executionGasUsed()).isEqualTo(3000L);
  }

  @Test
  void aFailingAssertFrameRestoresThePrefixStateCharge() {
    // toggles slot 0: sets it to 1 when zero, clears it when set
    deploy(contractAddress, Bytes.fromHexString("0x5f54600114600d5760015f55005b5f5f5500"));
    deploy(ASSERTION, REVERTING_CODE);
    final Frame toggle = bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress);
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(toggle, selfVerifyFrame(), toggle, assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 0);
    // the body's clear refilled the prefix frame's charge; the revert restores it
    assertThat(receipt(result, 1).stateGasUsed()).isGreaterThan(0L);
    assertThat(receipt(result, 3).stateGasUsed()).isZero();
    assertThat(result.getStateGasUsed()).isEqualTo(receipt(result, 1).stateGasUsed());
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ONE);
    assertThat(result.getEstimateGasUsedByTransaction())
        .isEqualTo(expectedGasUsed(transaction, result));
  }

  /**
   * Nineteen {@code TXTRACE(p, 0); POP} reads after a 1 wei transfer, every one of which must find
   * its entry: two balance changes, the sender's nonce change, and the transfer's EIP-7708 log with
   * three topics. Each read costs 3 + 3 + 100 + 2 after the cold entry.
   */
  @Test
  void txtraceReadsEveryTableEntryOfATransfer() {
    final StringBuilder probe = new StringBuilder("0x");
    for (final int param :
        List.of(
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
            0x15, 0x16, 0x18, 0x19, 0x1a)) {
      probe.append(String.format("600060%02xb650", param));
    }
    deploy(ASSERTION, Bytes.fromHexString(probe.append("00").toString()));
    final Address dead = Address.fromHexString("0xdead");
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(selfVerifyFrame(), senderFrame(dead, Wei.ONE), assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1);
    assertThat(receipt(result, 3).executionGasUsed()).isEqualTo(3000L + 19L * 108L);
    assertThat(worldState.get(dead).getBalance()).isEqualTo(Wei.ONE);
  }

  @Test
  void anAssertFrameReadsTheTransactionDiff() {
    deploy(contractAddress, WRITE_AND_LOG_CODE);
    // reverts unless TXTRACE(SLOTS_CHANGED) == 1, TXTRACE(BALANCES_CHANGED) == 2 (the sender's
    // escrow and the recipient), TXTRACE(EVENTS_COUNT) == 2, and TXTRACE(GAS_PAYER) is the sender
    final String check =
        "5f6001b6600114"
            + "5f5fb6600214"
            + "16"
            + "5f6011b6600214"
            + "16"
            + "5f601ab673"
            + sender.getBytes().toUnprefixedHexString()
            + "14"
            + "16";
    final int dest = check.length() / 2 + 6;
    deploy(
        ASSERTION, Bytes.fromHexString("0x" + check + String.format("60%02x575f5ffd5b00", dest)));
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                senderFrame(recipient, Wei.of(1000)),
                bodyFrame(Frame.MODE_SENDER, 0, contractAddress),
                assertFrame(ASSERTION)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ONE);
  }

  /**
   * The block access list is built from the transaction updater, so computing the diff, which only
   * reads, must not change it: an ASSERT frame that reads the diff leaves the same partial view as
   * one that does not.
   */
  @Test
  void readingTheDiffRecordsNothingInTheBlockAccessList() {
    // TXTRACE(BALANCES_CHANGED, 0); POP; STOP, against code that burns the same 106 gas without
    // reading the diff, so the payer and the coinbase settle the same amounts
    final Optional<PartialBlockAccessView> reading =
        accessViewWithAssertCode(Bytes.fromHexString("0x5f5fb65000"));
    setUp();
    final Optional<PartialBlockAccessView> notReading =
        accessViewWithAssertCode(Bytes.fromHexString("0x5f5f5050" + "5f50".repeat(24) + "5b5b00"));

    assertThat(reading).isPresent();
    assertThat(notReading).isPresent();
    // the account change entries have no value equality, so the views are compared as text
    assertThat(reading.get().toString()).isEqualTo(notReading.get().toString());
  }

  private Optional<PartialBlockAccessView> accessViewWithAssertCode(final Bytes assertCode) {
    deploy(ASSERTION, assertCode);
    final Transaction transaction = signedFrameTransaction(0, bodyThen(assertFrame(ASSERTION)));
    // the tracker reads the transaction updater, a stacked updater as in block processing
    final WorldUpdater transactionUpdater = worldState.updater().updater();
    final TransactionProcessingResult result =
        processor()
            .processTransaction(
                transactionUpdater,
                blockHeader,
                transaction,
                coinbase,
                OperationTracer.NO_TRACING,
                blockHashLookup,
                TransactionValidationParams.processingBlock(),
                Wei.ZERO,
                Optional.of(new AccessLocationTracker(1, false)));
    assertThat(result.isInvalid() ? result.getValidationResult().getErrorMessage() : "").isEmpty();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1, 1);
    return result.getPartialBlockAccessView();
  }
}
