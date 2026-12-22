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
import org.hyperledger.besu.crypto.LeanSphincsVerifier;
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
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.junit.jupiter.params.provider.ValueSource;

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
    // The proof frame is charged its full limit, the VERIFY frame a warm access and the SENDER
    // frame a cold one. The calldata floor binds when it exceeds that execution gas.
    final long executionGas = intrinsicGas + ProofFrames.SECP256K1_PROOF_GAS + 100L + 3000L;
    final long expectedGasUsed = Math.max(executionGas, calldataFloorGas) + NEW_ACCOUNT_STATE_GAS;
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

  private static final Address EIP7851_NEW_DELEGATE =
      Address.fromHexString("0x5000000000000000000000000000000000000005");
  private static final Address EIP7851_EMPTY_TARGET =
      Address.fromHexString("0x6000000000000000000000000000000000000006");

  /** PUSH20 delegate SETSELFDELEGATE */
  private static Bytes setSelfDelegate(final Address delegate) {
    return Bytes.concatenate(Bytes.of(0x73), delegate.getBytes(), Bytes.of(0xa7));
  }

  private static Bytes delegation(final String prefix, final Address delegate) {
    return Bytes.concatenate(Bytes.fromHexString(prefix), delegate.getBytes());
  }

  /** contractAddress delegates to a wallet that sets EIP7851_NEW_DELEGATE, which stores 1. */
  private void deployEip7851Wallet() {
    deploy(contractAddress, delegation("0xef0100", secondContractAddress));
    deploy(secondContractAddress, setSelfDelegate(EIP7851_NEW_DELEGATE));
    deploy(EIP7851_NEW_DELEGATE, STORE_ONE_CODE);
  }

  @Test
  void eip7851AFrameWritesItsDelegationAndTheNextFrameRunsIt() {
    deployEip7851Wallet();
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_SENDER, 0, contractAddress),
                bodyFrame(Frame.MODE_SENDER, 0, contractAddress)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(worldState.get(contractAddress).getCode())
        .isEqualTo(delegation("0xef0101", EIP7851_NEW_DELEGATE));
    // The first frame ran the wallet and stored nothing; the second ran the new delegate.
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.ONE);
  }

  @Test
  void eip7851AnUnrolledAtomicBatchDiscardsItsDelegationForGood() {
    deployEip7851Wallet();
    deploy(recipient, REVERTING_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_SENDER, Frame.ATOMIC_BATCH_FLAG, contractAddress),
                bodyFrame(Frame.MODE_SENDER, 0, recipient),
                bodyFrame(Frame.MODE_SENDER, 0, EIP7851_EMPTY_TARGET)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    // The proof frame that signedFrameTransaction prepends comes first.
    assertThat(statuses(result))
        .containsExactly(
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_FAILURE,
            FrameReceipt.STATUS_SUCCESS);
    // The frame after the unrolled batch succeeds without writing the discarded delegation.
    assertThat(worldState.get(contractAddress).getCode())
        .isEqualTo(delegation("0xef0100", secondContractAddress));
  }

  private static final Address EIP7851_REVERTER =
      Address.fromHexString("0x7000000000000000000000000000000000000007");

  /**
   * A frame outside any batch calls the wallet, which records a delegation, and then reverts. The
   * frame's revert drops the record, so the successful frame after it writes nothing.
   */
  @Test
  void eip7851ARevertedFrameDropsItsDelegation() {
    deployEip7851Wallet();
    // PUSH0 PUSH0 PUSH0 PUSH0 PUSH0 PUSH20 contractAddress GAS CALL POP PUSH0 PUSH0 REVERT
    deploy(
        EIP7851_REVERTER,
        Bytes.concatenate(
            Bytes.fromHexString("0x5f5f5f5f5f73"),
            contractAddress.getBytes(),
            Bytes.fromHexString("0x5af1505f5ffd")));
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                bodyFrame(Frame.MODE_SENDER, 0, EIP7851_REVERTER),
                bodyFrame(Frame.MODE_SENDER, 0, EIP7851_EMPTY_TARGET)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    // The proof frame that signedFrameTransaction prepends comes first.
    assertThat(statuses(result))
        .containsExactly(
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_FAILURE,
            FrameReceipt.STATUS_SUCCESS);
    assertThat(worldState.get(contractAddress).getCode())
        .isEqualTo(delegation("0xef0100", secondContractAddress));
  }

  // EIP-4758: SENDALL replaces SELFDESTRUCT in frame transactions, as in any other transaction.

  private static final Address SA_CONTRACT =
      Address.fromHexString("0xff00000000000000000000000000000000000001");
  private static final Address SA_BENEFICIARY =
      Address.fromHexString("0xff00000000000000000000000000000000000002");
  private static final Address SA_CALLER =
      Address.fromHexString("0xff00000000000000000000000000000000000004");
  private static final Address SA_FACTORY =
      Address.fromHexString("0xff00000000000000000000000000000000000005");
  private static final Address SA_INITCODE =
      Address.fromHexString("0xff00000000000000000000000000000000000006");
  private static final Wei SA_ENDOWMENT = Wei.of(7);
  // PUSH1 1 PUSH1 2 SSTORE: a store right before SENDALL, which persists.
  private static final String SA_STORE_BEFORE = "6001600255";
  // PUSH20 SA_BENEFICIARY SENDALL
  private static final String SA_SENDALL = "73" + hex(SA_BENEFICIARY) + "ff";

  private static String hex(final Address address) {
    return address.getBytes().toUnprefixedHexString();
  }

  /** A frame of the given mode and flags, with room for a create. */
  private static Frame saFrame(
      final int mode, final int flags, final Address target, final Bytes data) {
    return new Frame(mode, flags, Optional.of(target), 1_000_000L, 2_000_000L, Wei.ZERO, data);
  }

  private void deploy(final Address address, final Bytes code, final Wei balance) {
    final WorldUpdater setup = worldState.updater();
    final MutableAccount account = setup.getOrCreate(address);
    account.setCode(code);
    account.setBalance(balance);
    setup.commit();
  }

  private void assertSlot(final Address address, final long slot, final UInt256 expected) {
    assertThat(worldState.get(address).getStorageValue(UInt256.valueOf(slot))).isEqualTo(expected);
  }

  /**
   * A contract that exists before the transaction runs SENDALL as a frame's target or through a
   * call from it. The balance moves to the beneficiary with a transfer log, and the contract keeps
   * its code and storage.
   */
  @ParameterizedTest(name = "mode {0}, via {1}")
  @CsvSource({"0, frame", "0, call", "2, frame", "2, call"})
  void sendAllSweepsAnExistingAccountInAFrame(final int mode, final String via) {
    final Bytes code = Bytes.fromHexString(SA_STORE_BEFORE + SA_SENDALL);
    deploy(SA_CONTRACT, code, SA_ENDOWMENT);
    final WorldUpdater setup = worldState.updater();
    setup.getAccount(SA_CONTRACT).setStorageValue(UInt256.ONE, UInt256.ONE);
    setup.commit();
    // CALL the contract with all gas, then SSTORE(0, result + return data size + 1)
    deploy(
        SA_CALLER,
        Bytes.fromHexString("5f5f5f5f5f73" + hex(SA_CONTRACT) + "5af1" + "3d016001015f5500"));
    final boolean viaFrame = via.equals("frame");
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                saFrame(mode, 0, viaFrame ? SA_CONTRACT : SA_CALLER, Bytes.EMPTY)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(receipt(result, 2).logs()).hasSize(1);
    assertThat(worldState.get(SA_CONTRACT).getCode()).isEqualTo(code);
    assertThat(worldState.get(SA_CONTRACT).getBalance()).isEqualTo(Wei.ZERO);
    assertSlot(SA_CONTRACT, 1, UInt256.ONE);
    assertSlot(SA_CONTRACT, 2, UInt256.ONE);
    assertThat(worldState.get(SA_BENEFICIARY).getBalance()).isEqualTo(SA_ENDOWMENT);
    if (!viaFrame) {
      // The call returned 1 and no return data.
      assertSlot(SA_CALLER, 0, UInt256.valueOf(2));
    }
  }

  /**
   * A frame creates a contract and its SENDALL runs, through a call in that frame or as the target
   * of a later frame. SENDALL never deletes an account, even one the transaction created, so the
   * contract keeps its code, nonce and storage, and only its balance moves.
   */
  @ParameterizedTest(name = "mode {0}, in the creating frame {1}")
  @CsvSource({"0, true", "0, false", "2, true", "2, false"})
  void anAccountCreatedAndSweptInTheTransactionSurvives(
      final int mode, final boolean inCreatingFrame) {
    // SSTORE(1, 1), then return the code SSTORE(2, 1) PUSH20 SA_BENEFICIARY SENDALL.
    final String deployCode = SA_STORE_BEFORE + SA_SENDALL;
    final Bytes initcode = Bytes.fromHexString("6001600155" + "601b80600e5f395ff3" + deployCode);
    deploy(SA_INITCODE, initcode);
    // EXTCODECOPY the initcode, CREATE(value 7, offset 0, size 41), SSTORE(1, created); then in
    // the creating frame CALL the created contract and SSTORE(2, result + return data size + 1).
    final String create = "60295f5f73" + hex(SA_INITCODE) + "3c" + "60295f6007f0" + "80600155";
    final String callCreated = inCreatingFrame ? "5f5f5f5f5f855af13d01600101600255" : "";
    deploy(SA_FACTORY, Bytes.fromHexString(create + callCreated + "00"), SA_ENDOWMENT);
    final Address created = Address.contractAddress(SA_FACTORY, 0);
    final List<Frame> frames = new ArrayList<>();
    frames.add(selfVerifyFrame());
    frames.add(saFrame(mode, 0, SA_FACTORY, Bytes.EMPTY));
    if (!inCreatingFrame) {
      frames.add(saFrame(mode, 0, created, Bytes.EMPTY));
    }

    final TransactionProcessingResult result = process(signedFrameTransaction(0, frames));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertSlot(SA_FACTORY, 1, UInt256.fromBytes(Bytes32.leftPad(created.getBytes())));
    if (inCreatingFrame) {
      assertSlot(SA_FACTORY, 2, UInt256.valueOf(2));
    }
    assertThat(worldState.get(SA_FACTORY).getBalance()).isEqualTo(Wei.ZERO);
    assertThat(worldState.get(created).getCode()).isEqualTo(Bytes.fromHexString(deployCode));
    assertThat(worldState.get(created).getNonce()).isEqualTo(1L);
    assertThat(worldState.get(created).getBalance()).isEqualTo(Wei.ZERO);
    assertSlot(created, 1, UInt256.ONE);
    assertSlot(created, 2, UInt256.ONE);
    assertThat(worldState.get(SA_BENEFICIARY).getBalance()).isEqualTo(SA_ENDOWMENT);
  }

  /**
   * Initcode that runs SENDALL halts normally with empty output: the create succeeds, the account
   * exists with no code but keeps its nonce and storage, and the endowment moves on.
   */
  @ParameterizedTest(name = "mode {0}")
  @CsvSource({"0", "2"})
  void sendAllInInitcodeCreatesAnAccountWithoutCode(final int mode) {
    // SSTORE(1, 1) PUSH20 SA_BENEFICIARY SENDALL, 27 bytes
    deploy(SA_INITCODE, Bytes.fromHexString("6001600155" + SA_SENDALL));
    // EXTCODECOPY the initcode, CREATE(value 7, offset 0, size 27), SSTORE(1, result + 1)
    deploy(
        SA_FACTORY,
        Bytes.fromHexString("601b5f5f73" + hex(SA_INITCODE) + "3c601b5f6007f0600101600155" + "00"),
        SA_ENDOWMENT);
    final Address created = Address.contractAddress(SA_FACTORY, 0);

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0, List.of(selfVerifyFrame(), saFrame(mode, 0, SA_FACTORY, Bytes.EMPTY))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertSlot(
        SA_FACTORY, 1, UInt256.fromBytes(Bytes32.leftPad(created.getBytes())).add(UInt256.ONE));
    assertThat(worldState.get(SA_FACTORY).getBalance()).isEqualTo(Wei.ZERO);
    assertThat(worldState.get(created).getCode()).isEqualTo(Bytes.EMPTY);
    assertThat(worldState.get(created).getNonce()).isEqualTo(1L);
    assertThat(worldState.get(created).getBalance()).isEqualTo(Wei.ZERO);
    assertSlot(created, 1, UInt256.ONE);
    assertThat(worldState.get(SA_BENEFICIARY).getBalance()).isEqualTo(SA_ENDOWMENT);
  }

  /** A VERIFY frame is static, so SENDALL halts it and the transaction is invalid. */
  @Test
  void sendAllInAVerifyFrameInvalidatesTheTransaction() {
    deploy(SA_CONTRACT, Bytes.fromHexString(SA_SENDALL), SA_ENDOWMENT);

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0,
                List.of(
                    selfVerifyFrame(), saFrame(Frame.MODE_VERIFY, 0, SA_CONTRACT, Bytes.EMPTY))));

    assertThat(result.isInvalid()).isTrue();
    assertThat(worldState.get(SA_CONTRACT).getBalance()).isEqualTo(SA_ENDOWMENT);
    assertThat(worldState.get(SA_BENEFICIARY)).isNull();
    assertThat(worldState.get(sender).getNonce()).isZero();
  }

  /** Unrolling an atomic batch returns a swept balance and drops the transfer log. */
  @Test
  void anUnrolledAtomicBatchUndoesTheSweep() {
    final Bytes code = Bytes.fromHexString(SA_SENDALL);
    deploy(SA_CONTRACT, code, SA_ENDOWMENT);
    deploy(SA_CALLER, REVERTING_CODE);

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0,
                List.of(
                    selfVerifyFrame(),
                    saFrame(Frame.MODE_SENDER, Frame.ATOMIC_BATCH_FLAG, SA_CONTRACT, Bytes.EMPTY),
                    saFrame(Frame.MODE_SENDER, 0, SA_CALLER, Bytes.EMPTY))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result))
        .containsExactly(
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_SUCCESS,
            FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).logs()).isEmpty();
    assertThat(result.getLogs()).isEmpty();
    assertThat(worldState.get(SA_CONTRACT).getCode()).isEqualTo(code);
    assertThat(worldState.get(SA_CONTRACT).getBalance()).isEqualTo(SA_ENDOWMENT);
    assertThat(worldState.get(SA_BENEFICIARY)).isNull();
  }

  /**
   * A sweep to an account that does not exist yet pays its creation from the frame's own state
   * budget. A budget one short halts the frame and nothing moves.
   */
  @ParameterizedTest(name = "state budget delta {0}")
  @CsvSource({"0", "-1"})
  void aSweepThatCreatesTheBeneficiaryDrawsTheFrameStateBudget(final long delta) {
    deploy(SA_CONTRACT, Bytes.fromHexString(SA_SENDALL), SA_ENDOWMENT);
    final long newAccount = new BogotaGasCalculator().stateGasCostCalculator().newAccountStateGas();
    final Frame sweep =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.of(SA_CONTRACT),
            EXEC_LIMIT,
            newAccount + delta,
            Wei.ZERO,
            Bytes.EMPTY);

    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(selfVerifyFrame(), sweep)));

    assertThat(result.isSuccessful()).isTrue();
    final boolean swept = delta >= 0;
    assertThat(receipt(result, 2).status())
        .isEqualTo(swept ? FrameReceipt.STATUS_SUCCESS : FrameReceipt.STATUS_FAILURE);
    if (swept) {
      assertThat(receipt(result, 2).stateGasUsed()).isEqualTo(newAccount);
      assertThat(worldState.get(SA_CONTRACT).getBalance()).isEqualTo(Wei.ZERO);
      assertThat(worldState.get(SA_BENEFICIARY).getBalance()).isEqualTo(SA_ENDOWMENT);
    } else {
      assertThat(receipt(result, 2).stateGasUsed()).isZero();
      assertThat(worldState.get(SA_CONTRACT).getBalance()).isEqualTo(SA_ENDOWMENT);
      assertThat(worldState.get(SA_BENEFICIARY)).isNull();
    }
  }

  /**
   * A frame transaction deploys its own sender, which approves and pays for it, and the sender then
   * runs SENDALL. Under EIP-6780 SELFDESTRUCT would delete the sender, created in the transaction,
   * returning its nonce to zero so that the same transaction would be valid again (the replay
   * EIP-8141 once closed by banning SELFDESTRUCT in frames). SENDALL never deletes an account, so
   * the sender keeps the nonce payment approval raised and the second inclusion's nonce is too low.
   */
  @Test
  void aSenderThatRunsSendAllCannotReplayItsTransaction() {
    // With call data, ADDRESS SENDALL; without, APPROVE(0, 0, both scopes).
    final String senderCode = "3660095760035f5faa5b30ff";
    final Bytes initcode = Bytes.fromHexString("600c8060095f395ff3" + senderCode);
    deploy(SA_INITCODE, initcode);
    // EXTCODECOPY the initcode, CREATE2(value 0, offset 0, size 21, salt 0)
    deploy(SA_FACTORY, Bytes.fromHexString("60155f5f73" + hex(SA_INITCODE) + "3c5f60155f5ff55000"));
    final Address sweepingSender =
        Address.extract(
            Bytes32.wrap(
                org.hyperledger.besu.crypto.Hash.keccak256(
                    Bytes.concatenate(
                        Bytes.of(0xff),
                        SA_FACTORY.getBytes(),
                        Bytes32.ZERO,
                        org.hyperledger.besu.crypto.Hash.keccak256(initcode)))));
    final WorldUpdater setup = worldState.updater();
    setup.createAccount(sweepingSender, 0, Wei.fromEth(10));
    setup.commit();
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(CHAIN_ID)
            .nonce(0)
            .sender(sweepingSender)
            .frames(
                List.of(
                    saFrame(Frame.MODE_DEFAULT, 0, SA_FACTORY, Bytes.EMPTY),
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK,
                        Optional.of(sweepingSender),
                        EXEC_LIMIT,
                        STATE_LIMIT,
                        Wei.ZERO,
                        Bytes.EMPTY),
                    saFrame(Frame.MODE_SENDER, 0, sweepingSender, Bytes.of(1))))
            .maxPriorityFeePerGas(PRIORITY_FEE)
            .maxFee(MAX_FEE)
            .build();

    final TransactionProcessingResult first = process(transaction);

    assertThat(first.isSuccessful()).isTrue();
    assertThat(statuses(first)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    // The deploy sets the nonce to 1 and payment approval to 2.
    assertThat(worldState.get(sweepingSender).getCode()).isEqualTo(Bytes.fromHexString(senderCode));
    assertThat(worldState.get(sweepingSender).getNonce()).isEqualTo(2L);

    final TransactionProcessingResult second = process(transaction);

    assertThat(second.isInvalid()).isTrue();
    assertThat(second.getValidationResult().getInvalidReason())
        .isEqualTo(TransactionInvalidReason.NONCE_TOO_LOW);
  }

  // EIP-8565: an ecRecover input whose signer, EIP8565_SIGNER, holds code, so the EIP-8151 code
  // check rejects it unless it vouched for the input.
  private static final Bytes EIP8565_INPUT =
      Bytes.fromHexString(
          "0x0049872459827432342344987245982743234234498724598274323423429943000000000000000000000000000000000000000000000000000000000000001be8359c341771db7f9ea3a662a1741d27775ce277961470028e054ed3285aab8e31f63eaac35c4e6178abbc2a1073040ac9bbb0b67f2bc89a2e9593ba9abe8c53");
  private static final Address EIP8565_SIGNER =
      Address.fromHexString("0x0c65a9d9ffc02c7c99e36e32ce0f950c7804ceda");
  private static final String EIP8565_KEY =
      org.hyperledger.besu.crypto.Hash.keccak256(EIP8565_INPUT).toUnprefixedHexString();
  private static final Address EIP8565_CHECKER =
      Address.fromHexString("0x8565000000000000000000000000000000000001");
  private static final Address EIP8565_REVERTER =
      Address.fromHexString("0x8565000000000000000000000000000000000002");

  /**
   * The signer's code: PUSH1 1 PUSH32 key, then VOUCH and STOP, VOUCH and REVERT, or TSTORE and
   * STOP.
   */
  private static Bytes eip8565Signer(final String ending) {
    return Bytes.fromHexString("0x60017f" + EIP8565_KEY + ending);
  }

  /** Stores at slot 0 what ecRecover returns for the input. */
  private static Bytes ecRecoverChecker(final Bytes input) {
    final StringBuilder code = new StringBuilder("0x");
    for (int word = 0; word < 4; word++) {
      // PUSH32 word PUSH1 0x80 + 32 * word MSTORE
      code.append("7f")
          .append(input.slice(word * 32, 32).toUnprefixedHexString())
          .append("60")
          .append(Integer.toHexString(0x80 + 32 * word))
          .append("52");
    }
    // STATICCALL(GAS, 1, 0x80, 0x80, 0, 0x20) POP PUSH0 MLOAD PUSH0 SSTORE STOP
    return Bytes.fromHexString(code.append("60205f6080608060015afa505f515f5500").toString());
  }

  /** An ecRecover input the sender signed, which EIP-8151 rejects once the sender holds code. */
  private Bytes senderRecoveryInput() {
    final Bytes32 digest = Bytes32.repeat((byte) 0x42);
    final org.hyperledger.besu.crypto.SECPSignature signature = ALGO.sign(digest, senderKeys);
    return Bytes.concatenate(
        digest,
        Bytes32.leftPad(Bytes.of(27 + signature.getRecId())),
        UInt256.valueOf(signature.getR()),
        UInt256.valueOf(signature.getS()));
  }

  /** A default-code vouch frame of the sender for {@link #senderRecoveryInput}. */
  private static Frame vouchFrame(
      final int flags, final long executionLimit, final Bytes input, final UInt256 value) {
    return new Frame(
        Frame.MODE_SENDER,
        flags,
        Optional.empty(),
        executionLimit,
        0L,
        Wei.ZERO,
        Bytes.concatenate(
            Bytes.of(0x02), org.hyperledger.besu.crypto.Hash.keccak256(input), value));
  }

  /** What ecRecover returns for the input in a last frame, after a keyed sender ran the frames. */
  private UInt256 recoveredAfter(final Bytes input, final List<Frame> frames) {
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));
    deploy(EIP8565_CHECKER, ecRecoverChecker(input));
    deploy(EIP8565_REVERTER, REVERTING_CODE);
    final List<Frame> body = new ArrayList<>();
    body.add(selfVerifyFrame());
    body.addAll(frames);
    body.add(bodyFrame(Frame.MODE_DEFAULT, 0, EIP8565_CHECKER));

    final TransactionProcessingResult result = process(keyedTransaction(0, body));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result).getLast()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    vouchReceipt = receipt(result, 2);
    return worldState.get(EIP8565_CHECKER).getStorageValue(UInt256.ZERO);
  }

  private FrameReceipt vouchReceipt;

  // The warm target, the two words of the stored key, warm since the VERIFY frame, and VOUCH.
  private static final long DEFAULT_CODE_VOUCH_GAS = 100L + 2 * 100L + 100L;

  @Test
  void aDefaultCodeVouchServesEcRecoverInLaterFrames() {
    final Bytes input = senderRecoveryInput();

    assertThat(recoveredAfter(input, List.of(vouchFrame(0, EXEC_LIMIT, input, UInt256.ONE))))
        .isEqualTo(UInt256.fromBytes(Bytes32.leftPad(sender.getBytes())));
    assertThat(vouchReceipt.executionGasUsed()).isEqualTo(DEFAULT_CODE_VOUCH_GAS);
    assertThat(vouchReceipt.stateGasUsed()).isZero();
  }

  @Test
  void aZeroValueClearsADefaultCodeVouch() {
    final Bytes input = senderRecoveryInput();

    assertThat(
            recoveredAfter(
                input,
                List.of(
                    vouchFrame(0, EXEC_LIMIT, input, UInt256.ONE),
                    vouchFrame(0, EXEC_LIMIT, input, UInt256.ZERO))))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void aDefaultCodeVouchIsUndoneWithItsAtomicBatch() {
    final Bytes input = senderRecoveryInput();

    assertThat(
            recoveredAfter(
                input,
                List.of(
                    vouchFrame(Frame.ATOMIC_BATCH_FLAG, EXEC_LIMIT, input, UInt256.ONE),
                    bodyFrame(Frame.MODE_DEFAULT, 0, EIP8565_REVERTER))))
        .isEqualTo(UInt256.ZERO);
  }

  @Test
  void aDefaultCodeVouchHaltsBelowItsCost() {
    final Bytes input = senderRecoveryInput();
    final long oneShort = DEFAULT_CODE_VOUCH_GAS - 1;

    assertThat(recoveredAfter(input, List.of(vouchFrame(0, oneShort, input, UInt256.ONE))))
        .isEqualTo(UInt256.ZERO);
    assertThat(vouchReceipt.status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(vouchReceipt.executionGasUsed()).isEqualTo(oneShort);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 64, 66})
  void aDefaultCodeVouchRevertsOnDataOfAnotherLength(final int length) {
    final Bytes data = Bytes.concatenate(Bytes.of(0x02), Bytes.repeat((byte) 1, length - 1));

    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(selfVerifyFrame(), setKeyFrame(0, data))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(100L);
  }

  static Stream<Arguments> eip8565Vouches() {
    final Frame checker = bodyFrame(Frame.MODE_DEFAULT, 0, EIP8565_CHECKER);
    final Frame signer = bodyFrame(Frame.MODE_DEFAULT, 0, EIP8565_SIGNER);
    return Stream.of(
        Arguments.of("a vouch lasts into the later frames", "a500", List.of(signer, checker), true),
        Arguments.of("a failed frame drops its vouch", "a55f5ffd", List.of(signer, checker), false),
        Arguments.of(
            "an unrolled atomic batch drops its vouch",
            "a500",
            List.of(
                bodyFrame(Frame.MODE_DEFAULT, Frame.ATOMIC_BATCH_FLAG, EIP8565_SIGNER),
                bodyFrame(Frame.MODE_DEFAULT, 0, EIP8565_REVERTER),
                checker),
            false),
        Arguments.of(
            "transient storage vouches for nothing", "5d00", List.of(signer, checker), false));
  }

  /**
   * EIP-8565: vouch storage lasts for the whole frame transaction, and the frame or batch that
   * wrote a vouch takes it back when it fails.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("eip8565Vouches")
  void eip8565VouchStorageAcrossFrames(
      final String name,
      final String signerEnding,
      final List<Frame> frames,
      final boolean recovered) {
    deploy(EIP8565_SIGNER, eip8565Signer(signerEnding));
    deploy(EIP8565_CHECKER, ecRecoverChecker(EIP8565_INPUT));
    deploy(EIP8565_REVERTER, REVERTING_CODE);
    final List<Frame> body = new ArrayList<>();
    body.add(selfVerifyFrame());
    body.addAll(frames);

    final TransactionProcessingResult result = process(signedFrameTransaction(0, body));

    assertThat(result.isSuccessful()).isTrue();
    // The checker frame comes last and succeeds whatever ecRecover returns.
    assertThat(statuses(result).getLast()).isEqualTo(FrameReceipt.STATUS_SUCCESS);
    assertThat(worldState.get(EIP8565_CHECKER).getStorageValue(UInt256.ZERO))
        .isEqualTo(
            recovered
                ? UInt256.fromBytes(Bytes32.leftPad(EIP8565_SIGNER.getBytes()))
                : UInt256.ZERO);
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

  /** TXPARAM 0x0B is the frame's state gas left; 0x0C, the next index, is undefined. */
  @Test
  void txParamReadsTheStateGasLeftAtItsNewIndex() {
    // SSTORE(0, TXPARAM(0x0B)); STOP
    deploy(contractAddress, Bytes.fromHexString("0x600bb05f5500"));
    // PUSH1 0x0C; TXPARAM; STOP
    deploy(secondContractAddress, Bytes.fromHexString("0x600cb000"));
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
            "tip of 2^128-1",
            Wei.of(BigInteger.TWO.pow(128)).subtract(Wei.ONE),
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
   * EIP-8141: a transaction invalid in two ways reports the failure the reference implementation
   * checks first: the fee budget, then the nonce, then the claims, which only hold or fail once the
   * proof frames execute.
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
   * EIP-8141 requires the account nonce to equal the transaction nonce. The messages are asserted
   * verbatim, because the reference-test exception mapping matches them.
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

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getInvalidReason()).isEqualTo(expectedReason);
    assertThat(result.getValidationResult().getErrorMessage()).isEqualTo(expectedMessage);
  }

  private void setSenderNonce(final long nonce) {
    final WorldUpdater setup = worldState.updater();
    setup.getAccount(sender).setNonce(nonce);
    setup.commit();
  }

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
        Bytes.concatenate(ProofClaim.encode(CLAIM_KEY, Bytes32.ZERO), Bytes.of(0x99)));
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
            0,
            List.of(
                selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, Address.LEANSPHINCS_VERIFIER)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 0);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(EXEC_LIMIT);
  }

  /** A delegation to a protocol verifier runs no code, even with code stored at the verifier. */
  @Test
  void aFrameTargetingADelegationToAProtocolVerifierRunsNoCode() {
    deploy(Address.LEANSPHINCS_VERIFIER, STORE_ONE_CODE);
    deploy(
        contractAddress,
        Bytes.concatenate(
            Bytes.fromHexString("0xef0100"), Address.LEANSPHINCS_VERIFIER.getBytes()));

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

  // EIP-8141 SET_DELEGATE_SELECTOR
  private static final Bytes SET_DELEGATE_SELECTOR = Bytes.of(0x00);
  private static final long AUTH_BASE_STATE_GAS = 23L * 1530L;

  private static Bytes setDelegateData(final Address delegate) {
    return Bytes.concatenate(SET_DELEGATE_SELECTOR, delegate.getBytes());
  }

  private static Frame setDelegateFrame(final int flags, final long stateLimit, final Bytes data) {
    return new Frame(
        Frame.MODE_SENDER, flags, Optional.empty(), EXEC_LIMIT, stateLimit, Wei.ZERO, data);
  }

  /** The default code gives the sender an ECDSA-disabled delegation, which the next frame runs. */
  @Test
  void setDelegateWritesTheDelegationForTheNextFrame() {
    deploy(contractAddress, STORE_ONE_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                setDelegateFrame(0, STATE_LIMIT, setDelegateData(contractAddress)),
                bodyFrame(Frame.MODE_SENDER, 0, sender)));

    final TransactionProcessingResult result =
        process(transaction, Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    // A warm entry access and the write.
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(100L + 9_000L);
    assertThat(receipt(result, 2).stateGasUsed()).isEqualTo(AUTH_BASE_STATE_GAS);
    assertThat(worldState.get(sender).getCode()).isEqualTo(delegation("0xef0101", contractAddress));
    // Frame 3 ran the delegate's code in the sender's storage.
    assertThat(worldState.get(sender).getStorageValue(UInt256.ZERO)).isEqualTo(UInt256.ONE);
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .filteredOn(changes -> changes.getAddress().getBytes().equals(sender.getBytes()))
        .singleElement()
        .extracting(PartialBlockAccessView.AccountChanges::getNewCode)
        .isEqualTo(Optional.of(delegation("0xef0101", contractAddress)));
  }

  /** A sender that does not exist yet sets its delegation, then a paymaster pays. */
  private Transaction newSenderSetDelegateTransaction(final long setDelegateStateLimit) {
    final WorldUpdater setup = worldState.updater();
    setup.deleteAccount(sender);
    setup
        .createAccount(contractAddress, 0, Wei.of(10).multiply(Wei.of(10).pow(18)))
        .setCode(PAYMASTER_CODE);
    setup.commit();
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
        bodyFrame(Frame.MODE_VERIFY, Frame.FLAG_APPROVE_PAYMENT, contractAddress);
    return signedFrameTransaction(
        0,
        List.of(
            onlyVerify,
            setDelegateFrame(0, setDelegateStateLimit, setDelegateData(secondContractAddress)),
            payFrame));
  }

  /** A sender that does not exist yet also pays for its account, here with a later paymaster. */
  @Test
  void setDelegateChargesTheAccountOfANewSender() {
    final long stateGas = NEW_ACCOUNT_STATE_GAS + AUTH_BASE_STATE_GAS;

    final TransactionProcessingResult result = process(newSenderSetDelegateTransaction(stateGas));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(receipt(result, 2).stateGasUsed()).isEqualTo(stateGas);
    assertThat(worldState.get(sender).getCode())
        .isEqualTo(delegation("0xef0101", secondContractAddress));
  }

  /** A new sender whose pool cannot cover its account halts and writes nothing. */
  @Test
  void setDelegateHaltsWithoutTheStateGasOfANewSender() {
    final TransactionProcessingResult result =
        process(newSenderSetDelegateTransaction(NEW_ACCOUNT_STATE_GAS - 1));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(EXEC_LIMIT);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  static Stream<Arguments> invalidSetDelegateData() {
    final Address delegate = Address.fromHexString("0x2000000000000000000000000000000000000002");
    return Stream.of(
        Arguments.of("short", setDelegateData(delegate).slice(0, 20)),
        Arguments.of("long", Bytes.concatenate(setDelegateData(delegate), Bytes.of(0))),
        Arguments.of("zero_delegate", setDelegateData(Address.ZERO)),
        Arguments.of("default_account", setDelegateData(DefaultCode.DEFAULT_ACCOUNT)));
  }

  /**
   * Data of the wrong length, a zero delegate or DEFAULT_ACCOUNT reverts: only the entry access is
   * spent.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidSetDelegateData")
  void setDelegateRevertsOnInvalidData(final String name, final Bytes data) {
    final Transaction transaction =
        signedFrameTransaction(
            0, List.of(selfVerifyFrame(), setDelegateFrame(0, STATE_LIMIT, data)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(100L);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  static Stream<Arguments> unaffordableSetDelegateCharges() {
    return Stream.of(
        Arguments.of("execution_gas", 100L + 9_000L - 1, STATE_LIMIT),
        Arguments.of("state_gas", EXEC_LIMIT, AUTH_BASE_STATE_GAS - 1));
  }

  /** A charge that its pool cannot cover halts the frame and spends its execution gas. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("unaffordableSetDelegateCharges")
  void setDelegateHaltsOnAnUnaffordableCharge(
      final String name, final long executionLimit, final long stateLimit) {
    final Frame setDelegate =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.empty(),
            executionLimit,
            stateLimit,
            Wei.ZERO,
            setDelegateData(contractAddress));
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), setDelegate));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(executionLimit);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  /** When a later frame of its atomic batch fails, the delegation is undone. */
  @Test
  void setDelegateIsUndoneWithItsAtomicBatch() {
    deploy(secondContractAddress, REVERTING_CODE);
    final Transaction transaction =
        signedFrameTransaction(
            0,
            List.of(
                selfVerifyFrame(),
                setDelegateFrame(
                    Frame.ATOMIC_BATCH_FLAG, STATE_LIMIT, setDelegateData(contractAddress)),
                bodyFrame(Frame.MODE_SENDER, 0, secondContractAddress)));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 3).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  /** Without the selector, or aimed at another account, the frame is a call to empty code. */
  @Test
  void otherSenderFramesRunAsEmptyCode() {
    final Frame otherSelector =
        setDelegateFrame(
            0, STATE_LIMIT, Bytes.concatenate(Bytes.of(0x03), contractAddress.getBytes()));
    final Frame otherTarget =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.of(recipient),
            EXEC_LIMIT,
            STATE_LIMIT,
            Wei.ZERO,
            setDelegateData(contractAddress));
    final Transaction transaction =
        signedFrameTransaction(0, List.of(selfVerifyFrame(), otherSelector, otherTarget));

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(receipt(result, 3).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  // EIP-8141 delegation to the default code and keyed accounts.

  private static final BogotaGasCalculator GAS = new BogotaGasCalculator();
  private static final long COLD_KEY_READ = GAS.getSloadOperationGasCost() + GAS.getColdSloadCost();
  private static final long WARM_KEY_READ =
      GAS.getSloadOperationGasCost() + GAS.getWarmStorageReadCost();
  private static final long STORAGE_SET_STATE_GAS =
      GAS.stateGasCostCalculator().storageSetStateGas();
  private static final Bytes KEY_64 = Bytes.fromHexString("0x" + "ab".repeat(64));

  private final KeyPair keyKeys =
      ALGO.createKeyPair(ALGO.createPrivateKey(BigInteger.valueOf(0x8143)));
  private final Address keyAddress = Address.extract(keyKeys.getPublicKey());

  // The state gas of three key words and a new indicator.
  private static final long SET_KEY_STATE_LIMIT = 500_000L;

  private static Frame setKeyFrame(final int flags, final Bytes data) {
    return new Frame(
        Frame.MODE_SENDER,
        flags,
        Optional.empty(),
        EXEC_LIMIT,
        SET_KEY_STATE_LIMIT,
        Wei.ZERO,
        data);
  }

  private static Bytes setKeyData(final Address verifier, final Bytes key) {
    // EIP-8141 SET_KEY_SELECTOR
    return Bytes.concatenate(Bytes.of(0x01), verifier.getBytes(), key);
  }

  /** Makes the sender a keyed account with the key stored in its storage. */
  private void makeKeyed(final Address verifier, final Bytes key) {
    storeKeyWords(DefaultCode.encodeKey(verifier, key));
  }

  private void storeKeyWords(final List<UInt256> words) {
    final WorldUpdater setup = worldState.updater();
    final MutableAccount account = setup.getAccount(sender);
    account.setCode(delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));
    for (int i = 0; i < words.size(); i++) {
      account.setStorageValue(DefaultCode.KEY_SLOT.add(i), words.get(i));
    }
    setup.commit();
  }

  private UInt256 keyWord(final int index) {
    return worldState.get(sender).getStorageValue(DefaultCode.KEY_SLOT.add(index));
  }

  /** A transaction whose first frame proves the secp256k1 key of {@link #keyAddress}. */
  private Transaction keyedTransaction(final long nonce, final List<Frame> frames) {
    final List<Frame> withProof = new ArrayList<>();
    withProof.add(ProofFrames.secp256k1(keyAddress));
    withProof.addAll(frames);
    return ProofFrames.sign(
        buildFrameTransaction(nonce, withProof, MAX_FEE, PRIORITY_FEE), 0, keyKeys);
  }

  /** A proof frame at a contract verifier claiming the key over the 32-byte signature hash. */
  private static Frame contractProof(final Address verifier, final Bytes key) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(verifier),
        EXEC_LIMIT,
        0L,
        Wei.ZERO,
        Bytes.concatenate(ProofClaim.encode(key, Bytes32.ZERO), Bytes.of(0x99)));
  }

  private static long sstoreCost(
      final UInt256 newValue, final UInt256 oldValue, final boolean cold) {
    return GAS.slotAccessCost(newValue, () -> oldValue, () -> oldValue)
        + (cold ? GAS.getSStoreColdAccessGasCost() : 0L);
  }

  /**
   * An EIP-7702 delegation {@code 0xef0100 || DEFAULT_ACCOUNT} does not run the default code: its
   * frames follow it to the empty code at DEFAULT_ACCOUNT, so its VERIFY frame returns without
   * approving.
   */
  @Test
  void anEcdsaDelegationToTheDefaultAccountCannotApprove() {
    deploy(sender, delegation("0xef0100", DefaultCode.DEFAULT_ACCOUNT));

    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(selfVerifyFrame())));

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("no frame approved payment for the transaction");
  }

  /**
   * A frame at an account with {@code 0xef0100 || DEFAULT_ACCOUNT} follows the delegation as for
   * any address without code: it pays the access to DEFAULT_ACCOUNT and records it, which a frame
   * at a keyed account does not.
   */
  @Test
  void aFrameFollowsAnEcdsaDelegationToTheDefaultAccount() {
    deploy(secondContractAddress, delegation("0xef0100", DefaultCode.DEFAULT_ACCOUNT));
    deploy(contractAddress, delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0,
                List.of(
                    selfVerifyFrame(),
                    bodyFrame(Frame.MODE_DEFAULT, 0, secondContractAddress),
                    bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress))),
            Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    // The cold entry access, and for the ECDSA delegation the cold access to DEFAULT_ACCOUNT.
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(2 * GAS.getColdAccountAccessCost());
    assertThat(receipt(result, 3).executionGasUsed()).isEqualTo(GAS.getColdAccountAccessCost());
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .contains(DefaultCode.DEFAULT_ACCOUNT);
  }

  /** A keyed account approves with a proof of its stored key, read as two cold SLOADs. */
  @Test
  void aKeyedAccountApprovesWithAProofOfItsStoredKey() {
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));

    final TransactionProcessingResult result =
        process(
            keyedTransaction(0, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.of(1000)))),
            Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(receipt(result, 1).executionGasUsed()).isEqualTo(100L + 2 * COLD_KEY_READ);
    assertThat(worldState.get(recipient).getBalance()).isEqualTo(Wei.of(1000));
    final PartialBlockAccessView view = result.getPartialBlockAccessView().orElseThrow();
    assertThat(view.accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .doesNotContain(DefaultCode.DEFAULT_ACCOUNT);
    assertThat(view.accountChanges())
        .filteredOn(changes -> changes.getAddress().getBytes().equals(sender.getBytes()))
        .singleElement()
        .satisfies(changes -> assertThat(changes.getStorageReads()).hasSize(2));
  }

  /** A key longer than 43 bytes takes a third word, which the default code reads too. */
  @Test
  void aKeyedAccountReadsAThirdWordForALongKey() {
    deploy(contractAddress, ACCEPT_CODE);
    makeKeyed(contractAddress, KEY_64);

    final TransactionProcessingResult result =
        process(
            buildFrameTransaction(
                0,
                List.of(contractProof(contractAddress, KEY_64), selfVerifyFrame()),
                MAX_FEE,
                PRIORITY_FEE));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 1).executionGasUsed()).isEqualTo(100L + 3 * COLD_KEY_READ);
  }

  /** A keyed leanSPHINCS account approves with a proof over the 40-byte signature hash. */
  @Test
  void aKeyedLeanSphincsAccountApprovesWithAProofOverTheLongSignatureHash() {
    try (SphincsSecretKey key = ProofFrames.leanSphincsKey()) {
      final Bytes publicKey = Bytes.wrap(key.publicKey());
      makeKeyed(Address.LEANSPHINCS_VERIFIER, publicKey);
      final Transaction transaction =
          ProofFrames.signLeanSphincs(
              buildFrameTransaction(
                  0,
                  List.of(
                      ProofFrames.leanSphincs(publicKey),
                      selfVerifyFrame(),
                      senderFrame(recipient, Wei.of(1000))),
                  MAX_FEE,
                  PRIORITY_FEE),
              0,
              key);

      final TransactionProcessingResult result = process(transaction);

      assertThat(result.isSuccessful()).isTrue();
      assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
      assertThat(worldState.get(recipient).getBalance()).isEqualTo(Wei.of(1000));
    }
  }

  /** The ECDSA key of a keyed account no longer authenticates it to the default code. */
  @Test
  void aKeyedAccountCannotApproveWithItsAddressKey() {
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));

    assertVerifyFrameOneFails(process(signedFrameTransaction(0, List.of(selfVerifyFrame()))));
  }

  /** A stored key whose size is not 32 to 64 reverts the default code. */
  @ParameterizedTest(name = "size {0}")
  @ValueSource(ints = {0, 31, 65, 255})
  void aStoredKeyOfAnInvalidSizeCannotApprove(final int keySize) {
    final List<UInt256> words =
        new ArrayList<>(
            DefaultCode.encodeKey(
                Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes())));
    final byte[] firstWord = words.getFirst().toArray();
    firstWord[Address.SIZE] = (byte) keySize;
    words.set(0, UInt256.fromBytes(Bytes.wrap(firstWord)));
    storeKeyWords(words);

    assertVerifyFrameOneFails(process(keyedTransaction(0, List.of(selfVerifyFrame()))));
  }

  /** A keyed account moves to a wallet with set-delegate, authorized by its stored key. */
  @Test
  void setDelegateMovesAKeyedAccountWithAProofOfItsStoredKey() {
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));

    final TransactionProcessingResult result =
        process(
            keyedTransaction(
                0,
                List.of(
                    selfVerifyFrame(),
                    setDelegateFrame(0, STATE_LIMIT, setDelegateData(contractAddress)))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    // The VERIFY frame warmed the key slots. The indicator replaces one, so no new state.
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(100L + 2 * WARM_KEY_READ + 9_000L);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(delegation("0xef0101", contractAddress));
  }

  /** A key read that its pool cannot cover halts the frame. */
  @Test
  void anUnaffordableKeyReadHalts() {
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));
    final long executionLimit = 100L + WARM_KEY_READ;
    final Frame setDelegate =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.empty(),
            executionLimit,
            STATE_LIMIT,
            Wei.ZERO,
            setDelegateData(contractAddress));

    final TransactionProcessingResult result =
        process(keyedTransaction(0, List.of(selfVerifyFrame(), setDelegate)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(executionLimit);
    assertThat(worldState.get(sender).getCode())
        .isEqualTo(delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));
  }

  /**
   * Set-key turns the sender's ECDSA key off and stores a new key, which the next transaction
   * proves instead. A sender that is not keyed has no code, so the indicator is always new state.
   */
  @Test
  void setKeyMakesTheSenderAKeyedAccount() {
    final Bytes newKey = Bytes32.leftPad(keyAddress.getBytes());
    final Transaction transaction =
        ProofFrames.sign(
            ProofFrames.sign(
                buildFrameTransaction(
                    0,
                    List.of(
                        ProofFrames.secp256k1(sender),
                        ProofFrames.secp256k1(keyAddress),
                        selfVerifyFrame(),
                        setKeyFrame(0, setKeyData(Address.SECP256K1_VERIFIER, newKey))),
                    MAX_FEE,
                    PRIORITY_FEE),
                0,
                senderKeys),
            1,
            keyKeys);

    final TransactionProcessingResult result =
        process(transaction, Optional.of(new AccessLocationTracker(1, false)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    final List<UInt256> words = DefaultCode.encodeKey(Address.SECP256K1_VERIFIER, newKey);
    assertThat(words).hasSize(2);
    assertThat(receipt(result, 3).executionGasUsed())
        .isEqualTo(
            100L
                + 9_000L
                + sstoreCost(words.get(0), UInt256.ZERO, true)
                + sstoreCost(words.get(1), UInt256.ZERO, true));
    assertThat(receipt(result, 3).stateGasUsed())
        .isEqualTo(AUTH_BASE_STATE_GAS + 2 * STORAGE_SET_STATE_GAS);
    assertThat(worldState.get(sender).getCode())
        .isEqualTo(delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));
    assertThat(List.of(keyWord(0), keyWord(1))).isEqualTo(words);
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .doesNotContain(DefaultCode.DEFAULT_ACCOUNT);

    final TransactionProcessingResult next =
        process(keyedTransaction(1, List.of(selfVerifyFrame(), senderFrame(recipient, Wei.ONE))));
    assertThat(next.isSuccessful()).isTrue();
    assertThat(worldState.get(recipient).getBalance()).isEqualTo(Wei.ONE);
    assertVerifyFrameOneFails(process(signedFrameTransaction(2, List.of(selfVerifyFrame()))));
  }

  /**
   * Set-key replaces the key of a keyed account as SSTOREs: the slots the key test warmed, and a
   * new third word for a longer key, without touching the indicator.
   */
  @Test
  void setKeyReplacesTheKeyOfAKeyedAccount() {
    deploy(contractAddress, ACCEPT_CODE);
    makeKeyed(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));
    final List<UInt256> oldWords =
        DefaultCode.encodeKey(Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes()));

    final TransactionProcessingResult result =
        process(
            keyedTransaction(
                0,
                List.of(
                    contractProof(contractAddress, KEY_64),
                    selfVerifyFrame(),
                    setKeyFrame(0, setKeyData(contractAddress, KEY_64)))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    final List<UInt256> words = DefaultCode.encodeKey(contractAddress, KEY_64);
    assertThat(receipt(result, 3).executionGasUsed())
        .isEqualTo(
            100L
                + 2 * WARM_KEY_READ
                + sstoreCost(words.get(0), oldWords.get(0), false)
                + sstoreCost(words.get(1), oldWords.get(1), false)
                + sstoreCost(words.get(2), UInt256.ZERO, true));
    assertThat(receipt(result, 3).stateGasUsed()).isEqualTo(STORAGE_SET_STATE_GAS);
    assertThat(List.of(keyWord(0), keyWord(1), keyWord(2))).isEqualTo(words);
    assertThat(worldState.get(sender).getCode())
        .isEqualTo(delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));
  }

  /** A shorter key leaves a third word that it does not use as it is. */
  @Test
  void setKeyNeitherReadsNorClearsAnUnusedThirdWord() {
    deploy(contractAddress, ACCEPT_CODE);
    makeKeyed(contractAddress, KEY_64);
    final UInt256 thirdWord = DefaultCode.encodeKey(contractAddress, KEY_64).get(2);
    final Transaction transaction =
        ProofFrames.sign(
            buildFrameTransaction(
                0,
                List.of(
                    contractProof(contractAddress, KEY_64),
                    ProofFrames.secp256k1(keyAddress),
                    selfVerifyFrame(),
                    setKeyFrame(
                        0,
                        setKeyData(
                            Address.SECP256K1_VERIFIER, Bytes32.leftPad(keyAddress.getBytes())))),
                MAX_FEE,
                PRIORITY_FEE),
            1,
            keyKeys);

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(keyWord(2)).isEqualTo(thirdWord);
    assertThat(process(keyedTransaction(1, List.of(selfVerifyFrame()))).isSuccessful()).isTrue();
  }

  static Stream<Arguments> invalidSetKeyData() {
    final Address account = Address.fromHexString("0x2000000000000000000000000000000000000002");
    return Stream.of(
        Arguments.of(
            "short",
            setKeyData(Address.SECP256K1_VERIFIER, Bytes32.leftPad(account.getBytes()))
                .slice(0, 52)),
        Arguments.of("long", setKeyData(account, Bytes.wrap(new byte[65]).not())),
        Arguments.of("unproven_new_key", setKeyData(account, KEY_64)),
        Arguments.of("zero_key", setKeyData(Address.SECP256K1_VERIFIER, Bytes32.ZERO)));
  }

  /** Data of the wrong length or a new key without a proof reverts: only the entry is spent. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidSetKeyData")
  void setKeyRevertsOnInvalidData(final String name, final Bytes data) {
    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(selfVerifyFrame(), setKeyFrame(0, data))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(100L);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
    assertThat(keyWord(0)).isEqualTo(UInt256.ZERO);
  }

  /** A new key under another verifier than the one that proves it reverts. */
  @Test
  void setKeyNeedsTheNewKeyProvenUnderItsVerifier() {
    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0,
                List.of(
                    selfVerifyFrame(),
                    setKeyFrame(
                        0,
                        setKeyData(
                            Address.LEANSPHINCS_VERIFIER, Bytes32.leftPad(sender.getBytes()))))));

    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
  }

  static Stream<Arguments> unaffordableSetKeyCharges() {
    final UInt256 firstWord =
        DefaultCode.encodeKey(Address.SECP256K1_VERIFIER, Bytes32.ZERO.not()).getFirst();
    return Stream.of(
        Arguments.of(
            "first_word_execution_gas",
            100L + 9_000L + sstoreCost(firstWord, UInt256.ZERO, true) - 1,
            STATE_LIMIT),
        Arguments.of(
            "second_word_state_gas",
            EXEC_LIMIT,
            AUTH_BASE_STATE_GAS + 2 * STORAGE_SET_STATE_GAS - 1));
  }

  /** A charge of a word that its pool cannot cover halts the frame and writes nothing. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("unaffordableSetKeyCharges")
  void setKeyHaltsOnAnUnaffordableCharge(
      final String name, final long executionLimit, final long stateLimit) {
    final Frame setKey =
        new Frame(
            Frame.MODE_SENDER,
            0,
            Optional.empty(),
            executionLimit,
            stateLimit,
            Wei.ZERO,
            setKeyData(Address.SECP256K1_VERIFIER, Bytes32.leftPad(sender.getBytes())));

    final TransactionProcessingResult result =
        process(signedFrameTransaction(0, List.of(selfVerifyFrame(), setKey)));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 2).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).executionGasUsed()).isEqualTo(executionLimit);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
    assertThat(keyWord(0)).isEqualTo(UInt256.ZERO);
  }

  /** When a later frame of its atomic batch fails, the key and the indicator are undone. */
  @Test
  void setKeyIsUndoneWithItsAtomicBatch() {
    deploy(secondContractAddress, REVERTING_CODE);
    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0,
                List.of(
                    selfVerifyFrame(),
                    setKeyFrame(
                        Frame.ATOMIC_BATCH_FLAG,
                        setKeyData(Address.SECP256K1_VERIFIER, Bytes32.leftPad(sender.getBytes()))),
                    bodyFrame(Frame.MODE_SENDER, 0, secondContractAddress))));

    assertThat(result.isSuccessful()).isTrue();
    assertThat(receipt(result, 3).status()).isEqualTo(FrameReceipt.STATUS_FAILURE);
    assertThat(receipt(result, 2).stateGasUsed()).isZero();
    assertThat(worldState.get(sender).getCode()).isEqualTo(Bytes.EMPTY);
    assertThat(keyWord(0)).isEqualTo(UInt256.ZERO);
  }

  /** A verifier cannot be delegated, to the default code either. */
  @Test
  void aProofFrameAtAnAccountDelegatedToTheDefaultCodeHalts() {
    deploy(contractAddress, delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0, List.of(proofFrame(contractAddress, EXEC_LIMIT), selfVerifyFrame())));

    assertThat(result.isInvalid()).isTrue();
    assertThat(result.getValidationResult().getErrorMessage())
        .isEqualTo("the claim of PROOF frame 1 does not hold");
  }

  /**
   * A message call follows the indicator to DEFAULT_ACCOUNT and runs its empty code, with the
   * access to the delegate.
   */
  @Test
  void aCallToAKeyedAccountRunsTheEmptyCodeOfTheDelegate() {
    final WorldUpdater setup = worldState.updater();
    setup
        .getOrCreate(secondContractAddress)
        .setCode(delegation("0xef0101", DefaultCode.DEFAULT_ACCOUNT));
    setup.getOrCreate(contractAddress).setCode(callWithOneWei(secondContractAddress));
    setup.getOrCreate(contractAddress).setBalance(Wei.ONE);
    setup.commit();

    final TransactionProcessingResult result =
        process(
            signedFrameTransaction(
                0, List.of(selfVerifyFrame(), bodyFrame(Frame.MODE_DEFAULT, 0, contractAddress))),
            Optional.of(new AccessLocationTracker(1, false)));

    assertThat(statuses(result)).containsOnly(FrameReceipt.STATUS_SUCCESS);
    assertThat(worldState.get(contractAddress).getStorageValue(UInt256.ZERO))
        .isEqualTo(UInt256.valueOf(2));
    assertThat(worldState.get(secondContractAddress).getBalance()).isEqualTo(Wei.ONE);
    assertThat(result.getPartialBlockAccessView().orElseThrow().accountChanges())
        .extracting(PartialBlockAccessView.AccountChanges::getAddress)
        .contains(DefaultCode.DEFAULT_ACCOUNT);
  }

  /**
   * HASCLAIM tests a claim in memory against the proof frames by their verifier: a zero msg stands
   * for the canonical signature hash, as it does in the proof frame, and another msg is another
   * claim. No later frame reads a proof frame's data.
   */
  @Test
  void laterFramesTestTheClaimsButReadNoProof() {
    deploy(contractAddress, ACCEPT_CODE);
    final Bytes pushVerifier = Bytes.concatenate(Bytes.of(0x73), contractAddress.getBytes());
    deploy(
        secondContractAddress,
        Bytes.concatenate(
            // MSTORE8(0, 0x20); MSTORE8(1, 0x20); MSTORE(2, CLAIM_KEY), leaving a zero msg
            Bytes.fromHexString("0x60205f53" + "6020600153" + "600c600252"),
            // SSTORE(0, HASCLAIM(verifier, 0, 66))
            Bytes.fromHexString("0x60425f"),
            pushVerifier,
            Bytes.fromHexString("0xb45f55"),
            // MSTORE(34, 1); SSTORE(1, HASCLAIM(verifier, 0, 66)); STOP
            Bytes.fromHexString("0x6001602252" + "60425f"),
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

  // Example 4 of EIP-8141 on assets/eip-8141/mixed-signatures.json from ethereum/EIPs#12932 at
  // 4cebdca7: the sender approves by HASCLAIM(LEANSPHINCS_VERIFIER, 0, 82) over its stored key and
  // 40 zero bytes, which stand for the 40-byte signature hash the leanSPHINCS proof signs.
  @Test
  void theEipMixedSignatureVectorPassesTheLeanSphincsAccountCheck() throws IOException {
    final Transaction transaction;
    try (InputStream in =
        getClass()
            .getResourceAsStream(
                "/org/hyperledger/besu/ethereum/core/eip8141-mixed-signatures.json")) {
      transaction =
          TransactionDecoder.decodeOpaqueBytes(
              Bytes.fromHexString(new ObjectMapper().readTree(in).get("rawTransaction").asText()),
              EncodingContext.BLOCK_BODY);
    }
    final Bytes storedKey =
        transaction
            .getFrames()
            .orElseThrow()
            .get(1)
            .claim()
            .slice(2, LeanSphincsVerifier.PUBLIC_KEY_SIZE);
    final WorldUpdater setup = worldState.updater();
    setup
        .createAccount(transaction.getSender(), transaction.getNonce(), Wei.fromEth(10))
        .setCode(ProofFrames.leanSphincsAccountCode(storedKey));
    setup.commit();

    final TransactionProcessingResult result = process(transaction);

    assertThat(result.isSuccessful()).isTrue();
    assertThat(statuses(result)).containsExactly(1, 1, 1, 1);
  }

  /** A transfer by the leanSPHINCS account, with a zero proof until it is signed. */
  private Transaction leanSphincsTransfer(final SphincsSecretKey key, final long value) {
    final Bytes publicKey = Bytes.wrap(key.publicKey());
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

  private static Frame bodyFrame(final int mode, final int flags, final Address target) {
    return new Frame(
        mode, flags, Optional.of(target), EXEC_LIMIT, STATE_LIMIT, Wei.ZERO, Bytes.EMPTY);
  }

  private static List<Integer> statuses(final TransactionProcessingResult result) {
    return result.getFrameTransactionOutcome().orElseThrow().frameReceipts().stream()
        .map(FrameReceipt::status)
        .toList();
  }

  private static FrameReceipt receipt(final TransactionProcessingResult result, final int frame) {
    return result.getFrameTransactionOutcome().orElseThrow().frameReceipts().get(frame);
  }
}
