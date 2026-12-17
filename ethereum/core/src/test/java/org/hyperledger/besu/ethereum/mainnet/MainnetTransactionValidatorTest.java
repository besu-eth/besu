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
import static org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams.processingBlockParams;
import static org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams.transactionPoolParams;
import static org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams.transactionSimulatorParams;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.BLOB_GAS_PRICE_BELOW_CURRENT_BLOB_BASE_FEE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.INVALID_TRANSACTION_FORMAT;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.MAX_PRIORITY_FEE_PER_GAS_EXCEEDS_MAX_FEE_PER_GAS;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.TX_SENDER_NOT_AUTHORIZED;
import static org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.CODE_DELEGATION_PREFIX;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECP256K1;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobType;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.core.BlobTestFixture;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameGasCapVectors;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.kzg.Blob;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.core.kzg.KZGCommitment;
import org.hyperledger.besu.ethereum.core.kzg.KZGProof;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.util.TrustedSetupClassLoaderExtension;
import org.hyperledger.besu.evm.EvmSpecVersion;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.Bytes48;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith({MockitoExtension.class})
@MockitoSettings(strictness = Strictness.LENIENT)
public class MainnetTransactionValidatorTest extends TrustedSetupClassLoaderExtension {

  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();
  protected static final KeyPair senderKeys = SIGNATURE_ALGORITHM.generateKeyPair();

  private static final TransactionValidationParams transactionProcessingParams =
      processingBlockParams;
  private static final TransactionValidationParams transactionSimulationParams =
      transactionSimulatorParams;

  @Mock protected GasCalculator gasCalculator;

  private final Transaction basicTransaction =
      new TransactionTestFixture()
          .nonce(30)
          .chainId(Optional.of(BigInteger.ONE))
          .createTransaction(senderKeys);

  protected TransactionValidator createTransactionValidator(
      final GasCalculator gasCalculator,
      final GasLimitCalculator gasLimitCalculator,
      final FeeMarket feeMarket,
      final boolean checkSignatureMalleability,
      final Optional<BigInteger> chainId,
      final Set<TransactionType> acceptedTransactionTypes,
      final int maxInitcodeSize) {
    return new MainnetTransactionValidator(
        gasCalculator,
        gasLimitCalculator,
        feeMarket,
        checkSignatureMalleability,
        ChainId.fromOptional(chainId),
        acceptedTransactionTypes,
        Set.of(BlobType.KZG_PROOF),
        maxInitcodeSize);
  }

  protected TransactionValidator createTransactionValidator(
      final GasCalculator gasCalculator,
      final GasLimitCalculator gasLimitCalculator,
      final boolean checkSignatureMalleability,
      final Optional<BigInteger> chainId) {
    return createTransactionValidator(
        gasCalculator,
        gasLimitCalculator,
        FeeMarket.legacy(),
        checkSignatureMalleability,
        chainId,
        Set.of(TransactionType.FRONTIER),
        Integer.MAX_VALUE);
  }

  @Test
  public void shouldRejectTransactionIfIntrinsicGasExceedsGasLimit() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.empty());
    final Transaction transaction =
        new TransactionTestFixture()
            .gasLimit(10)
            .chainId(Optional.empty())
            .createTransaction(senderKeys);
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(50L);

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(
            ValidationResult.invalid(TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT));
  }

  @Test
  public void shouldRejectTransactionIfFloorExceedsGasLimit_EIP_7623() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.empty());
    final Transaction transaction =
        new TransactionTestFixture()
            .gasLimit(10)
            .chainId(Optional.empty())
            .createTransaction(senderKeys);
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(5L);
    when(gasCalculator.transactionFloorCost(any(Transaction.class))).thenReturn(51L);

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(
            ValidationResult.invalid(TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT));
  }

  @Test
  public void shouldRejectAccessListTransactionIfFloorExceedsGasLimit_EIP_7981() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.ACCESS_LIST),
            Integer.MAX_VALUE);
    // Under EIP-7981, access list bytes contribute to the transaction floor cost; this test
    // simulates that contribution pushing the floor above the gas limit.
    final List<AccessListEntry> accessList =
        List.of(
            new AccessListEntry(
                Address.fromHexString("0x00000000000000000000000000000000000000aa"),
                List.of(Bytes32.ZERO, Bytes32.ZERO)));
    final Transaction transaction =
        new TransactionTestFixture()
            .type(TransactionType.ACCESS_LIST)
            .gasLimit(10)
            .accessList(accessList)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(5L);
    when(gasCalculator.transactionFloorCost(any(Transaction.class))).thenReturn(51L);

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(
            ValidationResult.invalid(TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT));
  }

  @Test
  public void shouldRejectTransactionWhenTransactionHasChainIdAndValidatorDoesNot() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.empty());
    assertThat(
            validator.validate(
                basicTransaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(
            ValidationResult.invalid(
                TransactionInvalidReason.REPLAY_PROTECTED_SIGNATURES_NOT_SUPPORTED));
  }

  @Test
  public void shouldRejectTransactionWhenTransactionHasIncorrectChainId() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            false,
            Optional.of(BigInteger.valueOf(2)));
    assertThat(
            validator.validate(
                basicTransaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.WRONG_CHAIN_ID));
  }

  @ParameterizedTest
  @CsvSource({
    "18446744073709551615, 1, WRONG_CHAIN_ID",
    "18446744073709551616, 1, INVALID_SIGNATURE",
    "18446744073709551617, 1, INVALID_SIGNATURE",
    "18446744073709551616, 18446744073709551616, INVALID_SIGNATURE"
  })
  public void shouldRejectLegacyTransactionWithChainIdWiderThan64BitsAsInvalidSignature(
      final BigInteger transactionChainId,
      final BigInteger networkChainId,
      final TransactionInvalidReason expectedReason) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(networkChainId));
    final Transaction transaction =
        new TransactionTestFixture()
            .chainId(Optional.of(transactionChainId))
            .createTransaction(senderKeys);

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(expectedReason));
  }

  @Test
  public void shouldRejectTransactionWithUnrecoverableSignature() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));
    // r = 5 is a valid scalar but not the x-coordinate of any curve point
    final Transaction transaction =
        Transaction.builder()
            .copiedFrom(basicTransaction)
            .sender(null)
            .signature(
                SIGNATURE_ALGORITHM.createSignature(
                    BigInteger.valueOf(5), BigInteger.ONE, (byte) 0))
            .build();

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.INVALID_SIGNATURE));
  }

  @Test
  public void shouldRejectTransactionWhenSenderAccountDoesNotExist() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));
    assertThat(validator.validateForSender(basicTransaction, null, processingBlockParams))
        .isEqualTo(
            ValidationResult.invalid(TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE));
  }

  @Test
  public void shouldRejectTransactionWhenTransactionNonceBelowAccountNonce() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Account account = accountWithNonce(basicTransaction.getNonce() + 1);
    assertThat(validator.validateForSender(basicTransaction, account, processingBlockParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW));
  }

  @Test
  public void
      shouldRejectTransactionWhenTransactionNonceAboveAccountNonceAndFutureNonceIsNotAllowed() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Account account = accountWithNonce(basicTransaction.getNonce() - 1);
    assertThat(validator.validateForSender(basicTransaction, account, processingBlockParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_HIGH));
  }

  @Test
  public void
      shouldAcceptTransactionWhenTransactionNonceAboveAccountNonceAndFutureNonceIsAllowed() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Account account = accountWithNonce(basicTransaction.getNonce() - 1);
    assertThat(validator.validateForSender(basicTransaction, account, transactionPoolParams))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldAcceptTransactionNonceBelowAccountNonceInNonStrictBlockSimulation() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Account account = accountWithNonce(basicTransaction.getNonce() + 1);
    assertThat(
            validator.validateForSender(
                basicTransaction, account, TransactionValidationParams.blockSimulatorNonStrict()))
        .isEqualTo(ValidationResult.valid());
    assertThat(
            validator.validateForSender(
                basicTransaction, account, TransactionValidationParams.blockSimulatorStrict()))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_LOW));
  }

  @Test
  public void shouldRejectTransactionWhenNonceExceedsMaximumAllowedNonce() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Transaction transaction =
        new TransactionTestFixture().nonce(11).createTransaction(senderKeys);
    final Account account = accountWithNonce(5);

    assertThat(validator.validateForSender(transaction, account, processingBlockParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_TOO_HIGH));
  }

  @Test
  public void shouldRejectTransactionWithMaxNonceWhenFutureNonceNotAllowed() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Transaction transaction =
        new TransactionTestFixture()
            .nonce(Account.MAX_NONCE)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);

    assertThat(
            validator.validate(
                transaction, Optional.empty(), Optional.empty(), processingBlockParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_OVERFLOW));
  }

  @Test
  public void shouldAcceptTransactionWithMaxNonceWhenFutureNonceIsAllowed() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final Transaction transaction =
        new TransactionTestFixture()
            .nonce(Account.MAX_NONCE)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);

    assertThat(
            validator.validate(
                transaction,
                Optional.empty(),
                Optional.empty(),
                TransactionValidationParams.transactionSimulatorAllowFutureNonce()))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void transactionWithNullSenderCanBeValidIfGasPriceAndValueIsZero() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    final TransactionTestFixture builder = new TransactionTestFixture();
    final KeyPair senderKeyPair = SIGNATURE_ALGORITHM.generateKeyPair();
    final Address arbitrarySender = Address.fromHexString("1");
    builder.gasPrice(Wei.ZERO).nonce(0).sender(arbitrarySender).value(Wei.ZERO);

    assertThat(
            validator.validateForSender(
                builder.createTransaction(senderKeyPair), null, processingBlockParams))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldRejectTransactionIfAccountIsNotEOA() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.empty());

    Account invalidEOA =
        when(account(basicTransaction.getUpfrontCost(0L), basicTransaction.getNonce())
                .getCodeHash())
            .thenReturn(Hash.fromHexStringLenient("0xdeadbeef"))
            .getMock();

    assertThat(validator.validateForSender(basicTransaction, invalidEOA, processingBlockParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.TX_SENDER_NOT_AUTHORIZED));
  }

  @ParameterizedTest
  @MethodSource("senderCodeValidationCases")
  public void shouldValidateSenderCodeAccordingToFork(
      final boolean supportsCodeDelegation,
      final Bytes code,
      final ValidationResult<TransactionInvalidReason> expectedResult) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.legacy(),
            false,
            Optional.of(BigInteger.ONE),
            supportsCodeDelegation
                ? Set.of(TransactionType.FRONTIER, TransactionType.DELEGATE_CODE)
                : Set.of(TransactionType.FRONTIER),
            Integer.MAX_VALUE);
    final Account sender = accountWithCode(code);

    assertThat(validator.validateForSender(basicTransaction, sender, processingBlockParams))
        .isEqualTo(expectedResult);
    assertThat(validator.validateForSender(basicTransaction, sender, transactionPoolParams))
        .isEqualTo(expectedResult);
  }

  static Stream<Arguments> senderCodeValidationCases() {
    final Bytes delegation =
        Bytes.concatenate(CODE_DELEGATION_PREFIX, Address.fromHexString("0x1234").getBytes());
    final Bytes ecdsaDisabledDelegation =
        Bytes.concatenate(
            ECDSA_DISABLED_CODE_DELEGATION_PREFIX, Address.fromHexString("0x1234").getBytes());
    final Bytes contractCode = Bytes.fromHexString("0x60006000f3");
    final ValidationResult<TransactionInvalidReason> valid = ValidationResult.valid();
    final ValidationResult<TransactionInvalidReason> invalid =
        ValidationResult.invalid(TX_SENDER_NOT_AUTHORIZED);

    return Stream.of(
        Arguments.of(false, Bytes.EMPTY, valid),
        Arguments.of(true, Bytes.EMPTY, valid),
        Arguments.of(false, delegation, invalid),
        Arguments.of(true, delegation, valid),
        // EIP-7851: the key of an ECDSA-disabled delegation signs no transaction.
        Arguments.of(false, ecdsaDisabledDelegation, invalid),
        Arguments.of(true, ecdsaDisabledDelegation, invalid),
        Arguments.of(false, contractCode, invalid),
        Arguments.of(true, contractCode, invalid));
  }

  @ParameterizedTest
  @ValueSource(strings = {"0x60006000f3", "0xef01000000000000000000000000000000000000001234"})
  public void shouldAllowSenderWithCodeWhenSimulatingBeforePrague(final String code) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.of(BigInteger.ONE));

    assertThat(
            validator.validateForSender(
                basicTransaction,
                accountWithCode(Bytes.fromHexString(code)),
                transactionSimulatorParams))
        .isEqualTo(ValidationResult.valid());
  }

  private Account accountWithCode(final Bytes code) {
    final Account account = accountWithNonce(basicTransaction.getNonce());
    when(account.getCode()).thenReturn(code);
    when(account.getCodeHash()).thenReturn(Hash.hash(code));
    return account;
  }

  static List<Arguments> transactionWithMaxFeeTimesGasLimitGreaterThanBalanceArguments =
      List.of(
          Arguments.of(
              transactionSimulationParams,
              ValidationResult.invalid(UPFRONT_GAS_COST_EXCEEDS_BALANCE)),
          Arguments.of(transactionPoolParams, ValidationResult.valid()));

  @ParameterizedTest
  @FieldSource("transactionWithMaxFeeTimesGasLimitGreaterThanBalanceArguments")
  public void transactionWithMaxFeeTimesGasLimitGreaterThanBalance(
      final TransactionValidationParams txValidationParams,
      final ValidationResult<TransactionInvalidReason> validationResult) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator, GasLimitCalculator.constant(), false, Optional.empty());

    assertThat(
            validator.validateForSender(
                Transaction.builder()
                    .type(TransactionType.EIP1559)
                    .nonce(0)
                    .maxPriorityFeePerGas(Wei.of(5))
                    .maxFeePerGas(Wei.of(7))
                    .gasLimit(15)
                    .to(Address.ZERO)
                    .value(Wei.of(0))
                    .payload(Bytes.EMPTY)
                    .chainId(BigInteger.ONE)
                    .signAndBuild(new SECP256K1().generateKeyPair()),
                account(Wei.of(100), 0),
                txValidationParams))
        .isEqualTo(validationResult);
  }

  @ParameterizedTest
  // a base fee of 5 is also above the fee cap: the tip above the cap is reported first
  @ValueSource(longs = {1, 5})
  public void shouldRejectTransactionWithMaxPriorityFeeGreaterThanMaxFee(final long baseFee) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(
                new TransactionType[] {
                  TransactionType.FRONTIER, TransactionType.ACCESS_LIST, TransactionType.EIP1559
                }),
            Integer.MAX_VALUE);

    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(7))
            .maxFeePerGas(Wei.of(4))
            .gasLimit(15)
            .to(Address.ZERO)
            .value(Wei.of(0))
            .payload(Bytes.EMPTY)
            .chainId(BigInteger.ONE)
            .signAndBuild(new SECP256K1().generateKeyPair());

    final ValidationResult<TransactionInvalidReason> validationResult =
        validator.validate(
            transaction,
            Optional.of(Wei.of(baseFee)),
            Optional.empty(),
            transactionProcessingParams);
    assertThat(validationResult)
        .isEqualTo(ValidationResult.invalid(MAX_PRIORITY_FEE_PER_GAS_EXCEEDS_MAX_FEE_PER_GAS));
    assertThat(validationResult.getErrorMessage())
        .isEqualTo("max priority fee per gas cannot be greater than max fee per gas");
  }

  @Test
  public void shouldRejectCodeDelegationTransactionWithEmptyDelegationList() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.DELEGATE_CODE),
            Integer.MAX_VALUE);
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.DELEGATE_CODE)
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(1))
            .maxFeePerGas(Wei.of(2))
            .gasLimit(21_000)
            .to(Address.ZERO)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .chainId(BigInteger.ONE)
            .codeDelegations(List.of())
            .signAndBuild(senderKeys);

    final ValidationResult<TransactionInvalidReason> validationResult =
        validator.validate(
            transaction, Optional.of(Wei.ONE), Optional.empty(), transactionPoolParams);

    assertThat(validationResult.isValid()).isFalse();
    assertThat(validationResult.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.EMPTY_CODE_DELEGATION);
    assertThat(validationResult.getErrorMessage())
        .isEqualTo(
            "transaction code delegation transactions must have a non-empty code delegation list");
  }

  @Test
  public void shouldRejectCodeDelegationTransactionWhenAuthorizationChainIdIsOutOfRange() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.DELEGATE_CODE),
            Integer.MAX_VALUE);
    final BigInteger twoPow256 = BigInteger.TWO.pow(256);
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.DELEGATE_CODE)
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(1))
            .maxFeePerGas(Wei.of(2))
            .gasLimit(21_000)
            .to(Address.ZERO)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .chainId(BigInteger.ONE)
            .codeDelegations(
                List.of(
                    new org.hyperledger.besu.ethereum.core.CodeDelegation(
                        twoPow256,
                        Address.ZERO,
                        0L,
                        SIGNATURE_ALGORITHM.createCodeDelegationSignature(
                            BigInteger.ONE, BigInteger.ONE, (byte) 0))))
            .signAndBuild(senderKeys);

    final ValidationResult<TransactionInvalidReason> validationResult =
        validator.validate(
            transaction, Optional.of(Wei.ONE), Optional.empty(), transactionPoolParams);

    assertThat(validationResult.isValid()).isFalse();
    assertThat(validationResult.getInvalidReason()).isEqualTo(INVALID_TRANSACTION_FORMAT);
    assertThat(validationResult.getErrorMessage())
        .isEqualTo("Invalid 'chainId' value, should be < 2^256 but got " + twoPow256);
  }

  @Test
  public void shouldRejectTransactionWithMaxBlobPriorityFeeSmallerThanBlobBaseFee() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.cancunDefault(0L, Optional.empty()),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(
                new TransactionType[] {
                  TransactionType.FRONTIER,
                  TransactionType.ACCESS_LIST,
                  TransactionType.EIP1559,
                  TransactionType.BLOB
                }),
            Integer.MAX_VALUE);

    BlobTestFixture blobTestFixture = new BlobTestFixture();
    BlobsWithCommitments bwc = blobTestFixture.createBlobsWithCommitments(1);

    final Transaction transaction =
        new TransactionTestFixture()
            .to(Optional.of(Address.fromHexString("0xDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEF")))
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.ONE))
            .maxFeePerGas(Optional.of(Wei.of(15)))
            .maxFeePerBlobGas(Optional.of(Wei.of(7)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .blobsWithCommitments(Optional.of(bwc))
            .versionedHashes(Optional.of(bwc.getVersionedHashes()))
            .createTransaction(senderKeys);

    final ValidationResult<TransactionInvalidReason> validationResult =
        validator.validate(
            transaction,
            Optional.of(Wei.ONE),
            Optional.of(Wei.of(10)),
            transactionProcessingParams);
    assertThat(validationResult)
        .isEqualTo(ValidationResult.invalid(BLOB_GAS_PRICE_BELOW_CURRENT_BLOB_BASE_FEE));
    assertThat(validationResult.getErrorMessage())
        .matches(
            "tx max fee per blob gas less than block blob gas fee: address 0x[0-9a-f]+ blobGasFeeCap: 7 wei, blobBaseFee: 10 wei");
  }

  @Test
  public void shouldAcceptOnlyTransactionsInAcceptedTransactionTypes() {
    final TransactionValidator frontierValidator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.legacy(),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER),
            Integer.MAX_VALUE);

    final TransactionValidator eip1559Validator =
        new MainnetTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            ChainId.of(1),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Set.of(BlobType.KZG_PROOF),
            Integer.MAX_VALUE);

    final Transaction transaction =
        new TransactionTestFixture()
            .type(TransactionType.EIP1559)
            .maxPriorityFeePerGas(Optional.of(Wei.of(3)))
            .maxFeePerGas(Optional.of(Wei.of(6)))
            .gasLimit(21000)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);

    assertThat(
            frontierValidator.validate(
                transaction, Optional.empty(), Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(INVALID_TRANSACTION_FORMAT));

    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(0L);

    assertThat(
            eip1559Validator.validate(
                transaction, Optional.of(Wei.ONE), Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldRejectTransactionIfEIP1559TransactionGasPriceLessBaseFee() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .type(TransactionType.EIP1559)
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(1)))
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    final Optional<Wei> basefee = Optional.of(Wei.of(150000L));
    assertThat(
            validator.validate(transaction, basefee, Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(GAS_PRICE_BELOW_CURRENT_BASE_FEE));
  }

  @Test
  public void shouldAcceptZeroGasPriceTransactionIfBaseFeeIsZero() {
    final Optional<Wei> zeroBaseFee = Optional.of(Wei.ZERO);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L, zeroBaseFee),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .type(TransactionType.EIP1559)
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .maxFeePerGas(Optional.of(Wei.ZERO))
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);

    assertThat(
            validator.validate(
                transaction, zeroBaseFee, Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldAcceptValidEIP1559() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(150000L)))
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    final Optional<Wei> basefee = Optional.of(Wei.of(150000L));
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(50L);

    assertThat(
            validator.validate(transaction, basefee, Optional.empty(), transactionProcessingParams))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldValidate1559TransactionWithPriceLowerThanBaseFeeForTransactionPool() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(1)))
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(50L);

    assertThat(
            validator.validate(
                transaction,
                Optional.of(Wei.ONE),
                Optional.empty(),
                TransactionValidationParams.transactionPool()))
        .isEqualTo(ValidationResult.valid());
  }

  @Test
  public void shouldRejectTooLargeInitcode() {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            0xc000);

    var bigPayload =
        new TransactionTestFixture()
            .payload(Bytes.fromHexString("0x" + "00".repeat(0xc001)))
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    var validationResult =
        validator.validate(
            bigPayload, Optional.empty(), Optional.empty(), transactionProcessingParams);

    assertThat(validationResult.isValid()).isFalse();
    assertThat(validationResult.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INITCODE_TOO_LARGE);
    assertThat(validationResult.getErrorMessage())
        .isEqualTo("Initcode size of 49153 exceeds maximum size of 49152");
  }

  @Test
  public void shouldAcceptInitcodeAtAmsterdamLimit() {
    final int maxInitcodeSize = EvmSpecVersion.AMSTERDAM.getMaxInitcodeSize();
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            maxInitcodeSize);

    var transaction =
        new TransactionTestFixture()
            .payload(Bytes.fromHexString("0x" + "00".repeat(maxInitcodeSize)))
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    var validationResult =
        validator.validate(
            transaction, Optional.empty(), Optional.empty(), transactionProcessingParams);

    assertThat(validationResult.isValid()).isTrue();
  }

  @Test
  public void shouldRejectInitcodeAboveAmsterdamLimit() {
    final int maxInitcodeSize = EvmSpecVersion.AMSTERDAM.getMaxInitcodeSize();
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            maxInitcodeSize);

    var transaction =
        new TransactionTestFixture()
            .payload(Bytes.fromHexString("0x" + "00".repeat(maxInitcodeSize + 1)))
            .chainId(Optional.of(BigInteger.ONE))
            .createTransaction(senderKeys);
    var validationResult =
        validator.validate(
            transaction, Optional.empty(), Optional.empty(), transactionProcessingParams);

    assertThat(validationResult.isValid()).isFalse();
    assertThat(validationResult.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INITCODE_TOO_LARGE);
  }

  @Test
  public void shouldRejectContractCreateWithBlob() {
    /*
    https://github.com/ethereum/EIPs/blob/master/EIPS/eip-4844.md#blob-transaction
    "The field to deviates slightly from the semantics with the exception that it
    MUST NOT be nil and therefore must always represent a 20-byte address.
    This means that blob transactions cannot have the form of a create transaction."
     */
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.cancunDefault(0L, Optional.empty()),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559, TransactionType.BLOB),
            0xc000);

    var blobTx =
        new TransactionTestFixture()
            .to(Optional.empty())
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.ONE))
            .maxFeePerGas(Optional.of(Wei.of(15)))
            .maxFeePerBlobGas(Optional.of(Wei.of(128)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .blobsWithCommitments(
                Optional.of(
                    BlobsWithCommitments.createFromBlobsType0(
                        List.of(new KZGCommitment(Bytes48.ZERO)),
                        List.of(new Blob(Bytes.EMPTY)),
                        List.of(new KZGProof(Bytes48.ZERO)),
                        List.of(VersionedHash.DEFAULT_VERSIONED_HASH))))
            .versionedHashes(Optional.of(List.of(VersionedHash.DEFAULT_VERSIONED_HASH)))
            .createTransaction(senderKeys);
    var validationResult =
        validator.validate(
            blobTx, Optional.empty(), Optional.of(Wei.of(15)), transactionProcessingParams);
    if (!validationResult.isValid()) {
      System.out.println(
          validationResult.getInvalidReason() + " " + validationResult.getErrorMessage());
    }

    assertThat(validationResult.isValid()).isFalse();
    assertThat(validationResult.getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INVALID_TRANSACTION_FORMAT);
  }

  @Test
  public void shouldAcceptTransactionWithAtLeastOneBlob() {
    when(gasCalculator.blobGasCost(anyLong())).thenReturn(2L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.cancunDefault(0L, Optional.empty()),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559, TransactionType.BLOB),
            0xc000);

    BlobTestFixture blobTestFixture = new BlobTestFixture();
    BlobsWithCommitments bwc = blobTestFixture.createBlobsWithCommitments(1);
    var blobTx =
        new TransactionTestFixture()
            .to(Optional.of(Address.fromHexString("0xDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEF")))
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.ONE))
            .maxFeePerGas(Optional.of(Wei.of(15)))
            .maxFeePerBlobGas(Optional.of(Wei.of(128)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .blobsWithCommitments(Optional.of(bwc))
            .versionedHashes(Optional.of(bwc.getVersionedHashes()))
            .createTransaction(senderKeys);
    var validationResult =
        validator.validate(
            blobTx, Optional.empty(), Optional.of(Wei.of(15)), transactionProcessingParams);
    if (!validationResult.isValid()) {
      System.out.println(
          validationResult.getInvalidReason() + " " + validationResult.getErrorMessage());
    }

    assertThat(validationResult.isValid()).isTrue();
  }

  @Test
  public void shouldRejectBlobTransactionWhenUpfrontCostWithBlobGasExceedsUint256() {
    // one blob costs 2^17 blob gas
    when(gasCalculator.blobGasCost(1)).thenReturn(131072L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.cancunDefault(0L, Optional.empty()),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559, TransactionType.BLOB),
            Integer.MAX_VALUE);

    // gas * maxFeePerGas fits in 256 bits, adding the blob gas cost takes it to 2^256 or more,
    // which getUpfrontGasCost would cap at Wei.MAX_WEI, a balance a sender can hold
    final long gasLimit = 21000;
    final Wei maxFeePerGas =
        Wei.of(Wei.MAX_WEI.getAsBigInteger().divide(BigInteger.valueOf(gasLimit)));
    final BlobsWithCommitments bwc = new BlobTestFixture().createBlobsWithCommitments(1);
    final Transaction blobTx =
        new TransactionTestFixture()
            .to(Optional.of(Address.fromHexString("0xDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEF")))
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.ONE))
            .gasLimit(gasLimit)
            .value(Wei.ZERO)
            .maxFeePerGas(Optional.of(maxFeePerGas))
            .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
            .maxFeePerBlobGas(Optional.of(Wei.ONE))
            .blobsWithCommitments(Optional.of(bwc))
            .versionedHashes(Optional.of(bwc.getVersionedHashes()))
            .createTransaction(senderKeys);

    assertThat(
            validator.validate(
                blobTx, Optional.of(Wei.ONE), Optional.of(Wei.ONE), transactionProcessingParams))
        .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.UPFRONT_COST_EXCEEDS_UINT256));
  }

  @ParameterizedTest
  @MethodSource("shouldSupportTransactionGasLimitCap_EIP_7825")
  public void shouldSupportTransactionGasLimitCap_EIP_7825(
      final ValidationParamsVariant validationParamsVariant,
      final long txGasLimit,
      final boolean valid) {
    final var feeMarket = FeeMarket.london(0L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            new OsakaTargetingGasLimitCalculator(
                0L, feeMarket, gasCalculator, 6, 3, OptionalInt.of(6), OptionalInt.empty()),
            feeMarket,
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(150000L)))
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .gasLimit(txGasLimit)
            .createTransaction(senderKeys);
    final Optional<Wei> basefee = Optional.of(Wei.of(150000L));
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(50L);

    final var validationParams =
        switch (validationParamsVariant) {
          case PROCESSING -> processingBlockParams;
          case SIMULATING -> transactionSimulationParams;
        };

    final var validationResult =
        validator.validate(transaction, basefee, Optional.empty(), validationParams);

    if (valid) {
      assertThat(validationResult.isValid()).isTrue();
    } else {
      assertThat(validationResult.isValid()).isFalse();
      assertThat(validationResult.getInvalidReason())
          .isEqualTo(TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT);
      assertThat(validationResult.getErrorMessage())
          .isEqualTo("Transaction gas limit must be at most 16777216");
    }
  }

  @ParameterizedTest
  @MethodSource("shouldSupportTransactionTotalGasLimitCap_EIP_8037")
  public void shouldSupportTransactionTotalGasLimitCap_EIP_8037(
      final ValidationParamsVariant validationParamsVariant,
      final long txGasLimit,
      final boolean valid) {
    final var feeMarket = FeeMarket.london(0L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            new AmsterdamTargetingGasLimitCalculator(
                0L, feeMarket, gasCalculator, 6, 3, OptionalInt.of(6), OptionalInt.empty()),
            feeMarket,
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(150000L)))
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .gasLimit(txGasLimit)
            .createTransaction(senderKeys);
    final Optional<Wei> basefee = Optional.of(Wei.of(150000L));
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(50L);

    final var validationParams =
        switch (validationParamsVariant) {
          case PROCESSING -> processingBlockParams;
          case SIMULATING -> transactionSimulationParams;
        };

    final var validationResult =
        validator.validate(transaction, basefee, Optional.empty(), validationParams);

    if (valid) {
      assertThat(validationResult.isValid()).isTrue();
    } else {
      assertThat(validationResult.isValid()).isFalse();
      assertThat(validationResult.getInvalidReason())
          .isEqualTo(TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT);
      assertThat(validationResult.getErrorMessage())
          .isEqualTo("Transaction gas limit must be at most 4294967295");
    }
  }

  @Test
  public void shouldCapIntrinsicGasInStrictButNotInNonStrictBlockSimulation_EIP_8037() {
    final var feeMarket = FeeMarket.london(0L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            new AmsterdamTargetingGasLimitCalculator(
                0L, feeMarket, gasCalculator, 6, 3, OptionalInt.of(6), OptionalInt.empty()),
            feeMarket,
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRONTIER, TransactionType.EIP1559),
            Integer.MAX_VALUE);
    final Transaction transaction =
        new TransactionTestFixture()
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .maxFeePerGas(Optional.of(Wei.of(150000L)))
            .type(TransactionType.EIP1559)
            .chainId(Optional.of(BigInteger.ONE))
            .gasLimit(30_000_000L)
            .createTransaction(senderKeys);
    final Optional<Wei> basefee = Optional.of(Wei.of(150000L));
    when(gasCalculator.transactionIntrinsicGasCost(any(), anyLong())).thenReturn(16_777_217L);

    assertThat(
            validator
                .validate(
                    transaction,
                    basefee,
                    Optional.empty(),
                    TransactionValidationParams.blockSimulatorStrict())
                .getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT);
    assertThat(
            validator.validate(
                transaction,
                basefee,
                Optional.empty(),
                TransactionValidationParams.blockSimulatorNonStrict()))
        .isEqualTo(ValidationResult.valid());
  }

  private enum ValidationParamsVariant {
    PROCESSING,
    SIMULATING
  }

  private static Stream<Arguments> shouldSupportTransactionGasLimitCap_EIP_7825() {
    return Stream.of(
        Arguments.of(ValidationParamsVariant.PROCESSING, 16_777_216L, true),
        Arguments.of(ValidationParamsVariant.PROCESSING, 16_777_217L, false),
        // Long.MIN_VALUE == 2^63 in unsigned representation; signed '>' comparison would treat
        // it as negative and incorrectly pass the cap check — must be rejected unsigned
        Arguments.of(ValidationParamsVariant.PROCESSING, Long.MIN_VALUE, false),
        Arguments.of(ValidationParamsVariant.SIMULATING, 16_777_216L, true),
        Arguments.of(ValidationParamsVariant.SIMULATING, 16_777_217L, true));
  }

  private static Stream<Arguments> shouldSupportTransactionTotalGasLimitCap_EIP_8037() {
    return Stream.of(
        // above the EIP-7825 cap, which bounds only execution gas in Amsterdam
        Arguments.of(ValidationParamsVariant.PROCESSING, 16_777_217L, true),
        Arguments.of(ValidationParamsVariant.PROCESSING, 4_294_967_295L, true),
        Arguments.of(ValidationParamsVariant.PROCESSING, 4_294_967_296L, false),
        Arguments.of(ValidationParamsVariant.PROCESSING, Long.MIN_VALUE, false),
        Arguments.of(ValidationParamsVariant.SIMULATING, 4_294_967_296L, true));
  }

  /**
   * EIP-8141 bounds the running total of frame gas at 2^64, which is more than a signed long can
   * express, so the validator accumulates it as unsigned. A total of 2^63 is valid even though it
   * overflows a signed long; 2^64 is not. No fixture covers this range -- such a transaction is
   * always rejected later by the EIP-7825 gas cap -- so the boundary is only checked here.
   */
  @ParameterizedTest
  @MethodSource("frameGasLimits")
  void shouldBoundTotalFrameGasAtTwoToThe64(final List<Frame> frames, final boolean withinBound) {
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            GasLimitCalculator.constant(),
            FeeMarket.london(0L),
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRAME),
            Integer.MAX_VALUE);

    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(0)
            .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
            .frames(frames)
            .maxPriorityFeePerGas(Wei.ZERO)
            .maxFee(Wei.ZERO)
            .build();

    final ValidationResult<TransactionInvalidReason> result =
        validator.validate(transaction, Optional.empty(), Optional.empty(), processingBlockParams);
    // getErrorMessage throws when the result is valid, which is itself a pass for the bound.
    final String error = result.isValid() ? "" : result.getErrorMessage();

    if (withinBound) {
      // Within the bound the accumulation must not be what rejects it; later rules, the EIP-7825
      // cap among them, are another test's business.
      assertThat(error).doesNotContain("total frame gas exceeds");
    } else {
      assertThat(error).contains("total frame gas exceeds 2^64-1");
    }
  }

  private static Stream<Arguments> frameGasLimits() {
    final long twoToThe62 = 1L << 62;
    return Stream.of(
        // 2^63 exactly: overflows a signed long, but the EIP allows it.
        Arguments.of(List.of(frame(twoToThe62, twoToThe62)), true),
        // 2^64-2, the largest total a single frame can declare.
        Arguments.of(List.of(frame(Long.MAX_VALUE, Long.MAX_VALUE)), true),
        // 2^64 exactly: one above the bound, and only reachable across frames.
        Arguments.of(List.of(frame(Long.MAX_VALUE, Long.MAX_VALUE), frame(2L, 0L)), false));
  }

  private static Frame frame(final long executionGasLimit, final long stateGasLimit) {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        executionGasLimit,
        stateGasLimit,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  /** EIP-8141 defines frame modes 0 to 3; every other mode makes the frames invalid. */
  @ParameterizedTest(name = "mode {0}")
  @ValueSource(ints = {4, 255})
  void shouldRejectUndefinedFrameModes(final int mode) {
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(0)
            .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
            .frames(
                List.of(
                    modeFrame(Frame.MODE_VERIFY, Frame.APPROVE_SCOPE_MASK, Wei.ZERO),
                    modeFrame(mode, 0, Wei.ZERO)))
            .maxPriorityFeePerGas(Wei.ZERO)
            .maxFee(Wei.ZERO)
            .build();

    final ValidationResult<TransactionInvalidReason> result =
        frameValidator()
            .validate(transaction, Optional.empty(), Optional.empty(), processingBlockParams);

    assertThat(result.getInvalidReason()).isEqualTo(TransactionInvalidReason.INVALID_FRAMES);
    assertThat(result.getErrorMessage()).isEqualTo("unknown frame mode " + mode);
  }

  private static Frame modeFrame(final int mode, final int flags, final Wei value) {
    return new Frame(mode, flags, Optional.empty(), 50_000L, 0L, value, Bytes.EMPTY);
  }

  /**
   * EIP-8141 statically requires {@code tx.nonce < 2**64 - 1}, so a frame transaction at 2^64-1
   * overflows and one at 2^64-2 is valid.
   */
  @ParameterizedTest(name = "nonce {0}")
  @ValueSource(longs = {Account.MAX_NONCE, Account.MAX_NONCE - 1})
  void shouldRejectAFrameTransactionNonceOf2To64Minus1(final long nonce) {
    final Transaction transaction =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(nonce)
            .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
            .frames(List.of(frame(50_000L, 0L)))
            .maxPriorityFeePerGas(Wei.ZERO)
            .maxFee(Wei.ZERO)
            .build();

    final ValidationResult<TransactionInvalidReason> result =
        frameValidator()
            .validate(transaction, Optional.empty(), Optional.empty(), processingBlockParams);

    if (nonce == Account.MAX_NONCE) {
      assertThat(result)
          .isEqualTo(ValidationResult.invalid(TransactionInvalidReason.NONCE_OVERFLOW));
    } else {
      assertThat(result).isEqualTo(ValidationResult.valid());
    }
  }

  /**
   * EIP-8141 caps max(intrinsic + total execution gas, calldata floor) of a frame transaction at
   * the EIP-7825 limit, whichever of the two binds.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("frameGasCapVectors")
  void shouldCapTheFrameTransactionExecutionBound(
      final String name, final Transaction transaction, final boolean withinCap) {
    final var feeMarket = FeeMarket.london(0L);
    final TransactionValidator validator =
        createTransactionValidator(
            gasCalculator,
            new AmsterdamTargetingGasLimitCalculator(
                0L, feeMarket, gasCalculator, 6, 3, OptionalInt.of(6), OptionalInt.empty()),
            feeMarket,
            false,
            Optional.of(BigInteger.ONE),
            Set.of(TransactionType.FRAME),
            Integer.MAX_VALUE);

    final ValidationResult<TransactionInvalidReason> result =
        validator.validate(
            transaction, Optional.of(Wei.of(7)), Optional.empty(), processingBlockParams);

    if (withinCap) {
      assertThat(result).isEqualTo(ValidationResult.valid());
    } else {
      assertThat(result.getInvalidReason())
          .isEqualTo(TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT);
      assertThat(result.getErrorMessage())
          .isEqualTo("Transaction gas limit must be at most " + FrameGasCapVectors.CAP);
    }
  }

  private static Stream<Arguments> frameGasCapVectors() {
    return Stream.of(
        Arguments.of("at_cap-standard", FrameGasCapVectors.atCapStandard(), true),
        Arguments.of("above_cap-standard", FrameGasCapVectors.aboveCapStandard(), false),
        Arguments.of("at_cap-floor", FrameGasCapVectors.atCapFloor(), true),
        Arguments.of("above_cap-floor", FrameGasCapVectors.aboveCapFloor(), false));
  }

  /**
   * EIP-8141: max_fee must cover max_gas at the base fee plus the blob gas at the blob base fee. A
   * shortfall reuses the base fee message, because the exception mappings match its prefix for
   * {@code INSUFFICIENT_MAX_FEE_PER_GAS}.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("frameFeeBudgets")
  void shouldRequireTheFrameFeeBudgetToCoverTheBaseFees(
      final String name, final int blobCount, final long belowRequired) {
    when(gasCalculator.blobGasCost(anyLong()))
        .thenAnswer(invocation -> invocation.getArgument(0, Long.class) * 131_072L);
    final Wei baseFee = Wei.of(7);
    final Wei blobBaseFee = Wei.of(3);
    final Transaction unpriced = frameTransaction(Wei.ZERO, Wei.ZERO, blobCount);
    final Wei requiredMaxFee =
        baseFee.multiply(unpriced.getGasLimit()).add(blobBaseFee.multiply(blobCount * 131_072L));
    final Transaction transaction =
        frameTransaction(requiredMaxFee.subtract(belowRequired), Wei.ONE, blobCount);

    final ValidationResult<TransactionInvalidReason> result =
        frameValidator()
            .validate(
                transaction, Optional.of(baseFee), Optional.of(blobBaseFee), processingBlockParams);

    if (belowRequired == 0) {
      assertThat(result).isEqualTo(ValidationResult.valid());
    } else {
      assertThat(result.getInvalidReason()).isEqualTo(GAS_PRICE_BELOW_CURRENT_BASE_FEE);
      assertThat(result.getErrorMessage())
          .isEqualTo(
              "gasPrice is less than the current BaseFee: max fee %s below the required %s",
              requiredMaxFee.subtract(belowRequired).toDecimalString(),
              requiredMaxFee.toDecimalString());
    }
  }

  private static Stream<Arguments> frameFeeBudgets() {
    return Stream.of(
        Arguments.of("exact, no blobs", 0, 0L),
        Arguments.of("one below, no blobs", 0, 1L),
        Arguments.of("exact, one blob", 1, 0L),
        Arguments.of("one below, one blob", 1, 1L));
  }

  /**
   * EIP-8141 drops the per-gas rules for frame transactions: a tip above the budget is capped
   * rather than rejected, a zero budget passes when there is no base fee, and the simulator's
   * relaxed parameters skip the budget check.
   */
  @Test
  void shouldNotApplyPerGasFeeRulesToFrameTransactions() {
    final Transaction maxTip = frameTransaction(Wei.fromEth(1), Wei.MAX_WEI, 0);
    final Transaction zeroBudget = frameTransaction(Wei.ZERO, Wei.ZERO, 0);

    assertThat(
            frameValidator()
                .validate(maxTip, Optional.of(Wei.of(7)), Optional.empty(), processingBlockParams))
        .isEqualTo(ValidationResult.valid());
    assertThat(
            frameValidator()
                .validate(zeroBudget, Optional.empty(), Optional.empty(), processingBlockParams))
        .isEqualTo(ValidationResult.valid());
    assertThat(
            frameValidator()
                .validate(
                    zeroBudget,
                    Optional.of(Wei.of(7)),
                    Optional.empty(),
                    TransactionValidationParams
                        .transactionSimulatorAllowUnderpricedAndFutureNonce()))
        .isEqualTo(ValidationResult.valid());
  }

  /**
   * EIP-8141: a frame transaction invalid in two ways reports the failure the reference
   * implementation checks first. It types the frame modes, flags and signature schemes, so it
   * rejects an undefined one while decoding, before the chain id. It then checks the nonce
   * overflow, the blobs, the frame count, the proof count, the frames and, last, the fee budget.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("frameTransactionsWithTwoFaults")
  void shouldReportTheFirstFrameFaultInTheReferenceOrder(
      final String name,
      final Transaction transaction,
      final TransactionInvalidReason expectedReason,
      final String expectedError) {
    when(gasCalculator.blobGasCost(anyLong()))
        .thenAnswer(invocation -> invocation.getArgument(0, Long.class) * 131_072L);

    final ValidationResult<TransactionInvalidReason> result =
        frameValidator()
            .validate(
                transaction, Optional.of(Wei.of(7)), Optional.of(Wei.ONE), processingBlockParams);

    assertThat(result.getInvalidReason()).isEqualTo(expectedReason);
    assertThat(result.getErrorMessage()).isEqualTo(expectedError);
  }

  private static Stream<Arguments> frameTransactionsWithTwoFaults() {
    final Frame verify = frame(50_000L, 0L);
    final Frame verifyWithValue =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.empty(),
            50_000L,
            0L,
            Wei.ONE,
            Bytes.EMPTY);
    final Frame zeroKeyProof =
        proofFrame(
            0,
            0L,
            ProofFrames.proofData(Bytes32.ZERO, Bytes32.ZERO, ProofFrames.SECP256K1_PROOF_SIZE));
    final List<Frame> tooManyFrames = new ArrayList<>(List.of(zeroKeyProof));
    tooManyFrames.addAll(Collections.nCopies(64, verify));
    final String zeroKey = "proof frame 0 has a zero key";
    final Bytes claim =
        ProofFrames.proofData(
            Bytes32.leftPad(Bytes.of(1)), Bytes32.ZERO, ProofFrames.SECP256K1_PROOF_SIZE);
    return Stream.of(
        Arguments.of(
            "undefined frame mode before the nonce overflow",
            faultyFrameTransaction(Account.MAX_NONCE, List.of(modeFrame(4, 0, Wei.ZERO)), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "unknown frame mode 4"),
        Arguments.of(
            "undefined frame flags before the chain id",
            Transaction.builder()
                .type(TransactionType.FRAME)
                .chainId(BigInteger.TWO)
                .nonce(0)
                .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
                .frames(List.of(modeFrame(Frame.MODE_VERIFY, 8, Wei.ZERO)))
                .maxPriorityFeePerGas(Wei.ZERO)
                .maxFee(Wei.ZERO)
                .versionedHashes(List.of())
                .build(),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame flags 8 not valid in mode 1"),
        Arguments.of(
            "approval scope on a proof frame",
            faultyFrameTransaction(
                0, List.of(proofFrame(Frame.FLAG_APPROVE_PAYMENT, 0L, claim)), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame flags 1 not valid in mode 3"),
        Arguments.of(
            "the removed proof read flag",
            faultyFrameTransaction(0, List.of(proofFrame(0x10, 0L, claim)), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame flags 16 not valid in mode 3"),
        Arguments.of(
            "nonce overflow before the blobs",
            faultyFrameTransaction(Account.MAX_NONCE, List.of(verify), 7),
            TransactionInvalidReason.NONCE_OVERFLOW,
            "Nonce must be less than 2^64-1"),
        Arguments.of(
            "blobs before the frame count",
            faultyFrameTransaction(0, tooManyFrames, 7),
            TransactionInvalidReason.TOTAL_BLOB_GAS_TOO_HIGH,
            "Blob transaction has too many blobs: 7"),
        Arguments.of(
            "frame count before the proof frames",
            faultyFrameTransaction(0, tooManyFrames, 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame count must be between 1 and 64"),
        Arguments.of(
            "frame count before the proof count",
            faultyFrameTransaction(0, tooManyFrames, List.of(), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame count must be between 1 and 64"),
        Arguments.of(
            "proof count before the frames",
            faultyFrameTransaction(0, List.of(verifyWithValue), List.of(Bytes.EMPTY), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "proof count 1 does not match proof frame count 0"),
        Arguments.of(
            "the frames in order",
            faultyFrameTransaction(0, List.of(zeroKeyProof, verifyWithValue), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            zeroKey),
        Arguments.of(
            "proof frames before the fee budget",
            faultyFrameTransaction(0, List.of(zeroKeyProof, verify), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            zeroKey),
        Arguments.of(
            "a proof frame after another frame",
            faultyFrameTransaction(0, List.of(verify, proofFrame(0, 0L, claim)), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "proof frame 1 does not lead the frames"),
        Arguments.of(
            "a proof frame with a state gas limit",
            faultyFrameTransaction(0, List.of(proofFrame(0, 1L, claim), verify), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "proof frame 0 has a state gas limit"),
        Arguments.of(
            "a proof frame with a flag set",
            faultyFrameTransaction(0, List.of(proofFrame(0x8, 0L, claim), verify), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame flags 8 not valid in mode 3"),
        Arguments.of(
            "frames before the fee budget",
            faultyFrameTransaction(0, List.of(verifyWithValue), 0),
            TransactionInvalidReason.INVALID_FRAMES,
            "frame 0 carries value outside SENDER mode"));
  }

  private static Frame proofFrame(final int flags, final long stateGasLimit, final Bytes data) {
    return new Frame(
        Frame.MODE_PROOF,
        flags,
        Optional.of(Address.SECP256K1_VERIFIER),
        3_100L,
        stateGasLimit,
        Wei.ZERO,
        data);
  }

  /**
   * A frame transaction with a zero fee budget, which any base fee leaves short, and zero proofs of
   * the declared lengths.
   */
  private static Transaction faultyFrameTransaction(
      final long nonce, final List<Frame> frames, final int blobCount) {
    return faultyFrameTransaction(nonce, frames, ProofFrames.placeholderProofs(frames), blobCount);
  }

  /** A frame transaction with a zero fee budget, which any base fee leaves short. */
  private static Transaction faultyFrameTransaction(
      final long nonce, final List<Frame> frames, final List<Bytes> proofs, final int blobCount) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(nonce)
        .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
        .frames(frames)
        .proofs(proofs)
        .maxPriorityFeePerGas(Wei.ZERO)
        .maxFee(Wei.ZERO)
        .versionedHashes(versionedHashes(blobCount))
        .build();
  }

  private static List<VersionedHash> versionedHashes(final int blobCount) {
    return Stream.generate(
            () ->
                new VersionedHash(
                    Bytes32.wrap(Bytes.concatenate(Bytes.of(1), Bytes.repeat((byte) 5, 31)))))
        .limit(blobCount)
        .toList();
  }

  /** The claim, key 1 and msg 3, and the proof that the reference {@code test_ssz_form} uses. */
  private static final Bytes SSZ_FORM_CLAIM =
      Bytes.concatenate(Bytes32.leftPad(Bytes.of(1)), Bytes32.leftPad(Bytes.of(3)));

  private static final Bytes SSZ_FORM_PROOF = Bytes.fromHexString("0x0001");

  private static final Bytes SSZ_FORM_PROOF_LENGTH = Bytes.ofUnsignedInt(SSZ_FORM_PROOF.size());

  /**
   * EIP-8141 binds each proof to the proof frame at its index: proof frames lead the frames, and
   * each declares the length of its proof. The target may be any non-zero address, and the proof
   * any bytes of the declared length. The shapes follow the reference {@code test_ssz_form}.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("framesWithBoundProofs")
  void shouldAcceptProofsBoundToTheirProofFrames(
      final String name, final List<Frame> frames, final List<Bytes> proofs) {
    assertThat(validateWithoutBaseFee(frames, proofs)).isEqualTo(ValidationResult.valid());
  }

  private static Stream<Arguments> framesWithBoundProofs() {
    final Frame bound = sszFormProofFrame(Address.SECP256K1_VERIFIER, Wei.ZERO);
    final Frame verify = frame(50_000L, 0L);
    return Stream.of(
        Arguments.of("one proof frame", List.of(bound, verify), List.of(SSZ_FORM_PROOF)),
        Arguments.of(
            "two proof frames",
            List.of(bound, bound, verify),
            List.of(SSZ_FORM_PROOF, Bytes.fromHexString("0x0002"))),
        Arguments.of(
            "a target other than a verifier",
            List.of(sszFormProofFrame(Address.fromHexString("0x81a1"), Wei.ZERO), verify),
            List.of(SSZ_FORM_PROOF)),
        Arguments.of(
            "an empty proof",
            List.of(
                proofFrame(0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, Bytes.ofUnsignedInt(0))),
                verify),
            List.of(Bytes.EMPTY)));
  }

  /**
   * EIP-8141 rejects a frame transaction whose proofs do not match its proof frames in number or
   * length, or whose proof frame carries value, follows a non-proof frame, has no target, or has a
   * data length other than 68 or a zero key. The cases follow the reference {@code test_ssz_form},
   * plus the zero key and a declared length above 2^31.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("framesWithUnboundProofs")
  void shouldRejectProofsNotBoundToTheirProofFrames(
      final String name,
      final List<Frame> frames,
      final List<Bytes> proofs,
      final String expectedError) {
    final ValidationResult<TransactionInvalidReason> result =
        validateWithoutBaseFee(frames, proofs);

    assertThat(result.getInvalidReason()).isEqualTo(TransactionInvalidReason.INVALID_FRAMES);
    assertThat(result.getErrorMessage()).isEqualTo(expectedError);
  }

  private static Stream<Arguments> framesWithUnboundProofs() {
    final Frame bound = sszFormProofFrame(Address.SECP256K1_VERIFIER, Wei.ZERO);
    final Frame verify = frame(50_000L, 0L);
    final List<Frame> twoProofFrames = List.of(bound, bound, verify);
    final List<Bytes> oneProof = List.of(SSZ_FORM_PROOF);
    return Stream.of(
        Arguments.of(
            "fewer proofs than proof frames",
            twoProofFrames,
            oneProof,
            "proof count 1 does not match proof frame count 2"),
        Arguments.of(
            "more proofs than proof frames",
            twoProofFrames,
            List.of(SSZ_FORM_PROOF, SSZ_FORM_PROOF, SSZ_FORM_PROOF),
            "proof count 3 does not match proof frame count 2"),
        Arguments.of(
            "value on a proof frame",
            List.of(sszFormProofFrame(Address.SECP256K1_VERIFIER, Wei.ONE), verify),
            oneProof,
            "frame 0 carries value outside SENDER mode"),
        Arguments.of(
            "a proof frame after a non-proof frame",
            List.of(bound, verify, bound, modeFrame(Frame.MODE_SENDER, 0, Wei.ZERO)),
            List.of(SSZ_FORM_PROOF, SSZ_FORM_PROOF),
            "proof frame 2 does not lead the frames"),
        Arguments.of(
            "the zero address as target",
            List.of(sszFormProofFrame(Address.ZERO, Wei.ZERO), verify),
            oneProof,
            "proof frame 0 has no target"),
        Arguments.of(
            "a claim without a proof length",
            List.of(proofFrame(0, 0L, SSZ_FORM_CLAIM), verify),
            oneProof,
            "proof frame 0 data length 64 is not 68"),
        Arguments.of(
            "the proof in the frame data",
            List.of(proofFrame(0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, SSZ_FORM_PROOF)), verify),
            oneProof,
            "proof frame 0 data length 66 is not 68"),
        Arguments.of(
            "a 3-byte proof length",
            List.of(
                proofFrame(
                    0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, SSZ_FORM_PROOF_LENGTH.slice(1))),
                verify),
            oneProof,
            "proof frame 0 data length 67 is not 68"),
        Arguments.of(
            "a byte after the proof length",
            List.of(
                proofFrame(
                    0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, SSZ_FORM_PROOF_LENGTH, Bytes.of(0))),
                verify),
            oneProof,
            "proof frame 0 data length 69 is not 68"),
        Arguments.of(
            "a zero key",
            List.of(
                proofFrame(
                    0,
                    0L,
                    Bytes.concatenate(
                        Bytes32.ZERO, SSZ_FORM_CLAIM.slice(Bytes32.SIZE), SSZ_FORM_PROOF_LENGTH)),
                verify),
            oneProof,
            "proof frame 0 has a zero key"),
        Arguments.of(
            "a little-endian proof length",
            List.of(
                proofFrame(
                    0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, Bytes.fromHexString("0x02000000"))),
                verify),
            oneProof,
            "proof 0 length 2 does not match declared length 33554432"),
        Arguments.of(
            "a proof length with its high byte set",
            List.of(
                proofFrame(
                    0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, Bytes.fromHexString("0x01000002"))),
                verify),
            oneProof,
            "proof 0 length 2 does not match declared length 16777218"),
        Arguments.of(
            "a declared length of 2^32-1",
            List.of(
                proofFrame(
                    0, 0L, Bytes.concatenate(SSZ_FORM_CLAIM, Bytes.fromHexString("0xffffffff"))),
                verify),
            oneProof,
            "proof 0 length 2 does not match declared length 4294967295"),
        Arguments.of(
            "a longer first proof",
            twoProofFrames,
            List.of(Bytes.concatenate(SSZ_FORM_PROOF, Bytes.of(0)), SSZ_FORM_PROOF),
            "proof 0 length 3 does not match declared length 2"),
        Arguments.of(
            "a shorter first proof",
            twoProofFrames,
            List.of(SSZ_FORM_PROOF.slice(0, 1), SSZ_FORM_PROOF),
            "proof 0 length 1 does not match declared length 2"),
        Arguments.of(
            "a longer second proof",
            twoProofFrames,
            List.of(SSZ_FORM_PROOF, Bytes.concatenate(SSZ_FORM_PROOF, Bytes.of(0))),
            "proof 1 length 3 does not match declared length 2"));
  }

  /** Validates at no base fee, where the zero fee budget of a faulty frame transaction passes. */
  private ValidationResult<TransactionInvalidReason> validateWithoutBaseFee(
      final List<Frame> frames, final List<Bytes> proofs) {
    return frameValidator()
        .validate(
            faultyFrameTransaction(0, frames, proofs, 0),
            Optional.empty(),
            Optional.empty(),
            processingBlockParams);
  }

  /** A proof frame with the reference claim, declaring the length of the reference proof. */
  private static Frame sszFormProofFrame(final Address target, final Wei value) {
    return new Frame(
        Frame.MODE_PROOF,
        0,
        Optional.of(target),
        3_100L,
        0L,
        value,
        Bytes.concatenate(SSZ_FORM_CLAIM, SSZ_FORM_PROOF_LENGTH));
  }

  private TransactionValidator frameValidator() {
    return createTransactionValidator(
        gasCalculator,
        GasLimitCalculator.constant(),
        FeeMarket.london(0L),
        false,
        Optional.of(BigInteger.ONE),
        Set.of(TransactionType.FRAME),
        Integer.MAX_VALUE);
  }

  private static Transaction frameTransaction(
      final Wei maxFee, final Wei maxPriorityFeePerGas, final int blobCount) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(0)
        .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
        .frames(List.of(frame(50_000L, 0L)))
        .maxPriorityFeePerGas(maxPriorityFeePerGas)
        .maxFee(maxFee)
        .versionedHashes(
            Stream.generate(
                    () ->
                        new VersionedHash(
                            Bytes32.wrap(
                                Bytes.concatenate(Bytes.of(1), Bytes.repeat((byte) 5, 31)))))
                .limit(blobCount)
                .toList())
        .build();
  }

  private Account accountWithNonce(final long nonce) {
    return account(basicTransaction.getUpfrontCost(0L), nonce);
  }

  private Account account(final Wei balance, final long nonce) {
    final Account account = mock(Account.class);
    when(account.getBalance()).thenReturn(balance);
    when(account.getNonce()).thenReturn(nonce);
    return account;
  }
}
