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

import static org.hyperledger.besu.evm.account.Account.MAX_NONCE;
import static org.hyperledger.besu.evm.internal.Words.clampedAdd;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.hasCodeDelegation;

import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.BlobType;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.FrameTransactionFees;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.KeyedNonces;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates a transaction based on Frontier protocol runtime requirements.
 *
 * <p>The {@link MainnetTransactionValidator} performs the intrinsic gas cost check on the given
 * {@link Transaction}.
 */
public class MainnetTransactionValidator implements TransactionValidator {
  private static final Logger LOG = LoggerFactory.getLogger(MainnetTransactionValidator.class);

  public static final BigInteger TWO_POW_256 = BigInteger.TWO.pow(256);

  private final GasCalculator gasCalculator;
  private final GasLimitCalculator gasLimitCalculator;
  private final FeeMarket feeMarket;

  private final boolean disallowSignatureMalleability;

  private final ChainId chainId;

  private final Set<TransactionType> acceptedTransactionTypes;

  private final int maxInitcodeSize;
  private final MainnetBlobsValidator blobsValidator;

  public MainnetTransactionValidator(
      final GasCalculator gasCalculator,
      final GasLimitCalculator gasLimitCalculator,
      final FeeMarket feeMarket,
      final boolean checkSignatureMalleability,
      final ChainId chainId,
      final Set<TransactionType> acceptedTransactionTypes,
      final Set<BlobType> acceptedBlobVersions,
      final int maxInitcodeSize) {
    this.gasCalculator = gasCalculator;
    this.gasLimitCalculator = gasLimitCalculator;
    this.feeMarket = feeMarket;
    this.disallowSignatureMalleability = checkSignatureMalleability;
    this.chainId = chainId;
    this.acceptedTransactionTypes = acceptedTransactionTypes;
    this.maxInitcodeSize = maxInitcodeSize;
    this.blobsValidator =
        new MainnetBlobsValidator(acceptedBlobVersions, gasLimitCalculator, gasCalculator);
  }

  @Override
  public ValidationResult<TransactionInvalidReason> validate(
      final Transaction transaction,
      final Optional<Wei> baseFee,
      final Optional<Wei> blobFee,
      final TransactionValidationParams transactionValidationParams) {
    final TransactionType transactionType = transaction.getType();
    // EIP-8141: the reference implementation types the frame modes, the frame flags and the
    // signature schemes, so it rejects an undefined one while decoding, before the chain id or any
    // other rule.
    if (transactionType.supportsFrames() && acceptedTransactionTypes.contains(transactionType)) {
      final ValidationResult<TransactionInvalidReason> frameEncoding =
          validateFrameEncoding(transaction);
      if (!frameEncoding.isValid()) {
        return frameEncoding;
      }
    }

    final ValidationResult<TransactionInvalidReason> signatureResult =
        validateTransactionSignature(transaction);
    if (!signatureResult.isValid()) {
      return signatureResult;
    }

    if (!acceptedTransactionTypes.contains(transactionType)) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
          String.format(
              "Transaction type %s is invalid, accepted transaction types are %s",
              transactionType, acceptedTransactionTypes));
    }

    // EIP-8250: a keyed frame transaction at MAX_NONCE_SEQ is single-use, not an overflow.
    if (!transactionValidationParams.isAllowFutureNonce()
        && transaction.getNonce() == MAX_NONCE
        && transaction
            .getNonceKeys()
            .map(keys -> !KeyedNonces.isSingleUse(keys, transaction.getNonce()))
            .orElse(true)) {
      return ValidationResult.invalid(
          TransactionInvalidReason.NONCE_OVERFLOW, "Nonce must be less than 2^64-1");
    }

    // A frame transaction's gas limit is derived from its frames, so it means nothing until the
    // frames are statically valid: an invalid frame set can saturate it and would otherwise be
    // reported as exceeding the gas limit cap rather than as malformed.
    if (transactionType.supportsFrames()) {
      final ValidationResult<TransactionInvalidReason> frameValidation =
          validateFrameFields(transaction, transactionValidationParams);
      if (!frameValidation.isValid()) {
        return frameValidation;
      }
    }

    final long txGasLimitCap = gasLimitCalculator.transactionGasLimitCap();
    if (!transactionValidationParams.isAllowExceedingGasLimit()
        // Long.MAX_VALUE is the sentinel for "no cap" (pre-Osaka). Only apply unsigned
        // comparison when a real cap is in effect; unsigned would incorrectly reject
        // transactions with gas >= 2^63 on pre-Osaka forks where no cap applies.
        && txGasLimitCap != Long.MAX_VALUE
        && Long.compareUnsigned(transaction.getGasLimit(), txGasLimitCap) > 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT,
          "Transaction gas limit must be at most " + txGasLimitCap);
    }

    // Frame transactions check their blobs with their other static rules.
    if (transactionType.supportsBlob() && !transactionType.supportsFrames()) {
      final ValidationResult<TransactionInvalidReason> blobTransactionResult =
          blobsValidator.validate(transaction, transactionValidationParams);
      if (!blobTransactionResult.isValid()) {
        if (LOG.isDebugEnabled()) {
          LOG.debug(
              "Blob transaction {} validation failed: {}",
              transaction.getHash().getBytes().toHexString(),
              blobTransactionResult.getErrorMessage());
        }
        return blobTransactionResult;
      }
    }

    if (transaction.isContractCreation() && transaction.getPayload().size() > maxInitcodeSize) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INITCODE_TOO_LARGE,
          String.format(
              "Initcode size of %d exceeds maximum size of %s",
              transaction.getPayload().size(), maxInitcodeSize));
    }

    if (transactionType == TransactionType.DELEGATE_CODE) {
      ValidationResult<TransactionInvalidReason> codeDelegationValidation =
          validateCodeDelegation(transaction);
      if (!codeDelegationValidation.isValid()) {
        return codeDelegationValidation;
      }
    }

    return validateCostAndFee(transaction, baseFee, blobFee, transactionValidationParams);
  }

  /**
   * The EIP-8141 expiry verifier contract address. Deployed as an ordinary contract by a keyless
   * transaction and present in genesis; the protocol does not install it at fork activation.
   */
  public static final org.hyperledger.besu.datatypes.Address EXPIRY_VERIFIER =
      org.hyperledger.besu.datatypes.Address.fromHexString(
          "0x81413f0cF12e9b6a49B1D0439E081c577D57FfFf");

  private static final int MAX_FRAMES = 64;

  private static final int PROOF_FRAME_FLAGS =
      org.hyperledger.besu.ethereum.core.Frame.PROOF_COMMIT_FLAG;
  private static final int OTHER_FRAME_FLAGS =
      org.hyperledger.besu.ethereum.core.Frame.APPROVE_SCOPE_MASK
          | org.hyperledger.besu.ethereum.core.Frame.ATOMIC_BATCH_FLAG;

  /** EIP-8141 frame fields that must hold a defined value: frame modes and flags. */
  private static ValidationResult<TransactionInvalidReason> validateFrameEncoding(
      final Transaction transaction) {
    for (final var frame : transaction.getFrames().orElseThrow()) {
      if (frame.mode() < 0 || frame.mode() > org.hyperledger.besu.ethereum.core.Frame.MODE_ASSERT) {
        return frameInvalid("unknown frame mode " + frame.mode());
      }
      final int allowedFlags = frame.isProof() ? PROOF_FRAME_FLAGS : OTHER_FRAME_FLAGS;
      if ((frame.flags() & ~allowedFlags) != 0) {
        return frameInvalid("frame flags " + frame.flags() + " not valid in mode " + frame.mode());
      }
    }
    return ValidationResult.valid();
  }

  /**
   * EIP-8141 static validity constraints, in the order the reference implementation checks them:
   * the nonce key set, the blobs, the frame count, then the frames.
   */
  private ValidationResult<TransactionInvalidReason> validateFrameFields(
      final Transaction transaction,
      final TransactionValidationParams transactionValidationParams) {
    final Optional<String> malformedNonceKeys =
        KeyedNonces.validate(transaction.getNonceKeys().orElse(KeyedNonces.LEGACY_NONCE_KEYS));
    if (malformedNonceKeys.isPresent()) {
      return frameInvalid(malformedNonceKeys.get());
    }
    // Frame transactions are not required to carry blobs; blob rules apply only when they do.
    if (transaction.getBlobCount() > 0) {
      final ValidationResult<TransactionInvalidReason> blobsResult =
          blobsValidator.validate(transaction, transactionValidationParams);
      if (!blobsResult.isValid()) {
        return blobsResult;
      }
    }
    final var frames = transaction.getFrames().orElseThrow();
    if (frames.isEmpty() || frames.size() > MAX_FRAMES) {
      return frameInvalid("frame count must be between 1 and " + MAX_FRAMES);
    }

    long totalFrameGas = 0L;
    int expiryFrames = 0;
    boolean seenAssertFrame = false;
    for (int i = 0; i < frames.size(); i++) {
      final var frame = frames.get(i);
      // EIP-7906: ASSERT frames form a contiguous trailing suffix of the frames.
      if (frame.mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_ASSERT) {
        seenAssertFrame = true;
      } else if (seenAssertFrame) {
        return frameInvalid("frame " + i + " follows an ASSERT frame");
      }
      // The EIP permits a single limit up to 2^64-1, but Besu holds frame gas in a signed long and
      // the execution path subtracts and compares it as one -- MessageFrame.initialGas, the state
      // gas reservoir, and the used-gas arithmetic in FrameTransactionProcessor all assume a
      // non-negative value. A limit at or above 2^63 is therefore rejected as unexecutable rather
      // than accepted and mishandled.
      if (frame.executionGasLimit() < 0 || frame.stateGasLimit() < 0) {
        return frameInvalid("frame gas limits exceed 2^63-1");
      }
      // The running total is only bounded by the EIP's 2^64, which is above what a signed long can
      // express, so it is accumulated and compared as unsigned. Each addend is at most 2^63-1 by
      // the check above, so a single frame's pair cannot wrap; only the running total can, which
      // shows up as a sum that is unsigned-smaller than what was just added to it.
      final long frameGas = frame.executionGasLimit() + frame.stateGasLimit();
      totalFrameGas += frameGas;
      if (Long.compareUnsigned(totalFrameGas, frameGas) < 0) {
        return frameInvalid("total frame gas exceeds 2^64-1");
      }
      if (frame.mode() != org.hyperledger.besu.ethereum.core.Frame.MODE_SENDER
          && !frame.value().isZero()) {
        return frameInvalid("frame " + i + " carries value outside SENDER mode");
      }
      if (frame.isProof()) {
        final ValidationResult<TransactionInvalidReason> proofResult =
            validateProofFrame(frames, i);
        if (!proofResult.isValid()) {
          return proofResult;
        }
      }
      if ((frame.flags() & org.hyperledger.besu.ethereum.core.Frame.FLAG_APPROVE_EXECUTION) != 0
          && frame.target().isPresent()
          && !frame.target().get().getBytes().equals(transaction.getSender().getBytes())) {
        return frameInvalid(
            "frame " + i + " allows execution approval with a target other than the sender");
      }
      if (frame.isAtomicBatch()) {
        if (frame.mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_VERIFY) {
          return frameInvalid("frame " + i + " is a batched VERIFY frame");
        }
        // EIP-7906: an unrolled batch must never skip an assertion.
        if (frame.mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_ASSERT) {
          return frameInvalid("ASSERT frame " + i + " carries the atomic batch flag");
        }
        if (i + 1 >= frames.size()) {
          return frameInvalid("last frame cannot carry the atomic batch flag");
        }
        if (frames.get(i + 1).mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_VERIFY) {
          return frameInvalid("frame " + (i + 1) + " is a batched VERIFY frame");
        }
        if (frames.get(i + 1).mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_ASSERT) {
          return frameInvalid("atomic batch cannot end on ASSERT frame " + (i + 1));
        }
      }
      final boolean inBatch = frame.isAtomicBatch() || (i > 0 && frames.get(i - 1).isAtomicBatch());
      if (inBatch && frame.allowedApprovalScope() != 0) {
        return frameInvalid("batched frame " + i + " must not carry an approval scope");
      }
      // Expiry verifier frames.
      if (frame.mode() == org.hyperledger.besu.ethereum.core.Frame.MODE_VERIFY
          && frame.target().isPresent()
          && frame.target().get().getBytes().equals(EXPIRY_VERIFIER.getBytes())) {
        expiryFrames++;
        if (expiryFrames > 1) {
          return frameInvalid("at most one expiry verifier frame is allowed");
        }
        if (frame.flags() != 0
            || !frame.value().isZero()
            || frame.stateGasLimit() != 0
            || frame.data().size() != 8) {
          return frameInvalid("malformed expiry verifier frame " + i);
        }
      }
    }
    return ValidationResult.valid();
  }

  /** EIP-8141 static rules of a proof frame. */
  private static ValidationResult<TransactionInvalidReason> validateProofFrame(
      final List<org.hyperledger.besu.ethereum.core.Frame> frames, final int i) {
    final var frame = frames.get(i);
    if (i > 0 && !frames.get(i - 1).isProof()) {
      return frameInvalid("proof frame " + i + " does not lead the frames");
    }
    if (frame.stateGasLimit() != 0) {
      return frameInvalid("proof frame " + i + " has a state gas limit");
    }
    final Bytes claim = frame.claim();
    if (claim.size() < org.hyperledger.besu.ethereum.core.Frame.CLAIM_SIZE
        || claim.slice(0, Bytes32.SIZE).isZero()) {
      return frameInvalid("proof frame " + i + " has no claim or a zero key");
    }
    // A proof over the canonical signature hash cannot commit to itself.
    if ((frame.flags() & org.hyperledger.besu.ethereum.core.Frame.PROOF_COMMIT_FLAG) != 0
        && claim.slice(Bytes32.SIZE, Bytes32.SIZE).isZero()) {
      return frameInvalid("proof frame " + i + " commits to a proof over the signature hash");
    }
    return ValidationResult.valid();
  }

  private static ValidationResult<TransactionInvalidReason> frameInvalid(final String message) {
    return ValidationResult.invalid(TransactionInvalidReason.INVALID_FRAMES, message);
  }

  private static ValidationResult<TransactionInvalidReason> validateCodeDelegation(
      final Transaction transaction) {
    if (isDelegateCodeEmpty(transaction)) {
      return ValidationResult.invalid(
          TransactionInvalidReason.EMPTY_CODE_DELEGATION,
          "transaction code delegation transactions must have a non-empty code delegation list");
    }

    if (transaction.getTo().isEmpty()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
          "transaction code delegation transactions must have a to address");
    }

    for (CodeDelegation codeDelegation : transaction.getCodeDelegationList().orElseThrow()) {
      final ChainId codeDelegationChainId = ChainId.fromCodeDelegation(codeDelegation);
      if (!codeDelegationChainId.fitsLong()
          && codeDelegationChainId.toBigInteger().compareTo(TWO_POW_256) >= 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
            "Invalid 'chainId' value, should be < 2^256 but got " + codeDelegationChainId);
      }

      if (codeDelegation.r().compareTo(TWO_POW_256) >= 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
            "Invalid 'r' value, should be < 2^256 but got " + codeDelegation.r());
      }

      if (codeDelegation.s().compareTo(TWO_POW_256) >= 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.INVALID_TRANSACTION_FORMAT,
            "Invalid 's' value, should be < 2^256 but got " + codeDelegation.s());
      }
    }

    return ValidationResult.valid();
  }

  private static boolean isDelegateCodeEmpty(final Transaction transaction) {
    return transaction.getCodeDelegationList().isEmpty()
        || transaction.getCodeDelegationList().get().isEmpty();
  }

  private ValidationResult<TransactionInvalidReason> validateCostAndFee(
      final Transaction transaction,
      final Optional<Wei> maybeBaseFee,
      final Optional<Wei> maybeBlobFee,
      final TransactionValidationParams transactionValidationParams) {

    // EIP-8141 frame transactions cap their total fee rather than their price per gas; their fee
    // budget is checked once the static and gas limit checks below have passed.
    if (maybeBaseFee.isPresent() && !transaction.getType().supportsFrames()) {
      // assert transaction.max_fee_per_gas >= transaction.max_priority_fee_per_gas
      // checked first: a tip above the fee cap is invalid at any base fee
      if (transaction.getType().supports1559FeeMarket()
          && transaction
                  .getMaxPriorityFeePerGas()
                  .get()
                  .getAsBigInteger()
                  .compareTo(transaction.getMaxFeePerGas().get().getAsBigInteger())
              > 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.MAX_PRIORITY_FEE_PER_GAS_EXCEEDS_MAX_FEE_PER_GAS,
            "max priority fee per gas cannot be greater than max fee per gas");
      }

      final Wei price = feeMarket.getTransactionPriceCalculator().price(transaction, maybeBaseFee);
      if (!transactionValidationParams.allowUnderpricedGas()
          && !transactionValidationParams.isAllowExceedingBalance()
          && price.compareTo(maybeBaseFee.orElseThrow()) < 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE,
            "gasPrice is less than the current BaseFee");
      }
    }

    // EIP-8141: frame transactions are only blob-carrying when they declare versioned hashes;
    // the blob fee rules apply only in that case.
    if (transaction.getType().supportsBlob() && transaction.getBlobCount() > 0) {
      final long txTotalBlobGas = gasCalculator.blobGasCost(transaction.getBlobCount());
      if (txTotalBlobGas > gasLimitCalculator.currentBlobGasLimit()) {
        return ValidationResult.invalid(
            TransactionInvalidReason.TOTAL_BLOB_GAS_TOO_HIGH,
            String.format(
                "total blob gas %d exceeds max blob gas per block %d",
                txTotalBlobGas, gasLimitCalculator.currentBlobGasLimit()));
      }
      if (maybeBlobFee.isEmpty()) {
        throw new IllegalArgumentException(
            "blob fee must be provided from blocks containing blobs");
        // tx.getMaxFeePerBlobGas can be empty for eth_call
      } else if (!transaction.getType().supportsFrames()
          && !transactionValidationParams.allowUnderpricedGas()
          && maybeBlobFee.get().compareTo(transaction.getMaxFeePerBlobGas().get()) > 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.BLOB_GAS_PRICE_BELOW_CURRENT_BLOB_BASE_FEE,
            String.format(
                "tx max fee per blob gas less than block blob gas fee: address %s blobGasFeeCap: %s, blobBaseFee: %s",
                transaction.getSender().getBytes().toHexString(),
                transaction.getMaxFeePerBlobGas().get().toHumanReadableString(),
                maybeBlobFee.get().toHumanReadableString()));
      }
    }

    final long intrinsicGasCostOrFloor;
    if (transaction.getType().supportsFrames()) {
      // EIP-8141: the EIP-7825 cap binds max(intrinsic + total frame execution gas, calldata
      // floor); the declared state gas is exempt.
      intrinsicGasCostOrFloor =
          Math.max(
              clampedAdd(
                  org.hyperledger.besu.ethereum.core.FrameTransactionGas.intrinsicGas(transaction),
                  org.hyperledger.besu.ethereum.core.FrameTransactionGas.totalExecutionGasLimit(
                      transaction.getFrames().orElseThrow())),
              org.hyperledger.besu.ethereum.core.FrameTransactionGas.calldataFloorGas(transaction));
    } else {
      final long baselineGas =
          clampedAdd(
              transaction.getAccessList().map(gasCalculator::accessListGasCost).orElse(0L),
              gasCalculator.delegateCodeGasCost(transaction.codeDelegationListSize()));
      intrinsicGasCostOrFloor =
          Math.max(
              gasCalculator.transactionIntrinsicGasCost(transaction, baselineGas),
              gasCalculator.transactionFloorCost(transaction));
    }

    // EIP-8037: cap max(intrinsic_execution, calldata_floor) rather than tx.gas itself.
    final long intrinsicGasLimitCap = gasLimitCalculator.transactionIntrinsicGasLimitCap();
    if (!transactionValidationParams.isAllowExceedingIntrinsicGasLimit()
        && Long.compareUnsigned(intrinsicGasCostOrFloor, intrinsicGasLimitCap) > 0) {
      // EIP-8141 reports a frame transaction over the cap as exceeding the gas limit cap, while
      // every other type keeps the intrinsic gas failure.
      if (transaction.getType().supportsFrames()) {
        return ValidationResult.invalid(
            TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT,
            "Transaction gas limit must be at most " + intrinsicGasLimitCap);
      }
      return ValidationResult.invalid(
          TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT,
          String.format(
              "intrinsic gas cost %s exceeds gas limit %s",
              intrinsicGasCostOrFloor, intrinsicGasLimitCap));
    }

    if (Long.compareUnsigned(intrinsicGasCostOrFloor, transaction.getGasLimit()) > 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT,
          String.format(
              "intrinsic gas cost %s exceeds gas limit %s",
              intrinsicGasCostOrFloor, transaction.getGasLimit()));
    }

    if (transaction.getType().supportsFrames()) {
      return validateFrameFeeBudget(
          transaction, maybeBaseFee, maybeBlobFee, transactionValidationParams);
    }

    if (transaction
            .calculateUpfrontGasCost(
                transaction.getMaxGasPrice(),
                transaction.getMaxFeePerBlobGas().orElse(Wei.ZERO),
                gasCalculator.blobGasCost(transaction.getBlobCount()))
            .bitLength()
        > 256) {
      return ValidationResult.invalid(
          TransactionInvalidReason.UPFRONT_COST_EXCEEDS_UINT256,
          "Upfront gas cost cannot exceed 2^256 Wei");
    }

    return ValidationResult.valid();
  }

  /**
   * EIP-8141: a frame transaction's {@code max_fee} must cover its {@code max_gas} at the base fee
   * plus its blob gas at the blob base fee. The tip is not checked against the budget; a tip the
   * budget cannot cover is capped instead.
   *
   * <p>The shortfall reuses the base fee reason and message, which the reference-test exception
   * mappings match for {@code INSUFFICIENT_MAX_FEE_PER_GAS}.
   */
  private ValidationResult<TransactionInvalidReason> validateFrameFeeBudget(
      final Transaction transaction,
      final Optional<Wei> maybeBaseFee,
      final Optional<Wei> maybeBlobFee,
      final TransactionValidationParams transactionValidationParams) {
    if (maybeBaseFee.isEmpty()
        || transactionValidationParams.allowUnderpricedGas()
        || transactionValidationParams.isAllowExceedingBalance()) {
      return ValidationResult.valid();
    }
    final BigInteger requiredMaxFee =
        FrameTransactionFees.requiredMaxFee(
            transaction.getGasLimit(),
            maybeBaseFee.get(),
            gasCalculator.blobGasCost(transaction.getBlobCount()),
            maybeBlobFee.orElse(Wei.ZERO));
    final Wei maxFee = transaction.getMaxFee().orElseThrow();
    if (maxFee.getAsBigInteger().compareTo(requiredMaxFee) < 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE,
          String.format(
              "gasPrice is less than the current BaseFee: max fee %s below the required %s",
              maxFee.toDecimalString(), requiredMaxFee));
    }
    return ValidationResult.valid();
  }

  @Override
  public ValidationResult<TransactionInvalidReason> validateForSender(
      final Transaction transaction,
      final Account sender,
      final TransactionValidationParams validationParams) {
    Wei senderBalance = Account.DEFAULT_BALANCE;
    long senderNonce = Account.DEFAULT_NONCE;
    Hash codeHash = Hash.EMPTY;

    if (sender != null) {
      senderBalance = sender.getBalance();
      senderNonce = sender.getNonce();
      if (sender.getCodeHash() != null) codeHash = sender.getCodeHash();
    }

    // EIP-8141: the payer (chosen by APPROVE during execution) covers the fees, not necessarily
    // the sender, so no sender balance requirement applies.
    final Wei maxUpfrontGasCost =
        transaction.getType().supportsFrames()
            ? Wei.ZERO
            : transaction.getMaxUpfrontGasCost(
                gasCalculator.blobGasCost(transaction.getBlobCount()));
    if (!validationParams.allowUnderpricedGas() && maxUpfrontGasCost.compareTo(senderBalance) > 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE,
          String.format(
              "transaction up-front gas cost %s exceeds transaction sender account balance %s for sender %s",
              maxUpfrontGasCost.toQuantityHexString(),
              senderBalance.toQuantityHexString(),
              transaction.getSender()));
    }

    // then check if the sender has enough balance to pay to the value transfer if present
    if (!transaction.getValue().isZero()) {
      final Wei actualCompareBalance =
          validationParams.allowUnderpricedGas()
              ? senderBalance // ignore gas cost when underpriced gas is allowed
              : senderBalance.subtract(maxUpfrontGasCost);
      if (transaction.getValue().compareTo(actualCompareBalance) > 0) {
        return ValidationResult.invalid(
            TransactionInvalidReason.INSUFFICIENT_FUNDS_FOR_TRANSFER,
            String.format(
                "transfer value %s exceeds transaction sender account balance %s for sender %s",
                transaction.getValue().toQuantityHexString(),
                senderBalance.toQuantityHexString(),
                transaction.getSender()));
      }
    }

    // EIP-8250: a keyed frame transaction's sequence lives in the nonce manager, not the account
    // nonce; the frame transaction processor checks every selected key.
    final boolean keyedNonces =
        transaction.getNonceKeys().map(keys -> !KeyedNonces.isLegacy(keys)).orElse(false);
    if (!validationParams.isAllowPastNonce()
        && !keyedNonces
        && Long.compareUnsigned(transaction.getNonce(), senderNonce) < 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.NONCE_TOO_LOW,
          String.format(
              "transaction nonce %s below sender account nonce %s for sender %s",
              transaction.getNonce(), senderNonce, transaction.getSender()));
    }

    if (!keyedNonces
        && !validationParams.isAllowFutureNonce()
        && senderNonce != transaction.getNonce()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.NONCE_TOO_HIGH,
          String.format(
              "transaction nonce %s does not match sender account nonce %s for sender %s",
              transaction.getNonce(), senderNonce, transaction.getSender()));
    }

    // EIP-8141 explicitly lifts the EIP-3607 restriction for frame transactions.
    if (!transaction.getType().supportsFrames()
        && !validationParams.isAllowContractAddressAsSender()
        && !canSendTransaction(sender, codeHash)) {
      return ValidationResult.invalid(
          TransactionInvalidReason.TX_SENDER_NOT_AUTHORIZED,
          String.format(
              "Sender %s has deployed code and so is not authorized to send transactions",
              transaction.getSender()));
    }

    return ValidationResult.valid();
  }

  private boolean canSendTransaction(final Account sender, final Hash codeHash) {
    // EIP-3607 rejects senders with code. EIP-7702 exempts a delegation designator only from
    // Prague, when DELEGATE_CODE transactions are accepted.
    return codeHash.equals(Hash.EMPTY)
        || (acceptedTransactionTypes.contains(TransactionType.DELEGATE_CODE)
            && hasCodeDelegation(sender.getCode()));
  }

  private ValidationResult<TransactionInvalidReason> validateTransactionSignature(
      final Transaction transaction) {
    // A legacy v whose chain id does not fit in 64 bits is an invalid v, not a chain id mismatch
    // (execution-specs chain_id()).
    if (transaction.getType() == TransactionType.FRONTIER
        && transaction.getChainId().filter(id -> id.bitLength() > Long.SIZE).isPresent()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_SIGNATURE,
          "Signature v value encodes a chain id wider than 64 bits");
    }

    final ChainId transactionChainId = transaction.getChainIdentifier();
    if (chainId.isPresent()
        && (transactionChainId.isPresent() && !transactionChainId.equals(chainId))) {
      return ValidationResult.invalid(
          TransactionInvalidReason.WRONG_CHAIN_ID,
          String.format(
              "transaction was meant for chain id %s and not this chain id %s",
              transactionChainId, chainId));
    }

    if (chainId.isAbsent() && transactionChainId.isPresent()) {
      return ValidationResult.invalid(
          TransactionInvalidReason.REPLAY_PROTECTED_SIGNATURES_NOT_SUPPORTED,
          "replay protected signatures is not supported");
    }

    // EIP-8141: frame transactions declare their sender and have no outer signature; the
    // signature entries are validated with the other frame rules.
    if (transaction.getType().supportsFrames()) {
      return ValidationResult.valid();
    }

    final SECPSignature signature = transaction.getSignature();
    final BigInteger halfCurveOrder = SignatureAlgorithmFactory.getInstance().getHalfCurveOrder();
    if (disallowSignatureMalleability && signature.getS().compareTo(halfCurveOrder) > 0) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_SIGNATURE,
          String.format(
              "Signature s value should be less than %s, but got %s",
              halfCurveOrder, signature.getS()));
    }

    // sender recovery throws for a signature that does not recover a public key
    try {
      transaction.getSender();
    } catch (final IllegalArgumentException | IllegalStateException e) {
      return ValidationResult.invalid(
          TransactionInvalidReason.INVALID_SIGNATURE,
          "sender could not be extracted from transaction signature");
    }
    return ValidationResult.valid();
  }
}
