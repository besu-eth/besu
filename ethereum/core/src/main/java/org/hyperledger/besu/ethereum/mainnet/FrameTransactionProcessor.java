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

import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.hasCodeDelegation;

import org.hyperledger.besu.collections.undo.UndoSet;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.FrameTransactionFees;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.PartialBlockAccessView;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.Eip7928AccessList;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.frame.TxContext;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.gascalculator.StorageTransition;
import org.hyperledger.besu.evm.operation.ApproveOperation;
import org.hyperledger.besu.evm.operation.SStoreOperation;
import org.hyperledger.besu.evm.operation.VouchOperation;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
import org.hyperledger.besu.evm.processor.ContractCreationProcessor;
import org.hyperledger.besu.evm.processor.MessageCallProcessor;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

import com.google.common.base.Suppliers;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes EIP-8141 frame transactions: verifies the claims of the leading proof frames, runs each
 * frame as an isolated top-level call with explicit execution and state gas budgets, applies the
 * APPROVE-based payment model, and settles gas per the EIP's two-dimensional accounting.
 */
public class FrameTransactionProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(FrameTransactionProcessor.class);

  /**
   * EIP-8141 {@code SET_DELEGATE_SELECTOR}, the one-byte selector of the set-delegate operation.
   */
  private static final Bytes SET_DELEGATE_SELECTOR = Bytes.of(0x00);

  /** EIP-8141 {@code SET_DELEGATE_DATA_LENGTH}: the selector followed by a 20-byte delegate. */
  private static final int SET_DELEGATE_DATA_LENGTH = 21;

  /** The selector, a 20-byte verifier and the shortest key. */
  private static final int MIN_SET_KEY_DATA_LENGTH =
      DefaultCode.SET_KEY_SELECTOR.size() + Address.SIZE + ProofClaim.MIN_FIELD_SIZE;

  /** The selector, a 20-byte verifier and the longest key. */
  private static final int MAX_SET_KEY_DATA_LENGTH =
      DefaultCode.SET_KEY_SELECTOR.size() + Address.SIZE + ProofClaim.MAX_FIELD_SIZE;

  /** EIP-8141 {@code VOUCH_DATA_LENGTH}: the selector followed by the vouch key and value. */
  private static final int VOUCH_DATA_LENGTH = DefaultCode.VOUCH_SELECTOR.size() + 2 * Bytes32.SIZE;

  /** The zero message that stands for the 40-byte signature hash in a claim. */
  private static final Bytes ZERO_SIGNATURE_HASH_40 =
      Bytes.wrap(new byte[ProofClaim.SIGNATURE_HASH_SIZE]);

  /** How the protocol-defined default code ends. */
  private enum DefaultCodeOutcome {
    SUCCESS,
    REVERT,
    HALT
  }

  private final GasCalculator gasCalculator;
  private final TransactionValidatorFactory transactionValidatorFactory;
  private final MessageCallProcessor messageCallProcessor;
  private final MessageCallProcessor proofMessageCallProcessor;
  private final ContractCreationProcessor contractCreationProcessor;
  private final TopLevelTransactionSupport topLevelSupport;
  private final boolean clearEmptyAccounts;
  private final int maxStackSize;

  FrameTransactionProcessor(
      final GasCalculator gasCalculator,
      final TransactionValidatorFactory transactionValidatorFactory,
      final MessageCallProcessor messageCallProcessor,
      final ContractCreationProcessor contractCreationProcessor,
      final TopLevelTransactionSupport topLevelSupport,
      final boolean clearEmptyAccounts,
      final int maxStackSize) {
    this.gasCalculator = gasCalculator;
    this.transactionValidatorFactory = transactionValidatorFactory;
    this.messageCallProcessor = messageCallProcessor;
    this.proofMessageCallProcessor =
        messageCallProcessor.withEvm(
            evm -> MainnetEVMs.pureContext(evm, messageCallProcessor.getPrecompiles()));
    this.contractCreationProcessor = contractCreationProcessor;
    this.topLevelSupport = topLevelSupport;
    this.clearEmptyAccounts = clearEmptyAccounts;
    this.maxStackSize = maxStackSize;
  }

  /** The mutable execution state of one frame while it is being processed. */
  private static final class FrameExecution {
    int status = FrameReceipt.STATUS_FAILURE;
    long executionGasUsed = 0L;
    List<Log> logs = List.of();
    boolean skipped = false;
  }

  /**
   * Applies a frame transaction to the current world state.
   *
   * @param worldState the current world state
   * @param blockHeader the current block header
   * @param transaction the frame transaction
   * @param miningBeneficiary the coinbase
   * @param operationTracer the tracer
   * @param blockHashLookup the BLOCKHASH lookup
   * @param transactionValidationParams the validation parameters
   * @param blobGasPrice the current blob gas price
   * @param accessLocationTracker the EIP-7928 access location tracker for this transaction, when
   *     the fork builds a block access list
   * @return the processing result
   */
  public TransactionProcessingResult processTransaction(
      final WorldUpdater worldState,
      final ProcessableBlockHeader blockHeader,
      final Transaction transaction,
      final Address miningBeneficiary,
      final OperationTracer operationTracer,
      final BlockHashLookup blockHashLookup,
      final TransactionValidationParams transactionValidationParams,
      final Wei blobGasPrice,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    final var transactionValidator = transactionValidatorFactory.get();
    ValidationResult<TransactionInvalidReason> validationResult =
        transactionValidator.validate(
            transaction,
            blockHeader.getBaseFee(),
            Optional.ofNullable(blobGasPrice),
            transactionValidationParams);
    if (!validationResult.isValid()) {
      LOG.debug("Invalid frame transaction: {}", validationResult.getErrorMessage());
      return TransactionProcessingResult.invalid(validationResult);
    }
    return execute(
        worldState,
        blockHeader,
        transaction,
        miningBeneficiary,
        operationTracer,
        blockHashLookup,
        blobGasPrice,
        accessLocationTracker,
        validationResult,
        OptionalInt.empty());
  }

  /**
   * Simulates the validation prefix of a frame transaction for the mempool, without validating the
   * transaction or settling its gas.
   *
   * @param worldState the world state at the chain head
   * @param blockHeader the chain head
   * @param transaction the frame transaction
   * @param operationTracer the tracer that checks the trace rules
   * @param lastPrefixFrame the index of the frame that ends the validation prefix
   * @return valid if every frame of the prefix succeeds and a payer is approved
   */
  public ValidationResult<TransactionInvalidReason> simulateValidationPrefix(
      final WorldUpdater worldState,
      final ProcessableBlockHeader blockHeader,
      final Transaction transaction,
      final OperationTracer operationTracer,
      final int lastPrefixFrame) {
    return execute(
            worldState,
            blockHeader,
            transaction,
            blockHeader.getCoinbase(),
            operationTracer,
            (frame, number) -> Hash.ZERO,
            Wei.ZERO,
            Optional.empty(),
            ValidationResult.valid(),
            OptionalInt.of(lastPrefixFrame))
        .getValidationResult();
  }

  // Runs every frame, or only the validation prefix when lastPrefixFrame is present.
  private TransactionProcessingResult execute(
      final WorldUpdater worldState,
      final ProcessableBlockHeader blockHeader,
      final Transaction transaction,
      final Address miningBeneficiary,
      final OperationTracer operationTracer,
      final BlockHashLookup blockHashLookup,
      final Wei blobGasPrice,
      final Optional<AccessLocationTracker> accessLocationTracker,
      final ValidationResult<TransactionInvalidReason> validationResult,
      final OptionalInt lastPrefixFrame) {
    final Address senderAddress = transaction.getSender();
    // EIP-7928: the declared sender is touched by the transaction regardless of which frames run.
    accessLocationTracker.ifPresent(t -> t.addTouchedAccount(senderAddress));
    final Account senderAtStart = worldState.get(senderAddress);

    // EIP-8141: tx.nonce must equal the sender's account nonce; APPROVE increments it, not the
    // transaction start. EIP-3607 is deliberately not applied. The reference implementation checks
    // the nonce last, after the static rules and the fee budget the validator checks.
    final long senderNonce = senderAtStart == null ? 0L : senderAtStart.getNonce();
    final int order = Long.compareUnsigned(senderNonce, transaction.getNonce());
    if (order != 0) {
      return TransactionProcessingResult.invalid(
          ValidationResult.invalid(
              order > 0
                  ? TransactionInvalidReason.NONCE_TOO_LOW
                  : TransactionInvalidReason.NONCE_TOO_HIGH,
              String.format(
                  "transaction nonce %s %s sender account nonce %s",
                  Long.toUnsignedString(transaction.getNonce()),
                  order > 0 ? "below" : "does not match",
                  Long.toUnsignedString(senderNonce))));
    }

    final List<Frame> frames = transaction.getFrames().orElseThrow();
    final Bytes signatureHash = transaction.getFrameWideSignatureHash();

    // Gas anchors.
    final long intrinsicGas = FrameTransactionGas.intrinsicGas(frames, senderAddress);
    final long calldataFloorGas = FrameTransactionGas.calldataFloorGas(frames);
    final long totalExecutionGas = FrameTransactionGas.totalExecutionGasLimit(frames);
    final long totalStateGas = FrameTransactionGas.totalStateGasLimit(frames);
    final long standardGasLimit = intrinsicGas + totalExecutionGas + totalStateGas;
    final long maxGas = transaction.getGasLimit();

    // EIP-8141 fee budget: the validator has checked that max_fee covers the required fee.
    final Wei baseFee = blockHeader.getBaseFee().orElse(Wei.ZERO);
    final Wei blobBaseFee = blobGasPrice == null ? Wei.ZERO : blobGasPrice;
    final long blobGas = gasCalculator.blobGasCost(transaction.getBlobCount());
    final Wei maxPriorityFeePerGas = transaction.getMaxPriorityFeePerGas().orElseThrow();
    final Wei maxFee = transaction.getMaxFee().orElseThrow();
    final FrameTransactionFees.Escrow escrow =
        FrameTransactionFees.escrow(
            maxFee, maxPriorityFeePerGas, maxGas, baseFee, blobGas, blobBaseFee);
    final Wei maxCost = escrow.maxCost();
    final Wei gasPrice = escrow.gasPrice();

    // Build the EVM-visible transaction context.
    final List<FrameTransactionContext.FrameInfo> frameInfos = new ArrayList<>(frames.size());
    for (final Frame frame : frames) {
      frameInfos.add(
          new FrameTransactionContext.FrameInfo(
              frame.mode(),
              frame.flags(),
              frame.resolvedTarget(senderAddress),
              frame.executionGasLimit(),
              frame.stateGasLimit(),
              frame.value(),
              frame.data()));
    }
    final FrameTransactionContext context =
        new FrameTransactionContext(
            frameInfos,
            senderAddress,
            signatureHash,
            transaction.getNonce(),
            maxPriorityFeePerGas,
            maxFee,
            maxCost);

    final WorldUpdater worldUpdater = worldState.updater();
    operationTracer.traceStartTransaction(worldUpdater, transaction);

    // Warm addresses at transaction start: the sender and the coinbase (EIP-3651); precompiles
    // are warm by construction. Frame targets are not pre-warmed and ENTRY_POINT is never warmed.
    final TreeSet<Address> initialWarmth = new TreeSet<>();
    initialWarmth.add(senderAddress);
    initialWarmth.add(miningBeneficiary);
    final TxContext txContext =
        TxContext.forTransaction(
            blockHashLookup,
            maxStackSize,
            UndoSet.of(initialWarmth),
            senderAddress,
            gasPrice,
            blobBaseFee,
            blockHeader,
            miningBeneficiary,
            transaction.getVersionedHashes().map(List::copyOf),
            0L,
            operationTracer);
    txContext.setFrameTransactionContext(context);
    final long txStartMark = txContext.transientStorage().mark();

    // Frame loop state.
    final FrameExecution[] executions = new FrameExecution[frames.size()];
    WorldUpdater batchUpdater = null;
    long batchMark = 0L;
    int skipUntil = -1; // inclusive index up to which frames are skipped by a failed batch

    final int lastFrame = lastPrefixFrame.orElse(frames.size() - 1);
    for (int i = 0; i <= lastFrame; i++) {
      final Frame frame = frames.get(i);
      final FrameExecution execution = new FrameExecution();
      executions[i] = execution;
      context.setCurrentFrameIndex(i);

      if (i <= skipUntil) {
        execution.skipped = true;
        execution.status = FrameReceipt.STATUS_SKIPPED;
        context.recordFrameSkipped(i);
        continue;
      }

      // Open an atomic batch at its first frame.
      final boolean batchOpen = batchUpdater != null;
      if (!batchOpen && frame.isAtomicBatch()) {
        batchUpdater = worldUpdater.updater();
        batchMark = txContext.transientStorage().mark();
      }
      final WorldUpdater activeUpdater = batchUpdater != null ? batchUpdater : worldUpdater;

      // SENDER frames require prior execution approval; otherwise the transaction is invalid.
      if (frame.mode() == Frame.MODE_SENDER && !context.senderApproved()) {
        return TransactionProcessingResult.invalid(
            ValidationResult.invalid(
                TransactionInvalidReason.FRAME_SENDER_NOT_APPROVED,
                "SENDER frame " + i + " executed before execution approval"));
      }

      // Discard transient storage between frames.
      txContext.transientStorage().undo(txStartMark);

      final Address caller =
          frame.mode() == Frame.MODE_SENDER ? senderAddress : FrameTransactionContext.ENTRY_POINT;
      txContext.setOriginator(caller);

      // Seed the frame's isolated state-gas pool before the frame's undo mark is taken, so a
      // frame revert restores the seeded value rather than unwinding it.
      txContext.stateGasReservoir().set(frame.stateGasLimit());

      final Address resolvedTarget = frame.resolvedTarget(senderAddress);
      final boolean isPrecompile = gasCalculator.isPrecompile(resolvedTarget);
      final ProtocolVerifier protocolVerifier =
          messageCallProcessor.getPrecompiles().get(resolvedTarget) instanceof ProtocolVerifier v
              ? v
              : null;
      final boolean isProof = frame.isProof();
      final boolean nativeProof = isProof && protocolVerifier != null;
      // Native evaluation reads no state.
      final Account targetAccount = nativeProof ? null : activeUpdater.get(resolvedTarget);
      final boolean hasEmptyCode =
          targetAccount == null
              || targetAccount.getCodeHash() == null
              || targetAccount.getCodeHash().equals(Hash.EMPTY);
      // EIP-8141: outside a proof frame, a keyed account (0xef0101 || DEFAULT_ACCOUNT) runs the
      // default code, which does not follow the indicator and loads nothing from DEFAULT_ACCOUNT.
      // An EIP-7702 0xef0100 || DEFAULT_ACCOUNT is followed as an ordinary delegation.
      final boolean delegatedToDefaultCode =
          !isProof && !hasEmptyCode && DefaultCode.isKeyedAccount(targetAccount.getCode());
      final MessageCallProcessor frameCallProcessor =
          isProof ? proofMessageCallProcessor : messageCallProcessor;

      final MessageFrame.Builder evmFrameBuilder =
          MessageFrame.builder()
              .txContext(txContext)
              .type(MessageFrame.Type.MESSAGE_CALL)
              .worldUpdater(activeUpdater.updater())
              .initialGas(frame.executionGasLimit())
              .address(resolvedTarget)
              .contract(resolvedTarget)
              .inputData(isProof ? frame.verifierInput(signatureHash) : frame.data())
              .sender(caller)
              .value(frame.value())
              .apparentValue(frame.value())
              .code(
                  delegatedToDefaultCode
                      ? Code.EMPTY_CODE
                      : topLevelSupport.accountCode(
                          targetAccount,
                          delegated ->
                              CodeDelegationHelper.getTarget(
                                      activeUpdater,
                                      gasCalculator::isCodelessDelegationTarget,
                                      delegated,
                                      Optional.empty())
                                  .code()))
              // The pure context of a proof frame is static too.
              .isStatic(frame.mode() == Frame.MODE_VERIFY || isProof)
              .maxStackSize(maxStackSize)
              .originator(caller)
              .gasPrice(gasPrice)
              .blobGasPrice(blobBaseFee)
              .blockValues(blockHeader)
              .miningBeneficiary(miningBeneficiary)
              .blockHashLookup(blockHashLookup)
              .completer(__ -> {})
              .enableEvmV2(frameCallProcessor.runsOnEvmV2());
      // Shared across every frame: one tracker per transaction, as for a non-frame transaction.
      accessLocationTracker.ifPresent(evmFrameBuilder::eip7928AccessList);
      final MessageFrame evmFrame = evmFrameBuilder.build();

      boolean prepared = true;
      boolean exceptionalPreparation = false;

      // Charge the resolved target's warm/cold account access from the frame's execution pool.
      final boolean entryCharged =
          isProof
              ? topLevelSupport.chargeProofFrameAccess(evmFrame, resolvedTarget, nativeProof)
              : topLevelSupport.chargeAccountAccess(evmFrame, resolvedTarget);
      if (!entryCharged) {
        prepared = false;
        exceptionalPreparation = true;
      } else if (!nativeProof) {
        // EIP-7928: record the target only once its access has actually been paid for. A frame
        // that halts on the entry charge never accessed it, so it must not appear in the block
        // access list -- including when the halt unrolls an atomic batch.
        accessLocationTracker.ifPresent(t -> t.addTouchedAccount(resolvedTarget));
      }

      // A contract verifier needs code of its own that cannot change.
      if (prepared
          && isProof
          && !nativeProof
          && (isPrecompile || hasEmptyCode || hasCodeDelegation(targetAccount.getCode()))) {
        prepared = false;
        exceptionalPreparation = true;
      }

      // A target without code, or delegated to the default code, runs the protocol-defined default
      // code.
      final boolean runsDefaultCode =
          prepared
              && protocolVerifier == null
              && !isPrecompile
              && (hasEmptyCode || delegatedToDefaultCode);
      // Its approval draws no execution gas of its own.
      final boolean nativeDefaultVerify = runsDefaultCode && frame.mode() == Frame.MODE_VERIFY;
      final boolean defaultSenderOperation =
          runsDefaultCode
              && frame.mode() == Frame.MODE_SENDER
              && resolvedTarget.getBytes().equals(senderAddress.getBytes());
      final boolean nativeSetDelegate =
          defaultSenderOperation && hasSelector(frame.data(), SET_DELEGATE_SELECTOR);
      final boolean nativeSetKey =
          defaultSenderOperation && hasSelector(frame.data(), DefaultCode.SET_KEY_SELECTOR);
      final boolean nativeVouch =
          defaultSenderOperation && hasSelector(frame.data(), DefaultCode.VOUCH_SELECTOR);

      boolean valueBalanceFailure = false;
      if (prepared && !nativeDefaultVerify && !nativeProof) {
        if (!frame.value().isZero() && balanceOf(activeUpdater, caller).lessThan(frame.value())) {
          // Revert-style failure: keeps the unspent execution gas.
          prepared = false;
          valueBalanceFailure = true;
        } else if (!topLevelSupport.chargeTransactionEntry(
            evmFrame, activeUpdater, resolvedTarget, !delegatedToDefaultCode)) {
          // EIP-2780 dispatch entry: NEW_ACCOUNT for value to an empty target, then the access to
          // a delegated target's delegation target, as for a top-level call.
          prepared = false;
          exceptionalPreparation = true;
        }
      }

      if (!prepared) {
        // The frame never executed: unwind its journal entries (target warmth, state charges).
        evmFrame.rollback();
        txContext.messageFrameStack().clear();
        execution.status = FrameReceipt.STATUS_FAILURE;
        execution.executionGasUsed =
            exceptionalPreparation
                ? frame.executionGasLimit()
                : frame.executionGasLimit() - evmFrame.getRemainingGas();
        context.recordFrameCompletion(i, execution.status, execution.executionGasUsed, 0L);
        if (valueBalanceFailure) {
          LOG.trace("Frame {} value transfer exceeds balance", i);
        }
      } else if (nativeProof) {
        final boolean holds =
            evmFrame.getRemainingGas() >= protocolVerifier.gasCost()
                && (transaction.proofsHoldUnder(messageCallProcessor.getPrecompiles())
                    || protocolVerifier.verify(frame.verifierInput(signatureHash)));
        txContext.messageFrameStack().clear();
        execution.status = holds ? FrameReceipt.STATUS_SUCCESS : FrameReceipt.STATUS_FAILURE;
        execution.executionGasUsed = frame.executionGasLimit();
        context.recordFrameCompletion(i, execution.status, execution.executionGasUsed, 0L);
      } else if (nativeDefaultVerify || nativeSetDelegate || nativeSetKey || nativeVouch) {
        final DefaultCodeOutcome outcome;
        if (nativeDefaultVerify) {
          outcome = executeDefaultVerifyCode(evmFrame, context, frame);
        } else if (nativeSetDelegate) {
          outcome = executeSetDelegate(evmFrame, context, frame);
        } else if (nativeSetKey) {
          outcome = executeSetKey(evmFrame, context, frame);
        } else {
          outcome = executeVouch(evmFrame, context, frame);
        }
        txContext.messageFrameStack().clear();
        if (outcome == DefaultCodeOutcome.SUCCESS) {
          evmFrame.getWorldUpdater().commit();
          execution.status = FrameReceipt.STATUS_SUCCESS;
          execution.executionGasUsed = frame.executionGasLimit() - evmFrame.getRemainingGas();
          context.recordFrameCompletion(
              i,
              execution.status,
              execution.executionGasUsed,
              frame.stateGasLimit() - evmFrame.getStateGasReservoir());
        } else {
          evmFrame.rollback();
          execution.status = FrameReceipt.STATUS_FAILURE;
          // A revert keeps the unspent execution gas, a halt consumes it.
          execution.executionGasUsed =
              outcome == DefaultCodeOutcome.HALT
                  ? frame.executionGasLimit()
                  : frame.executionGasLimit() - evmFrame.getRemainingGas();
          context.recordFrameCompletion(i, execution.status, execution.executionGasUsed, 0L);
        }
      } else {
        // Run the frame in the EVM.
        while (!txContext.messageFrameStack().isEmpty()) {
          final MessageFrame current = txContext.messageFrameStack().peekFirst();
          // A CREATE inside a frame pushes a contract-creation frame, which needs the creation
          // processor: run as a call it gets no nonce 1, no code deposit and no deposit charge.
          (current.getType() == MessageFrame.Type.CONTRACT_CREATION
                  ? contractCreationProcessor
                  : frameCallProcessor)
              .process(current);
        }
        final boolean success = evmFrame.getState() == MessageFrame.State.COMPLETED_SUCCESS;
        execution.status = success ? FrameReceipt.STATUS_SUCCESS : FrameReceipt.STATUS_FAILURE;
        // A proof frame is charged its full limit.
        execution.executionGasUsed =
            isProof
                ? frame.executionGasLimit()
                : frame.executionGasLimit() - evmFrame.getRemainingGas();
        execution.logs = success ? List.copyOf(evmFrame.getLogs()) : List.of();
        context.recordFrameCompletion(
            i,
            execution.status,
            execution.executionGasUsed,
            success ? frame.stateGasLimit() - evmFrame.getStateGasReservoir() : 0L);
      }

      // A failed VERIFY frame invalidates the whole transaction.
      if (frame.mode() == Frame.MODE_VERIFY && execution.status != FrameReceipt.STATUS_SUCCESS) {
        return TransactionProcessingResult.invalid(
            ValidationResult.invalid(
                TransactionInvalidReason.FRAME_VERIFICATION_FAILED,
                "VERIFY frame " + i + " failed"));
      }
      if (isProof && execution.status != FrameReceipt.STATUS_SUCCESS) {
        return TransactionProcessingResult.invalid(
            ValidationResult.invalid(
                TransactionInvalidReason.FRAME_VERIFICATION_FAILED,
                "the claim of PROOF frame " + i + " does not hold"));
      }

      // Atomic batch bookkeeping.
      if (batchUpdater != null) {
        if (execution.status == FrameReceipt.STATUS_FAILURE) {
          // Unroll: discard the batch's state, roll back the journal (which also zeroes the
          // executed batch frames' state-gas receipts and undoes refills to earlier receipts),
          // discard executed batch frames' logs, and skip the remaining batch frames.
          txContext.undoChanges(batchMark);
          for (int j = 0; j <= i; j++) {
            if (executions[j] != null && !executions[j].skipped) {
              // Frames at or after the batch start lose their logs.
              if (jInCurrentBatch(frames, j, i)) {
                executions[j].logs = List.of();
              }
            }
          }
          int j = i + 1;
          while (j < frames.size() && frames.get(j - 1).isAtomicBatch()) {
            skipUntil = j;
            j++;
          }
          batchUpdater = null;
        } else if (!frame.isAtomicBatch()) {
          // The batch terminator succeeded: commit the whole batch.
          batchUpdater.commit();
          batchUpdater = null;
        }
      }
    }

    context.setCurrentFrameIndex(frames.size());

    final Address payer = context.payer();
    if (payer == null) {
      return TransactionProcessingResult.invalid(
          ValidationResult.invalid(
              TransactionInvalidReason.FRAME_PAYMENT_NOT_APPROVED,
              "no frame approved payment for the transaction"));
    }
    // A mempool simulation stops after the validation prefix.
    if (lastPrefixFrame.isPresent()) {
      return TransactionProcessingResult.successful(
          List.of(), 0L, 0L, Bytes.EMPTY, Optional.empty(), validationResult);
    }

    // Settlement (EIP-8141 gas accounting).
    long txUnusedGas = 0L;
    long txStateGas = 0L;
    for (int i = 0; i < frames.size(); i++) {
      final long stateUsed = context.frameStateGasUsed(i);
      txUnusedGas += (frames.get(i).executionGasLimit() - executions[i].executionGasUsed);
      txUnusedGas += (frames.get(i).stateGasLimit() - stateUsed);
      txStateGas += stateUsed;
    }
    final long gasUsedBeforeRefund = standardGasLimit - txUnusedGas;
    final long refundCounter = txContext.gasRefunds().get();
    final long appliedRefund =
        Math.min(refundCounter, gasUsedBeforeRefund / gasCalculator.getMaxRefundQuotient());
    final long gasUsedAfterRefund = gasUsedBeforeRefund - appliedRefund;
    final long txExecutionGas = Math.max(gasUsedAfterRefund - txStateGas, calldataFloorGas);
    final long gasUsed = txExecutionGas + txStateGas;
    // EIP-7778: the block accounts execution gas before the refund.
    final long blockExecutionGas = Math.max(gasUsedBeforeRefund - txStateGas, calldataFloorGas);

    final FrameTransactionFees.Disbursement disbursement =
        FrameTransactionFees.disburse(
            maxCost, maxPriorityFeePerGas, gasUsed, baseFee, blobGas, blobBaseFee);
    // EIP-7928: the payer settles the fee and so is touched, even when it is not the sender.
    accessLocationTracker.ifPresent(t -> t.addTouchedAccount(payer));
    final MutableAccount payerAccount = worldUpdater.getOrCreate(payer);
    payerAccount.incrementBalance(disbursement.payerRefund());

    final Wei coinbaseWeiDelta = disbursement.priorityFeePaid();
    operationTracer.traceBeforeRewardTransaction(worldUpdater, transaction, coinbaseWeiDelta);
    TopLevelTransactionSupport.creditCoinbase(
        worldUpdater, miningBeneficiary, coinbaseWeiDelta, accessLocationTracker);

    worldUpdater.commit();

    final Set<Address> selfDestructs = Set.copyOf(txContext.selfDestructs());
    topLevelSupport.settleSelfDestructs(worldState, selfDestructs);
    if (clearEmptyAccounts) {
      worldState.clearAccountsThatAreEmpty();
    }

    // Build the frame receipts and the concatenated transaction logs.
    final List<FrameReceipt> frameReceipts = new ArrayList<>(frames.size());
    final List<Log> allLogs = new ArrayList<>();
    for (int i = 0; i < frames.size(); i++) {
      final FrameExecution execution = executions[i];
      frameReceipts.add(
          new FrameReceipt(
              execution.status,
              execution.executionGasUsed,
              context.frameStateGasUsed(i),
              execution.logs));
      allLogs.addAll(execution.logs);
    }

    operationTracer.traceEndTransaction(
        worldState.updater(), transaction, true, Bytes.EMPTY, allLogs, gasUsed, selfDestructs, 0L);

    // Built after self-destruct settlement and empty-account clearing, so the diff against the
    // transaction updater sees the final state, matching MainnetTransactionProcessor.
    final Optional<PartialBlockAccessView> partialBlockAccessView =
        accessLocationTracker.map(tracker -> tracker.createPartialBlockAccessView(worldState));

    final TransactionProcessingResult result =
        TransactionProcessingResult.successful(
            allLogs,
            gasUsed,
            maxGas - gasUsed,
            gasUsed,
            txStateGas,
            Bytes.EMPTY,
            partialBlockAccessView,
            validationResult);
    result.setExecutionGasUsedForBlock(blockExecutionGas);
    result.setFrameTransactionOutcome(
        new TransactionProcessingResult.FrameTransactionOutcome(payer, frameReceipts));
    return result;
  }

  /** Whether frame {@code j} belongs to the batch that frame {@code failedIndex} failed in. */
  private static boolean jInCurrentBatch(
      final List<Frame> frames, final int j, final int failedIndex) {
    if (j > failedIndex) {
      return false;
    }
    // Walk back from the failed frame to the batch start: every predecessor with the atomic
    // batch flag chains the batch backwards.
    int start = failedIndex;
    while (start > 0 && frames.get(start - 1).isAtomicBatch()) {
      start--;
    }
    return j >= start;
  }

  private static Wei balanceOf(final WorldUpdater worldUpdater, final Address address) {
    final Account account = worldUpdater.get(address);
    return account == null ? Wei.ZERO : account.getBalance();
  }

  /**
   * The protocol-defined default code of a VERIFY frame targeting an account without code, or one
   * delegated to the default code.
   *
   * @return how the approval ends
   */
  private DefaultCodeOutcome executeDefaultVerifyCode(
      final MessageFrame evmFrame, final FrameTransactionContext context, final Frame frame) {
    final int allowedScope = frame.allowedApprovalScope();
    if (allowedScope == 0 || !frame.data().isEmpty()) {
      return DefaultCodeOutcome.REVERT;
    }
    final DefaultCodeOutcome proven =
        provesAccountKey(evmFrame, context, context.currentFrame().resolvedTarget());
    if (proven != DefaultCodeOutcome.SUCCESS) {
      return proven;
    }
    return switch (ApproveOperation.attemptApproval(
        evmFrame, context, allowedScope, gasCalculator.stateGasCostCalculator())) {
      case SUCCESS -> DefaultCodeOutcome.SUCCESS;
      case REVERT -> DefaultCodeOutcome.REVERT;
      case OUT_OF_STATE_GAS, NONCE_OVERFLOW -> DefaultCodeOutcome.HALT;
    };
  }

  /**
   * Whether the transaction proves the key of the account, EIP-8141 {@code proves_key(tx,
   * *account_key(account))}. A keyed account's key is read from its storage as SLOADs by the
   * account; any other account's key is its address under the secp256k1 verifier.
   *
   * @return success if the key is proven, revert if it is not or the stored key size is not 32 to
   *     64, halt if a storage read is unaffordable
   */
  private DefaultCodeOutcome provesAccountKey(
      final MessageFrame evmFrame, final FrameTransactionContext context, final Address address) {
    final Account account = evmFrame.getWorldUpdater().get(address);
    if (account == null || !DefaultCode.isKeyedAccount(account.getCode())) {
      return provesKey(context, Address.SECP256K1_VERIFIER, Bytes32.leftPad(address.getBytes()))
          ? DefaultCodeOutcome.SUCCESS
          : DefaultCodeOutcome.REVERT;
    }
    final List<Bytes32> words = new ArrayList<>(3);
    for (int i = 0; i < 2; i++) {
      final Optional<Bytes32> word = sloadKeyWord(evmFrame, account, i);
      if (word.isEmpty()) {
        return DefaultCodeOutcome.HALT;
      }
      words.add(word.get());
    }
    final OptionalInt keySize = DefaultCode.storedKeySize(words.getFirst());
    if (keySize.isEmpty()) {
      return DefaultCodeOutcome.REVERT;
    }
    if (DefaultCode.keyWords(keySize.getAsInt()) > 2) {
      final Optional<Bytes32> word = sloadKeyWord(evmFrame, account, 2);
      if (word.isEmpty()) {
        return DefaultCodeOutcome.HALT;
      }
      words.add(word.get());
    }
    final DefaultCode.AccountKey key = DefaultCode.decodeKey(words);
    return provesKey(context, key.verifier(), key.key())
        ? DefaultCodeOutcome.SUCCESS
        : DefaultCodeOutcome.REVERT;
  }

  /**
   * EIP-8141 {@code proves_key}: whether a proof frame proves, under the verifier, a claim with the
   * key and the 32- or 40-byte signature hash as its message.
   */
  private static boolean provesKey(
      final FrameTransactionContext context, final Address verifier, final Bytes key) {
    final Bytes32 verifierWord = Bytes32.leftPad(verifier.getBytes());
    // A zero msg stands for the signature hash of its length.
    return context.hasClaim(verifierWord, ProofClaim.encode(key, Bytes32.ZERO))
        || context.hasClaim(verifierWord, ProofClaim.encode(key, ZERO_SIGNATURE_HASH_40));
  }

  /**
   * Reads a word of a keyed account's key as an SLOAD executed by the account: charges the warm or
   * cold access, warms the slot and records the read in the block access list.
   *
   * @return the word, or empty if the access is unaffordable
   */
  private Optional<Bytes32> sloadKeyWord(
      final MessageFrame evmFrame, final Account account, final int index) {
    final Address address = account.getAddress();
    final UInt256 slot = DefaultCode.KEY_SLOT.add(index);
    final Optional<Eip7928AccessList> accessList = evmFrame.getEip7928AccessList();
    accessList.ifPresent(list -> list.addTouchedAccount(address));
    final long cost =
        gasCalculator.getSloadOperationGasCost()
            + (evmFrame.warmUpStorage(address, slot)
                ? gasCalculator.getWarmStorageReadCost()
                : gasCalculator.getColdSloadCost());
    if (evmFrame.getRemainingGas() < cost) {
      return Optional.empty();
    }
    evmFrame.decrementRemainingGas(cost);
    final UInt256 value = account.getStorageValue(slot);
    accessList.ifPresent(list -> list.addSlotAccessForAccount(address, slot));
    return Optional.of(value);
  }

  private static boolean hasSelector(final Bytes data, final Bytes selector) {
    return data.size() >= selector.size() && data.slice(0, selector.size()).equals(selector);
  }

  /**
   * The set-delegate operation of the default code: gives the sender an EIP-7851 ECDSA-disabled
   * delegation to the delegate in the frame data, authorized by a proof of the sender's key.
   *
   * @return how the operation ends
   */
  private DefaultCodeOutcome executeSetDelegate(
      final MessageFrame evmFrame, final FrameTransactionContext context, final Frame frame) {
    final Bytes data = frame.data();
    final Address sender = context.sender();
    if (data.size() != SET_DELEGATE_DATA_LENGTH) {
      return DefaultCodeOutcome.REVERT;
    }
    final Bytes delegate = data.slice(SET_DELEGATE_SELECTOR.size());
    // DEFAULT_ACCOUNT is written only by the set-key operation, together with a key.
    if (delegate.isZero() || delegate.equals(DefaultCode.DEFAULT_ACCOUNT.getBytes())) {
      return DefaultCodeOutcome.REVERT;
    }
    final DefaultCodeOutcome proven = provesAccountKey(evmFrame, context, sender);
    if (proven != DefaultCodeOutcome.SUCCESS) {
      return proven;
    }
    return writeEcdsaDisabledDelegation(
            evmFrame,
            sender,
            Bytes.concatenate(CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX, delegate))
        ? DefaultCodeOutcome.SUCCESS
        : DefaultCodeOutcome.HALT;
  }

  /**
   * The set-key operation of the default code: stores the verifier and key in the frame data at
   * {@link DefaultCode#KEY_SLOT}, and makes the sender a keyed account if it is not one yet. A
   * proof of the sender's current key and one of the new key authorize it.
   *
   * @return how the operation ends
   */
  private DefaultCodeOutcome executeSetKey(
      final MessageFrame evmFrame, final FrameTransactionContext context, final Frame frame) {
    final Bytes data = frame.data();
    final Address sender = context.sender();
    if (data.size() < MIN_SET_KEY_DATA_LENGTH || data.size() > MAX_SET_KEY_DATA_LENGTH) {
      return DefaultCodeOutcome.REVERT;
    }
    final DefaultCodeOutcome proven = provesAccountKey(evmFrame, context, sender);
    if (proven != DefaultCodeOutcome.SUCCESS) {
      return proven;
    }
    final int verifierOffset = DefaultCode.SET_KEY_SELECTOR.size();
    final Address verifier = Address.wrap(data.slice(verifierOffset, Address.SIZE));
    final Bytes key = data.slice(verifierOffset + Address.SIZE);
    if (!provesKey(context, verifier, key)) {
      return DefaultCodeOutcome.REVERT;
    }
    final Account senderAccount = evmFrame.getWorldUpdater().get(sender);
    if ((senderAccount == null || !DefaultCode.isKeyedAccount(senderAccount.getCode()))
        && !writeEcdsaDisabledDelegation(evmFrame, sender, DefaultCode.keyedAccountCode())) {
      return DefaultCodeOutcome.HALT;
    }
    final List<UInt256> words = DefaultCode.encodeKey(verifier, key);
    for (int i = 0; i < words.size(); i++) {
      if (!sstoreKeyWord(evmFrame, sender, DefaultCode.KEY_SLOT.add(i), words.get(i))) {
        return DefaultCodeOutcome.HALT;
      }
    }
    return DefaultCodeOutcome.SUCCESS;
  }

  /**
   * The vouch operation of the default code: writes the value in the frame data at the key before
   * it in the sender's EIP-8565 vouch storage, as the VOUCH instruction does, authorized by a proof
   * of the sender's key. A zero value clears the vouch.
   *
   * @return how the operation ends
   */
  private DefaultCodeOutcome executeVouch(
      final MessageFrame evmFrame, final FrameTransactionContext context, final Frame frame) {
    final Bytes data = frame.data();
    final Address sender = context.sender();
    if (data.size() != VOUCH_DATA_LENGTH) {
      return DefaultCodeOutcome.REVERT;
    }
    final DefaultCodeOutcome proven = provesAccountKey(evmFrame, context, sender);
    if (proven != DefaultCodeOutcome.SUCCESS) {
      return proven;
    }
    if (evmFrame.getRemainingGas() < VouchOperation.VOUCH_GAS) {
      return DefaultCodeOutcome.HALT;
    }
    evmFrame.decrementRemainingGas(VouchOperation.VOUCH_GAS);
    final int keyOffset = DefaultCode.VOUCH_SELECTOR.size();
    evmFrame.setVouchStorageValue(
        sender,
        Bytes32.wrap(data.slice(keyOffset, Bytes32.SIZE)),
        Bytes32.wrap(data.slice(keyOffset + Bytes32.SIZE, Bytes32.SIZE)));
    return DefaultCodeOutcome.SUCCESS;
  }

  /**
   * Writes an ECDSA-disabled delegation for the sender, with the charges of the set-delegate
   * operation: the sender's account if it does not exist, the write, and the state of a new
   * indicator if the sender has no code. A keyed account replaces the indicator it holds, which
   * creates no state. The set-key operation writes the indicator only for a sender that is not
   * keyed, whose code is therefore empty, so it always pays for a new indicator.
   *
   * @return false if a charge is unaffordable
   */
  private boolean writeEcdsaDisabledDelegation(
      final MessageFrame evmFrame, final Address sender, final Bytes code) {
    final StateGasCostCalculator stateGas = gasCalculator.stateGasCostCalculator();
    final Account senderAccount = evmFrame.getWorldUpdater().get(sender);
    if ((senderAccount == null || senderAccount.isEmpty())
        && !evmFrame.consumeStateGas(stateGas.newAccountStateGas())) {
      return false;
    }
    final long writeGas = gasCalculator.getAccountWriteGasCost();
    if (evmFrame.getRemainingGas() < writeGas) {
      return false;
    }
    evmFrame.decrementRemainingGas(writeGas);
    if ((senderAccount == null || senderAccount.getCode().isEmpty())
        && !evmFrame.consumeStateGas(stateGas.authBaseStateGas())) {
      return false;
    }
    evmFrame.getWorldUpdater().getOrCreate(sender).setCode(code);
    return true;
  }

  /**
   * Writes a word of the sender's key as an SSTORE executed by the sender, with that instruction's
   * checks, charges, refunds and block access list records.
   *
   * @return false if the SSTORE would halt
   */
  private boolean sstoreKeyWord(
      final MessageFrame evmFrame,
      final Address address,
      final UInt256 slot,
      final UInt256 newValue) {
    final MutableAccount account = evmFrame.getWorldUpdater().getAccount(address);
    final Optional<Eip7928AccessList> accessList = evmFrame.getEip7928AccessList();
    accessList.ifPresent(list -> list.addTouchedAccount(address));
    final long remainingGas = evmFrame.getRemainingGas();
    if (account == null || remainingGas <= SStoreOperation.EIP_1706_MINIMUM) {
      return false;
    }
    final boolean slotIsWarm = evmFrame.warmUpStorage(address, slot);
    final long coldCost = slotIsWarm ? 0L : gasCalculator.getSStoreColdAccessGasCost();
    if (remainingGas < gasCalculator.getWarmStorageReadCost() + coldCost) {
      return false;
    }
    final Supplier<UInt256> currentValue =
        Suppliers.memoize(
            () -> {
              final UInt256 value = account.getStorageValue(slot);
              accessList.ifPresent(list -> list.addSlotAccessForAccount(address, slot));
              return value;
            });
    final Supplier<UInt256> originalValue =
        Suppliers.memoize(() -> account.getOriginalStorageValue(slot));
    final long cost =
        gasCalculator.slotAccessCost(newValue, currentValue, originalValue) + coldCost;
    if (remainingGas < cost) {
      return false;
    }
    evmFrame.decrementRemainingGas(cost);
    evmFrame.incrementGasRefund(
        gasCalculator.calculateStorageRefundAmount(newValue, currentValue, originalValue));
    final long storageSetStateGas = gasCalculator.stateGasCostCalculator().storageSetStateGas();
    final StorageTransition transition =
        StorageTransition.of(newValue, currentValue, originalValue);
    if (transition.isUnwoundSet()) {
      evmFrame.refillStateGasForStorageClear(address, slot, storageSetStateGas);
    } else if (transition.isStorageSet()
        && !evmFrame.consumeStateGasForStorageSet(address, slot, storageSetStateGas)) {
      return false;
    }
    account.setStorageValue(slot, newValue);
    accessList.ifPresent(list -> list.addSlotAccessForAccount(address, slot));
    return true;
  }
}
