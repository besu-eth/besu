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
package org.hyperledger.besu.evm.processor;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.ModificationNotAllowedException;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.contractvalidation.ContractValidationRule;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.log.TransferLogEmitter;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A contract creation message processor. */
public class ContractCreationProcessor extends AbstractMessageProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(ContractCreationProcessor.class);

  private final boolean requireCodeDepositToSucceed;

  private final long initialContractNonce;

  private final List<ContractValidationRule> contractValidationRules;

  /** Strategy for emitting ETH transfer logs (no-op before Amsterdam, EIP-7708 after). */
  private final TransferLogEmitter transferLogEmitter;

  /**
   * Instantiates a new Contract creation processor.
   *
   * @param evm the evm
   * @param requireCodeDepositToSucceed the require code deposit to succeed
   * @param contractValidationRules the contract validation rules
   * @param initialContractNonce the initial contract nonce
   * @param forceCommitAddresses the force commit addresses
   */
  public ContractCreationProcessor(
      final EVM evm,
      final boolean requireCodeDepositToSucceed,
      final List<ContractValidationRule> contractValidationRules,
      final long initialContractNonce,
      final Set<Address> forceCommitAddresses) {
    this(
        evm,
        requireCodeDepositToSucceed,
        contractValidationRules,
        initialContractNonce,
        forceCommitAddresses,
        TransferLogEmitter.NOOP);
  }

  /**
   * Instantiates a new Contract creation processor.
   *
   * @param evm the evm
   * @param requireCodeDepositToSucceed the require code deposit to succeed
   * @param contractValidationRules the contract validation rules
   * @param initialContractNonce the initial contract nonce
   */
  public ContractCreationProcessor(
      final EVM evm,
      final boolean requireCodeDepositToSucceed,
      final List<ContractValidationRule> contractValidationRules,
      final long initialContractNonce) {
    this(
        evm,
        requireCodeDepositToSucceed,
        contractValidationRules,
        initialContractNonce,
        Collections.emptySet(),
        TransferLogEmitter.NOOP);
  }

  /**
   * Instantiates a new Contract creation processor with transfer log emission support.
   *
   * @param evm the evm
   * @param requireCodeDepositToSucceed the require code deposit to succeed
   * @param contractValidationRules the contract validation rules
   * @param initialContractNonce the initial contract nonce
   * @param forceCommitAddresses the force commit addresses
   * @param transferLogEmitter strategy for emitting transfer logs
   */
  public ContractCreationProcessor(
      final EVM evm,
      final boolean requireCodeDepositToSucceed,
      final List<ContractValidationRule> contractValidationRules,
      final long initialContractNonce,
      final Set<Address> forceCommitAddresses,
      final TransferLogEmitter transferLogEmitter) {
    super(evm, forceCommitAddresses);
    this.requireCodeDepositToSucceed = requireCodeDepositToSucceed;
    this.contractValidationRules = contractValidationRules;
    this.initialContractNonce = initialContractNonce;
    this.transferLogEmitter = transferLogEmitter;
  }

  private static boolean accountExists(final Account account) {
    // EIP-684: a sent transaction or deployed code blocks creation; storage alone does not
    return account.getNonce() != 0 || account.hasCode();
  }

  @Override
  public void start(final MessageFrame frame) {
    if (LOG.isTraceEnabled()) {
      LOG.trace("Executing contract-creation");
    }
    try {

      final MutableAccount sender = frame.getWorldUpdater().getSenderAccount(frame);
      sender.decrementBalance(frame.getValue());

      Address contractAddress = frame.getContractAddress();
      final MutableAccount contract = frame.getWorldUpdater().getOrCreate(contractAddress);
      frame.getEip7928AccessList().ifPresent(t -> t.addTouchedAccount(contractAddress));
      if (accountExists(contract)) {
        LOG.trace(
            "Contract creation error: account has already been created for address {}",
            contractAddress);
        frame.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
        frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
        if (frame.isTracingEnabled()) {
          frame
              .getOperationTracer()
              .traceAccountCreationResult(
                  frame, Optional.of(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
        }
      } else {
        frame.addCreate(contractAddress);
        LOG.atTrace()
            .setMessage("EIP-8037 REC_ACCT_CREATED depth={} addr={}")
            .addArgument(frame.getDepth())
            .addArgument(contractAddress::toHexString)
            .log();
        contract.incrementBalance(frame.getValue());

        // Emit transfer log for nonzero value contract creation (no-op before Amsterdam)
        transferLogEmitter.emitTransferLog(
            frame, frame.getSenderAddress(), contractAddress, frame.getValue());

        contract.setNonce(initialContractNonce);
        contract.clearStorage();
        frame.setState(MessageFrame.State.CODE_EXECUTING);
      }
    } catch (final ModificationNotAllowedException ex) {
      LOG.trace("Contract creation error: attempt to mutate an immutable account");
      frame.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.ILLEGAL_STATE_CHANGE));
      frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
    }
  }

  @Override
  public void codeSuccess(final MessageFrame frame) {
    final Bytes contractCode =
        frame.getCreatedCode() == null ? frame.getOutputData() : frame.getCreatedCode().getBytes();

    // EIP-8298: a creation that adopted code through SETCODEFROM installs that code, which costs no
    // deposit. It must return no data; if it does, the creation fails and the adoption with it.
    final Optional<Code> adoptedCode = frame.getPendingCode(frame.getContractAddress());
    if (adoptedCode.isPresent()) {
      if (!contractCode.isEmpty()) {
        final Optional<ExceptionalHaltReason> haltReason =
            Optional.of(ExceptionalHaltReason.CODE_ADOPTION_WITH_RETURN_DATA);
        frame.setExceptionalHaltReason(haltReason);
        frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
        if (frame.isTracingEnabled()) {
          frame.getOperationTracer().traceAccountCreationResult(frame, haltReason);
        }
        return;
      }
      frame.writePendingCodeOfCreatedContract();
      // Reported as the deployed code, like the returned bytes of any other creation.
      frame.setOutputData(adoptedCode.get().getBytes());
      frame.setState(MessageFrame.State.COMPLETED_SUCCESS);
      if (frame.isTracingEnabled() && frame.isExtendedTracingEnabled()) {
        frame.getOperationTracer().traceAccountCreationResult(frame, Optional.empty());
      }
      return;
    }

    // Oversized contracts must fail without charging code deposit gas or state gas.
    // We must check this first.
    final Optional<ExceptionalHaltReason> firstValidationFailure =
        contractValidationRules.stream()
            .map(rule -> rule.validate(contractCode, frame, evm))
            .flatMap(Optional::stream)
            .findFirst();
    if (firstValidationFailure.isPresent()) {
      // EIP-8037: on code deposit validation failure (e.g. oversized code), trigger an
      // exceptional halt. handleStateGasHalt refunds execution-time state gas to the reservoir;
      // the transaction's top-frame preparation charges survive, since MainnetTransactionProcessor
      // put them beyond the undo mark before execution started.
      frame.setExceptionalHaltReason(firstValidationFailure);
      frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
      if (frame.isTracingEnabled()) {
        frame.getOperationTracer().traceAccountCreationResult(frame, firstValidationFailure);
      }
      return;
    }

    // Check and charge code deposit gas (execution gas) before state gas
    final long depositFee = evm.getGasCalculator().codeDepositGasCost(contractCode.size());
    if (frame.getRemainingGas() < depositFee) {
      LOG.trace(
          "Not enough gas to pay the code deposit fee for {}: "
              + "remaining gas = {} < {} = deposit fee",
          frame.getContractAddress(),
          frame.getRemainingGas(),
          depositFee);
      if (requireCodeDepositToSucceed) {
        LOG.trace("Contract creation error: insufficient funds for code deposit");
        frame.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
        frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
        if (frame.isTracingEnabled()) {
          frame
              .getOperationTracer()
              .traceAccountCreationResult(
                  frame, Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
        }
      } else {
        frame.setState(MessageFrame.State.COMPLETED_SUCCESS);
      }
      return;
    }
    frame.decrementRemainingGas(depositFee);

    // Only now charge state gas for code deposit (cpsb * codeSize).
    if (!frame.consumeStateGas(
        evm.getGasCalculator().stateGasCostCalculator().codeDepositStateGas(contractCode.size()))) {
      LOG.trace("Contract creation error: insufficient state gas for code deposit");
      // EIP-8037: code deposit OOG is an exceptional halt. handleStateGasHalt refunds the
      // execution-time state gas (including any spillover) to the reservoir; the transaction's
      // top-frame preparation charges are preserved, since MainnetTransactionProcessor put them
      // beyond the undo mark before execution started.
      frame.setExceptionalHaltReason(Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
      frame.setState(MessageFrame.State.EXCEPTIONAL_HALT);
      if (frame.isTracingEnabled()) {
        frame
            .getOperationTracer()
            .traceAccountCreationResult(frame, Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
      }
      return;
    }

    final MutableAccount contract = frame.getWorldUpdater().getOrCreate(frame.getContractAddress());
    contract.setCode(contractCode);
    LOG.atTrace()
        .setMessage("EIP-8037 REC_CODE_DEPOSIT depth={} addr={} len={}")
        .addArgument(frame.getDepth())
        .addArgument(() -> frame.getContractAddress().toHexString())
        .addArgument(contractCode.size())
        .log();
    LOG.trace(
        "Successful creation of contract {} with code of size {} (Gas remaining: {})",
        frame.getContractAddress(),
        contractCode.size(),
        frame.getRemainingGas());
    frame.setState(MessageFrame.State.COMPLETED_SUCCESS);
    if (frame.isTracingEnabled() && frame.isExtendedTracingEnabled()) {
      frame.getOperationTracer().traceAccountCreationResult(frame, Optional.empty());
    }
  }
}
