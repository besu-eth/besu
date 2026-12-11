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
package org.hyperledger.besu.ethereum.mainnet.systemcall;

import static org.hyperledger.besu.evm.frame.MessageFrame.DEFAULT_MAX_STACK_SIZE;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.getTarget;
import static org.hyperledger.besu.evm.worldstate.CodeDelegationHelper.hasCodeDelegation;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.StateGasCostCalculator;
import org.hyperledger.besu.evm.processor.AbstractMessageProcessor;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.tracer.BlockAwareOperationTracer;

import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SystemCallProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(SystemCallProcessor.class);

  /**
   * The gas limit as defined in <a
   * href="https://eips.ethereum.org/EIPS/eip-2935#block-processing">EIP-2935</a> This value is
   * independent of the gas limit of the block
   */
  private static final long SYSTEM_CALL_GAS_LIMIT = 30_000_000L;

  /**
   * EIP-8037: maximum number of SSTOREs the state-gas reservoir of a system call must be sized to
   * cover. The reservoir gets {@code STATE_BYTES_PER_STORAGE_SLOT * cpsb *
   * SYSTEM_MAX_SSTORES_PER_CALL} extra gas on top of {@link #SYSTEM_CALL_GAS_LIMIT}.
   */
  private static final long SYSTEM_MAX_SSTORES_PER_CALL = 16L;

  /** The system address */
  static final Address SYSTEM_ADDRESS =
      Address.fromHexString("0xfffffffffffffffffffffffffffffffffffffffe");

  private final MainnetTransactionProcessor mainnetTransactionProcessor;

  public SystemCallProcessor(final MainnetTransactionProcessor mainnetTransactionProcessor) {
    this.mainnetTransactionProcessor = mainnetTransactionProcessor;
  }

  /**
   * Processes a system call that must succeed, such as a request contract call. A missing contract
   * or a failed call invalidates the block.
   *
   * @param callAddress The address to call.
   * @param context The system call context. The input data to the system call.
   * @param inputData The input data to the system call.
   * @return The output of the system call.
   */
  public Bytes process(
      final Address callAddress,
      final BlockProcessingContext context,
      final Bytes inputData,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    final MessageFrame frame =
        execute(callAddress, context, inputData, accessLocationTracker)
            .orElseThrow(
                () ->
                    new SystemCallNoCodeAtAddressException(
                        "Invalid system call, no code at address " + callAddress));

    if (frame.getState() == MessageFrame.State.COMPLETED_SUCCESS) {
      return frame.getOutputData();
    }

    // The call must execute to completion
    LOG.error(
        "System call did not execute to completion - haltReason: {}, address: {}, frame state: {}",
        frame.getExceptionalHaltReason().orElse(ExceptionalHaltReason.NONE),
        callAddress,
        frame.getState());
    String errorMessage =
        frame
            .getExceptionalHaltReason()
            .map(haltReason -> "System call halted: " + haltReason.getDescription())
            .orElse("System call did not execute to completion");
    throw new RuntimeException(errorMessage);
  }

  /**
   * Processes a system call whose outcome does not affect block validity, such as the EIP-4788
   * beacon roots and EIP-2935 history storage calls. A failed call leaves no state changes, but its
   * accesses are still recorded in the block access list.
   *
   * @param callAddress The address to call.
   * @param context The system call context.
   * @param inputData The input data to the system call.
   * @param accessLocationTracker The EIP-7928 access tracker, if any.
   */
  public void processUnchecked(
      final Address callAddress,
      final BlockProcessingContext context,
      final Bytes inputData,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    execute(callAddress, context, inputData, accessLocationTracker)
        .ifPresentOrElse(
            frame -> {
              if (frame.getState() != MessageFrame.State.COMPLETED_SUCCESS) {
                LOG.warn(
                    "System call failed - haltReason: {}, address: {}",
                    frame.getExceptionalHaltReason().orElse(ExceptionalHaltReason.NONE),
                    callAddress);
              }
            },
            () -> LOG.warn("Invalid system call, no code at address {}", callAddress));
  }

  /**
   * Runs the system call, committing its state changes only if it succeeds.
   *
   * @return the completed frame, or empty if there is no code at the call address
   */
  private Optional<MessageFrame> execute(
      final Address callAddress,
      final BlockProcessingContext context,
      final Bytes inputData,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    WorldUpdater blockUpdater = context.getWorldState().updater();
    WorldUpdater systemCallUpdater = blockUpdater.updater();
    // EIP-7928: the account is read before we can know whether there is code to run, so an absent
    // system contract still belongs in the access list.
    if (accessLocationTracker.isPresent()) {
      accessLocationTracker.get().addTouchedAccount(callAddress);
    }

    final Account maybeContract = systemCallUpdater.get(callAddress);
    if (maybeContract == null || maybeContract.getCode().isEmpty()) {
      applyAccessLocationTracker(accessLocationTracker, context, systemCallUpdater);
      return Optional.empty();
    }

    final OperationTracer tracer =
        context.getOperationTracer() instanceof BlockAwareOperationTracer blockAwareTracer
                && blockAwareTracer.isSystemCallTracingEnabled()
            ? blockAwareTracer
            : OperationTracer.NO_TRACING;

    // The frame runs in a child updater, committed into systemCallUpdater on success, so the
    // accounts systemCallUpdater wraps still hold the pre-call state the access list diffs against.
    final MessageFrame frame =
        createMessageFrame(
            callAddress,
            systemCallUpdater.updater(),
            context.getBlockHeader(),
            context.getMiningBeneficiary(),
            context.getBlobGasPrice(),
            context.getBlockHashLookup(),
            inputData,
            accessLocationTracker,
            tracer);

    Deque<MessageFrame> stack = frame.getMessageFrameStack();
    while (!stack.isEmpty()) {
      final MessageFrame current = stack.peekFirst();
      mainnetTransactionProcessor.getMessageProcessor(current.getType()).process(current);
    }

    final boolean succeeded = frame.getState() == MessageFrame.State.COMPLETED_SUCCESS;
    if (succeeded) {
      // EIP-161: a system call leaves no empty account it created behind, such as the recipient of
      // a zero-value CALL that did not exist. An empty account that existed before the call, such
      // as SYSTEM_ADDRESS under an eth_simulateV1 state override, is kept, as in EELS and geth.
      for (final Account account : List.copyOf(systemCallUpdater.getTouchedAccounts())) {
        if (account.isEmpty() && blockUpdater.get(account.getAddress()) == null) {
          systemCallUpdater.deleteAccount(account.getAddress());
        }
      }
    }

    applyAccessLocationTracker(accessLocationTracker, context, systemCallUpdater);

    if (succeeded) {
      systemCallUpdater.commit();
      blockUpdater.commit();
    }
    return Optional.of(frame);
  }

  private static void applyAccessLocationTracker(
      final Optional<AccessLocationTracker> accessLocationTracker,
      final BlockProcessingContext context,
      final WorldUpdater systemCallUpdater) {
    accessLocationTracker.ifPresent(
        tracker ->
            context
                .getBlockAccessListBuilder()
                .ifPresent(builder -> builder.apply(tracker, systemCallUpdater)));
  }

  private MessageFrame createMessageFrame(
      final Address callAddress,
      final WorldUpdater worldUpdater,
      final ProcessableBlockHeader blockHeader,
      final Address miningBeneficiary,
      final Wei blobGasPrice,
      final BlockHashLookup blockHashLookup,
      final Bytes inputData,
      final Optional<AccessLocationTracker> maybeAccessLocationTracker,
      final OperationTracer operationTracer) {

    final AbstractMessageProcessor processor =
        mainnetTransactionProcessor.getMessageProcessor(MessageFrame.Type.MESSAGE_CALL);
    final GasCalculator gasCalculator = mainnetTransactionProcessor.getGasCalculator();
    final Account contract = worldUpdater.get(callAddress);
    final Optional<CodeDelegationHelper.Target> delegationTarget =
        delegationTarget(
            worldUpdater, contract, processor, gasCalculator, maybeAccessLocationTracker);

    MessageFrame.Builder builder =
        MessageFrame.builder()
            .maxStackSize(DEFAULT_MAX_STACK_SIZE)
            .worldUpdater(worldUpdater)
            .initialGas(SYSTEM_CALL_GAS_LIMIT)
            .originator(SYSTEM_ADDRESS)
            .gasPrice(Wei.ZERO)
            .blobGasPrice(blobGasPrice)
            .value(Wei.ZERO)
            .apparentValue(Wei.ZERO)
            .blockValues(blockHeader)
            .completer(__ -> {})
            .miningBeneficiary(miningBeneficiary)
            .type(MessageFrame.Type.MESSAGE_CALL)
            .address(callAddress)
            .contract(callAddress)
            .inputData(inputData)
            .sender(SYSTEM_ADDRESS)
            .blockHashLookup(blockHashLookup)
            .enableEvmV2(processor.runsOnEvmV2())
            // EIP-8037: seed the state-gas reservoir so state-gas growth alone cannot OOG the call.
            // The reservoir is sized to cover up to SYSTEM_MAX_SSTORES_PER_CALL storage-set
            // charges.
            // Pre-Amsterdam storageSetStateGas() is 0, so this seeds an empty reservoir (no
            // effect).
            .initialStateGasReservoir(systemCallStateGasReservoir())
            .code(
                delegationTarget
                    .map(CodeDelegationHelper.Target::code)
                    .orElseGet(() -> getCode(contract, processor)))
            .operationTracer(operationTracer);

    // From Amsterdam the system call runs as a top-level transaction, and execution-specs
    // create_evm warms the block's coinbase for it. Before that the coinbase stays cold.
    if (gasCalculator.stateGasCostCalculator().isActive()) {
      builder.eip2930AccessListWarmAddresses(Set.of(miningBeneficiary));
    }

    if (maybeAccessLocationTracker.isPresent()) {
      builder.eip7928AccessList(maybeAccessLocationTracker.get());
      maybeAccessLocationTracker.get().addTouchedAccount(callAddress);
    }

    final MessageFrame frame = builder.build();
    delegationTarget.ifPresent(
        target -> accessDelegationTarget(frame, target.address(), gasCalculator));
    return frame;
  }

  /**
   * EIP-7702: from Prague a system call to an account holding a delegation designator runs the code
   * of the delegation target, as a top-level call does. Before Prague the designator is ordinary
   * code and the call halts on 0xef.
   *
   * @return the delegation target and its code, or empty if the call runs the account's own code
   */
  private static Optional<CodeDelegationHelper.Target> delegationTarget(
      final WorldUpdater worldUpdater,
      final Account contract,
      final AbstractMessageProcessor processor,
      final GasCalculator gasCalculator,
      final Optional<AccessLocationTracker> accessLocationTracker) {
    if (contract == null
        || !processor.followsCodeDelegation()
        || !hasCodeDelegation(contract.getCode())) {
      return Optional.empty();
    }
    return Optional.of(
        getTarget(worldUpdater, gasCalculator::isPrecompile, contract, accessLocationTracker));
  }

  /**
   * Warms the delegation target. From Amsterdam (EIP-2780) the access is also charged, warm or
   * cold, as for the recipient of a top-level call.
   */
  private static void accessDelegationTarget(
      final MessageFrame frame, final Address target, final GasCalculator gasCalculator) {
    final boolean wasWarm = frame.warmUpAddress(target) || gasCalculator.isPrecompile(target);
    if (gasCalculator.stateGasCostCalculator().isActive()) {
      frame.decrementRemainingGas(
          wasWarm
              ? gasCalculator.getWarmStorageReadCost()
              : gasCalculator.getColdAccountAccessCost());
    }
  }

  private long systemCallStateGasReservoir() {
    final StateGasCostCalculator stateGasCalc =
        mainnetTransactionProcessor.getGasCalculator().stateGasCostCalculator();
    return stateGasCalc.storageSetStateGas() * SYSTEM_MAX_SSTORES_PER_CALL;
  }

  private Code getCode(final Account contract, final AbstractMessageProcessor processor) {
    if (contract == null) {
      return Code.EMPTY_CODE;
    }

    // Bonsai accounts may have a fully cached code, so we use that one
    if (contract.getCodeCache() != null) {
      return contract.getOrCreateCachedCode();
    }

    // Any other account can only use the cached jump dest analysis if available
    return processor.getOrCreateCachedJumpDest(contract.getCodeHash(), contract.getCode());
  }
}
