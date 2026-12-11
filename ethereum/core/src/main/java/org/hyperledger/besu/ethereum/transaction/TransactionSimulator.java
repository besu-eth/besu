/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.transaction;

import static org.hyperledger.besu.ethereum.mainnet.feemarket.ExcessBlobGasCalculator.calculateExcessBlobGasForParent;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;

import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.CallParameter;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StateOverride;
import org.hyperledger.besu.datatypes.StateOverrideMap;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.ChainId;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProcessableBlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.AccessLocationTracker;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.vm.DebugOperationTracer;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.stream.Stream;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import jakarta.validation.constraints.NotNull;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Used to process transactions for eth_call and eth_estimateGas.
 *
 * The processing won't affect the world state, it is used to execute read operations on the
 * blockchain or to estimate the transaction gas cost.
 */
public class TransactionSimulator {
  private static final Logger LOG = LoggerFactory.getLogger(TransactionSimulator.class);
  private static final Supplier<SignatureAlgorithm> SIGNATURE_ALGORITHM =
      Suppliers.memoize(SignatureAlgorithmFactory::getInstance);

  // Dummy signature for transactions to not fail being processed.
  private static final SECPSignature FAKE_SIGNATURE =
      SIGNATURE_ALGORITHM
          .get()
          .createSignature(
              SIGNATURE_ALGORITHM.get().getHalfCurveOrder(),
              SIGNATURE_ALGORITHM.get().getHalfCurveOrder(),
              (byte) 0);

  // TODO: Identify a better default from account to use, such as the registered
  // coinbase or an account currently unlocked by the client.
  static final Address DEFAULT_FROM =
      Address.fromHexString("0x0000000000000000000000000000000000000000");

  private final Blockchain blockchain;
  private final WorldStateArchive worldStateArchive;
  private final ProtocolSchedule protocolSchedule;
  private final MiningConfiguration miningConfiguration;
  private final SimulationTransactionProcessorFactory simulationTransactionProcessorFactory;
  private final long rpcGasCap;

  public TransactionSimulator(
      final Blockchain blockchain,
      final WorldStateArchive worldStateArchive,
      final ProtocolSchedule protocolSchedule,
      final MiningConfiguration miningConfiguration,
      final long rpcGasCap) {
    this.blockchain = blockchain;
    this.worldStateArchive = worldStateArchive;
    this.protocolSchedule = protocolSchedule;
    this.miningConfiguration = miningConfiguration;
    this.rpcGasCap = rpcGasCap;
    this.simulationTransactionProcessorFactory =
        new SimulationTransactionProcessorFactory(protocolSchedule);
  }

  public Optional<TransactionSimulatorResult> process(
      final CallParameter callParams,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final long blockNumber) {
    final BlockHeader header = blockchain.getBlockHeader(blockNumber).orElse(null);
    return process(
        callParams,
        Optional.empty(),
        transactionValidationParams,
        operationTracer,
        (mutableWorldState, transactionSimulatorResult) -> transactionSimulatorResult,
        header);
  }

  public Optional<TransactionSimulatorResult> process(
      final CallParameter callParams,
      final Optional<StateOverrideMap> maybeStateOverrides,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final BlockHeader blockHeader) {
    return process(
        callParams,
        maybeStateOverrides,
        transactionValidationParams,
        operationTracer,
        (mutableWorldState, transactionSimulatorResult) -> transactionSimulatorResult,
        blockHeader);
  }

  public Optional<TransactionSimulatorResult> processOnPending(
      final CallParameter callParams,
      final Optional<StateOverrideMap> maybeStateOverrides,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final ProcessableBlockHeader pendingBlockHeader) {

    try (final MutableWorldState disposableWorldState =
        duplicateWorldStateAtParent(pendingBlockHeader.getParentHash())) {
      WorldUpdater updater = getEffectiveWorldStateUpdater(disposableWorldState);

      // in order to trace the state diff we need to make sure that
      // the world updater always has a parent
      if (operationTracer instanceof DebugOperationTracer) {
        updater = updater.parentUpdater().isPresent() ? updater : updater.updater();
      }

      return processWithWorldUpdater(
          callParams,
          maybeStateOverrides,
          transactionValidationParams,
          operationTracer,
          pendingBlockHeader,
          updater,
          pendingBlockHeader.getCoinbase(),
          Optional.empty());
    } catch (final BlockStateCallException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public ProcessableBlockHeader simulatePendingBlockHeader() {
    final var chainHeadHeader = blockchain.getChainHeadHeader();
    final var currentProtocolSpec = protocolSchedule.getByBlockHeader(chainHeadHeader);
    final var timestamp =
        currentProtocolSpec
            .getSlotDuration()
            .plusSeconds(chainHeadHeader.getTimestamp())
            .toSeconds();

    final var simulatedBlockHeader =
        simulatePendingBlockHeader(
            protocolSchedule, miningConfiguration, chainHeadHeader, timestamp);

    LOG.trace("Simulated block header: {}", simulatedBlockHeader);

    return simulatedBlockHeader;
  }

  /**
   * The header of a pending block on a parent, as block building creates it.
   *
   * @param protocolSchedule the protocol schedule
   * @param miningConfiguration the mining configuration
   * @param parent the parent of the pending block
   * @param timestamp the timestamp of the pending block
   * @return the pending block header
   */
  public static ProcessableBlockHeader simulatePendingBlockHeader(
      final ProtocolSchedule protocolSchedule,
      final MiningConfiguration miningConfiguration,
      final BlockHeader parent,
      final long timestamp) {
    return BlockHeaderBuilder.createPending(
            protocolSchedule.getForNextBlockHeader(parent, timestamp),
            parent,
            miningConfiguration,
            timestamp,
            Optional.empty(),
            Optional.empty(),
            Optional.empty())
        .buildProcessableBlockHeader();
  }

  private MutableWorldState duplicateWorldStateAtParent(final Hash parentHash) {
    final var parentHeader =
        blockchain
            .getBlockHeader(parentHash)
            .orElseThrow(
                () ->
                    new IllegalStateException("Block with hash " + parentHash + " not available"));

    final Hash parentStateRoot = parentHeader.getStateRoot();
    return worldStateArchive
        .getWorldState(withBlockHeaderAndNoUpdateNodeHead(parentHeader))
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "World state not available for block "
                        + parentHeader.getNumber()
                        + " with state root "
                        + parentStateRoot));
  }

  public Optional<TransactionSimulatorResult> processAtHead(final CallParameter callParams) {
    final var chainHeadHash = blockchain.getChainHeadHash();
    return process(
        callParams,
        TransactionValidationParams.transactionSimulatorAllowExceedingBalance(),
        OperationTracer.NO_TRACING,
        (mutableWorldState, transactionSimulatorResult) -> transactionSimulatorResult,
        blockchain
            .getBlockHeader(chainHeadHash)
            .or(() -> blockchain.getBlockHeaderSafe(chainHeadHash))
            .orElse(null));
  }

  /**
   * Processes a transaction simulation with the provided parameters and executes pre-worldstate
   * close actions.
   *
   * @param callParams The call parameters for the transaction.
   * @param transactionValidationParams The validation parameters for the transaction.
   * @param operationTracer The tracer for capturing operations during processing.
   * @param preWorldStateCloseGuard The pre-worldstate close guard for executing pre-close actions.
   * @param header The block header.
   * @return An Optional containing the result of the processing.
   */
  public <U> Optional<U> process(
      final CallParameter callParams,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final PreCloseStateHandler<U> preWorldStateCloseGuard,
      final BlockHeader header) {
    return process(
        callParams,
        Optional.empty(),
        transactionValidationParams,
        operationTracer,
        preWorldStateCloseGuard,
        header);
  }

  /**
   * Processes a transaction simulation with the provided parameters and executes pre-worldstate
   * close actions.
   *
   * @param callParams The call parameters for the transaction.
   * @param maybeStateOverrides The map of state overrides to apply to the state for this
   *     transaction.
   * @param transactionValidationParams The validation parameters for the transaction.
   * @param operationTracer The tracer for capturing operations during processing.
   * @param preWorldStateCloseGuard The pre-worldstate close guard for executing pre-close actions.
   * @param header The block header.
   * @return An Optional containing the result of the processing.
   */
  public <U> Optional<U> process(
      final CallParameter callParams,
      final Optional<StateOverrideMap> maybeStateOverrides,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final PreCloseStateHandler<U> preWorldStateCloseGuard,
      final BlockHeader header) {
    return process(
        header,
        operationTracer,
        preWorldStateCloseGuard,
        (updater, miningBeneficiary) ->
            processWithWorldUpdater(
                callParams,
                maybeStateOverrides,
                transactionValidationParams,
                operationTracer,
                header,
                updater,
                miningBeneficiary,
                Optional.empty()));
  }

  /**
   * Simulates the original signed transaction without replacing its authenticated fields.
   *
   * @param transaction the signed transaction to validate and execute
   * @param transactionValidationParams the selected validation policy
   * @param operationTracer the tracer for capturing execution
   * @param preWorldStateCloseGuard the handler invoked before the temporary state is closed
   * @param header the selected block header
   * @return the simulation result, or empty if the selected state is unavailable
   */
  public <U> Optional<U> process(
      final Transaction transaction,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final PreCloseStateHandler<U> preWorldStateCloseGuard,
      final BlockHeader header) {
    return process(
        header,
        operationTracer,
        preWorldStateCloseGuard,
        (updater, miningBeneficiary) -> {
          final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(header);
          final Wei blobGasPrice =
              protocolSpec
                  .getFeeMarket()
                  .blobGasPricePerGas(
                      blockchain
                          .getBlockHeader(header.getParentHash())
                          .map(parent -> calculateExcessBlobGasForParent(protocolSpec, parent))
                          .orElse(BlobGas.ZERO));
          if (rpcGasCap > 0 && Long.compareUnsigned(transaction.getGasLimit(), rpcGasCap) > 0) {
            // The transaction's own validity, which does not depend on the selected state, comes
            // before the server's gas cap, so a malformed transaction reports its own error.
            // Within the cap, the transaction processor performs the same validation.
            final ValidationResult<TransactionInvalidReason> validity =
                protocolSpec
                    .getTransactionValidatorFactory()
                    .get()
                    .validate(
                        transaction,
                        header.getBaseFee(),
                        Optional.of(blobGasPrice),
                        transactionValidationParams);
            return Optional.of(
                new TransactionSimulatorResult(
                    transaction,
                    TransactionProcessingResult.invalid(
                        validity.isValid()
                            ? ValidationResult.invalid(
                                TransactionInvalidReason.EXCEEDS_TRANSACTION_GAS_LIMIT,
                                "Signed transaction gas limit exceeds the RPC gas cap of "
                                    + rpcGasCap)
                            : validity)));
          }
          final TransactionProcessingResult result =
              protocolSpec
                  .getTransactionProcessor()
                  .processTransaction(
                      updater,
                      header,
                      transaction,
                      miningBeneficiary,
                      operationTracer,
                      protocolSpec
                          .getPreExecutionProcessor()
                          .createBlockHashLookup(blockchain, header),
                      transactionValidationParams,
                      blobGasPrice,
                      Optional.empty());
          return Optional.of(new TransactionSimulatorResult(transaction, result));
        });
  }

  private <U> Optional<U> process(
      final BlockHeader header,
      final OperationTracer operationTracer,
      final PreCloseStateHandler<U> preWorldStateCloseGuard,
      final BiFunction<WorldUpdater, Address, Optional<TransactionSimulatorResult>> processor) {
    if (header == null) {
      return Optional.empty();
    }

    try (final MutableWorldState ws = getWorldState(header)) {

      WorldUpdater updater = getEffectiveWorldStateUpdater(ws);
      if (ws instanceof BonsaiWorldState bonsaiWorldState) {
        bonsaiWorldState.disableCacheMerkleTrieLoader();
      }
      // in order to trace the state diff we need to make sure that
      // the world updater always has a parent
      if (operationTracer instanceof DebugOperationTracer) {
        updater = updater.parentUpdater().isPresent() ? updater : updater.updater();
      }

      final var miningBeneficiary =
          protocolSchedule
              .getByBlockHeader(header)
              .getMiningBeneficiaryCalculator()
              .calculateBeneficiary(header);

      return preWorldStateCloseGuard.apply(ws, processor.apply(updater, miningBeneficiary));

    } catch (final BlockStateCallException e) {
      throw e;
    } catch (final Exception e) {
      LOG.atDebug()
          .setMessage("Transaction simulation failed for block {}: {}")
          .addArgument(header::toLogString)
          .addArgument(e::toString)
          .setCause(e)
          .log();
      return Optional.empty();
    }
  }

  public Optional<TransactionSimulatorResult> process(
      final CallParameter callParams, final Hash blockHeaderHash) {
    final BlockHeader header = blockchain.getBlockHeader(blockHeaderHash).orElse(null);
    return process(
        callParams,
        TransactionValidationParams.transactionSimulator(),
        OperationTracer.NO_TRACING,
        (mutableWorldState, transactionSimulatorResult) -> transactionSimulatorResult,
        header);
  }

  public Optional<TransactionSimulatorResult> process(
      final CallParameter callParams, final long blockNumber) {
    return process(
        callParams,
        TransactionValidationParams.transactionSimulator(),
        OperationTracer.NO_TRACING,
        blockNumber);
  }

  private MutableWorldState getWorldState(final BlockHeader header) {
    return worldStateArchive
        .getWorldState(withBlockHeaderAndNoUpdateNodeHead(header))
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Public world state not available for block " + header.toLogString()));
  }

  @NotNull
  public Optional<TransactionSimulatorResult> processWithWorldUpdater(
      final CallParameter callParams,
      final Optional<StateOverrideMap> maybeStateOverrides,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final ProcessableBlockHeader processableHeader,
      final WorldUpdater updater,
      final Address miningBeneficiary,
      final Optional<AccessLocationTracker> accessLocationTracker) {

    final long simulationGasCap =
        calculateSimulationGasCap(
            processableHeader, callParams.getGas(), processableHeader.getGasLimit());

    MainnetTransactionProcessor transactionProcessor =
        simulationTransactionProcessorFactory.getTransactionProcessor(
            processableHeader, maybeStateOverrides);

    // The blob fee is decided independently of the execution fee: a blob call without a positive
    // maxFeePerBlobGas runs with a blob base fee of 0 and pays no blob fee, as in Geth's eth_call,
    // and a positive maxFeePerBlobGas is priced at the block's blob base fee.
    BiFunction<ProtocolSpec, Optional<BlockHeader>, Wei> blobGasPricePerGasSupplier =
        (protocolSpec, maybeParentHeader) -> {
          if (isUnpricedBlobCall(callParams)) {
            return Wei.ZERO;
          }
          return protocolSpec
              .getFeeMarket()
              .blobGasPricePerGas(
                  maybeParentHeader
                      .map(parent -> calculateExcessBlobGasForParent(protocolSpec, parent))
                      .orElse(BlobGas.ZERO));
        };

    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(processableHeader);
    final BlockHashLookup blockHashLookup =
        protocolSpec
            .getPreExecutionProcessor()
            .createBlockHashLookup(blockchain, processableHeader);
    return processWithWorldUpdater(
        callParams,
        maybeStateOverrides,
        transactionValidationParams,
        operationTracer,
        processableHeader,
        updater,
        miningBeneficiary,
        simulationGasCap,
        transactionProcessor,
        blobGasPricePerGasSupplier,
        blockHashLookup,
        () -> FAKE_SIGNATURE,
        accessLocationTracker);
  }

  @NotNull
  public Optional<TransactionSimulatorResult> processWithWorldUpdater(
      final CallParameter callParams,
      final Optional<StateOverrideMap> maybeStateOverrides,
      final TransactionValidationParams transactionValidationParams,
      final OperationTracer operationTracer,
      final ProcessableBlockHeader processableHeader,
      final WorldUpdater updater,
      final Address miningBeneficiary,
      final long simulationGasCap,
      final MainnetTransactionProcessor transactionProcessor,
      final BiFunction<ProtocolSpec, Optional<BlockHeader>, Wei> blobGasPricePerGasCalculator,
      final BlockHashLookup blockHashLookup,
      final Supplier<SECPSignature> signatureSupplier,
      final Optional<AccessLocationTracker> accessLocationTracker) {

    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(processableHeader);
    final Address senderAddress = callParams.getSender().orElse(DEFAULT_FROM);

    final ProcessableBlockHeader blockHeaderToProcess;
    if (transactionValidationParams.isAllowExceedingBalance()
        && !transactionValidationParams.isPreserveCallerGasPricing()
        && processableHeader.getBaseFee().isPresent()) {
      blockHeaderToProcess =
          new BlockHeaderBuilder()
              .populateFrom(processableHeader)
              .baseFee(Wei.ZERO)
              .blockHeaderFunctions(protocolSpec.getBlockHeaderFunctions())
              .buildProcessableBlockHeader();
    } else {
      blockHeaderToProcess = processableHeader;
    }
    maybeStateOverrides.ifPresent(
        stateOverrides ->
            applyStateOverrides(
                updater, stateOverrides, transactionProcessor.getClearEmptyAccounts()));

    final long nonce =
        callParams
            .getNonce()
            .orElseGet(
                () ->
                    Optional.ofNullable(updater.get(senderAddress))
                        .map(Account::getNonce)
                        .orElse(0L));

    final Optional<BlockHeader> maybeParentHeader =
        blockchain.getBlockHeader(processableHeader.getParentHash());
    final Wei blobGasPrice = blobGasPricePerGasCalculator.apply(protocolSpec, maybeParentHeader);

    final Optional<Transaction> maybeTransaction =
        buildTransaction(
            callParams,
            transactionValidationParams,
            processableHeader,
            senderAddress,
            nonce,
            simulationGasCap,
            blobGasPrice,
            signatureSupplier);
    if (maybeTransaction.isEmpty()) {
      return Optional.empty();
    }

    final Transaction transaction = maybeTransaction.get();
    final TransactionProcessingResult result =
        transactionProcessor.processTransaction(
            updater,
            blockHeaderToProcess,
            transaction,
            miningBeneficiary,
            operationTracer,
            blockHashLookup,
            transactionValidationParams,
            blobGasPrice,
            accessLocationTracker);

    return Optional.of(new TransactionSimulatorResult(transaction, result));
  }

  /**
   * Applies the state overrides to the world updater.
   *
   * <p>Only an override that sets the nonce, balance, code, state or a non-empty stateDiff writes
   * the account; one that only moves a precompile leaves it untouched. Where EIP-161 is active, an
   * account that an override writes and leaves empty is deleted together with its storage, unless
   * the override sets a non-zero storage slot.
   *
   * @param updater the world updater to apply the overrides to
   * @param stateOverrides the state overrides, keyed by account address
   * @param clearEmptyAccounts whether EIP-161 is active at the simulated block
   */
  static void applyStateOverrides(
      final WorldUpdater updater,
      final StateOverrideMap stateOverrides,
      final boolean clearEmptyAccounts) {
    for (final Map.Entry<Address, StateOverride> entry : stateOverrides.entrySet()) {
      final Address address = entry.getKey();
      final StateOverride override = entry.getValue();
      if (!writesAccount(override)) {
        continue;
      }
      final MutableAccount account = updater.getOrCreate(address);
      applyOverrides(account, override);
      if (clearEmptyAccounts && account.isEmpty() && !setsNonZeroSlot(override)) {
        updater.deleteAccount(address);
      }
    }
  }

  private static boolean writesAccount(final StateOverride override) {
    return override.getNonce().isPresent()
        || override.getBalance().isPresent()
        || override.getCode().isPresent()
        || override.getState().isPresent()
        || override.getStateDiff().map(diff -> !diff.isEmpty()).orElse(false);
  }

  private static boolean setsNonZeroSlot(final StateOverride override) {
    return Stream.concat(
            override.getState().stream().flatMap(state -> state.values().stream()),
            override.getStateDiff().stream().flatMap(diff -> diff.values().stream()))
        .anyMatch(value -> !UInt256.fromHexString(value).isZero());
  }

  @VisibleForTesting
  protected static void applyOverrides(final MutableAccount account, final StateOverride override) {
    LOG.debug("applying overrides to state for account {}", account.getAddress());
    override.getNonce().ifPresent(account::setNonce);
    override.getBalance().ifPresent(account::setBalance);
    override.getCode().ifPresent(code -> account.setCode(Bytes.fromHexString(code)));
    override
        .getState()
        .ifPresent(
            d -> {
              account.clearStorage();
              d.forEach(
                  (key, value) ->
                      account.setStorageValue(
                          UInt256.fromHexString(key), UInt256.fromHexString(value)));
            });
    override
        .getStateDiff()
        .ifPresent(
            d ->
                d.forEach(
                    (key, value) ->
                        account.setStorageValue(
                            UInt256.fromHexString(key), UInt256.fromHexString(value))));
  }

  public long calculateSimulationGasCap(
      final ProcessableBlockHeader blockHeader,
      final OptionalLong maybeUserProvidedGasLimit,
      final long blockGasLimit) {
    final long simulationGasCap;

    if (maybeUserProvidedGasLimit.isPresent()) {
      long userProvidedGasLimit = maybeUserProvidedGasLimit.getAsLong();
      if (rpcGasCap > 0 && userProvidedGasLimit > rpcGasCap) {
        LOG.trace(
            "User provided gas limit {} is bigger than the value of rpc-gas-cap {}, setting simulation gas cap to the latter",
            userProvidedGasLimit,
            rpcGasCap);
        simulationGasCap = rpcGasCap;
      } else {
        LOG.trace("Using provided gas limit {} set as simulation gas cap", userProvidedGasLimit);
        simulationGasCap = userProvidedGasLimit;
      }
    } else {
      if (rpcGasCap > 0) {
        simulationGasCap = Math.min(rpcGasCap, blockGasLimit);
        LOG.trace(
            "No user provided gas limit, setting simulation gas cap to the value of min(rpc-gas-cap={},blockGasLimit={})={}",
            rpcGasCap,
            blockGasLimit,
            simulationGasCap);
      } else {
        simulationGasCap = blockGasLimit;
        LOG.trace(
            "No user provided gas limit and rpc-gas-cap option is not set, setting simulation gas cap to block gas limit {}",
            blockGasLimit);
      }
    }
    return simulationGasCap;
  }

  private Optional<Transaction> buildTransaction(
      final CallParameter callParams,
      final TransactionValidationParams transactionValidationParams,
      final ProcessableBlockHeader processableHeader,
      final Address senderAddress,
      final long nonce,
      final long gasLimit,
      final Wei blobGasPrice,
      final Supplier<SECPSignature> signatureSupplier) {

    final Wei value = callParams.getValue().orElse(Wei.ZERO);
    final Bytes payload = callParams.getPayload().orElse(Bytes.EMPTY);

    final Transaction.Builder transactionBuilder =
        Transaction.builder()
            .nonce(nonce)
            .gasLimit(gasLimit)
            .sender(senderAddress)
            .value(value)
            .payload(payload)
            .signature(signatureSupplier.get());

    callParams.getTo().ifPresent(transactionBuilder::to);

    // Set access list if present
    callParams.getAccessList().ifPresent(transactionBuilder::accessList);
    // Set versioned hashes if present
    callParams.getBlobVersionedHashes().ifPresent(transactionBuilder::versionedHashes);

    final boolean noPricingParametersPresent = noGasPriceParametersPresent(callParams);

    final Wei gasPrice;
    final Wei maxFeePerGas;
    final Wei maxPriorityFeePerGas;
    final Wei maxFeePerBlobGas;
    if (transactionValidationParams.isPreserveCallerGasPricing()) {
      // eth_simulateV1: use caller-provided gas pricing so fees are charged from sender's balance,
      // producing the correct stateRoot and block hash.
      gasPrice = callParams.getGasPrice().orElse(Wei.ZERO);
      // a gasPrice alone serves as both caps of a blob or code delegation transaction
      final Wei feeCapDefault =
          callParams.getMaxFeePerGas().isEmpty() && callParams.getMaxPriorityFeePerGas().isEmpty()
              ? gasPrice
              : Wei.ZERO;
      maxFeePerGas = callParams.getMaxFeePerGas().orElse(feeCapDefault);
      maxPriorityFeePerGas = callParams.getMaxPriorityFeePerGas().orElse(feeCapDefault);
      maxFeePerBlobGas = callParams.getMaxFeePerBlobGas().orElse(Wei.ZERO);
    } else if (transactionValidationParams.isAllowExceedingBalance()) {
      // eth_call: zero gas prices so callers don't need sufficient balance for gas.
      gasPrice = Wei.ZERO;
      maxFeePerGas = Wei.ZERO;
      maxPriorityFeePerGas = Wei.ZERO;
      // the blob fee is priced on its own: a positive cap is validated and charged, and an
      // omitted cap is 0 for an unpriced blob call, whose blobGasPrice is 0
      maxFeePerBlobGas = callParams.getMaxFeePerBlobGas().orElse(blobGasPrice);
    } else {
      if (noPricingParametersPresent) {
        // in case there are no gas price parameters,
        // then set the gas price to the min necessary to process the tx.
        gasPrice = processableHeader.getBaseFee().orElse(Wei.ZERO);
      } else {
        gasPrice = callParams.getGasPrice().orElse(Wei.ZERO);
      }
      maxFeePerGas = callParams.getMaxFeePerGas().orElse(gasPrice);
      maxPriorityFeePerGas = callParams.getMaxPriorityFeePerGas().orElse(gasPrice);
      maxFeePerBlobGas = callParams.getMaxFeePerBlobGas().orElse(blobGasPrice);
    }

    if (shouldSetGasPrice(callParams, processableHeader)) {
      transactionBuilder.gasPrice(gasPrice);
    }

    if (shouldSetMaxFeePerGas(callParams, processableHeader, noPricingParametersPresent)) {
      transactionBuilder.maxFeePerGas(maxFeePerGas).maxPriorityFeePerGas(maxPriorityFeePerGas);
    }

    if (shouldSetBlobGasPrice(callParams)) {
      transactionBuilder.maxFeePerBlobGas(maxFeePerBlobGas);
    }

    final List<CodeDelegation> authorizations = callParams.getCodeDelegationAuthorizations();
    if (!authorizations.isEmpty()) {
      transactionBuilder.codeDelegations(authorizations);
    }

    transactionBuilder.guessType();

    final ChainId callChainId = ChainId.fromOptional(callParams.getChainId());
    final ChainId scheduleChainId = protocolSchedule.getChainId();
    if (transactionBuilder.getTransactionType().requiresChainId()) {
      if (callChainId.isPresent()) {
        transactionBuilder.chainId(callChainId);
      } else {
        // needed to make some transactions valid
        transactionBuilder.chainId(scheduleChainId.isPresent() ? scheduleChainId : ChainId.of(1));
      }
    } else if (callChainId.isPresent() && !callChainId.equals(scheduleChainId)) {
      // a legacy call keeps a chainId for another chain, so that the transaction validator rejects
      // it, as it rejects a typed call for another chain
      transactionBuilder.chainId(callChainId);
    }

    final Transaction transaction = transactionBuilder.build();
    return Optional.ofNullable(transaction);
  }

  public WorldUpdater getEffectiveWorldStateUpdater(final MutableWorldState publicWorldState) {
    return publicWorldState.updater();
  }

  public Optional<Boolean> doesAddressExistAtHead(final Address address) {
    final BlockHeader header = blockchain.getChainHeadHeader();
    try (final MutableWorldState worldState =
        worldStateArchive.getWorldState(withBlockHeaderAndNoUpdateNodeHead(header)).orElseThrow()) {
      return doesAddressExist(worldState, address, header);
    } catch (final Exception ex) {
      return Optional.empty();
    }
  }

  public Optional<Boolean> doesAddressExist(
      final MutableWorldState worldState, final Address address, final BlockHeader header) {
    if (header == null) {
      return Optional.empty();
    }
    if (worldState == null) {
      return Optional.empty();
    }

    return Optional.of(worldState.get(address) != null);
  }

  private boolean shouldSetGasPrice(
      final CallParameter callParams, final ProcessableBlockHeader header) {
    if (header.getBaseFee().isEmpty()) {
      return true;
    }

    // if maxPriorityFeePerGas and maxFeePerGas are not set, use gasPrice
    return callParams.getMaxPriorityFeePerGas().isEmpty() && callParams.getMaxFeePerGas().isEmpty();
  }

  private boolean shouldSetMaxFeePerGas(
      final CallParameter callParams,
      final ProcessableBlockHeader header,
      final boolean noGasPriceParametersPresent) {

    // blob and code delegation transactions carry dynamic fees, so a gasPrice serves as both caps
    if (shouldSetBlobGasPrice(callParams)
        || !callParams.getCodeDelegationAuthorizations().isEmpty()) {
      return true;
    }

    // dynamic fees make an EIP-1559 transaction, which a fork without a base fee rejects, rather
    // than being dropped
    if (callParams.getMaxPriorityFeePerGas().isPresent()
        || callParams.getMaxFeePerGas().isPresent()) {
      return true;
    }

    // a call without fees defaults to EIP-1559 only where the chain and block support it
    return noGasPriceParametersPresent
        && protocolSchedule.getChainId().isPresent()
        && header.getBaseFee().isPresent();
  }

  private boolean noGasPriceParametersPresent(final CallParameter callParams) {
    // Return true if all gas price parameters are empty
    return callParams.getMaxPriorityFeePerGas().isEmpty()
        && callParams.getMaxFeePerGas().isEmpty()
        && callParams.getGasPrice().isEmpty();
  }

  /**
   * A blob call, one that carries blob versioned hashes or a max fee per blob gas, is unpriced when
   * its max fee per blob gas is omitted or zero. It runs with a blob base fee of 0 and pays no blob
   * fee. A {@code strict} call is validated as a transaction and keeps the block's blob base fee.
   */
  private static boolean isUnpricedBlobCall(final CallParameter callParams) {
    return !callParams.getStrict().orElse(false)
        && callParams
            .getMaxFeePerBlobGas()
            .map(Wei::isZero)
            .orElseGet(() -> callParams.getBlobVersionedHashes().isPresent());
  }

  private boolean shouldSetBlobGasPrice(final CallParameter callParams) {
    if (protocolSchedule.getChainId().isAbsent()) {
      return false;
    }
    return callParams.getBlobVersionedHashes().isPresent();
  }
}
