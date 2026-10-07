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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.engine;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID_BLOCK_HASH;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.Configuration.FAIL_ON_UNKNOWN_BUT_EMPTY;
import static org.hyperledger.besu.metrics.BesuMetricCategory.BLOCK_PROCESSING;

import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator;
import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcRequestException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.OrderedExecutionJsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ExecutionPayloadV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.JsonRpcParameterException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.NewPayloadRequestParametersV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadPostExecutionValidationResultV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV1;
import org.hyperledger.besu.ethereum.chain.BadBlockCause;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.BlockHeaderFunctions;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.encoding.FrameFieldException;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.parallelization.MainnetParallelBlockProcessor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.Executor;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.tuweni.bytes.Bytes;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Extends {@link OrderedExecutionJsonRpcMethod} so that {@code engine_newPayload} calls (and those
 * of the whole sealed V1-V5 hierarchy) are processed in the order they have been received, and
 * after the {@code engine_forkchoiceUpdated} calls received before them: a newPayload racing ahead
 * of an FCU for the same or a related block could otherwise be observed out of order.
 */
public sealed class EngineNewPayloadV1<
        EP extends ExecutionPayloadV1, NPRP extends NewPayloadRequestParametersV1<? extends EP>>
    extends OrderedExecutionJsonRpcMethod permits EngineNewPayloadV2 {

  private static final Logger LOG = LoggerFactory.getLogger(EngineNewPayloadV1.class);
  private static final Hash OMMERS_HASH_CONSTANT = Hash.EMPTY_LIST_HASH;
  private static final BlockHeaderFunctions HEADER_FUNCTIONS = new MainnetBlockHeaderFunctions();
  private final EthPeers ethPeers;
  private long lastExecutionTimeInNs = 0L;
  private long lastInvalidWarn = 0L;
  protected final MergeMiningCoordinator mergeCoordinator;

  @Override
  protected Logger logger() {
    return LOG;
  }

  public EngineNewPayloadV1(
      final ConstructorArguments constructorArguments,
      final HardforkId minSupportedFork,
      final HardforkId firstUnsupportedFork) {
    super(
        constructorArguments,
        minSupportedFork,
        firstUnsupportedFork,
        EngineOrderPrecedence.NEW_PAYLOAD);
    this.mergeCoordinator =
        checkNotNull(constructorArguments.mergeCoordinator(), "mergeCoordinator must not be null");
    this.ethPeers = constructorArguments.ethPeers();

    constructorArguments
        .metricsSystem()
        .createLongGauge(
            BLOCK_PROCESSING,
            "execution_time_head",
            "The execution time of the last block (head)",
            this::getLastExecutionTime);
  }

  @Override
  public String getName() {
    return RpcMethod.ENGINE_NEW_PAYLOAD_V1.getMethodName();
  }

  @Override
  public JsonRpcResponse syncResponse(final JsonRpcRequestContext requestContext) {
    engineCallListener.executionEngineCalled();
    // work competing with the block's execution can stop before the checks below
    mergeContext.get().fireNewUnverifiedPayloadEvent();

    final Object reqId = requestContext.getRequest().getId();

    final NPRP requestParameters;
    try {
      // 1. Client software MUST validate that all transactions have non-zero length (at least 1
      // byte). Client software MUST run this validation in all cases even if this branch or any
      // other branches of the block tree are in an active sync process.
      // the validation is done during the deserialization process
      requestParameters = readRequestParameters(requestContext);
    } catch (final InvalidRequestParametersException e) {
      // 6. Client software MUST respond to this method call in the following way:
      // {status: INVALID, latestValidHash: null, validationError: errorMessage | null} if
      // transactions contain zero length or invalid entries
      return processParametersParsingException(reqId, e);
    }

    final EP blockParam = requestParameters.payloadParameter();

    final ValidationResult<RpcErrorType> forkValidationResult =
        validateForkSupported(blockParam.getTimestamp());
    if (!forkValidationResult.isValid()) {
      return new JsonRpcErrorResponse(reqId, forkValidationResult);
    }

    final ValidationResult<RpcErrorType> parameterValidationResult =
        validateParameters(requestParameters);

    if (!parameterValidationResult.isValid()) {
      return new JsonRpcErrorResponse(reqId, parameterValidationResult.getInvalidReason());
    }

    // 2. Client software MUST validate blockHash value as being equivalent to
    // Keccak256(RLP(ExecutionBlockHeader)), where ExecutionBlockHeader is the execution layer block
    // header (the former PoW block header structure). Fields of this object are set to the
    // corresponding payload values and constant values according to the Block structure section of
    // EIP-3675, extended with the corresponding section of EIP-4399. Client software MUST run this
    // validation in all cases even if this branch or any other branches of the block tree are in an
    // active sync process.
    // the body memoizes its transactions root, which the body validation needs again
    final BlockBody blockBody = createBlockBody(blockParam);
    final BlockHeaderBuilder blockHeaderBuilder = BlockHeaderBuilder.create();
    setBlockHeaderFields(blockHeaderBuilder, requestParameters);
    blockHeaderBuilder.transactionsRoot(blockBody.getTransactionsRoot());
    final BlockHeader newBlockHeader = blockHeaderBuilder.buildBlockHeader();

    // ensure the block hash matches the blockParam hash
    // this must be done before any other check
    if (!newBlockHeader.getHash().equals(blockParam.getBlockHash())) {
      String errorMessage =
          String.format(
              "Computed block hash %s does not match block hash parameter %s",
              newBlockHeader.getBlockHash(), blockParam.getBlockHash());
      logger().debug(errorMessage);
      // 6. Client software MUST respond to this method call in the following way:
      // {status: INVALID_BLOCK_HASH, latestValidHash: null, validationError: errorMessage | null}
      // if the blockHash validation has failed
      return respondWithInvalid(reqId, blockParam, null, getInvalidBlockHashStatus(), errorMessage);
    }

    final Optional<BlockHeader> maybeParentHeader =
        protocolContext.getBlockchain().getBlockHeader(blockParam.getParentHash());

    final Optional<String> maybeBadBlockError;
    if (mergeCoordinator.isBadBlock(blockParam.getBlockHash())) {
      maybeBadBlockError = Optional.of("Block is a known bad block.");
    } else if (maybeParentHeader.isEmpty()) {
      maybeBadBlockError =
          mergeCoordinator
              .checkAndMarkBadDescendant(newBlockHeader)
              .map(BadBlockCause::getDescription);
    } else {
      // a parent that made it onto the chain cannot be bad, a stale entry, e.g. left by a
      // transient local failure, must not condemn its descendants
      maybeBadBlockError = Optional.empty();
    }
    if (maybeBadBlockError.isPresent()) {
      return respondWithInvalid(
          reqId,
          blockParam,
          mergeCoordinator.getLatestValidHashOfBadBlock(blockParam.getBlockHash()).orElse(null),
          INVALID,
          maybeBadBlockError.get());
    }

    final var unvalidatedBlock = new Block(newBlockHeader, blockBody);

    // 3. Client software MAY initiate a sync process if requisite data for payload validation is
    // missing. Sync process is specified in the Sync section.
    final boolean needsSync = maybeParentHeader.isEmpty();
    // Only start backward sync when the initial sync is done
    if (needsSync && mergeContext.get().isInitialSyncDone()) {
      logger()
          .atDebug()
          .setMessage("Parent of block {} is not present, append it to backward sync")
          .addArgument(unvalidatedBlock::toLogString)
          .log();
      appendNewPayloadToSync(unvalidatedBlock, blockParam);
    }

    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(newBlockHeader);

    // 4. Client software MUST validate the payload if it extends the canonical chain, and requisite
    // data for the validation is locally available. The validation process is specified in the
    // Payload validation section.
    // 5. Client software MAY NOT validate the payload if the payload doesn't belong to the
    // canonical chain.
    final ValidationResult<RpcErrorType> versionSpecificBlockValidationResult =
        validateNewBlock(unvalidatedBlock, protocolSpec, maybeParentHeader, requestParameters);
    if (!versionSpecificBlockValidationResult.isValid()) {
      // engine_newPayloadV3, step 3.2: a mismatch of the blob versioned hashes is answered with
      // {status: INVALID, latestValidHash: null, validationError: errorMessage | null}
      final Hash latestValidHash =
          versionSpecificBlockValidationResult.getInvalidReason()
                  == RpcErrorType.INVALID_VERSIONED_HASH_PARAMS
              ? null
              : mergeCoordinator.getLatestValidAncestor(blockParam.getParentHash()).orElse(null);
      return respondWithInvalid(
          reqId,
          blockParam,
          latestValidHash,
          INVALID,
          versionSpecificBlockValidationResult.getErrorMessage());
    }

    // block is now valid and can be processed
    final Block block = unvalidatedBlock;

    mergeContext.get().fireNewPayloadEvent(newBlockHeader);

    // do we already have this payload?
    if (protocolContext.getBlockchain().getBlockByHash(block.getHash()).isPresent()) {
      logger()
          .atDebug()
          .setMessage("block {} already present")
          .addArgument(newBlockHeader::toLogString)
          .log();
      return respondWithValidStatus(
          reqId, blockParam, block.getHash(), PayloadPostExecutionValidationResultV1.SUCCESS);
    }

    if (needsSync) {
      // 6. Client software MUST respond to this method call in the following way:
      // {status: SYNCING, latestValidHash: null, validationError: null} if requisite data for the
      // payload's acceptance or validation is missing
      return respondWithSyncing(reqId, blockParam);
    }

    // an ancestor is always found here: the parent header is present in the chain (needsSync is
    // false) and getLatestValidAncestor only returns empty when it is not; this is also why Besu
    // never responds with ACCEPTED — a payload whose parent is known is always fully validated,
    // even when it does not extend the canonical chain
    final Hash latestValidAncestor =
        mergeCoordinator
            .getLatestValidAncestor(newBlockHeader)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Internal error: latestValidAncestor should always be present at this point"));

    // recover senders in the background to speed up execution; the transactions are not validated
    // yet, so the recovery is stopped as soon as execution ends, whatever its outcome
    final SignatureRecoveryPrecomputation signatureRecovery =
        SignatureRecoveryPrecomputation.start(
            mergeCoordinator.getEthScheduler(),
            blockParam.getTransactions(),
            protocolSpec.getBlockProcessor() instanceof MainnetParallelBlockProcessor);

    // execute block and return result response
    final long startTimeNs = System.nanoTime();
    final BlockProcessingResult executionResult;
    try {
      executionResult = rememberBlock(block, blockParam);
    } finally {
      signatureRecovery.cancel();
    }
    if (executionResult.isSuccessful()) {
      final PayloadPostExecutionValidationResultV1 postExecutionResult =
          validatePostExecution(reqId, requestParameters, block, executionResult);

      lastExecutionTimeInNs = System.nanoTime() - startTimeNs;
      logImportedBlockInfo(
          block, lastExecutionTimeInNs, executionResult.getNbParallelizedTransactions());
      return respondWithValid(
          reqId, blockParam, newBlockHeader, executionResult, postExecutionResult);
    } else {
      logger().debug("New payload is invalid: {}", executionResult);
      if (executionResult.isWorldStateUnavailable()) {
        // we respond with SYNCING here to ensure a VALID newPayload is not marked INVALID.
        // however besu should not trigger a worldstate resync until/unless this chain is
        // finalized via forkchoiceUpdated.
        return respondWithSyncing(reqId, blockParam);
      }
      if (executionResult.isLocalFailure()) {
        return new JsonRpcErrorResponse(reqId, RpcErrorType.INTERNAL_ERROR);
      }
      protocolContext.getBadBlockManager().addLatestValidHash(block.getHash(), latestValidAncestor);
      return respondWithInvalid(
          reqId,
          blockParam,
          latestValidAncestor,
          INVALID,
          executionResult.errorMessage.orElse("N/A"));
    }
  }

  protected ExecutionPayloadV1 readPayloadParameter(final JsonRpcRequestContext requestContext) {
    final ExecutionPayloadV1 blockParam;
    try {
      blockParam =
          requestContext.getRequiredParameter(
              0, getPayloadParameterClass(), FAIL_ON_UNKNOWN_BUT_EMPTY);
    } catch (JsonRpcParameterException e) {
      throw new InvalidRequestParametersException(
              "Invalid engine payload parameter (index 0)",
              RpcErrorType.INVALID_ENGINE_NEW_PAYLOAD_PARAMS,
              e)
          .withRawTransactions(readRawTransactions(requestContext));
    }
    return blockParam;
  }

  /**
   * The request's {@code transactions} entries as they arrived, before any decoding. Used only to
   * describe a decoding failure, so anything unexpected yields an empty list rather than throwing:
   * this runs on a path that is already reporting an error.
   *
   * @param requestContext the request whose payload failed to deserialise
   * @return the raw transaction strings, or an empty list when they cannot be read
   */
  private static List<String> readRawTransactions(final JsonRpcRequestContext requestContext) {
    final Object[] params = requestContext.getRequest().getParams();
    if (params == null || params.length == 0) {
      return List.of();
    }
    // The payload arrives as a Map over the wire, where Jackson binds the untyped params, but as a
    // JsonNode from callers that hand the engine method a parsed tree -- evmtool's engine-test
    // does. Both have to be understood, or the failing entry cannot be identified.
    return switch (params[0]) {
      case Map<?, ?> payload when payload.get("transactions") instanceof List<?> transactions ->
          transactions.stream().map(tx -> tx instanceof String hex ? hex : null).toList();
      case JsonNode payload when payload.path("transactions").isArray() -> {
        final List<String> transactions = new ArrayList<>();
        payload
            .path("transactions")
            .forEach(tx -> transactions.add(tx.isTextual() ? tx.asText() : null));
        yield transactions;
      }
      case null, default -> List.of();
    };
  }

  @SuppressWarnings("unchecked")
  protected NPRP readRequestParameters(final JsonRpcRequestContext requestContext) {
    final int requestNumOfParams = requestContext.getRequest().getParamLength();
    if (requestNumOfParams != getNumberOfParameters()) {
      throw new InvalidRequestParametersException(
          "Expected %d parameters but got %d"
              .formatted(getNumberOfParameters(), requestNumOfParams),
          RpcErrorType.INVALID_PARAM_COUNT);
    }
    return (NPRP) new NewPayloadRequestParametersV1<>(readPayloadParameter(requestContext));
  }

  protected int getNumberOfParameters() {
    return 1;
  }

  protected Class<? extends ExecutionPayloadV1> getPayloadParameterClass() {
    return ExecutionPayloadV1.class;
  }

  /**
   * Responds to a payload that was just executed and imported. Overridable so variants can answer
   * with data derived from block processing (e.g. the EIP-8025 execution witness), or with an error
   * if they cannot produce it; the default responds with the standard VALID payload status.
   *
   * <p>Note this covers only the freshly-executed path: a payload whose block is already present
   * returns VALID without passing through here.
   *
   * @param requestId the JSON-RPC request id
   * @param param the execution payload parameter
   * @param newBlockHeader the header of the imported block
   * @param executionResult the result of processing the block
   * @param postExecutionResult the post-execution validation result
   * @return the JSON-RPC response
   */
  protected JsonRpcResponse respondWithValid(
      final Object requestId,
      final ExecutionPayloadV1 param,
      final BlockHeader newBlockHeader,
      final BlockProcessingResult executionResult,
      final PayloadPostExecutionValidationResultV1 postExecutionResult) {
    return respondWithValidStatus(requestId, param, newBlockHeader.getHash(), postExecutionResult);
  }

  private JsonRpcResponse respondWithValidStatus(
      final Object requestId,
      final ExecutionPayloadV1 param,
      final Hash validHash,
      final PayloadPostExecutionValidationResultV1 postExecutionResult) {
    logNewPayloadResponse(param, validHash, VALID);
    return new JsonRpcSuccessResponse(
        requestId, createValidPayloadStatus(validHash, postExecutionResult));
  }

  protected PayloadStatusV1 createValidPayloadStatus(
      final Hash latestValidHash,
      final PayloadPostExecutionValidationResultV1 postExecutionResult) {
    return new PayloadStatusV1(VALID, latestValidHash);
  }

  protected void logNewPayloadResponse(
      final ExecutionPayloadV1 param, final Hash latestValidHash, final EngineStatus status) {
    logger()
        .atDebug()
        .setMessage(
            "New payload: number: {}, hash: {}, parentHash: {}, latestValidHash: {}, status: {}")
        .addArgument(param::getBlockNumber)
        .addArgument(param::getBlockHash)
        .addArgument(param::getParentHash)
        .addArgument(
            () -> latestValidHash == null ? null : latestValidHash.getBytes().toHexString())
        .addArgument(status::name)
        .log();
  }

  private JsonRpcResponse respondWithSyncing(
      final Object requestId, final ExecutionPayloadV1 param) {
    logNewPayloadResponse(param, null, SYNCING);
    return new JsonRpcSuccessResponse(requestId, createSyncingPayloadStatus());
  }

  protected PayloadStatusV1 createSyncingPayloadStatus() {
    return new PayloadStatusV1(SYNCING);
  }

  JsonRpcResponse respondWithInvalid(final Object requestId, final String validationError) {
    return respondWithInvalid(requestId, null, null, INVALID, validationError);
  }

  JsonRpcResponse respondWithInvalid(
      final Object requestId,
      final ExecutionPayloadV1 param,
      final Hash latestValidHash,
      final EngineStatus invalidStatus,
      final String validationError) {
    if (!INVALID.equals(invalidStatus) && !INVALID_BLOCK_HASH.equals(invalidStatus)) {
      throw new IllegalArgumentException(
          "Don't call respondWithInvalid() with non-invalid status of " + invalidStatus.toString());
    }
    final String invalidBlockLogMessage =
        String.format(
            "Invalid new payload: number: %s, hash: %s, parentHash: %s, latestValidHash: %s, status: %s, validationError: %s",
            param == null ? null : param.getBlockNumber(),
            param == null ? null : param.getBlockHash(),
            param == null ? null : param.getParentHash(),
            latestValidHash == null ? null : latestValidHash.getBytes().toHexString(),
            invalidStatus.name(),
            validationError);
    // always log invalid at DEBUG
    logger().debug(invalidBlockLogMessage);
    // periodically log at WARN
    if (lastInvalidWarn + ENGINE_API_LOGGING_THRESHOLD < System.currentTimeMillis()) {
      lastInvalidWarn = System.currentTimeMillis();
      logger().warn(invalidBlockLogMessage);
    }
    return new JsonRpcSuccessResponse(
        requestId, createInvalidPayloadStatus(invalidStatus, latestValidHash, validationError));
  }

  protected PayloadStatusV1 createInvalidPayloadStatus(
      final EngineStatus invalidStatus, final Hash latestValidHash, final String validationError) {
    return new PayloadStatusV1(invalidStatus, latestValidHash, validationError);
  }

  protected EngineStatus getInvalidBlockHashStatus() {
    return INVALID_BLOCK_HASH;
  }

  protected ValidationResult<RpcErrorType> validateParameters(final NPRP requestParameters) {
    return ValidationResult.valid();
  }

  /**
   * Extension point for version-specific validation that requires a successfully processed block
   * (e.g. inclusion list satisfaction, EIP-7805). The result is passed to {@link
   * #createValidPayloadStatus} so that the VALID response can report it.
   *
   * @param reqId the request id
   * @param requestParameters the request parameters
   * @param block the successfully processed block
   * @param executionResult the result of processing the block
   * @return the post-execution validation result
   */
  protected PayloadPostExecutionValidationResultV1 validatePostExecution(
      final Object reqId,
      final NPRP requestParameters,
      final Block block,
      final BlockProcessingResult executionResult) {
    return PayloadPostExecutionValidationResultV1.SUCCESS;
  }

  protected ValidationResult<RpcErrorType> validateNewBlock(
      final Block newBlock,
      final ProtocolSpec protocolSpec,
      final Optional<BlockHeader> maybeParentHeader,
      final NPRP requestParameters) {
    final BlockHeader newBlockHeader = newBlock.getHeader();
    if (newBlockHeader.getExtraData().size() > 32) {
      return ValidationResult.invalid(
          RpcErrorType.INVALID_EXTRA_DATA_PARAMS, "extra data field larger than 32 bytes");
    }
    if (maybeParentHeader.isPresent()
        && Long.compareUnsigned(
                maybeParentHeader.get().getTimestamp(), newBlock.getHeader().getTimestamp())
            >= 0) {
      return ValidationResult.invalid(
          RpcErrorType.INVALID_TIMESTAMP_PARAMS, "block timestamp not greater than parent");
    }
    return ValidationResult.valid();
  }

  protected void setBlockHeaderFields(
      final BlockHeaderBuilder blockHeaderBuilder, final NPRP requestParameters) {
    final ExecutionPayloadV1 blockParam = requestParameters.payloadParameter();
    blockHeaderBuilder
        .parentHash(blockParam.getParentHash())
        .ommersHash(OMMERS_HASH_CONSTANT)
        .coinbase(blockParam.getFeeRecipient())
        .stateRoot(blockParam.getStateRoot())
        .receiptsRoot(blockParam.getReceiptsRoot())
        .logsBloom(blockParam.getLogsBloom())
        .difficulty(Difficulty.ZERO)
        .number(blockParam.getBlockNumber())
        .gasLimit(blockParam.getGasLimit())
        .gasUsed(blockParam.getGasUsed())
        .timestamp(blockParam.getTimestamp())
        .extraData(blockParam.getExtraData())
        .baseFee(blockParam.getBaseFeePerGas())
        .prevRandao(blockParam.getPrevRandao())
        .nonce(0)
        .blockHeaderFunctions(HEADER_FUNCTIONS);
  }

  protected BlockBody createBlockBody(final EP executionPayload) {
    return new BlockBody(executionPayload.getTransactions(), Collections.emptyList());
  }

  protected BlockProcessingResult rememberBlock(final Block block, final EP executionPayload) {
    return mergeCoordinator.rememberBlock(block, Optional.empty(), writeAfterReply(block));
  }

  /**
   * Stores a valid block once the reply is sent. The calls that need the block are only sent after
   * the reply, and they run behind the writes.
   *
   * @param block the block being validated
   * @return the writer of the block
   */
  protected Executor writeAfterReply(final Block block) {
    return writes ->
        queueAfterReply(
            () -> {
              try {
                writes.run();
              } catch (final RuntimeException e) {
                logger().error("Failed to store valid block {}", block.toLogString(), e);
              }
            });
  }

  protected void appendNewPayloadToSync(final Block block, final EP executionPayload) {
    mergeCoordinator.appendNewPayloadToSync(block, Optional.empty());
  }

  private void logImportedBlockInfo(
      final Block block, final long timeInNs, final Optional<Integer> nbParallelizedTransactions) {
    final StringBuilder message = new StringBuilder();
    final int nbTransactions = block.getBody().getTransactions().size();
    message.append("Imported #%,d  (%s)| %4d tx");
    final List<Object> messageArgs =
        new ArrayList<>(
            List.of(
                block.getHeader().getNumber(), block.getHash().toShortLogString(), nbTransactions));
    if (nbParallelizedTransactions.isPresent()) {
      double parallelizedTxPercentage =
          (double) (nbParallelizedTransactions.get() * 100) / nbTransactions;
      message.append(" (%5.1f%% parallel)");
      messageArgs.add(parallelizedTxPercentage);
    }
    appendVersionSpecificLogInfo(message, messageArgs, block);
    double mgasPerSec =
        (timeInNs != 0) ? (double) (block.getHeader().getGasUsed() * 1_000) / timeInNs : 0;
    double timeInMs = (double) timeInNs / 1_000_000;
    boolean timeOverOrEq1second = timeInMs >= 1_000;
    if (timeOverOrEq1second) {
      message.append("| %s bfee| %,11d (%5.1f%%) gas used| %01.3fs exec| %6.2f Mgas/s| %2d peers");
    } else {
      message.append("| %s bfee| %,11d (%5.1f%%) gas used| %03.1fms exec| %6.2f Mgas/s| %2d peers");
    }
    messageArgs.addAll(
        List.of(
            block.getHeader().getBaseFee().map(Wei::toHumanReadablePaddedString).orElse("N/A"),
            block.getHeader().getGasUsed(),
            (block.getHeader().getGasUsed() * 100.0) / block.getHeader().getGasLimit(),
            timeOverOrEq1second ? timeInMs / 1_000 : timeInMs,
            mgasPerSec,
            ethPeers.peerCount()));
    logger().info(String.format(message.toString(), messageArgs.toArray()));
  }

  protected void appendVersionSpecificLogInfo(
      final StringBuilder message, final List<Object> messageArgs, final Block block) {}

  private long getLastExecutionTime() {
    return this.lastExecutionTimeInNs;
  }

  protected JsonRpcResponse processParametersParsingException(
      final Object reqId, final InvalidRequestParametersException e) {
    final Optional<JsonMappingException> maybeFieldEx =
        extractCauseByType(e, JsonMappingException.class);

    // specific invalid field with custom error response
    String customMessage = null;
    if (maybeFieldEx.isPresent()) {
      final JsonMappingException fieldEx = maybeFieldEx.get();
      final Optional<String> maybeJsonPath = extractJsonPath(fieldEx);
      if (maybeJsonPath.isPresent()) {
        final String jsonPath = maybeJsonPath.get();
        if (jsonPath.equals("transactions")) {
          // EIP-8141: a frame transaction's field widths are validity rules in the spec, not
          // encoding rules, so an over-wide field reaches here as a generic RLP failure. Report
          // the failing entry's type when it is a frame transaction, so the rejection is
          // attributable to the frame format rather than only to RLP structure.
          return respondWithInvalid(
              reqId,
              failedOnFrameTransaction(e, fieldEx)
                  ? "Invalid frame transaction format (" + describe(fieldEx) + ")"
                  : "Failed to decode transactions from block parameter ("
                      + describe(fieldEx)
                      + ")");
        } else if (jsonPath.equals("extraData")) {
          customMessage =
              "Failed to decode extraData from block parameter (" + describe(fieldEx) + ")";
        }
      }
    }

    return new JsonRpcErrorResponse(
        reqId,
        ValidationResult.invalid(
            RpcErrorType.INVALID_ENGINE_NEW_PAYLOAD_PARAMS,
            Objects.requireNonNullElse(
                customMessage, "Failed to decode block parameter (" + e.getMessage() + ")")));
  }

  /**
   * Whether the transaction decoding stopped on is a frame transaction, judged from the type byte
   * of the entry the request actually carried. Every step is tolerant of the unexpected: a path
   * without an index, an index outside the list, a non-hex entry or an empty transaction all answer
   * false, leaving the generic message in place.
   *
   * @param e the exception carrying the request's raw transactions
   * @param fieldEx the mapping exception naming the entry decoding stopped on
   * @return true when that entry is an EIP-8141 frame transaction
   */
  private static boolean failedOnFrameTransaction(
      final InvalidRequestParametersException e, final JsonMappingException fieldEx) {
    // A field the decoder could name already says more than "this was a frame transaction", so
    // leave that message alone: reporting both would claim two categories for one failure.
    if (extractCauseByType(fieldEx, FrameFieldException.class).isPresent()) {
      return false;
    }
    final OptionalInt index = extractElementIndex(fieldEx);
    final List<String> transactions = e.getRawTransactions();
    if (index.isEmpty() || index.getAsInt() >= transactions.size()) {
      return false;
    }
    final String transaction = transactions.get(index.getAsInt());
    if (transaction == null) {
      return false;
    }
    try {
      final Bytes bytes = Bytes.fromHexStringLenient(transaction);
      return !bytes.isEmpty() && bytes.get(0) == TransactionType.FRAME.getSerializedType();
    } catch (final IllegalArgumentException notHex) {
      return false;
    }
  }

  /**
   * Describes a decoding failure, appending the root cause to the mapping exception's own message.
   *
   * <p>The outermost message is the generic wrapper the decoder adds — for a transaction list,
   * "Error applying element decoding function on element N of the list" — which says where the
   * failure was but nothing about what was wrong with it. The cause carries that, so a caller is
   * told the versioned hash was invalid rather than only that decoding stopped at element 0.
   */
  private static String describe(final JsonMappingException fieldEx) {
    final String message = fieldEx.getOriginalMessage();
    Throwable cause = fieldEx.getCause();
    while (cause != null && cause.getCause() != null && cause.getCause() != cause) {
      cause = cause.getCause();
    }
    final String rootMessage = cause == null ? null : cause.getMessage();
    return rootMessage == null || rootMessage.isBlank() || rootMessage.equals(message)
        ? message
        : message + ": " + rootMessage;
  }

  protected static class InvalidRequestParametersException extends InvalidJsonRpcRequestException {
    private final ExecutionPayloadV1 payloadParameter;

    /**
     * The request's raw {@code transactions} entries. Kept because the payload cannot be
     * deserialised when this is thrown, and the handler still needs to see which entry failed and
     * what transaction type it was.
     */
    private transient List<String> rawTransactions = List.of();

    InvalidRequestParametersException(final String message, final RpcErrorType rpcErrorType) {
      super(message, rpcErrorType);
      this.payloadParameter = null;
    }

    InvalidRequestParametersException withRawTransactions(final List<String> transactions) {
      this.rawTransactions = transactions;
      return this;
    }

    List<String> getRawTransactions() {
      return rawTransactions;
    }

    InvalidRequestParametersException(
        final String message, final RpcErrorType rpcErrorType, final Throwable cause) {
      this(null, message, rpcErrorType, cause);
    }

    InvalidRequestParametersException(
        final @Nullable ExecutionPayloadV1 payloadParameter,
        final String message,
        final RpcErrorType rpcErrorType,
        final Throwable cause) {
      super(message, rpcErrorType, cause);
      this.payloadParameter = payloadParameter;
    }

    boolean hasPayloadParameter() {
      return payloadParameter != null;
    }

    @NonNull ExecutionPayloadV1 getPayloadParameter() {
      checkNotNull(payloadParameter, "Payload parameter not present");
      return payloadParameter;
    }

    @Override
    public String getMessage() {
      return super.getMessage()
          + " (payloadParameter "
          + (payloadParameter != null ? " present)" : " absent)");
    }
  }
}
