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
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.Configuration.FAIL_ON_UNKNOWN_BUT_NULL;

import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator;
import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator.ForkchoiceResult;
import org.hyperledger.besu.consensus.merge.blockcreation.PayloadIdentifier;
import org.hyperledger.besu.consensus.merge.blockcreation.PreparePayloadArgsBuilder;
import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcRequestException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.OrderedExecutionJsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceStateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceUpdatedRequestParametersV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.PayloadAttributesV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ForkchoiceUpdatedResultV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV1;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;

import java.util.Optional;
import java.util.OptionalLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code engine_forkchoiceUpdatedV1} — Paris (The Merge).
 *
 * <p>Accepts {@link PayloadAttributesV1} (timestamp, prevRandao, suggestedFeeRecipient). Contains
 * the full FCU implementation; later versions extend and override specific hooks to introduce their
 * own concepts without modifying this class.
 *
 * <p>Parameter parsing follows the same shape as {@code engine_newPayload}'s {@code
 * NewPayloadRequestParametersV*} hierarchy: {@link #readRequestParameters(JsonRpcRequestContext)}
 * is called once per request and decorates the previous version's params object with any new fields
 * a version adds (see {@link EngineForkchoiceUpdatedV4} for the {@code custodyColumns} example), so
 * {@link #syncResponse(JsonRpcRequestContext)} works off one typed object instead of reading {@code
 * requestContext} directly.
 *
 * <p>Parameterized so that V2 can extend this class while narrowing the payload type.
 *
 * <p>Extends {@link OrderedExecutionJsonRpcMethod} because the Engine API spec mandates that
 * forkchoiceUpdated calls are processed in the order they have been received; this applies to the
 * whole sealed V1-V4 hierarchy. A call stops waiting for the newPayload calls received before it
 * once the blocks it names are stored, see {@link #dependsOnEarlierCalls}.
 *
 * @param <PA> the payload-attributes type this version accepts
 * @param <FRP> the request-parameters type this version reads
 */
public sealed class EngineForkchoiceUpdatedV1<
        PA extends PayloadAttributesV1,
        FRP extends ForkchoiceUpdatedRequestParametersV1<? extends PA>>
    extends OrderedExecutionJsonRpcMethod permits EngineForkchoiceUpdatedV2 {

  private static final Logger LOG = LoggerFactory.getLogger(EngineForkchoiceUpdatedV1.class);

  protected final MergeMiningCoordinator mergeCoordinator;

  @Override
  protected Logger logger() {
    return LOG;
  }

  public EngineForkchoiceUpdatedV1(
      final ConstructorArguments constructorArguments,
      final HardforkId minSupportedFork,
      final HardforkId firstUnsupportedFork) {
    super(
        constructorArguments,
        minSupportedFork,
        firstUnsupportedFork,
        EngineOrderPrecedence.FORKCHOICE_UPDATED);
    this.mergeCoordinator =
        checkNotNull(constructorArguments.mergeCoordinator(), "mergeCoordinator must not be null");
  }

  @Override
  public String getName() {
    return RpcMethod.ENGINE_FORKCHOICE_UPDATED_V1.getMethodName();
  }

  /**
   * The payloads still being validated can only add blocks and their states. Once the blocks the
   * call names are stored, with the state of its head, they cannot change its outcome, and waiting
   * for them would hold up the update and the build of the next block for as long as a slow payload
   * takes.
   */
  @Override
  protected boolean dependsOnEarlierCalls(final JsonRpcRequestContext requestContext) {
    try {
      final ForkchoiceStateV1 forkchoiceState = readForkchoiceState(requestContext);
      final Optional<BlockHeader> head =
          protocolContext.getBlockchain().getBlockHeader(forkchoiceState.getHeadBlockHash());
      return head.isEmpty()
          || !protocolContext
              .getWorldStateArchive()
              .isWorldStateAvailable(head.get().getStateRoot(), head.get().getHash())
          || !isStoredOrUnset(forkchoiceState.getFinalizedBlockHash())
          || !isStoredOrUnset(forkchoiceState.getSafeBlockHash());
    } catch (final RuntimeException e) {
      // the call itself reports the invalid parameters
      return true;
    }
  }

  private boolean isStoredOrUnset(final Hash blockHash) {
    // a zero hash names no block
    return blockHash.getBytes().isZero()
        || protocolContext.getBlockchain().getBlockHeader(blockHash).isPresent();
  }

  @SuppressWarnings("unchecked")
  protected Class<PA> getPayloadAttributesClass() {
    return (Class<PA>) PayloadAttributesV1.class;
  }

  @Override
  public JsonRpcResponse syncResponse(final JsonRpcRequestContext requestContext) {
    engineCallListener.executionEngineCalled();

    final Object requestId = requestContext.getRequest().getId();

    final FRP requestParameters;
    try {
      requestParameters = readRequestParameters(requestContext);
    } catch (final InvalidRequestParametersException e) {
      return new JsonRpcErrorResponse(requestId, e.getRpcErrorType());
    }

    applyUnverifiedRequestParameters(requestParameters);

    final ForkchoiceStateV1 forkChoice = requestParameters.forkchoiceState();
    final Optional<? extends PA> maybePayloadAttributes = requestParameters.payloadAttributes();

    // Structural parameter check (-32602) — must happen before any FCU processing.
    final ValidationResult<RpcErrorType> structResult = validateForkchoiceStateParams(forkChoice);
    if (!structResult.isValid()) {
      return new JsonRpcErrorResponse(requestId, structResult);
    }

    // a head that descends from a bad block must not start a backward sync, it would re-execute the
    // bad block on every forkchoice update
    if (mergeCoordinator.isBadBlock(forkChoice.getHeadBlockHash())
        || mergeCoordinator.checkAndMarkBadDescendant(forkChoice.getHeadBlockHash())) {
      logFCU(INVALID, forkChoice);
      return new JsonRpcSuccessResponse(requestId, createInvalidBlockResult(forkChoice));
    }

    // this event is used to inform initial sync about chain progress
    mergeContext
        .get()
        .fireNewUnverifiedForkchoiceEvent(
            forkChoice.getHeadBlockHash(),
            forkChoice.getSafeBlockHash(),
            forkChoice.getFinalizedBlockHash());

    // 1. Client software MAY initiate a sync process if forkchoiceState.headBlockHash references an
    // unknown payload or a payload that can't be validated because data that is requisite for the
    // validation is missing. The sync process is specified in the Sync section.
    final Optional<BlockHeader> maybeNewHead =
        mergeCoordinator.getOrSyncHeadByHash(
            forkChoice.getHeadBlockHash(), forkChoice.getFinalizedBlockHash());

    if (maybeNewHead.isEmpty()) {
      return syncingResponse(requestId, forkChoice);
    }

    final BlockHeader newHead = maybeNewHead.get();

    // verify world state is available for the newHead otherwise return syncing
    if (!protocolContext
        .getWorldStateArchive()
        .isWorldStateAvailable(newHead.getStateRoot(), newHead.getHash())) {
      return syncingResponse(requestId, forkChoice);
    }

    // 5. Client software MUST return -38002: Invalid forkchoice state error if the payload
    // referenced by forkchoiceState.headBlockHash is VALID and a payload referenced by either
    // forkchoiceState.finalizedBlockHash or forkchoiceState.safeBlockHash does not belong to the
    // chain defined by forkchoiceState.headBlockHash.
    if (!isValidForkchoiceState(
        forkChoice.getSafeBlockHash(), forkChoice.getFinalizedBlockHash(), newHead)) {
      logFCU(INVALID, forkChoice);
      return new JsonRpcErrorResponse(requestId, RpcErrorType.INVALID_FORKCHOICE_STATE);
    }

    // 2. Client software MAY skip an update of the forkchoice state and MUST NOT begin a payload
    // build process if there is a known finalizedBlockHash and forkchoiceState.headBlockHash
    // references a VALID ancestor of the latest known finalized block, i.e. the ancestor passed
    // payload validation process and deemed VALID.
    if (mergeCoordinator.isAncestorOfFinalized(newHead)) {
      logFCU(VALID, forkChoice);
      return new JsonRpcSuccessResponse(
          requestId, createValidResult(forkChoice.getHeadBlockHash(), null));
    }

    // 3. If forkchoiceState.headBlockHash references a PoW block, client software
    // MUST validate
    // this block with respect to terminal block conditions according to EIP-3675. This check maps
    // to the transition block validity section of the EIP. Additionally, if this validation fails,
    // client software MUST NOT update the forkchoice state and MUST NOT begin a payload build
    // process.

    // 4. Before updating the forkchoice state, client software MUST ensure the validity of the
    // payload referenced by forkchoiceState.headBlockHash, and MAY validate the payload while
    // processing the call. The validation process is specified in the Payload validation section.
    // If the validation process fails, client software MUST NOT update the forkchoice state and
    // MUST NOT begin a payload build process.

    // Steps 3 & 4 are implicit since if newHead is present, it means it has been already validated
    // in the previous newPayload call

    // 6. Client software MUST return -38006: Too deep reorg error if the depth of reorg to
    // forkchoiceState.headBlockHash exceeds the limitation specific to the client software.
    final OptionalLong reorgDepth = mergeCoordinator.computeReorgDepth(newHead);
    if (reorgDepth.isPresent() && reorgDepth.getAsLong() > MergeMiningCoordinator.MAX_REORG_DEPTH) {
      logger()
          .atWarn()
          .setMessage("Rejecting FCU: reorg depth {} exceeds limit {}")
          .addArgument(reorgDepth::getAsLong)
          .addArgument(MergeMiningCoordinator.MAX_REORG_DEPTH)
          .log();
      logFCU(INVALID, forkChoice);
      return new JsonRpcErrorResponse(requestId, RpcErrorType.TOO_DEEP_REORG);
    }

    // 7. Client software MUST update its forkchoice state if payloads referenced by
    // forkchoiceState.headBlockHash and forkchoiceState.finalizedBlockHash are VALID.
    final MergeMiningCoordinator.ForkchoiceResult forkchoiceResult =
        mergeCoordinator.updateForkChoice(
            newHead, forkChoice.getFinalizedBlockHash(), forkChoice.getSafeBlockHash());

    // 8. Client software MUST process provided payloadAttributes after successfully applying the
    // forkchoiceState and only if the payload referenced by forkchoiceState.headBlockHash is VALID.
    // The processing flow is as follows:
    if (forkchoiceResult.shouldNotProceedToPayloadBuildProcess()) {
      return handleNonValidForkchoiceUpdate(requestId, forkChoice, forkchoiceResult);
    }

    // Decode failures for payloadAttributes (e.g. non-QUANTITY timestamp) are deferred until after
    // forkchoice is applied, per Engine API ordering.
    if (requestParameters.deferredPayloadAttributesError().isPresent()) {
      logger().warn("Invalid payload attributes: deferred decode failure after forkchoice update");
      return new JsonRpcErrorResponse(
          requestId, requestParameters.deferredPayloadAttributesError().get());
    }

    PayloadIdentifier payloadId = null;
    if (maybePayloadAttributes.isPresent()) {
      final PA attrs = maybePayloadAttributes.get();

      // Version-specific payload field checks.
      final ValidationResult<RpcErrorType> attrResult = validatePayloadAttributes(newHead, attrs);
      if (!attrResult.isValid()) {
        logger().warn("Invalid payload attributes: {}", attrResult.getErrorMessage());
        return new JsonRpcErrorResponse(requestId, attrResult);
      }

      // Fork-range check (-38005) is owned here; concreate versions never call
      // ForkSupportHelper directly.
      final ValidationResult<RpcErrorType> forkResult = validateForkSupported(attrs.getTimestamp());
      if (!forkResult.isValid()) {
        return new JsonRpcErrorResponse(requestId, forkResult);
      }

      final PreparePayloadArgsBuilder preparePayloadArgsBuilder =
          new PreparePayloadArgsBuilder().parentHeader(newHead);
      setPreparePayloadArgs(preparePayloadArgsBuilder, attrs);
      payloadId = mergeCoordinator.preparePayload(preparePayloadArgsBuilder.build());

      logger()
          .atDebug()
          .setMessage("Payload identifier {} for timestamp {}")
          .addArgument(payloadId::toHexString)
          .addArgument(() -> Long.toHexString(attrs.getTimestamp()))
          .log();
    }

    logFCU(VALID, forkChoice);
    return new JsonRpcSuccessResponse(
        requestId,
        createValidResult(
            forkchoiceResult.getNewHead().map(BlockHeader::getHash).orElse(null), payloadId));
  }

  protected ForkchoiceUpdatedResultV1 createValidResult(
      final Hash lastValid, final PayloadIdentifier payloadId) {
    return new ForkchoiceUpdatedResultV1(new PayloadStatusV1(VALID, lastValid), payloadId);
  }

  protected ForkchoiceUpdatedResultV1 createInvalidBlockResult(final ForkchoiceStateV1 forkChoice) {
    return new ForkchoiceUpdatedResultV1(
        new PayloadStatusV1(
            INVALID,
            // null when no valid ancestor can be determined, Hash.ZERO would assert invalid
            // ancestry all the way back to the pre-merge terminal block
            mergeCoordinator
                .getLatestValidHashOfBadBlock(forkChoice.getHeadBlockHash())
                .orElse(null),
            forkChoice.getHeadBlockHash() + " is an invalid block"));
  }

  private static ForkchoiceStateV1 readForkchoiceState(final JsonRpcRequestContext requestContext) {
    try {
      return requestContext.getRequiredParameter(0, ForkchoiceStateV1.class);
    } catch (final JsonRpcParameter.JsonRpcParameterException e) {
      throw new InvalidRequestParametersException(
          "Invalid forkchoice state parameter (index 0)",
          RpcErrorType.INVALID_ENGINE_FORKCHOICE_UPDATED_PARAMS,
          e);
    }
  }

  /**
   * Reads and decodes this version's request parameters. Each version overrides this to call {@code
   * super.readRequestParameters(...)} and decorate the result with its own additional parameter(s),
   * mirroring {@code EngineNewPayloadVN.readRequestParameters(...)}.
   */
  @SuppressWarnings("unchecked")
  protected FRP readRequestParameters(final JsonRpcRequestContext requestContext) {
    final ForkchoiceStateV1 forkChoice = readForkchoiceState(requestContext);

    logger().debug("Forkchoice parameters {}", forkChoice);

    Optional<PA> maybePayloadAttributes = Optional.empty();
    RpcErrorType deferredPayloadAttributesError = null;
    try {
      maybePayloadAttributes =
          requestContext.getOptionalParameter(
              1, getPayloadAttributesClass(), FAIL_ON_UNKNOWN_BUT_NULL);
    } catch (JsonRpcParameter.JsonRpcParameterException e) {
      // Spec: malformed payloadAttributes (including a non-QUANTITY timestamp) -> -38003, but only
      // after forkchoiceState has been applied successfully. Defer the error so updateForkChoice
      // still runs.
      deferredPayloadAttributesError = getInvalidPayloadAttributesError();
      logger()
          .debug(
              "Deferring invalid payload attributes parameter (index 1) until after forkchoice: {}",
              e.toString());
    }

    logger().debug("Payload attributes {}", maybePayloadAttributes);

    return (FRP)
        new ForkchoiceUpdatedRequestParametersV1<>(
            forkChoice, maybePayloadAttributes, deferredPayloadAttributesError);
  }

  /**
   * Applies any side effect a version's additional request parameter(s) require, called once right
   * after a successful {@link #readRequestParameters(JsonRpcRequestContext)} but before any FCU
   * processing and any other kind of functional validation. Default: no-op. See {@link
   * EngineForkchoiceUpdatedV4} for the {@code custodyColumns} override.
   */
  protected void applyUnverifiedRequestParameters(final FRP requestParameters) {}

  /** Validates version-specific payload attributes field requirements. */
  protected ValidationResult<RpcErrorType> validatePayloadAttributes(
      final BlockHeader newHead, final PA attrs) {
    return validatePayloadAttributesV1(newHead, attrs);
  }

  private ValidationResult<RpcErrorType> validatePayloadAttributesV1(
      final BlockHeader newHead, final PA attrs) {
    // 8.i. Verify that payloadAttributes.timestamp is greater than timestamp of a block referenced
    // by forkchoiceState.headBlockHash and return -38003: Invalid payload attributes on failure.
    // Both timestamps are uint64 carried in longs, so they must be compared unsigned: a value above
    // Long.MAX_VALUE is negative and would otherwise look older than the head block.
    if (Long.compareUnsigned(attrs.getTimestamp(), newHead.getTimestamp()) <= 0) {
      return ValidationResult.invalid(
          getInvalidPayloadAttributesError(),
          "Payload attributes timestamp %d not greater than head block timestamp %d"
              .formatted(attrs.getTimestamp(), newHead.getTimestamp()));
    }
    return ValidationResult.valid();
  }

  /** Returns the error type to use for invalid payload attributes responses. */
  protected RpcErrorType getInvalidPayloadAttributesError() {
    return RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES;
  }

  protected void setPreparePayloadArgs(
      final PreparePayloadArgsBuilder preparePayloadArgsBuilder, final PA attrs) {
    preparePayloadArgsBuilder
        .timestamp(attrs.getTimestamp())
        .prevRandao(attrs.getPrevRandao())
        .feeRecipient(attrs.getSuggestedFeeRecipient());
  }

  /**
   * Validates the structural shape of the forkchoice state parameter. Returns a non-valid result to
   * trigger a {@code -32602: Invalid params} response before any FCU processing occurs.
   *
   * <p>Default: accepts any (non-null) forkchoice state. V3+ overrides to require non-null hashes.
   */
  private ValidationResult<RpcErrorType> validateForkchoiceStateParams(
      final ForkchoiceStateV1 state) {
    if (state.getHeadBlockHash() == null) {
      return ValidationResult.invalid(RpcErrorType.INVALID_PARAMS, "Missing headBlockHash");
    }
    if (state.getSafeBlockHash() == null) {
      return ValidationResult.invalid(RpcErrorType.INVALID_PARAMS, "Missing safeBlockHash");
    }
    if (state.getFinalizedBlockHash() == null) {
      return ValidationResult.invalid(RpcErrorType.INVALID_PARAMS, "Missing finalizedBlockHash");
    }
    return ValidationResult.valid();
  }

  private boolean isValidForkchoiceState(
      final Hash safeBlockHash, final Hash finalizedBlockHash, final BlockHeader newBlock) {
    final Optional<BlockHeader> maybeFinalizedBlock;

    if (finalizedBlockHash.getBytes().isZero()) {
      maybeFinalizedBlock = Optional.empty();
    } else {
      maybeFinalizedBlock = protocolContext.getBlockchain().getBlockHeader(finalizedBlockHash);
      if (maybeFinalizedBlock.isEmpty()) {
        return false;
      }
      if (!mergeCoordinator.isDescendantOf(maybeFinalizedBlock.get(), newBlock)) {
        return false;
      }
    }

    if (safeBlockHash.getBytes().isZero()) {
      return finalizedBlockHash.getBytes().isZero();
    }

    final Optional<BlockHeader> maybeSafeBlock =
        protocolContext.getBlockchain().getBlockHeader(safeBlockHash);
    if (maybeSafeBlock.isEmpty()) {
      return false;
    }

    if (maybeFinalizedBlock.isPresent()
        && !mergeCoordinator.isDescendantOf(maybeFinalizedBlock.get(), maybeSafeBlock.get())) {
      return false;
    }

    return mergeCoordinator.isDescendantOf(maybeSafeBlock.get(), newBlock);
  }

  private JsonRpcResponse handleNonValidForkchoiceUpdate(
      final Object requestId, final ForkchoiceStateV1 forkChoice, final ForkchoiceResult result) {
    if (result.getStatus() == ForkchoiceResult.Status.INTERNAL_ERROR) {
      return new JsonRpcErrorResponse(
          requestId, RpcErrorType.INTERNAL_ERROR, result.getErrorMessage().orElse(null));
    }
    if (result.getStatus() == ForkchoiceResult.Status.SYNCING) {
      return syncingResponse(requestId, forkChoice);
    }
    logFCU(INVALID, forkChoice);
    final Optional<Hash> latestValid = result.getLatestValid();
    if (result.getStatus() == ForkchoiceResult.Status.INVALID) {
      return new JsonRpcSuccessResponse(
          requestId,
          createInvalidForkchoiceUpdateResult(
              latestValid.orElse(null), result.getErrorMessage().orElse(null)));
    }
    throw new AssertionError(
        "Unexpected ForkchoiceResult.Status: "
            + result.getStatus()
            + " (updateForkChoiceWithoutLegacySkip should not emit IGNORE_UPDATE_TO_OLD_HEAD)");
  }

  protected ForkchoiceUpdatedResultV1 createInvalidForkchoiceUpdateResult(
      final Hash latestValid, final String errorMessage) {
    return new ForkchoiceUpdatedResultV1(new PayloadStatusV1(INVALID, latestValid, errorMessage));
  }

  private JsonRpcResponse syncingResponse(
      final Object requestId, final ForkchoiceStateV1 forkChoice) {
    logger()
        .debug(
            "FCU({}) | head: {} | safe: {} | finalized: {}",
            SYNCING.name(),
            forkChoice.getHeadBlockHash(),
            forkChoice.getSafeBlockHash(),
            forkChoice.getFinalizedBlockHash());
    return new JsonRpcSuccessResponse(requestId, createSyncingResult());
  }

  protected ForkchoiceUpdatedResultV1 createSyncingResult() {
    return new ForkchoiceUpdatedResultV1(new PayloadStatusV1(SYNCING));
  }

  private void logFCU(final EngineStatus status, final ForkchoiceStateV1 forkChoice) {
    logger()
        .info(
            "FCU({}) | head: {} | safe: {} | finalized: {}",
            status.name(),
            forkChoice.getHeadBlockHash().toShortLogString(),
            forkChoice.getSafeBlockHash().toShortLogString(),
            forkChoice.getFinalizedBlockHash().toShortLogString());
  }

  protected static class InvalidRequestParametersException extends InvalidJsonRpcRequestException {
    InvalidRequestParametersException(final String message, final RpcErrorType rpcErrorType) {
      super(message, rpcErrorType);
    }

    InvalidRequestParametersException(
        final String message, final RpcErrorType rpcErrorType, final Throwable cause) {
      super(message, rpcErrorType, cause);
    }
  }
}
