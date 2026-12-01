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

import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;

import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ExecutionPayloadV4;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.JsonRpcParameterException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.NewPayloadRequestParametersV3;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.NewPayloadRequestParametersV4;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.OmissionClaimParameter;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV2;
import org.hyperledger.besu.ethereum.chain.InclusionListStatus;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListValidationResult;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.OmissionClaim;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code engine_newPayloadV6} — Bogotà (EIP-7805 Inclusion Lists).
 *
 * <p>Extends V5 with a mandatory 5th parameter carrying the inclusion lists of the inclusion list
 * committee (as lists of opaque RLP hex strings), and a 6th carrying the builder's omission claims.
 * While the payload is processed, verifies that every inclusion list transaction is either present
 * in the block or could not have been included at the point of the payload its omission claim names
 * — at the end of the payload without one — and reports the outcome with {@code
 * inclusionListSatisfied}. Not satisfying the inclusion lists does not make the payload invalid.
 */
public final class EngineNewPayloadV6<
        EP extends ExecutionPayloadV4, NPRP extends NewPayloadRequestParametersV4<? extends EP>>
    extends EngineNewPayloadV5<EP, NPRP> {

  private static final Logger LOG = LoggerFactory.getLogger(EngineNewPayloadV6.class);

  private final MutableBlockchain blockchain;

  public EngineNewPayloadV6(
      final ConstructorArguments constructorArguments,
      final HardforkId minSupportedFork,
      final HardforkId firstUnsupportedFork) {
    super(constructorArguments, minSupportedFork, firstUnsupportedFork);
    this.blockchain = constructorArguments.protocolContext().getBlockchain();
  }

  @Override
  protected Logger logger() {
    return LOG;
  }

  @Override
  public String getName() {
    return RpcMethod.ENGINE_NEW_PAYLOAD_V6.getMethodName();
  }

  @Override
  protected int getNumberOfParameters() {
    return 6;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected NPRP readRequestParameters(final JsonRpcRequestContext requestContext) {
    final NewPayloadRequestParametersV3<? extends EP> requestParameters =
        super.readRequestParameters(requestContext);

    final List<Transaction> inclusionListTransactions;
    try {
      inclusionListTransactions =
          readInclusionLists(requestContext.getRequiredList(4, Object.class));
    } catch (JsonRpcParameterException | IllegalArgumentException e) {
      throw new InvalidRequestParametersException(
          requestParameters.payloadParameter(),
          "Invalid inclusion lists parameter (index 4): " + e.getMessage(),
          RpcErrorType.INVALID_INCLUSION_LIST_TRANSACTIONS_PARAMS,
          e);
    }

    final List<OmissionClaim> omissionClaims;
    try {
      final List<OmissionClaimParameter> claimParameters =
          requestContext.getRequiredList(5, OmissionClaimParameter.class);
      if (claimParameters.size() > InclusionListLimits.MAX_OMISSION_CLAIMS) {
        throw new IllegalArgumentException(
            "more than " + InclusionListLimits.MAX_OMISSION_CLAIMS + " omission claims");
      }
      omissionClaims =
          claimParameters.stream().map(OmissionClaimParameter::toOmissionClaim).toList();
    } catch (JsonRpcParameterException | IllegalArgumentException e) {
      throw new InvalidRequestParametersException(
          requestParameters.payloadParameter(),
          "Invalid omission claims parameter (index 5): " + e.getMessage(),
          RpcErrorType.INVALID_OMISSION_CLAIMS_PARAMS,
          e);
    }

    // deduplicated and sorted by hash by InclusionListTransactions
    final InclusionListTransactions inclusionLists =
        new InclusionListTransactions(inclusionListTransactions, omissionClaims);
    logger()
        .atDebug()
        .setMessage("Received {} unique inclusion list transactions and {} omission claims")
        .addArgument(inclusionLists.getTransactions()::size)
        .addArgument(omissionClaims::size)
        .log();

    return (NPRP) new NewPayloadRequestParametersV4<>(requestParameters, inclusionLists);
  }

  /**
   * Reads the {@code inclusionLists} parameter: exactly {@code INCLUSION_LIST_COMMITTEE_SIZE}
   * inclusion lists, each one empty or a list of nonempty {@code DATA} entries of at most {@code
   * MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST} bytes in total. A structurally valid entry that does
   * not decode to a transaction is tolerated and skipped, as EIP-7805 requires.
   */
  private List<Transaction> readInclusionLists(final List<Object> rawInclusionLists) {
    if (rawInclusionLists.size() != InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE) {
      throw new IllegalArgumentException(
          "expected "
              + InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE
              + " inclusion lists, got "
              + rawInclusionLists.size());
    }
    final List<Transaction> transactions = new ArrayList<>();
    for (int i = 0; i < rawInclusionLists.size(); i++) {
      if (!(rawInclusionLists.get(i) instanceof List<?> rawInclusionList)) {
        throw new IllegalArgumentException("inclusion list " + i + " is not a list");
      }
      long inclusionListBytes = 0;
      for (final Object rawTransaction : rawInclusionList) {
        if (!(rawTransaction instanceof String hexTransaction)) {
          throw new IllegalArgumentException(
              "inclusion list " + i + " has an entry that is not a DATA value");
        }
        final Bytes transactionBytes;
        try {
          transactionBytes = Bytes.fromHexString(hexTransaction);
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              "inclusion list " + i + " has an entry that is not a DATA value", e);
        }
        if (transactionBytes.isEmpty()) {
          throw new IllegalArgumentException("inclusion list " + i + " has an empty entry");
        }
        inclusionListBytes += transactionBytes.size();
        if (inclusionListBytes > InclusionListLimits.MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST) {
          throw new IllegalArgumentException(
              "inclusion list "
                  + i
                  + " exceeds "
                  + InclusionListLimits.MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST
                  + " bytes");
        }
        try {
          transactions.add(
              TransactionDecoder.decodeOpaqueBytes(transactionBytes, EncodingContext.BLOCK_BODY));
        } catch (final RuntimeException e) {
          // an inclusion list transaction that cannot be decoded is tolerated and skipped: it
          // cannot make the whole parameter, or the payload, invalid
          logger()
              .atTrace()
              .setMessage("Skipping inclusion list transaction that cannot be decoded: {}")
              .addArgument(e::getMessage)
              .log();
        }
      }
    }
    return transactions;
  }

  /**
   * The inclusion list can only be validated while processing the block, so a payload already
   * present is only answered without processing it again if it was validated against the same
   * inclusion list, otherwise it is processed again with the inclusion list of this request.
   */
  @Override
  protected boolean isPayloadPresent(final Block block, final NPRP requestParameters) {
    final Bytes32 inclusionListChecksum =
        requestParameters.inclusionListTransactions().getChecksum();
    return super.isPayloadPresent(block, requestParameters)
        && blockchain
            .getInclusionListStatus(block.getHash())
            .filter(status -> status.isFor(inclusionListChecksum))
            .isPresent();
  }

  @Override
  protected PayloadStatusV2 createValidPayloadStatus(
      final Hash latestValidHash,
      final BlockProcessingResult executionResult,
      final NPRP requestParameters) {
    final boolean ilSatisfied;
    if (executionResult == null) {
      // already present payload: isPayloadPresent ensures its status was stored for the inclusion
      // list of this request
      ilSatisfied =
          blockchain
              .getInclusionListStatus(latestValidHash)
              .map(InclusionListStatus::satisfied)
              .orElse(true);
    } else {
      // the status is stored with the block, see rememberBlock
      ilSatisfied = isInclusionListSatisfied(executionResult);
    }

    return new PayloadStatusV2(VALID, latestValidHash, ilSatisfied);
  }

  @Override
  protected PayloadStatusV2 createInvalidPayloadStatus(
      final EngineStatus invalidStatus, final Hash latestValidHash, final String validationError) {
    return new PayloadStatusV2(invalidStatus, latestValidHash, validationError);
  }

  @Override
  protected PayloadStatusV2 createSyncingPayloadStatus() {
    return new PayloadStatusV2(SYNCING);
  }

  /**
   * A valid block is stored after the reply, like in the previous versions, and its inclusion list
   * status right after it, in the same queued write: a stored status always has its block, and is
   * pruned with it. If storing the block fails, the status is not stored either.
   */
  @Override
  protected BlockProcessingResult rememberBlock(final Block block, final NPRP requestParameters) {
    final InclusionListTransactions inclusionListTransactions =
        requestParameters.inclusionListTransactions();
    // the block writes are handed over synchronously, and only for a valid block
    final AtomicReference<Runnable> blockWrites = new AtomicReference<>();
    final BlockProcessingResult executionResult =
        mergeCoordinator.rememberBlock(
            block,
            Optional.of(requestParameters.payloadParameter().getBlockAccessList()),
            inclusionListTransactions,
            blockWrites::set);
    final Runnable writes = blockWrites.get();
    if (writes != null) {
      final InclusionListStatus inclusionListStatus =
          new InclusionListStatus(
              inclusionListTransactions.getChecksum(), isInclusionListSatisfied(executionResult));
      writeAfterReply(block)
          .execute(
              () -> {
                writes.run();
                blockchain.putInclusionListStatus(block.getHash(), inclusionListStatus);
              });
    }
    return executionResult;
  }

  private static boolean isInclusionListSatisfied(final BlockProcessingResult executionResult) {
    return executionResult
        .getYield()
        .map(BlockProcessingOutputs::getInclusionListValidationResult)
        .map(InclusionListValidationResult::isValid)
        .orElse(true);
  }
}
