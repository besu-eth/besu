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

import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;

import org.hyperledger.besu.consensus.merge.blockcreation.PayloadIdentifier;
import org.hyperledger.besu.consensus.merge.blockcreation.PreparePayloadArgsBuilder;
import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceStateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceUpdatedRequestParametersV2;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.InclusionListsParameter;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.PayloadAttributesV5;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ForkchoiceUpdatedResultV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ForkchoiceUpdatedResultV2;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV2;
import org.hyperledger.besu.ethereum.chain.InclusionListStatus;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code engine_forkchoiceUpdatedV5} — Bogotà (EIP-7805 Inclusion Lists).
 *
 * <p>Extends V4 with {@link PayloadAttributesV5}, adding the mandatory {@code
 * inclusionListTransactions} field. Decoded inclusion-list transactions are added to the
 * transaction pool and forwarded to {@code preparePayload} so block building can satisfy them.
 */
public final class EngineForkchoiceUpdatedV5<
        PA extends PayloadAttributesV5,
        FRP extends ForkchoiceUpdatedRequestParametersV2<? extends PA>>
    extends EngineForkchoiceUpdatedV4<PA, FRP> {

  private static final Logger LOG = LoggerFactory.getLogger(EngineForkchoiceUpdatedV5.class);
  private final TransactionPool transactionPool;
  private final MutableBlockchain blockchain;

  @Override
  protected Logger logger() {
    return LOG;
  }

  public EngineForkchoiceUpdatedV5(
      final ConstructorArguments constructorArguments,
      final HardforkId minFork,
      final HardforkId maxFork) {
    super(constructorArguments, minFork, maxFork);
    this.transactionPool = constructorArguments.transactionPool();
    this.blockchain = constructorArguments.protocolContext().getBlockchain();
  }

  @Override
  public String getName() {
    return RpcMethod.ENGINE_FORKCHOICE_UPDATED_V5.getMethodName();
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Class<PA> getPayloadAttributesClass() {
    return (Class<PA>) PayloadAttributesV5.class;
  }

  /**
   * V5 requires {@code inclusionListTransactions} in addition to everything V4 requires. Delegates
   * to V4 first (which checks {@code slotNumber} and {@code targetGasLimit}), then adds its own
   * check.
   */
  @Override
  protected ValidationResult<RpcErrorType> validatePayloadAttributes(
      final BlockHeader newHead, final PA attrs) {
    final ValidationResult<RpcErrorType> r = super.validatePayloadAttributes(newHead, attrs);
    return r.isValid() ? validatePayloadAttributesV5(attrs) : r;
  }

  private ValidationResult<RpcErrorType> validatePayloadAttributesV5(
      final PayloadAttributesV5 attrs) {
    if (attrs.getInclusionLists() == null) {
      return ValidationResult.invalid(
          RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES, "Missing inclusionLists");
    }
    try {
      InclusionListsParameter.readInclusionLists(attrs.getInclusionLists());
    } catch (final IllegalArgumentException e) {
      return ValidationResult.invalid(
          RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES, "Invalid inclusionLists: " + e.getMessage());
    }
    return ValidationResult.valid();
  }

  @Override
  protected void setPreparePayloadArgs(
      final PreparePayloadArgsBuilder preparePayloadArgsBuilder, final PA attrs) {
    super.setPreparePayloadArgs(preparePayloadArgsBuilder, attrs);
    // validated by validatePayloadAttributes before the payload build is prepared
    final InclusionListTransactions inclusionListTransactions =
        new InclusionListTransactions(
            InclusionListsParameter.readInclusionLists(attrs.getInclusionLists()), List.of());
    logger()
        .atDebug()
        .setMessage("Received {} unique inclusion list transactions")
        .addArgument(inclusionListTransactions.getTransactions()::size)
        .log();
    preparePayloadArgsBuilder.inclusionListTransactions(inclusionListTransactions);
    CompletableFuture.runAsync(
        () -> {
          final var ilTxsAddedResult =
              transactionPool.addRemoteTransactions(inclusionListTransactions.getTransactions());
          logger()
              .trace("Inclusion list transactions added to txpool, result {}", ilTxsAddedResult);
        });
  }

  @Override
  protected ForkchoiceUpdatedResultV1 createInvalidBlockResult(final ForkchoiceStateV1 forkChoice) {
    return new ForkchoiceUpdatedResultV2(
        new PayloadStatusV2(
            INVALID,
            mergeCoordinator
                .getLatestValidHashOfBadBlock(forkChoice.getHeadBlockHash())
                .orElse(Hash.ZERO),
            forkChoice.getHeadBlockHash() + " is an invalid block"));
  }

  @Override
  protected ForkchoiceUpdatedResultV1 createInvalidForkchoiceUpdateResult(
      final Hash latestValid, final String errorMessage) {
    return new ForkchoiceUpdatedResultV2(new PayloadStatusV2(INVALID, latestValid, errorMessage));
  }

  @Override
  protected ForkchoiceUpdatedResultV1 createSyncingResult() {
    return new ForkchoiceUpdatedResultV2(new PayloadStatusV2(SYNCING));
  }

  /**
   * Reports the inclusion verdict that {@code engine_newPayloadV6} last computed for the head. A
   * head that was never checked against an inclusion list has no verdict: {@code
   * inclusionListSatisfied} is {@code null}, which the consensus layer reads as "no verdict" —
   * never as satisfied.
   */
  @Override
  protected ForkchoiceUpdatedResultV1 createValidResult(
      final Hash lastValid, final PayloadIdentifier payloadId) {
    final Boolean inclusionListSatisfied =
        blockchain
            .getInclusionListStatus(lastValid)
            .map(InclusionListStatus::satisfied)
            .orElse(null);
    return new ForkchoiceUpdatedResultV2(
        new PayloadStatusV2(VALID, lastValid, inclusionListSatisfied), payloadId);
  }
}
