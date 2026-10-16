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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.SHANGHAI;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.merge.MergeContext;
import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator;
import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator.ForkchoiceResult;
import org.hyperledger.besu.consensus.merge.blockcreation.PayloadIdentifier;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ConstructorArgumentsBuilder;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceStateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.PayloadAttributesV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ForkchoiceUpdatedResultV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.rpc.RpcResponseType;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.stream.Stream;

import io.vertx.core.Vertx;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class EngineForkchoiceUpdatedV1Test extends AbstractScheduledApiTest {
  protected static final Consumer<BlockHeaderTestFixture> NO_OP = _ -> {};

  /**
   * uint64 {@code 0xfffffffffffffffe}: above {@code Long.MAX_VALUE}, so carried as a negative long.
   */
  protected static final long TIMESTAMP_ABOVE_LONG_MAX_VALUE = -2L;

  protected EngineForkchoiceUpdatedV1<?, ?> method;

  protected static final Vertx vertx = Vertx.vertx();
  protected static final Hash mockHash = Hash.hash(Bytes32.fromHexStringLenient("0x1337deadbeef"));

  protected static final ForkchoiceStateV1 mockFcuParam =
      new ForkchoiceStateV1(mockHash, mockHash, mockHash);

  protected final BlockHeaderTestFixture blockHeaderBuilder =
      new BlockHeaderTestFixture().baseFeePerGas(Wei.ONE);

  @Mock protected ProtocolSpec protocolSpec;
  @Mock protected ProtocolContext protocolContext;
  @Mock protected MergeContext mergeContext;
  @Mock protected MergeMiningCoordinator mergeCoordinator;
  @Mock protected MutableBlockchain blockchain;
  @Mock protected EngineCallListener engineCallListener;
  @Mock protected TransactionPool transactionPool;
  @Mock protected WorldStateArchive worldStateArchive;

  @Override
  @BeforeEach
  public void before() {
    super.before();
    when(worldStateArchive.isWorldStateAvailable(any(), any())).thenReturn(true);
    when(protocolContext.safeConsensusContext(any())).thenReturn(Optional.of(mergeContext));
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(protocolSpec);
    when(mergeCoordinator.preparePayload(any())).thenReturn(new PayloadIdentifier(1337L));
    createMethod();
  }

  /** Returns the method factory for the version under test. Overridden by each subclass. */
  protected EngineForkchoiceUpdatedV1<?, ?> createMethodInstance() {
    return new EngineForkchoiceUpdatedV1<>(
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .mergeCoordinator(mergeCoordinator)
            .ethPeers(mock(EthPeers.class))
            .metricsSystem(new NoOpMetricsSystem())
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build(),
        null,
        SHANGHAI);
  }

  private void createMethod() {
    this.method = createMethodInstance();
  }

  @Test
  public void shouldFailFastWhenMergeCoordinatorIsNull() {
    var constructorArguments =
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .ethPeers(mock(EthPeers.class))
            .metricsSystem(new NoOpMetricsSystem())
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build();

    assertThatThrownBy(() -> new EngineForkchoiceUpdatedV1<>(constructorArguments, null, SHANGHAI))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("mergeCoordinator must not be null");
  }

  @Test
  public void shouldNotWaitForEarlierNewPayloadsWhenTheNamedBlocksAreStored() {
    final ForkchoiceStateV1 forkchoiceState = storedForkchoiceState();

    assertThat(method.dependsOnEarlierCalls(requestContext(forkchoiceState))).isFalse();
  }

  @Test
  public void shouldNotWaitForEarlierNewPayloadsWhenFinalizedAndSafeBlocksAreUnset() {
    final BlockHeader head = storedHeader(3);

    assertThat(
            method.dependsOnEarlierCalls(
                requestContext(new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO))))
        .isFalse();
  }

  @Test
  public void shouldWaitForEarlierNewPayloadsWhenHeadIsNotStored() {
    final ForkchoiceStateV1 forkchoiceState = storedForkchoiceState();
    when(blockchain.getBlockHeader(forkchoiceState.getHeadBlockHash()))
        .thenReturn(Optional.empty());

    assertThat(method.dependsOnEarlierCalls(requestContext(forkchoiceState))).isTrue();
  }

  @Test
  public void shouldWaitForEarlierNewPayloadsWhenHeadStateIsNotAvailable() {
    final ForkchoiceStateV1 forkchoiceState = storedForkchoiceState();
    when(worldStateArchive.isWorldStateAvailable(any(), eq(forkchoiceState.getHeadBlockHash())))
        .thenReturn(false);

    assertThat(method.dependsOnEarlierCalls(requestContext(forkchoiceState))).isTrue();
  }

  @Test
  public void shouldWaitForEarlierNewPayloadsWhenFinalizedBlockIsNotStored() {
    final ForkchoiceStateV1 forkchoiceState = storedForkchoiceState();
    when(blockchain.getBlockHeader(forkchoiceState.getFinalizedBlockHash()))
        .thenReturn(Optional.empty());

    assertThat(method.dependsOnEarlierCalls(requestContext(forkchoiceState))).isTrue();
  }

  @Test
  public void shouldWaitForEarlierNewPayloadsWhenSafeBlockIsNotStored() {
    final ForkchoiceStateV1 forkchoiceState = storedForkchoiceState();
    when(blockchain.getBlockHeader(forkchoiceState.getSafeBlockHash()))
        .thenReturn(Optional.empty());

    assertThat(method.dependsOnEarlierCalls(requestContext(forkchoiceState))).isTrue();
  }

  @Test
  public void shouldWaitForEarlierNewPayloadsWhenForkchoiceStateIsInvalid() {
    assertThat(method.dependsOnEarlierCalls(requestContext("not a forkchoice state"))).isTrue();
  }

  private ForkchoiceStateV1 storedForkchoiceState() {
    final BlockHeader finalized = storedHeader(1);
    final BlockHeader safe = storedHeader(2);
    final BlockHeader head = storedHeader(3);
    // the head is not the chain head, as in a reorg
    when(blockchain.getChainHeadHash()).thenReturn(mockHash);
    return new ForkchoiceStateV1(head.getHash(), safe.getHash(), finalized.getHash());
  }

  private BlockHeader storedHeader(final long number) {
    final BlockHeader header = blockHeaderBuilder.number(number).buildHeader();
    when(blockchain.getBlockHeader(header.getHash())).thenReturn(Optional.of(header));
    return header;
  }

  private JsonRpcRequestContext requestContext(final Object forkchoiceParam) {
    return new JsonRpcRequestContext(
        new JsonRpcRequest("2.0", getMethodName(), new Object[] {forkchoiceParam}));
  }

  protected long getMinSupportedTimestamp() {
    return parisHardfork.milestone();
  }

  protected OptionalLong getMaxSupportedTimestamp() {
    return OptionalLong.of(shanghaiHardfork.milestone() - 1);
  }

  @Test
  public void shouldReturnExpectedMethodName() {
    assertThat(method.getName()).isEqualTo("engine_forkchoiceUpdatedV1");
  }

  protected String getMethodName() {
    return RpcMethod.ENGINE_FORKCHOICE_UPDATED_V1.getMethodName();
  }

  protected Object validPayloadAttributesForBlock(final BlockHeader head) {
    return new PayloadAttributesV1(
        Quantity.create(head.getTimestamp() + 1),
        Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
        "0x0000000000000000000000000000000000000001");
  }

  protected Object invalidTimestampPayloadAttributesForBlock(final BlockHeader head) {
    return new PayloadAttributesV1(
        Quantity.create(head.getTimestamp()),
        Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
        "0x0000000000000000000000000000000000000001");
  }

  // ---- shared tests ----

  @Test
  public void shouldReturnUnsupportedForkIfBlockTimestampIsAfterSupportedForkWindow() {
    getMaxSupportedTimestamp()
        .ifPresent(
            timestamp -> {
              final BlockHeader mockHeader =
                  setupValidForkchoiceUpdate(bhb -> bhb.timestamp(timestamp + 1));

              final JsonRpcResponse resp =
                  resp(
                      new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
                      Optional.of(validPayloadAttributesForBlock(mockHeader)));

              assertInvalidForkchoiceState(resp, RpcErrorType.UNSUPPORTED_FORK);
            });
  }

  @Test
  public void shouldReturnSyncingIfForwardSync() {
    when(mergeContext.isSyncing()).thenReturn(true);
    assertSuccessWithPayloadForForkchoiceResult(
        mockFcuParam, Optional.empty(), mock(ForkchoiceResult.class), SYNCING);
  }

  @Test
  public void shouldProceedWithForkChoiceWhenHeadKnownEvenIfSyncing() {
    // isSyncing() is not checked in FCU; if the head block is found, we proceed.
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(mockHeader.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(mockHeader));
    when(mergeContext.isSyncing()).thenReturn(true);

    assertSuccessWithPayloadForForkchoiceResult(
        new ForkchoiceStateV1(mockHeader.getHash(), Hash.ZERO, Hash.ZERO),
        Optional.empty(),
        ForkchoiceResult.withResult(Optional.empty(), Optional.of(mockHeader)),
        VALID);
  }

  @Test
  public void shouldReturnSyncingOnHeadBlockNotFound() {
    assertSuccessWithPayloadForForkchoiceResult(
        mockFcuParam, Optional.empty(), mock(ForkchoiceResult.class), SYNCING);
    // the head cannot be checked before it is synced
    verifyVerifiedForkchoiceFired(mockFcuParam);
  }

  @Test
  public void shouldReturnSyncingOnHeadWorldStateNotFound() {
    // block for head hash exists, but world state does not
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(mockHeader.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(mockHeader));
    when(worldStateArchive.isWorldStateAvailable(
            eq(mockHeader.getStateRoot()), eq(mockHeader.getHash())))
        .thenReturn(false);
    final ForkchoiceStateV1 forkChoice =
        new ForkchoiceStateV1(mockHeader.getHash(), Hash.ZERO, Hash.ZERO);
    assertSuccessWithPayloadForForkchoiceResult(
        forkChoice, Optional.empty(), mock(ForkchoiceResult.class), SYNCING);
    verifyVerifiedForkchoiceFired(forkChoice);
  }

  @Test
  public void shouldReturnInvalidWithLatestValidHashOnBadBlock() {
    final BlockHeader mockParent = blockHeaderBuilder.buildHeader();
    blockHeaderBuilder.parentHash(mockParent.getHash());
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    final Hash latestValidHash = Hash.hash(Bytes32.fromHexStringLenient("0xcafebabe"));
    when(mergeCoordinator.isBadBlock(mockHeader.getHash())).thenReturn(true);
    when(mergeCoordinator.getLatestValidHashOfBadBlock(mockHeader.getHash()))
        .thenReturn(Optional.of(latestValidHash));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                mockHeader.getHash(), mockHeader.getParentHash(), mockHeader.getParentHash()),
            Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    final ForkchoiceUpdatedResultV1 result =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) resp).getResult();
    assertThat(result.getPayloadStatus().getStatus()).isEqualTo(INVALID);
    assertThat(result.getPayloadStatus().getLatestValidHash()).isEqualTo(latestValidHash);
    assertThat(result.getPayloadId()).isNull();
    verify(engineCallListener, times(1)).executionEngineCalled();
    verify(mergeContext, never()).fireNewUnverifiedForkchoiceEvent(any(), any(), any());
  }

  @Test
  public void shouldReturnInvalidWithoutSyncingWhenHeadDescendsFromBadBlock() {
    final BlockHeader mockParent = blockHeaderBuilder.buildHeader();
    blockHeaderBuilder.parentHash(mockParent.getHash());
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    final Hash latestValidHash = Hash.hash(Bytes32.fromHexStringLenient("0xcafebabe"));
    when(mergeCoordinator.isBadBlock(mockHeader.getHash())).thenReturn(false);
    when(mergeCoordinator.checkAndMarkBadDescendant(mockHeader.getHash())).thenReturn(true);
    when(mergeCoordinator.getLatestValidHashOfBadBlock(mockHeader.getHash()))
        .thenReturn(Optional.of(latestValidHash));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                mockHeader.getHash(), mockHeader.getParentHash(), mockHeader.getParentHash()),
            Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    final ForkchoiceUpdatedResultV1 result =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) resp).getResult();
    assertThat(result.getPayloadStatus().getStatus()).isEqualTo(INVALID);
    assertThat(result.getPayloadStatus().getLatestValidHash()).isEqualTo(latestValidHash);
    assertThat(result.getPayloadId()).isNull();
    verify(mergeCoordinator, never()).getOrSyncHeadByHash(any(), any());
    verify(engineCallListener, times(1)).executionEngineCalled();
    verify(mergeContext, never()).fireNewUnverifiedForkchoiceEvent(any(), any(), any());
    verify(mergeContext, never()).fireNewVerifiedForkchoiceEvent(any(), any(), any());
  }

  @Test
  public void shouldReturnNullLatestValidHashWhenNoneIsKnownForABadHead() {
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    when(mergeCoordinator.isBadBlock(mockHeader.getHash())).thenReturn(true);
    when(mergeCoordinator.getLatestValidHashOfBadBlock(mockHeader.getHash()))
        .thenReturn(Optional.empty());

    final JsonRpcResponse resp =
        resp(new ForkchoiceStateV1(mockHeader.getHash(), Hash.ZERO, Hash.ZERO), Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    final ForkchoiceUpdatedResultV1 result =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) resp).getResult();
    assertThat(result.getPayloadStatus().getStatus()).isEqualTo(INVALID);
    assertThat(result.getPayloadStatus().getLatestValidHash()).isNull();
    verify(mergeCoordinator, never()).getOrSyncHeadByHash(any(), any());
  }

  @Test
  public void shouldReturnValidWithoutFinalizedOrPayload() {
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(mockHeader.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(mockHeader));

    final ForkchoiceStateV1 forkChoice =
        new ForkchoiceStateV1(mockHeader.getHash(), Hash.ZERO, Hash.ZERO);
    assertSuccessWithPayloadForForkchoiceResult(
        forkChoice,
        Optional.empty(),
        ForkchoiceResult.withResult(Optional.empty(), Optional.of(mockHeader)),
        VALID);

    // fired before the head is moved, so backward sync cannot move it back to an older choice
    final InOrder inOrder = inOrder(mergeContext, mergeCoordinator);
    inOrder
        .verify(mergeContext)
        .fireNewVerifiedForkchoiceEvent(
            forkChoice.getHeadBlockHash(),
            forkChoice.getSafeBlockHash(),
            forkChoice.getFinalizedBlockHash());
    inOrder.verify(mergeCoordinator).updateForkChoice(any(), any(), any());
  }

  @Test
  public void shouldReturnValidWithNewHeadAndFinalizedNoPayload() {
    final BlockHeader mockParent = blockHeaderBuilder.number(9L).buildHeader();
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.number(10L).parentHash(mockParent.getHash()));

    assertSuccessWithPayloadForForkchoiceResult(
        new ForkchoiceStateV1(mockHeader.getHash(), mockParent.getHash(), Hash.ZERO),
        Optional.empty(),
        ForkchoiceResult.withResult(Optional.of(mockParent), Optional.of(mockHeader)),
        VALID);
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfFinalizedBlockIsUnknown() {
    final BlockHeader newHead = blockHeaderBuilder.buildHeader();
    final Hash finalizedBlockHash = Hash.hash(Bytes32.fromHexStringLenient("0x424abcdef"));

    when(blockchain.getBlockHeader(finalizedBlockHash)).thenReturn(Optional.empty());
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), finalizedBlockHash))
        .thenReturn(Optional.of(newHead));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(newHead.getBlockHash(), finalizedBlockHash, finalizedBlockHash),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
    verify(mergeContext, never()).fireNewVerifiedForkchoiceEvent(any(), any(), any());
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfFinalizedBlockIsNotAnAncestorOfNewHead() {
    final BlockHeader finalized = blockHeaderBuilder.buildHeader();
    final BlockHeader newHead = blockHeaderBuilder.buildHeader();

    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), finalized.getBlockHash()))
        .thenReturn(Optional.of(newHead));
    when(mergeCoordinator.isDescendantOf(finalized, newHead)).thenReturn(false);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                newHead.getBlockHash(), finalized.getBlockHash(), finalized.getBlockHash()),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfSafeHeadZeroWithFinalizedBlock() {
    final BlockHeader parent = blockHeaderBuilder.buildHeader();
    final BlockHeader newHead =
        blockHeaderBuilder
            .parentHash(parent.getHash())
            .timestamp(parent.getTimestamp())
            .buildHeader();

    when(blockchain.getBlockHeader(parent.getHash())).thenReturn(Optional.of(parent));
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), parent.getBlockHash()))
        .thenReturn(Optional.of(newHead));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(newHead.getBlockHash(), Hash.ZERO, parent.getBlockHash()),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfSafeBlockIsUnknown() {
    final BlockHeader finalized = blockHeaderBuilder.buildHeader();
    final BlockHeader newHead =
        blockHeaderBuilder
            .parentHash(finalized.getHash())
            .timestamp(finalized.getTimestamp())
            .buildHeader();
    final Hash safeBlockBlockHash = Hash.hash(Bytes32.fromHexStringLenient("0x424abcdef"));

    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));
    when(blockchain.getBlockHeader(safeBlockBlockHash)).thenReturn(Optional.empty());
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), finalized.getBlockHash()))
        .thenReturn(Optional.of(newHead));
    when(mergeCoordinator.isDescendantOf(finalized, newHead)).thenReturn(true);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                newHead.getBlockHash(), safeBlockBlockHash, finalized.getBlockHash()),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfSafeBlockIsNotADescendantOfFinalized() {
    final BlockHeader finalized = blockHeaderBuilder.buildHeader();
    final BlockHeader newHead = blockHeaderBuilder.buildHeader();
    final BlockHeader safeBlock = blockHeaderBuilder.buildHeader();

    when(blockchain.getBlockHeader(newHead.getHash())).thenReturn(Optional.of(newHead));
    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));
    when(blockchain.getBlockHeader(safeBlock.getHash())).thenReturn(Optional.of(safeBlock));
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), finalized.getBlockHash()))
        .thenReturn(Optional.of(newHead));
    when(mergeCoordinator.isDescendantOf(finalized, newHead)).thenReturn(true);
    when(mergeCoordinator.isDescendantOf(finalized, safeBlock)).thenReturn(false);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                newHead.getBlockHash(), safeBlock.getBlockHash(), finalized.getBlockHash()),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidForkchoiceStateIfSafeBlockIsNotAnAncestorOfNewHead() {
    final BlockHeader finalized = blockHeaderBuilder.buildHeader();
    final BlockHeader newHead = blockHeaderBuilder.buildHeader();
    final BlockHeader safeBlock = blockHeaderBuilder.buildHeader();

    when(blockchain.getBlockHeader(newHead.getHash())).thenReturn(Optional.of(newHead));
    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));
    when(blockchain.getBlockHeader(safeBlock.getHash())).thenReturn(Optional.of(safeBlock));
    when(mergeContext.isSyncing()).thenReturn(false);
    when(mergeCoordinator.getOrSyncHeadByHash(newHead.getHash(), finalized.getBlockHash()))
        .thenReturn(Optional.of(newHead));
    when(mergeCoordinator.isDescendantOf(finalized, newHead)).thenReturn(true);
    when(mergeCoordinator.isDescendantOf(finalized, safeBlock)).thenReturn(true);
    when(mergeCoordinator.isDescendantOf(safeBlock, newHead)).thenReturn(false);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                newHead.getBlockHash(), safeBlock.getBlockHash(), finalized.getBlockHash()),
            Optional.empty());

    assertInvalidForkchoiceState(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidWhenForkchoiceResultIsInvalid() {
    final BlockHeader mockParent = blockHeaderBuilder.number(9L).buildHeader();
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.number(10L).parentHash(mockParent.getHash()));

    when(mergeCoordinator.updateForkChoice(mockHeader, mockParent.getHash(), mockParent.getHash()))
        .thenReturn(
            ForkchoiceResult.withFailure(
                ForkchoiceResult.Status.INVALID,
                "new head timestamp not greater than parent",
                Optional.of(mockParent.getHash())));

    final ForkchoiceStateV1 param =
        new ForkchoiceStateV1(
            mockHeader.getBlockHash(), mockParent.getBlockHash(), mockParent.getBlockHash());

    final ForkchoiceUpdatedResultV1 resp = fromSuccessResp(resp(param, Optional.empty()));

    assertThat(resp.getPayloadStatus().getStatus()).isEqualTo(INVALID);
    assertThat(resp.getPayloadStatus().getLatestValidHash()).isEqualTo(mockParent.getBlockHash());
    assertThat(resp.getPayloadStatus().getError())
        .isEqualTo("new head timestamp not greater than parent");
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInternalErrorWhenHeadCannotBeSet() {
    final BlockHeader mockParent = blockHeaderBuilder.number(9L).buildHeader();
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.number(10L).parentHash(mockParent.getHash()));

    when(mergeCoordinator.updateForkChoice(mockHeader, mockParent.getHash(), mockParent.getHash()))
        .thenReturn(
            ForkchoiceResult.withFailure(
                ForkchoiceResult.Status.INTERNAL_ERROR,
                "Failed to set new head",
                Optional.empty()));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(
                mockHeader.getBlockHash(), mockParent.getBlockHash(), mockParent.getBlockHash()),
            Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.ERROR);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType()).isEqualTo(RpcErrorType.INTERNAL_ERROR);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnSyncingWithoutPayloadWhileHeadIsStillBeingMovedTo() {
    final BlockHeader mockParent = blockHeaderBuilder.number(9L).buildHeader();
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.number(10L).parentHash(mockParent.getHash()));

    when(mergeCoordinator.updateForkChoice(mockHeader, mockParent.getHash(), mockParent.getHash()))
        .thenReturn(ForkchoiceResult.withSyncing());

    final ForkchoiceUpdatedResultV1 resp =
        fromSuccessResp(
            resp(
                new ForkchoiceStateV1(
                    mockHeader.getBlockHash(),
                    mockParent.getBlockHash(),
                    mockParent.getBlockHash()),
                Optional.of(validPayloadAttributesForBlock(mockHeader))));

    assertThat(resp.getPayloadStatus().getStatus()).isEqualTo(SYNCING);
    assertThat(resp.getPayloadId()).isNull();
    verify(mergeCoordinator, never()).preparePayload(any());
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnValidWithoutFinalizedWithPayload() {
    final BlockHeader mockHeader =
        blockHeaderBuilder.timestamp(getMinSupportedTimestamp()).buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(mockHeader.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(mockHeader));

    final var res =
        assertSuccessWithPayloadForForkchoiceResult(
            new ForkchoiceStateV1(mockHeader.getHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(validPayloadAttributesForBlock(mockHeader)),
            ForkchoiceResult.withResult(Optional.empty(), Optional.of(mockHeader)),
            VALID);

    assertThat(res.getPayloadId()).isNotNull();
  }

  @Test
  public void shouldReturnInvalidIfPayloadTimestampNotGreaterThanHead() {
    final BlockHeader mockParent =
        blockHeaderBuilder.timestamp(getMinSupportedTimestamp()).number(9L).buildHeader();
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.number(10L).parentHash(mockParent.getHash()));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getHash(), mockParent.getHash(), Hash.ZERO),
            Optional.of(invalidTimestampPayloadAttributesForBlock(mockHeader)));

    assertInvalidForkchoiceState(resp, RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldHandlePayloadAttributesTimestampAboveLongMaxValue() {
    // A head block at 0xfffffffffffffffe puts the payload attributes timestamp at
    // 0xffffffffffffffff. Compared signed both are negative, so the attributes would be rejected as
    // not newer than the head block, and from V2 on their withdrawals as pre-Shanghai.
    final BlockHeader mockHeader =
        setupValidForkchoiceUpdate(bhb -> bhb.timestamp(TIMESTAMP_ABOVE_LONG_MAX_VALUE));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(validPayloadAttributesForBlock(mockHeader)));

    if (getMaxSupportedTimestamp().isPresent()) {
      // every version but the latest one rejects such a timestamp for being past its fork window,
      // which it only gets to once the timestamp has parsed and passed the checks above
      assertInvalidForkchoiceState(resp, RpcErrorType.UNSUPPORTED_FORK);
    } else {
      assertThat(resp).isInstanceOf(JsonRpcSuccessResponse.class);
    }
  }

  @Test
  public void shouldSkipUpdateWhenHeadIsAncestorOfFinalized() {
    final BlockHeader finalized = blockHeaderBuilder.number(100L).buildHeader();
    final BlockHeader head = blockHeaderBuilder.number(50L).buildHeader();
    setupValidForkchoiceState(head, finalized);
    when(mergeCoordinator.isAncestorOfFinalized(head)).thenReturn(true);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(head.getHash(), finalized.getHash(), finalized.getHash()),
            Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    final ForkchoiceUpdatedResultV1 result =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) resp).getResult();
    assertThat(result.getPayloadStatus().getStatus()).isEqualTo(VALID);
    assertThat(result.getPayloadStatus().getLatestValidHash()).isEqualTo(head.getHash());
    assertThat(result.getPayloadId()).isNull();

    verify(mergeCoordinator, never()).updateForkChoice(any(), any(), any());
  }

  @Test
  public void shouldNotPreparePayloadWhenHeadIsAncestorOfFinalized() {
    final BlockHeader finalized = blockHeaderBuilder.number(100L).buildHeader();
    final BlockHeader head = blockHeaderBuilder.number(50L).buildHeader();
    setupValidForkchoiceState(head, finalized);
    when(mergeCoordinator.isAncestorOfFinalized(head)).thenReturn(true);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(head.getHash(), finalized.getHash(), finalized.getHash()),
            Optional.of(validPayloadAttributesForBlock(head)));

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    final ForkchoiceUpdatedResultV1 result =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) resp).getResult();
    assertThat(result.getPayloadStatus().getStatus()).isEqualTo(VALID);
    assertThat(result.getPayloadId()).isNull();

    verify(mergeCoordinator, never()).preparePayload(any());
    verify(mergeCoordinator, never()).updateForkChoice(any(), any(), any());
  }

  @Test
  public void shouldNotSkipUpdateWhenHeadIsNotAncestorOfFinalized() {
    final BlockHeader finalized = blockHeaderBuilder.number(100L).buildHeader();
    final BlockHeader head = blockHeaderBuilder.number(150L).buildHeader();

    setupValidForkchoiceState(head, finalized);
    when(mergeCoordinator.isAncestorOfFinalized(head)).thenReturn(false);
    when(mergeCoordinator.updateForkChoice(head, finalized.getHash(), finalized.getHash()))
        .thenReturn(ForkchoiceResult.withResult(Optional.of(finalized), Optional.of(head)));

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(head.getHash(), finalized.getHash(), finalized.getHash()),
            Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    verify(mergeCoordinator, times(1))
        .updateForkChoice(head, finalized.getHash(), finalized.getHash());
  }

  @Test
  public void shouldNotSkipUpdateWhenFinalizedHashIsZero() {
    final BlockHeader head = blockHeaderBuilder.number(50L).buildHeader();

    when(mergeCoordinator.getOrSyncHeadByHash(head.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(head));
    when(mergeCoordinator.computeReorgDepth(head)).thenReturn(OptionalLong.empty());
    when(mergeCoordinator.isAncestorOfFinalized(head)).thenReturn(false);
    when(mergeCoordinator.updateForkChoice(head, Hash.ZERO, Hash.ZERO))
        .thenReturn(ForkchoiceResult.withResult(Optional.empty(), Optional.of(head)));

    final JsonRpcResponse resp =
        resp(new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO), Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    verify(mergeCoordinator, times(1)).updateForkChoice(head, Hash.ZERO, Hash.ZERO);
  }

  @Test
  public void shouldRejectWithTooDeepReorgWhenDepthExceedsLimit() {
    final BlockHeader head = blockHeaderBuilder.number(20_000L).buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(head.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(head));
    when(mergeCoordinator.computeReorgDepth(head))
        .thenReturn(OptionalLong.of(MergeMiningCoordinator.MAX_REORG_DEPTH + 1));

    final JsonRpcResponse resp =
        resp(new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO), Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.ERROR);
    final JsonRpcErrorResponse errorResp = (JsonRpcErrorResponse) resp;
    assertThat(errorResp.getErrorType()).isEqualTo(RpcErrorType.TOO_DEEP_REORG);

    verify(mergeCoordinator, never()).updateForkChoice(any(), any(), any());
    verify(mergeContext, never()).fireNewVerifiedForkchoiceEvent(any(), any(), any());
  }

  @Test
  public void shouldAcceptWhenReorgDepthEqualsLimit() {
    final BlockHeader head = blockHeaderBuilder.number(20_000L).buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(head.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(head));
    when(mergeCoordinator.computeReorgDepth(head))
        .thenReturn(OptionalLong.of(MergeMiningCoordinator.MAX_REORG_DEPTH));
    when(mergeCoordinator.updateForkChoice(head, Hash.ZERO, Hash.ZERO))
        .thenReturn(ForkchoiceResult.withResult(Optional.empty(), Optional.of(head)));

    final JsonRpcResponse resp =
        resp(new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO), Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    verify(mergeCoordinator, times(1)).updateForkChoice(head, Hash.ZERO, Hash.ZERO);
  }

  @Test
  public void shouldAcceptWhenReorgDepthIsEmpty() {
    final BlockHeader head = blockHeaderBuilder.number(50L).buildHeader();
    when(mergeCoordinator.getOrSyncHeadByHash(head.getHash(), Hash.ZERO))
        .thenReturn(Optional.of(head));
    when(mergeCoordinator.computeReorgDepth(head)).thenReturn(OptionalLong.empty());
    when(mergeCoordinator.updateForkChoice(head, Hash.ZERO, Hash.ZERO))
        .thenReturn(ForkchoiceResult.withResult(Optional.empty(), Optional.of(head)));

    final JsonRpcResponse resp =
        resp(new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO), Optional.empty());

    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    verify(mergeCoordinator, times(1)).updateForkChoice(head, Hash.ZERO, Hash.ZERO);
  }

  // ---- helpers ----

  protected BlockHeader setupValidForkchoiceUpdate() {
    return setupValidForkchoiceUpdate(NO_OP);
  }

  protected BlockHeader setupValidForkchoiceUpdate(
      final Consumer<BlockHeaderTestFixture> blockHeaderCustomizer) {
    defaultBlockHeaderCustomization(blockHeaderBuilder);
    blockHeaderCustomizer.accept(blockHeaderBuilder);
    final BlockHeader mockHeader = blockHeaderBuilder.buildHeader();
    when(blockchain.getBlockHeader(any())).thenReturn(Optional.of(mockHeader));
    when(mergeCoordinator.getOrSyncHeadByHash(eq(mockHeader.getHash()), any()))
        .thenReturn(Optional.of(mockHeader));
    when(mergeCoordinator.isDescendantOf(any(), any())).thenReturn(true);
    when(mergeCoordinator.computeReorgDepth(mockHeader)).thenReturn(OptionalLong.empty());
    when(mergeCoordinator.updateForkChoice(any(), any(), any()))
        .thenReturn(mock(ForkchoiceResult.class));
    return mockHeader;
  }

  protected void defaultBlockHeaderCustomization(
      final BlockHeaderTestFixture blockHeaderTestFixture) {
    blockHeaderTestFixture.timestamp(getDefaultTimestamp());
  }

  protected long getDefaultTimestamp() {
    return getMinSupportedTimestamp();
  }

  protected void setupValidForkchoiceState(final BlockHeader head, final BlockHeader finalized) {
    when(blockchain.getBlockHeader(finalized.getHash())).thenReturn(Optional.of(finalized));
    when(mergeCoordinator.getOrSyncHeadByHash(head.getHash(), finalized.getHash()))
        .thenReturn(Optional.of(head));
    when(mergeCoordinator.isDescendantOf(any(), any())).thenReturn(true);
    when(mergeCoordinator.computeReorgDepth(head)).thenReturn(OptionalLong.empty());
  }

  protected ForkchoiceUpdatedResultV1 assertSuccessWithPayloadForForkchoiceResult(
      final ForkchoiceStateV1 fcuParam,
      final Optional<Object> payloadParam,
      final ForkchoiceResult forkchoiceResult,
      final EngineStatus expectedStatus) {
    return assertSuccessWithPayloadForForkchoiceResult(
        fcuParam, payloadParam, forkchoiceResult, expectedStatus, null);
  }

  protected ForkchoiceUpdatedResultV1 assertSuccessWithPayloadForForkchoiceResult(
      final ForkchoiceStateV1 fcuParam,
      final Optional<Object> payloadParam,
      final ForkchoiceResult forkchoiceResult,
      final EngineStatus expectedStatus,
      final Hash expectedLatestValidHash) {

    when(mergeCoordinator.updateForkChoice(
            any(BlockHeader.class), any(Hash.class), any(Hash.class)))
        .thenReturn(forkchoiceResult);

    final JsonRpcResponse resp = resp(fcuParam, payloadParam);
    final ForkchoiceUpdatedResultV1 res = fromSuccessResp(resp);

    assertThat(res.getPayloadStatus().getStatus()).isEqualTo(expectedStatus);

    if (expectedStatus.equals(VALID)) {
      assertThat(res.getPayloadStatus().getLatestValidHash())
          .isEqualTo(forkchoiceResult.getNewHead().map(BlockHeader::getBlockHash).orElse(null));
      assertThat(res.getPayloadStatus().getError()).isNullOrEmpty();
      if (payloadParam.isPresent()) {
        assertThat(res.getPayloadId()).isNotNull();
      } else {
        assertThat(res.getPayloadId()).isNull();
      }
    } else {
      assertThat(res.getPayloadStatus().getLatestValidHash()).isEqualTo(expectedLatestValidHash);
      assertThat(res.getPayloadId()).isNull();
    }

    verify(mergeContext)
        .fireNewUnverifiedForkchoiceEvent(
            fcuParam.getHeadBlockHash(),
            fcuParam.getSafeBlockHash(),
            fcuParam.getFinalizedBlockHash());

    verify(engineCallListener, times(1)).executionEngineCalled();

    return res;
  }

  protected JsonRpcResponse resp(
      final ForkchoiceStateV1 forkchoiceParam, final Optional<Object> payloadParam) {
    return method.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0",
                getMethodName(),
                Stream.concat(Stream.of(forkchoiceParam), payloadParam.stream()).toArray())));
  }

  private ForkchoiceUpdatedResultV1 fromSuccessResp(final JsonRpcResponse resp) {
    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    return Optional.of(resp)
        .map(JsonRpcSuccessResponse.class::cast)
        .map(JsonRpcSuccessResponse::getResult)
        .map(ForkchoiceUpdatedResultV1.class::cast)
        .get();
  }

  private void verifyVerifiedForkchoiceFired(final ForkchoiceStateV1 forkChoice) {
    verify(mergeContext)
        .fireNewVerifiedForkchoiceEvent(
            forkChoice.getHeadBlockHash(),
            forkChoice.getSafeBlockHash(),
            forkChoice.getFinalizedBlockHash());
  }

  protected void assertInvalidForkchoiceState(final JsonRpcResponse resp) {
    assertInvalidForkchoiceState(resp, RpcErrorType.INVALID_FORKCHOICE_STATE);
  }

  protected void assertInvalidForkchoiceState(
      final JsonRpcResponse resp, final RpcErrorType jsonRpcError) {
    assertThat(resp.getType()).isEqualTo(RpcResponseType.ERROR);
    final JsonRpcErrorResponse errorResp = (JsonRpcErrorResponse) resp;
    assertThat(errorResp.getErrorType()).isEqualTo(jsonRpcError);
    assertThat(errorResp.getError().getMessage()).isEqualTo(jsonRpcError.getMessage());
  }
}
