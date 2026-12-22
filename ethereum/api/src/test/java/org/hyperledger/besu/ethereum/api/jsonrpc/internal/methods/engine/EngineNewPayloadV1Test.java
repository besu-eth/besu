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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.engine;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.SHANGHAI;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.INVALID_BLOCK_HASH;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.SYNCING;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.engine.EngineTestSupport.fromErrorResp;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType.INVALID_PARAMS;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType.UNSUPPORTED_FORK;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.merge.MergeContext;
import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ConstructorArgumentsBuilder;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcError;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV1;
import org.hyperledger.besu.ethereum.chain.BadBlockCause;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.LondonGasCalculator;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.rpc.RpcResponseType;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import io.vertx.core.Vertx;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class EngineNewPayloadV1Test extends AbstractScheduledApiTest {

  /**
   * uint64 {@code 0xffffffffffffffff}: above {@code Long.MAX_VALUE}, so carried as a negative long.
   */
  protected static final long TIMESTAMP_ABOVE_LONG_MAX_VALUE = -1L;

  protected EngineNewPayloadV1<?, ?> method;

  public EngineNewPayloadV1Test() {}

  protected static final Vertx vertx = Vertx.vertx();
  protected static final Hash mockHash = Hash.hash(Bytes32.fromHexStringLenient("0x1337deadbeef"));

  @Mock protected ProtocolSpec protocolSpec;

  @Mock protected ProtocolContext protocolContext;

  @Mock protected MergeContext mergeContext;

  @Mock protected MergeMiningCoordinator mergeCoordinator;

  @Mock protected MutableBlockchain blockchain;

  @Mock protected EthPeers ethPeers;

  @Mock protected WorldStateArchive worldStateArchive;

  @Mock protected EngineCallListener engineCallListener;

  @Mock protected TransactionPool transactionPool;

  protected BadBlockManager badBlockManager;

  @BeforeEach
  @Override
  public void before() {
    super.before();
    badBlockManager = new BadBlockManager();
    when(protocolContext.safeConsensusContext(any())).thenReturn(Optional.of(mergeContext));
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    when(protocolContext.getBadBlockManager()).thenReturn(badBlockManager);
    // the coordinator answers the bad block checks from the real manager, like production does
    when(mergeCoordinator.isBadBlock(any()))
        .thenAnswer(invocation -> badBlockManager.isBadBlock(invocation.getArgument(0)));
    when(mergeCoordinator.checkAndMarkBadDescendant(any(BlockHeader.class)))
        .thenAnswer(
            invocation -> badBlockManager.checkAndMarkBadDescendant(invocation.getArgument(0)));
    when(protocolSchedule.getByBlockHeader(any())).thenReturn(protocolSpec);
    when(protocolSpec.getGasCalculator()).thenReturn(new LondonGasCalculator());
    when(protocolSpec.getFeeMarket()).thenReturn(FeeMarket.london(0L));
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(ethPeers.peerCount()).thenReturn(1);
    createMethod();
  }

  @Test
  public void shouldReturnExpectedMethodName() {
    assertThat(method.getName()).isEqualTo("engine_newPayloadV1");
  }

  protected EngineNewPayloadV1<?, ?> createMethodInstance() {
    return new EngineNewPayloadV1<>(
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .mergeCoordinator(mergeCoordinator)
            .ethPeers(ethPeers)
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
            .ethPeers(ethPeers)
            .metricsSystem(new NoOpMetricsSystem())
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build();

    assertThatThrownBy(() -> new EngineNewPayloadV1<>(constructorArguments, null, SHANGHAI))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("mergeCoordinator must not be null");
  }

  protected long getMinSupportedTimestamp() {
    return parisHardfork.milestone();
  }

  protected OptionalLong getMaxSupportedTimestamp() {
    return OptionalLong.of(shanghaiHardfork.milestone() - 1);
  }

  @Test
  public void shouldReturnValid() {
    BlockHeader mockHeader =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult(Optional.of(new BlockProcessingOutputs(null, List.of()))));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    assertValidResponse(mockHeader, resp);
  }

  @Test
  public void shouldReturnInvalidOnBlockExecutionError() {
    BlockHeader mockHeader =
        setupPayloadV1(getMinSupportedTimestamp(), new BlockProcessingResult("error 42"));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isEqualTo(mockHash);
    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getError()).isEqualTo("error 42");
    assertThat(badBlockManager.getLatestValidHash(mockHeader.getHash())).contains(mockHash);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReuseStoredLatestValidHashOnRepeatedInvalidPayload() {
    // #11299: second newPayload for the same invalid hash must reuse the stored LVH, not Hash.ZERO.
    final BlockHeader mockHeader =
        setupPayloadV1(getMinSupportedTimestamp(), new BlockProcessingResult("error 42"));
    final var payload = mockEnginePayloadParam(mockHeader, emptyList());

    final PayloadStatusV1 first = fromSuccessResp(resp(requestParams(payload)));
    assertThat(first.getStatus()).isEqualTo(INVALID);
    assertThat(first.getLatestValidHash()).isEqualTo(mockHash);
    assertThat(badBlockManager.getLatestValidHash(mockHeader.getHash())).contains(mockHash);

    badBlockManager.addBadBlock(
        new Block(mockHeader, new BlockBody(emptyList(), emptyList())),
        BadBlockCause.fromValidationFailure("error 42"));
    when(mergeCoordinator.getLatestValidHashOfBadBlock(mockHeader.getHash()))
        .thenAnswer(invocation -> badBlockManager.getLatestValidHash(mockHeader.getHash()));

    final PayloadStatusV1 second = fromSuccessResp(resp(requestParams(payload)));
    assertThat(second.getStatus()).isEqualTo(INVALID);
    assertThat(second.getLatestValidHash()).isEqualTo(mockHash);
    assertThat(second.getError()).isEqualTo("Block is a known bad block.");
  }

  @Test
  public void shouldReturnSuccessOnAlreadyPresent() {
    BlockHeader mockHeader = setupPayloadV1(getMinSupportedTimestamp());
    Block mockBlock = new Block(mockHeader, new BlockBody(emptyList(), emptyList()));

    when(blockchain.getBlockByHash(any())).thenReturn(Optional.of(mockBlock));

    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    assertValidResponse(mockHeader, resp);
  }

  @Test
  public void shouldReturnInvalidWithLatestValidHashIsABadBlock() {
    BlockHeader mockHeader = createBlockHeader(getMinSupportedTimestamp());
    Hash latestValidHash = Hash.hash(Bytes32.fromHexStringLenient("0xcafebabe"));

    badBlockManager.addBadHeader(mockHeader, BadBlockCause.fromValidationFailure("error 42"));
    when(mergeCoordinator.getLatestValidHashOfBadBlock(mockHeader.getHash()))
        .thenReturn(Optional.of(latestValidHash));

    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isEqualTo(latestValidHash);
    assertThat(res.getStatus()).isEqualTo(INVALID);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldNotReturnInvalidOnStorageException() {
    BlockHeader mockHeader =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult(Optional.empty(), new StorageException("database bedlam")));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    fromErrorResp(resp);
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldNotReturnInvalidOnHandledMerkleTrieException() {
    BlockHeader mockHeader =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult(Optional.empty(), new MerkleTrieException("missing leaf")));

    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    verify(engineCallListener, times(1)).executionEngineCalled();

    fromErrorResp(resp);
  }

  @Test
  public void shouldNotReturnInvalidOnThrownMerkleTrieException() {
    BlockHeader mockHeader = setupPayloadV1(getMinSupportedTimestamp());
    when(mergeCoordinator.rememberBlock(any(), any(), any(Executor.class)))
        .thenThrow(new MerkleTrieException("missing leaf"));

    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    verify(engineCallListener, times(1)).executionEngineCalled();

    fromErrorResp(resp);
  }

  @Test
  public void shouldReturnInvalidBlockHashOnBadHashParameter() {
    BlockHeader mockHeader = spy(createBlockHeader(getMinSupportedTimestamp()));
    when(mergeCoordinator.getLatestValidAncestor(mockHeader.getBlockHash()))
        .thenReturn(Optional.empty());
    when(blockchain.getBlockHeader(mockHeader.getParentHash()))
        .thenReturn(Optional.of(mock(BlockHeader.class)));
    when(mockHeader.getHash()).thenReturn(Hash.fromHexStringLenient("0x1337"));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getStatus()).isEqualTo(getExpectedInvalidBlockHashStatus());
    verify(engineCallListener, times(1)).executionEngineCalled();
    // fired before the payload is checked
    verify(mergeContext).fireNewUnverifiedPayloadEvent();
  }

  @Test
  public void shouldCheckBlockValidityBeforeCheckingByHashForExisting() {
    BlockHeader realHeader = createBlockHeader(getMinSupportedTimestamp());
    BlockHeader paramHeader = spy(realHeader);
    when(paramHeader.getHash()).thenReturn(Hash.fromHexStringLenient("0x1337"));

    var resp = resp(requestParams(mockEnginePayloadParam(paramHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getStatus()).isEqualTo(getExpectedInvalidBlockHashStatus());
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidOnMalformedTransactions() {
    BlockHeader mockHeader =
        setupPayloadV1(getMinSupportedTimestamp(), null, fixture -> fixture.gasLimit(30_000_000L));

    var executionPayload = mockEnginePayloadParam(mockHeader, List.of("0xDEAD", "0xBEEF"));

    var resp = resp(requestParams(executionPayload));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getError()).startsWith("Failed to decode transactions from block parameter");
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnValidDuringForwardSync() {
    BlockHeader mockHeader =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult(Optional.of(new BlockProcessingOutputs(null, List.of()))));
    when(mergeContext.isSyncing()).thenReturn(Boolean.TRUE);
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    assertValidResponse(mockHeader, resp);
  }

  @Test
  public void shouldRespondWithSyncingDuringBackwardsSync() {
    BlockHeader mockHeader = createBlockHeader(getMinSupportedTimestamp());
    when(mergeContext.isInitialSyncDone()).thenReturn(true);
    when(mergeCoordinator.appendNewPayloadToSync(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getStatus()).isEqualTo(SYNCING);
    assertThat(res.getError()).isNull();
    verify(mergeCoordinator).appendNewPayloadToSync(any(), any());
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldNotAppendToBackwardSyncWhenInitialSyncNotDone() {
    BlockHeader mockHeader = createBlockHeader(getMinSupportedTimestamp());
    when(mergeContext.isInitialSyncDone()).thenReturn(false);
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getStatus()).isEqualTo(SYNCING);
    assertThat(res.getError()).isNull();
    verify(mergeCoordinator, never()).appendNewPayloadToSync(any(), any());
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldRespondWithInvalidIfExtraDataIsNull() {
    BlockHeader realHeader = createBlockHeader(getMinSupportedTimestamp());
    BlockHeader paramHeader = spy(realHeader);
    when(paramHeader.getHash()).thenReturn(Hash.fromHexStringLenient("0x1337"));
    when(paramHeader.getExtraData().toHexString()).thenReturn(null);

    var resp = resp(requestParams(mockEnginePayloadParam(paramHeader, emptyList())));

    final JsonRpcError jsonRpcError = fromErrorResp(resp);
    assertThat(jsonRpcError.getCode()).isEqualTo(INVALID_PARAMS.getCode());
    assertThat(jsonRpcError.getData())
        .startsWith("Failed to decode extraData from block parameter");
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidWhenBadBlock() {
    BlockHeader mockHeader = createBlockHeader(getMinSupportedTimestamp());
    badBlockManager.addBadHeader(mockHeader, BadBlockCause.fromValidationFailure("error 42"));
    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));
    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getError()).isEqualTo("Block is a known bad block.");
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @Test
  public void shouldReturnInvalidWhenParentIsBadBlock() {
    final BlockHeader badParentHeader = createBlockHeader(getMinSupportedTimestamp());
    final Hash latestValidHash = Hash.hash(Bytes32.fromHexStringLenient("0xcafebabe"));
    badBlockManager.addBadHeader(badParentHeader, BadBlockCause.fromValidationFailure("error 42"));
    badBlockManager.addLatestValidHash(badParentHeader.getHash(), latestValidHash);
    final BlockHeader childHeader =
        createBlockHeader(
            getMinSupportedTimestamp() + 1,
            fixture -> fixture.parentHash(badParentHeader.getHash()));
    when(mergeCoordinator.getLatestValidHashOfBadBlock(childHeader.getHash()))
        .thenAnswer(invocation -> badBlockManager.getLatestValidHash(childHeader.getHash()));
    // without initial sync done the sync branch is dead and the never() verify below is vacuous
    when(mergeContext.isInitialSyncDone()).thenReturn(true);

    var resp = resp(requestParams(mockEnginePayloadParam(childHeader, emptyList())));

    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isEqualTo(latestValidHash);
    assertThat(res.getError())
        .isEqualTo("Descends from bad block " + badParentHeader.toLogString());
    assertThat(badBlockManager.isBadBlock(childHeader.getHash())).isTrue();
    verify(mergeCoordinator, never()).appendNewPayloadToSync(any(), any());
    verify(engineCallListener, times(1)).executionEngineCalled();
  }

  @ParameterizedTest(name = "{0} transactions over the bound")
  @ValueSource(ints = {0, 1})
  public void shouldReturnUnsupportedForkIfBlockTimestampIsAfterSupportedForkWindow(
      final int overTheBound) {
    getMaxSupportedTimestamp()
        .ifPresent(
            maxSupportedTimestamp -> {
              BlockHeader mockHeader =
                  setupPayloadV1(
                      maxSupportedTimestamp + 1,
                      new BlockProcessingResult(
                          Optional.of(new BlockProcessingOutputs(null, List.of()))),
                      fixture -> fixture.gasLimit(minimumGasPerTransaction()));

              var resp =
                  resp(
                      requestParams(
                          mockEnginePayloadParam(mockHeader, junkTransactions(2 * overTheBound))));

              final JsonRpcError jsonRpcError = fromErrorResp(resp);
              assertThat(jsonRpcError.getCode()).isEqualTo(UNSUPPORTED_FORK.getCode());
              verify(engineCallListener, times(1)).executionEngineCalled();
            });
  }

  @Test
  public void shouldHandleTimestampAboveLongMaxValue() {
    // uint64 0xffffffffffffffff, carried as -1. Compared signed it looks pre-Shanghai, and from V2
    // on the payload's withdrawals are then rejected as "must not be present before Shanghai".
    final BlockHeader mockHeader =
        setupPayloadV1(
            TIMESTAMP_ABOVE_LONG_MAX_VALUE,
            new BlockProcessingResult(Optional.of(new BlockProcessingOutputs(null, List.of()))));

    var resp = resp(requestParams(mockEnginePayloadParam(mockHeader, emptyList())));

    if (getMaxSupportedTimestamp().isPresent()) {
      // every version but the latest one rejects such a timestamp for being past its fork window
      assertThat(fromErrorResp(resp).getCode()).isEqualTo(UNSUPPORTED_FORK.getCode());
    } else {
      assertValidResponse(mockHeader, resp);
    }
  }

  @ParameterizedTest(name = "{0} = {1}")
  @MethodSource("headerQuantitiesAboveLongMaxValue")
  public void shouldReturnInvalidForHeaderQuantityAboveLongMaxValue(
      final String field, final String value, final String unsignedValue) {
    // a uint64 above Long.MAX_VALUE, carried as a negative long, which the header builder rejects
    final BlockHeader mockHeader = setupPayloadV1(getMinSupportedTimestamp());
    final Map<String, Object> payload = mockEnginePayloadParam(mockHeader, emptyList());
    payload.put(field, value);

    final PayloadStatusV1 res = fromSuccessResp(resp(requestParams(payload)));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getError())
        .isEqualTo(
            "Payload " + field + " " + unsignedValue + " is above the maximum 9223372036854775807");
    verify(mergeCoordinator, never()).rememberBlock(any(), any(), any(Executor.class));
    verify(mergeCoordinator, never()).appendNewPayloadToSync(any(), any());
  }

  static Stream<Arguments> headerQuantitiesAboveLongMaxValue() {
    return Stream.of("blockNumber", "gasLimit", "gasUsed")
        .flatMap(
            field ->
                Stream.of(
                    Arguments.of(field, "0x8000000000000000", "9223372036854775808"),
                    Arguments.of(field, "0xffffffffffffffff", "18446744073709551615")));
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"blockNumber", "gasLimit", "gasUsed"})
  public void shouldValidateHeaderQuantityAtLongMaxValue(final String field) {
    final BlockHeader mockHeader =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult(Optional.of(new BlockProcessingOutputs(null, List.of()))),
            fixture ->
                switch (field) {
                  case "blockNumber" -> fixture.number(Long.MAX_VALUE);
                  case "gasLimit" -> fixture.gasLimit(Long.MAX_VALUE);
                  default -> fixture.gasUsed(Long.MAX_VALUE);
                });
    final Map<String, Object> payload = mockEnginePayloadParam(mockHeader, emptyList());
    assertThat(payload).containsEntry(field, "0x7fffffffffffffff");

    assertValidResponse(mockHeader, resp(requestParams(payload)));
  }

  @Test
  public void shouldReturnUnsupportedForkBeforeCheckingHeaderQuantities() {
    getMaxSupportedTimestamp()
        .ifPresent(
            maxSupportedTimestamp -> {
              final BlockHeader mockHeader = setupPayloadV1(maxSupportedTimestamp + 1);
              final Map<String, Object> payload = mockEnginePayloadParam(mockHeader, emptyList());
              payload.put("gasLimit", "0xffffffffffffffff");

              final JsonRpcError jsonRpcError = fromErrorResp(resp(requestParams(payload)));

              assertThat(jsonRpcError.getCode()).isEqualTo(UNSUPPORTED_FORK.getCode());
            });
  }

  protected Object[] requestParams(final Map<String, Object> payloadParams) {
    return ArrayUtils.addAll(new Object[] {payloadParams}, getVersionSpecificDefaultParams());
  }

  protected Object[] getVersionSpecificDefaultParams() {
    return new Object[0];
  }

  protected JsonRpcResponse resp(final Object... params) {
    return method.response(
        new JsonRpcRequestContext(new JsonRpcRequest("2.0", this.method.getName(), params)));
  }

  @Test
  public void shouldRecoverSignaturesOnABoundedNumberOfTasks() {
    final List<Transaction> transactions = signedTransactions(20);
    final List<Supplier<?>> recoveryTasks = captureSignatureRecoveryTasks();
    final BlockHeader header = setupPayloadWithTransactions(transactions);
    when(mergeCoordinator.rememberBlock(any(), any(), any(Executor.class)))
        .thenReturn(new BlockProcessingResult("error 42"));

    resp(requestParams(mockEnginePayloadParam(header, encoded(transactions))));

    // not one task per transaction, whatever the payload carries
    assertThat(recoveryTasks).hasSize(SignatureRecoveryPrecomputation.MAX_WORKERS);
  }

  @Test
  public void shouldNotRecoverSignaturesAfterThePayloadIsFoundInvalid() {
    final List<Transaction> transactions = signedTransactions(20);
    final List<Supplier<?>> recoveryTasks = captureSignatureRecoveryTasks();
    final BlockHeader header = setupPayloadWithTransactions(transactions);
    final AtomicReference<Block> executedBlock = new AtomicReference<>();
    when(mergeCoordinator.rememberBlock(any(), any(), any(Executor.class)))
        .thenAnswer(
            invocation -> {
              executedBlock.set(invocation.getArgument(0));
              return new BlockProcessingResult("error 42");
            });

    final PayloadStatusV1 status =
        fromSuccessResp(resp(requestParams(mockEnginePayloadParam(header, encoded(transactions)))));
    assertThat(status.getStatus()).isEqualTo(INVALID);

    // the computation pool only gets to the queued tasks after the verdict
    runRecoveryTasks(recoveryTasks);

    assertThat(executedBlock.get().getBody().getTransactions())
        .hasSameSizeAs(transactions)
        .noneMatch(EngineNewPayloadV1Test::senderRecovered);
  }

  @Test
  public void shouldRecoverSignaturesWhileThePayloadExecutes() {
    final List<Transaction> transactions = signedTransactions(20);
    final List<Supplier<?>> recoveryTasks = captureSignatureRecoveryTasks();
    final BlockHeader header = setupPayloadWithTransactions(transactions);
    final AtomicReference<Block> executedBlock = new AtomicReference<>();
    when(mergeCoordinator.rememberBlock(any(), any(), any(Executor.class)))
        .thenAnswer(
            invocation -> {
              executedBlock.set(invocation.getArgument(0));
              // the computation pool runs the queued tasks while the payload executes
              runRecoveryTasks(recoveryTasks);
              return new BlockProcessingResult("error 42");
            });

    resp(requestParams(mockEnginePayloadParam(header, encoded(transactions))));

    assertThat(executedBlock.get().getBody().getTransactions())
        .hasSameSizeAs(transactions)
        .allMatch(EngineNewPayloadV1Test::senderRecovered);
  }

  @ParameterizedTest(name = "{0} transactions over the bound")
  @ValueSource(ints = {0, 1})
  public void shouldRejectMoreTransactionsThanTheGasLimitCanPayFor(final int overTheBound) {
    final long minimumGasPerTransaction = minimumGasPerTransaction();
    final List<Transaction> transactions = signedTransactions(2 + overTheBound);
    captureSignatureRecoveryTasks();
    final BlockHeader header =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            new BlockProcessingResult("error 42"),
            fixture ->
                fixture
                    .gasLimit(2 * minimumGasPerTransaction)
                    .transactionsRoot(BodyValidation.transactionsRoot(transactions)));

    final PayloadStatusV1 res =
        fromSuccessResp(resp(requestParams(mockEnginePayloadParam(header, encoded(transactions)))));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    if (overTheBound == 0) {
      // the payload passes the bound and reaches execution
      assertThat(res.getError()).isEqualTo("error 42");
    } else {
      assertThat(res.getLatestValidHash()).isNull();
      assertThat(res.getError()).startsWith("Block has 3 transactions, more than gas limit");
      // rejected before the block hash check, which builds the transaction trie
      verify(mergeCoordinator, never()).isBadBlock(any(Hash.class));
      verify(mergeCoordinator, never()).rememberBlock(any(), any(), any(Executor.class));
    }
  }

  @Test
  public void shouldRejectAnOverBoundPayloadWithoutDecodingItsTransactions() {
    final BlockHeader header =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            null,
            fixture -> fixture.gasLimit(minimumGasPerTransaction()));

    // none of these decodes, so any attempt to decode them would answer with the decode error
    final PayloadStatusV1 res =
        fromSuccessResp(
            resp(requestParams(mockEnginePayloadParam(header, List.of("0xDEAD", "0xBEEF")))));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getError()).startsWith("Block has 2 transactions, more than gas limit");
  }

  @Test
  public void shouldBoundByTheParentWhenThePayloadGasLimitIsAboveWhatTheParentAllows() {
    final long parentGasLimit = 2 * minimumGasPerTransaction();
    final long parentAllowed = parentGasLimit + parentGasLimit / 1024 - 1;
    final BlockHeader header =
        setupPayloadV1(
            getMinSupportedTimestamp(), null, fixture -> fixture.gasLimit(parentGasLimit));
    stubParentGasLimit(header, parentGasLimit);

    final PayloadStatusV1 res =
        fromSuccessResp(
            resp(
                requestParams(
                    withUnsignedMaxGasLimit(mockEnginePayloadParam(header, junkTransactions(3))))));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getError())
        .isEqualTo(
            "Block has 3 transactions, more than gas limit "
                + parentAllowed
                + " can pay for (at most 2)");
    verify(mergeCoordinator, never()).isBadBlock(any(Hash.class));
  }

  @ParameterizedTest(name = "parent allows {0} below the payload gas limit")
  @ValueSource(longs = {0, 1})
  public void shouldBoundByTheLargestGasLimitTheParentAllows(final long belowPayloadGasLimit) {
    final long payloadGasLimit = 2 * minimumGasPerTransaction();
    // the smallest parent gas limit whose children may reach the payload gas limit, given that the
    // delta rule requires the difference to stay strictly below parentGasLimit / 1024
    long parentGasLimit = payloadGasLimit;
    while ((parentGasLimit - 1) + (parentGasLimit - 1) / 1024 - 1 >= payloadGasLimit) {
      parentGasLimit--;
    }
    final BlockHeader header =
        setupPayloadV1(
            getMinSupportedTimestamp(), null, fixture -> fixture.gasLimit(payloadGasLimit));
    stubParentGasLimit(header, parentGasLimit - belowPayloadGasLimit);

    final PayloadStatusV1 res =
        fromSuccessResp(resp(requestParams(mockEnginePayloadParam(header, junkTransactions(2)))));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    if (belowPayloadGasLimit == 0) {
      // the bound lets the two transactions through to decoding
      assertThat(res.getError()).startsWith("Failed to decode transactions from block parameter");
    } else {
      assertThat(res.getError())
          .isEqualTo(
              "Block has 2 transactions, more than gas limit "
                  + (payloadGasLimit - 1)
                  + " can pay for (at most 1)");
    }
  }

  @ParameterizedTest(name = "{0} transactions over the payload gas limit")
  @ValueSource(ints = {0, 1})
  public void shouldBoundOnlyByThePayloadGasLimitWhenTheParentIsUnknown(final int overTheBound) {
    final long minimumGasPerTransaction = minimumGasPerTransaction();
    final List<Transaction> transactions = signedTransactions(2 + overTheBound);
    captureSignatureRecoveryTasks();
    final BlockHeader header =
        setupPayloadV1(
            getMinSupportedTimestamp(),
            null,
            fixture ->
                fixture
                    .gasLimit(2 * minimumGasPerTransaction)
                    .transactionsRoot(BodyValidation.transactionsRoot(transactions)));
    when(blockchain.getBlockHeader(header.getParentHash())).thenReturn(Optional.empty());
    // a chain head left behind by the sync allows fewer transactions than the payload holds
    final BlockHeader head = mock(BlockHeader.class);
    when(head.getGasLimit()).thenReturn(minimumGasPerTransaction);
    when(blockchain.getChainHeadHeader()).thenReturn(head);
    when(mergeContext.isInitialSyncDone()).thenReturn(true);
    when(mergeCoordinator.appendNewPayloadToSync(any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    final PayloadStatusV1 res =
        fromSuccessResp(resp(requestParams(mockEnginePayloadParam(header, encoded(transactions)))));

    if (overTheBound == 0) {
      assertThat(res.getStatus()).isEqualTo(SYNCING);
      verify(mergeCoordinator).appendNewPayloadToSync(any(), any());
    } else {
      assertThat(res.getStatus()).isEqualTo(INVALID);
      assertThat(res.getLatestValidHash()).isNull();
      assertThat(res.getError())
          .isEqualTo(
              "Block has 3 transactions, more than gas limit "
                  + 2 * minimumGasPerTransaction
                  + " can pay for (at most 2)");
      verify(mergeCoordinator, never()).appendNewPayloadToSync(any(), any());
    }
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("undecodableTransactions")
  public void shouldReturnInvalidForUndecodableTransactionsInAnUnderBoundPayload(
      final Object transactions, final String expectedError) {
    final BlockHeader header =
        setupPayloadV1(getMinSupportedTimestamp(), null, fixture -> fixture.gasLimit(30_000_000L));
    final Map<String, Object> payload = mockEnginePayloadParam(header, emptyList());
    payload.put("transactions", transactions);

    final PayloadStatusV1 res = fromSuccessResp(resp(requestParams(payload)));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getError())
        .isEqualTo("Failed to decode transactions from block parameter (" + expectedError + ")");
    verify(mergeCoordinator, never()).rememberBlock(any(), any(), any(Executor.class));
  }

  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("oddBlockNumberOrParentHash")
  public void shouldReturnInvalidForUndecodableTransactionsWithOddBlockNumberOrParentHash(
      final String field, final Object value) {
    // DefaultBlockchain rejects a null hash
    when(blockchain.getBlockHeader(isNull())).thenThrow(NullPointerException.class);
    final BlockHeader header =
        setupPayloadV1(getMinSupportedTimestamp(), null, fixture -> fixture.gasLimit(30_000_000L));
    final Map<String, Object> payload = mockEnginePayloadParam(header, junkTransactions(1));
    if (value == null) {
      payload.remove(field);
    } else {
      payload.put(field, value);
    }

    final PayloadStatusV1 res = fromSuccessResp(resp(requestParams(payload)));

    assertThat(res.getStatus()).isEqualTo(INVALID);
    assertThat(res.getLatestValidHash()).isNull();
    assertThat(res.getError()).startsWith("Failed to decode transactions from block parameter");
  }

  static Stream<Arguments> oddBlockNumberOrParentHash() {
    return Stream.of(
        // a uint64 above Long.MAX_VALUE, carried as a negative long
        Arguments.of("blockNumber", "0xffffffffffffffff"),
        // absent
        Arguments.of("parentHash", null));
  }

  static Stream<Arguments> undecodableTransactions() {
    final String arrayListOfTransactions =
        "Cannot deserialize value of type `java.util.ArrayList<org.hyperledger.besu.ethereum.core.Transaction>`";
    return Stream.of(
        Arguments.of(
            List.of("0xDEAD", "0xBEEF"),
            "Input doesn't have enough data for RLP encoding: encoding advertise a payload ending at"
                + " byte 31 but input has size 2 (at bytes 0-2: [dead])"),
        Arguments.of(List.of("0x"), "Empty opaque bytes"),
        Arguments.of(
            List.of("zz"), "Illegal character 'z' found at index 0 in hex binary representation"),
        Arguments.of(List.of(123), "Invalid odd-length hex binary representation"),
        Arguments.of(
            List.of(Map.of("a", 1)),
            "Cannot deserialize value of type `java.lang.String` from Object value (token"
                + " `JsonToken.START_OBJECT`)"),
        Arguments.of(
            List.of(List.of("0x01")),
            "Cannot deserialize value of type `java.lang.String` from Array value (token"
                + " `JsonToken.START_ARRAY`)"),
        Arguments.of(
            List.of(encoded(signedTransactions(1)).getFirst(), "0xc0"),
            "Cannot read a long scalar, input is fully consumed (at bytes 1-1: c0[])"),
        Arguments.of(
            "0x00",
            arrayListOfTransactions + " from String value (token `JsonToken.VALUE_STRING`)"),
        Arguments.of(
            Map.of("a", 1),
            arrayListOfTransactions + " from Object value (token `JsonToken.START_OBJECT`)"),
        Arguments.of(
            5,
            arrayListOfTransactions + " from Integer value (token `JsonToken.VALUE_NUMBER_INT`)"));
  }

  private static void runRecoveryTasks(final List<Supplier<?>> tasks) {
    // each task keeps recovering until no transaction is left or it is cancelled, then ends
    for (final Supplier<?> task : tasks) {
      final Object unused = task.get();
    }
  }

  @SuppressWarnings("DirectInvocationOnMock") // reads back the version-specific gas calculator stub
  protected long minimumGasPerTransaction() {
    final GasCalculator gasCalculator = protocolSpec.getGasCalculator();
    return gasCalculator.getMinimumTransactionCost()
        - gasCalculator.getMinimumTransactionCost() / gasCalculator.getMaxRefundQuotient();
  }

  private void stubParentGasLimit(final BlockHeader header, final long parentGasLimit) {
    final BlockHeader parent = mock(BlockHeader.class);
    when(parent.getGasLimit()).thenReturn(parentGasLimit);
    when(blockchain.getBlockHeader(header.getParentHash())).thenReturn(Optional.of(parent));
  }

  private static Map<String, Object> withUnsignedMaxGasLimit(final Map<String, Object> payload) {
    // the bound runs before the block hash check, so the header need not match
    payload.put("gasLimit", "0xffffffffffffffff");
    return payload;
  }

  protected static List<String> junkTransactions(final int count) {
    // none of these decodes, so a payload that passes the bound fails at decoding
    return Collections.nCopies(count, "0xDEAD");
  }

  private BlockHeader setupPayloadWithTransactions(final List<Transaction> transactions) {
    return setupPayloadV1(
        getMinSupportedTimestamp(),
        null,
        fixture ->
            fixture
                .gasLimit(30_000_000L)
                .transactionsRoot(BodyValidation.transactionsRoot(transactions)));
  }

  private List<Supplier<?>> captureSignatureRecoveryTasks() {
    final EthScheduler ethScheduler = mock(EthScheduler.class);
    final List<Supplier<?>> tasks = new ArrayList<>();
    when(ethScheduler.scheduleComputationTask(any()))
        .thenAnswer(
            invocation -> {
              tasks.add(invocation.getArgument(0));
              return new CompletableFuture<>();
            });
    when(mergeCoordinator.getEthScheduler()).thenReturn(ethScheduler);
    return tasks;
  }

  private static List<Transaction> signedTransactions(final int count) {
    final KeyPair keyPair = SignatureAlgorithmFactory.getInstance().generateKeyPair();
    final List<Transaction> transactions = new ArrayList<>(count);
    for (int nonce = 0; nonce < count; nonce++) {
      transactions.add(new TransactionTestFixture().nonce(nonce).createTransaction(keyPair));
    }
    return transactions;
  }

  private static List<String> encoded(final List<Transaction> transactions) {
    return transactions.stream()
        .map(
            transaction ->
                TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY)
                    .toHexString())
        .toList();
  }

  /**
   * Whether the sender of a transaction decoded from the payload has been recovered: it is cached
   * in the transaction the first time it is, and the payload's transactions are decoded without
   * one.
   */
  private static boolean senderRecovered(final Transaction transaction) {
    try {
      final Field sender = Transaction.class.getDeclaredField("sender");
      sender.setAccessible(true);
      return sender.get(transaction) != null;
    } catch (final ReflectiveOperationException e) {
      throw new LinkageError("Transaction no longer caches its sender in a 'sender' field", e);
    }
  }

  protected Map<String, Object> mockEnginePayloadParam(
      final BlockHeader header, final List<String> txs) {
    final Map<String, Object> payload = new HashMap<>();
    setDefaultExecutionPayloadFields(payload, header, txs);
    return payload;
  }

  protected void setDefaultExecutionPayloadFields(
      final Map<String, Object> payload, final BlockHeader header, final List<String> txs) {
    payload.put("blockHash", header.getHash().toHexString());
    payload.put("parentHash", header.getParentHash().toHexString());
    payload.put("feeRecipient", header.getCoinbase().getBytes().toHexString());
    payload.put("stateRoot", header.getStateRoot().toHexString());
    payload.put("blockNumber", Bytes.ofUnsignedLong(header.getNumber()).toHexString());
    payload.put("baseFeePerGas", header.getBaseFee().map(Wei::toHexString).orElse("0x0"));
    payload.put("gasLimit", Bytes.ofUnsignedLong(header.getGasLimit()).toHexString());
    payload.put("gasUsed", Bytes.ofUnsignedLong(header.getGasUsed()).toHexString());
    payload.put("timestamp", Bytes.ofUnsignedLong(header.getTimestamp()).toHexString());
    payload.put(
        "extraData", header.getExtraData() == null ? null : header.getExtraData().toHexString());
    payload.put("receiptsRoot", header.getReceiptsRoot().toHexString());
    payload.put("logsBloom", header.getLogsBloom().toHexString());
    payload.put("prevRandao", header.getPrevRandao().map(Bytes32::toHexString).orElse("0x0"));
    payload.put("transactions", txs);
  }

  protected ExecutionEngineJsonRpcMethod.EngineStatus getExpectedInvalidBlockHashStatus() {
    return INVALID_BLOCK_HASH;
  }

  protected PayloadStatusV1 fromSuccessResp(final JsonRpcResponse resp) {
    if (resp.getType().equals(RpcResponseType.ERROR)) {
      final JsonRpcError jsonRpcError = fromErrorResp(resp);
      throw new AssertionError(
          "Expected success but was error with message: " + jsonRpcError.getMessage());
    }
    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    return Optional.of(resp)
        .map(JsonRpcSuccessResponse.class::cast)
        .map(JsonRpcSuccessResponse::getResult)
        .map(PayloadStatusV1.class::cast)
        .get();
  }

  protected BlockHeader setupPayloadV1(final long timestamp) {
    return setupPayloadV1(timestamp, null, UnaryOperator.identity());
  }

  protected BlockHeader setupPayloadV1(final long timestamp, final BlockProcessingResult value) {

    return setupPayloadV1(timestamp, value, UnaryOperator.identity());
  }

  protected BlockHeader setupPayloadV1(
      final long timestamp,
      final BlockProcessingResult value,
      final UnaryOperator<BlockHeaderTestFixture> versionSpecificModifier) {

    BlockHeader mockHeader = createBlockHeader(timestamp, versionSpecificModifier);
    when(blockchain.getBlockByHash(mockHeader.getHash())).thenReturn(Optional.empty());
    stubParentGasLimit(mockHeader, mockHeader.getGasLimit());
    when(mergeCoordinator.getLatestValidAncestor(any(BlockHeader.class)))
        .thenReturn(Optional.of(mockHash));
    when(mergeCoordinator.rememberBlock(any(), any(), any(Executor.class))).thenReturn(value);
    return mockHeader;
  }

  protected BlockHeader createBlockHeader(final long timestamp) {
    return versionSpecificBlockHeaderFixture(timestamp).buildHeader();
  }

  protected BlockHeader createBlockHeader(
      final long timestamp, final UnaryOperator<BlockHeaderTestFixture> versionSpecificModifier) {
    return versionSpecificModifier
        .apply(versionSpecificBlockHeaderFixture(timestamp))
        .buildHeader();
  }

  protected BlockHeaderTestFixture versionSpecificBlockHeaderFixture(final long timestamp) {
    BlockHeader parentBlockHeader =
        new BlockHeaderTestFixture().timestamp(timestamp - 1).baseFeePerGas(Wei.ONE).buildHeader();
    return new BlockHeaderTestFixture()
        .baseFeePerGas(Wei.ONE)
        .parentHash(parentBlockHeader.getParentHash())
        .number(parentBlockHeader.getNumber() + 1)
        .timestamp(parentBlockHeader.getTimestamp() + 1);
  }

  protected void assertValidResponse(final BlockHeader mockHeader, final JsonRpcResponse resp) {
    PayloadStatusV1 res = fromSuccessResp(resp);
    assertThat(res.getLatestValidHash()).isEqualTo(mockHeader.getHash());
    assertThat(res.getStatus()).isEqualTo(VALID);
    assertThat(res.getError()).isNull();
    verify(engineCallListener, times(1)).executionEngineCalled();
  }
}
