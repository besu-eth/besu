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
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.AMSTERDAM;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.BOGOTA;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.CANCUN;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.SHANGHAI;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecutionEngineJsonRpcMethod.EngineStatus.VALID;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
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
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPPrivateKey;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.RequestType;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ConstructorArgumentsBuilder;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceStateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.PayloadAttributesV5;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.ForkchoiceUpdatedResultV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.PayloadStatusV2;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.InclusionListStatus;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.ethereum.eth.transactions.PendingTransaction;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.CancunTargetingGasLimitCalculator;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ScheduledProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.WithdrawalsValidator;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.AccountChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BalanceChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.CodeChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.NonceChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotRead;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.StorageChange;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListValidationResult;
import org.hyperledger.besu.ethereum.mainnet.requests.MainnetRequestsValidator;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.gascalculator.PragueGasCalculator;
import org.hyperledger.besu.metrics.StubMetricsSystem;
import org.hyperledger.besu.plugin.services.rpc.RpcResponseType;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

import com.google.common.base.Suppliers;
import io.vertx.core.Vertx;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

/**
 * Integration test for the complete Inclusion List (IL) workflow: engine_getInclusionListV1 ->
 * engine_forkchoiceUpdatedV5 -> payload building -> engine_newPayloadV6
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class InclusionListWorkflowIntegrationTest {

  private static final Supplier<SignatureAlgorithm> SIGNATURE_ALGORITHM =
      Suppliers.memoize(SignatureAlgorithmFactory::getInstance);
  private static final SECPPrivateKey PRIVATE_KEY =
      SIGNATURE_ALGORITHM
          .get()
          .createPrivateKey(
              Bytes32.fromHexString(
                  "8f2a55949038a9610f50fb23b5883af3b4ecb3c3bb792cbcefbd1542c692be63"));
  private static final KeyPair KEYS =
      new KeyPair(PRIVATE_KEY, SIGNATURE_ALGORITHM.get().createPublicKey(PRIVATE_KEY));

  private static final long AMSTERDAM_MILESTONE = 100L;
  private static final ScheduledProtocolSpec.Hardfork AMSTERDAM_HARDFORK =
      new ScheduledProtocolSpec.Hardfork("Amsterdam", AMSTERDAM_MILESTONE);
  private static final Bytes32 MOCK_PBSR = Bytes32.fromHexStringLenient("0xBEEF");
  private static final BlockAccessList BLOCK_ACCESS_LIST = createSampleBlockAccessList();
  private static final String ENCODED_BLOCK_ACCESS_LIST = encodeBlockAccessList(BLOCK_ACCESS_LIST);
  private static final List<Request> VALID_REQUESTS =
      List.of(
          new Request(RequestType.DEPOSIT, Bytes.of(1)),
          new Request(RequestType.WITHDRAWAL, Bytes.of(1)),
          new Request(RequestType.CONSOLIDATION, Bytes.of(1)));
  private static final Vertx vertx = Vertx.vertx();

  @Mock private ProtocolContext protocolContext;
  @Mock private DefaultProtocolSchedule protocolSchedule;
  @Mock private ProtocolSpec protocolSpec;
  @Mock private MergeContext mergeContext;
  @Mock private MergeMiningCoordinator mergeCoordinator;
  @Mock private MutableBlockchain blockchain;
  @Mock private WorldStateArchive worldStateArchive;
  @Mock private EthPeers ethPeers;
  @Mock private EngineCallListener engineCallListener;
  @Mock private TransactionPool transactionPool;
  @Mock private BadBlockManager badBlockManager;

  private StubMetricsSystem metricsSystem;
  private EngineGetInclusionListV1 getInclusionListMethod;
  private EngineForkchoiceUpdatedV5<?, ?> forkchoiceUpdatedMethod;
  private EngineNewPayloadV6<?, ?> newPayloadStrictMethod;

  @BeforeEach
  public void setUp() {
    metricsSystem = new StubMetricsSystem();

    when(badBlockManager.isBadBlock(any())).thenReturn(false);
    when(protocolContext.getBadBlockManager()).thenReturn(badBlockManager);
    when(protocolContext.safeConsensusContext(any())).thenReturn(Optional.of(mergeContext));
    when(mergeContext.isSyncing()).thenReturn(false);
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    // the inclusion list status is stored in the blockchain, back it with a map
    final Map<Hash, InclusionListStatus> inclusionListStatusByBlockHash = new HashMap<>();
    doAnswer(
            invocation ->
                inclusionListStatusByBlockHash.put(
                    invocation.getArgument(0), invocation.getArgument(1)))
        .when(blockchain)
        .putInclusionListStatus(any(), any());
    when(blockchain.getInclusionListStatus(any()))
        .thenAnswer(
            invocation ->
                Optional.ofNullable(inclusionListStatusByBlockHash.get(invocation.getArgument(0))));
    when(worldStateArchive.isWorldStateAvailable(any(), any())).thenReturn(true);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(protocolSpec.getWithdrawalsValidator())
        .thenReturn(new WithdrawalsValidator.ProhibitedWithdrawals());
    when(protocolSpec.getGasCalculator()).thenReturn(new PragueGasCalculator());
    when(protocolSpec.getGasLimitCalculator())
        .thenReturn(mock(CancunTargetingGasLimitCalculator.class));
    when(protocolSpec.getRequestsValidator()).thenReturn(new MainnetRequestsValidator());
    when(protocolSchedule.getForNextBlockHeader(any(), anyLong())).thenReturn(protocolSpec);
    when(protocolSchedule.getByBlockHeader(any())).thenReturn(protocolSpec);
    when(protocolSchedule.milestoneFor(SHANGHAI)).thenReturn(Optional.of(1_000_000L));
    when(protocolSchedule.milestoneFor(CANCUN)).thenReturn(Optional.of(1_000_000L));
    when(protocolSchedule.milestoneFor(AMSTERDAM)).thenReturn(Optional.of(AMSTERDAM_MILESTONE));
    when(protocolSchedule.milestoneFor(BOGOTA)).thenReturn(Optional.of(AMSTERDAM_MILESTONE));
    when(protocolSchedule.hardforkFor(any())).thenReturn(Optional.of(AMSTERDAM_HARDFORK));

    final var constructorArguments =
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .mergeCoordinator(mergeCoordinator)
            .ethPeers(ethPeers)
            .metricsSystem(metricsSystem)
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build();

    getInclusionListMethod = new EngineGetInclusionListV1(constructorArguments, BOGOTA, null);

    forkchoiceUpdatedMethod = new EngineForkchoiceUpdatedV5<>(constructorArguments, BOGOTA, null);

    newPayloadStrictMethod = new EngineNewPayloadV6<>(constructorArguments, BOGOTA, null);
  }

  @Test
  public void fullWorkflow_getIL_forkchoiceUpdated_newPayloadValid() {
    // Step 1: getInclusionListV1 - get IL transactions from mempool
    final Transaction tx = createLegacyTransaction(0, Wei.of(100));
    final PendingTransaction pt =
        PendingTransaction.newPendingTransaction(tx, false, false, (byte) 0);

    final BlockHeader parentHeader = createParentBlockHeader();
    when(blockchain.getBlockHeader(parentHeader.getHash())).thenReturn(Optional.of(parentHeader));

    when(transactionPool.getInclusionListPendingTransactions()).thenReturn(List.of(pt));

    final JsonRpcResponse getILResponse = callGetInclusionList();
    assertThat(getILResponse.getType()).isEqualTo(RpcResponseType.SUCCESS);

    @SuppressWarnings("unchecked")
    final List<Transaction> ilTxList =
        (List<Transaction>) ((JsonRpcSuccessResponse) getILResponse).getResult();
    assertThat(ilTxList).isNotEmpty();
    assertThat(metricsSystem.getCounterValue("engine_inclusion_list_transactions_generated"))
        .isGreaterThan(0);

    // Step 2: forkchoiceUpdatedV5 - initiate payload building with IL transactions
    final BlockHeader childHeader = createChildBlockHeader(parentHeader);
    setupValidForkchoiceUpdate(childHeader, parentHeader);

    final PayloadAttributesV5 payloadAttrs =
        new PayloadAttributesV5(
            String.valueOf(childHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            null,
            MOCK_PBSR.toHexString(),
            "0x01",
            "0x1c9c380",
            inclusionListsParam(
                    ilTxList.stream().map(InclusionListWorkflowIntegrationTest::encode).toList())
                .stream()
                .map(il -> (Object) il)
                .toList());

    final PayloadIdentifier mockPayloadId = new PayloadIdentifier(1L);

    when(mergeCoordinator.preparePayload(any(MergeMiningCoordinator.PreparePayloadArgs.class)))
        .thenReturn(mockPayloadId);

    final JsonRpcResponse fcuResponse =
        callForkchoiceUpdated(childHeader, parentHeader, payloadAttrs);
    assertThat(fcuResponse.getType()).isEqualTo(RpcResponseType.SUCCESS);

    final ForkchoiceUpdatedResultV1 fcuResult =
        (ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) fcuResponse).getResult();
    assertThat(fcuResult.getPayloadStatus().getStatus()).isEqualTo(VALID);
    assertThat(fcuResult.getPayloadId()).isNotNull();

    // Verify preparePayload was called with IL transactions
    verify(mergeCoordinator).preparePayload(any(MergeMiningCoordinator.PreparePayloadArgs.class));

    // Step 3: newPayloadV6 - validate payload with empty IL (valid, no constraints)
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    // Empty IL means no constraints to enforce - should be VALID
    final JsonRpcResponse newPayloadResp = callNewPayload(payloadHeader, emptyList(), emptyList());

    final PayloadStatusV1 npResult = fromSuccessResp(newPayloadResp);
    assertThat(npResult.getStatus()).isEqualTo(VALID);
  }

  @Test
  public void fullWorkflow_newPayloadValidWithEmptyIL() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    // Empty IL means no constraints - should always be VALID
    final JsonRpcResponse resp = callNewPayload(payloadHeader, emptyList(), emptyList());

    final PayloadStatusV1 result = fromSuccessResp(resp);
    assertThat(result.getStatus()).isEqualTo(VALID);
  }

  @Test
  public void forkchoiceUpdated_reportsTheUnsatisfiedVerdictStoredForTheHead() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    stubBlockProcessingResult(InclusionListValidationResult.unsatisfied("unsatisfied"));
    final Transaction ilTx = createLegacyTransaction(0, Wei.of(100));

    final PayloadStatusV2 newPayloadStatus =
        (PayloadStatusV2)
            fromSuccessResp(callNewPayload(payloadHeader, emptyList(), List.of(encode(ilTx))));
    assertThat(newPayloadStatus.getStatus()).isEqualTo(VALID);
    assertThat(newPayloadStatus.getInclusionListSatisfied()).isFalse();
    // the inclusion list transactions are validated during block processing
    verify(mergeCoordinator)
        .rememberBlock(any(), any(), eq(committeeInclusionListTransactions(ilTx)), any());

    // the forkchoice response reports the verdict newPayloadV6 last stored for the head
    final PayloadStatusV2 fcuStatus = callForkchoiceUpdatedWithoutAttributes(payloadHeader);
    assertThat(fcuStatus.getStatus()).isEqualTo(VALID);
    assertThat(fcuStatus.getInclusionListSatisfied()).isFalse();
  }

  @Test
  public void newPayload_storesTheInclusionListStatusAfterTheBlock() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final Runnable blockWrites = mock(Runnable.class);
    stubBlockProcessingResult(InclusionListValidationResult.valid(), blockWrites);

    fromSuccessResp(callNewPayload(payloadHeader, emptyList(), emptyList()));
    // runs the writes queued after the newPayload reply
    callForkchoiceUpdatedWithoutAttributes(payloadHeader);

    // a stored status always has its block, so it is pruned with it
    final InOrder inOrder = inOrder(blockWrites, blockchain);
    inOrder.verify(blockWrites).run();
    inOrder.verify(blockchain).putInclusionListStatus(eq(payloadHeader.getHash()), any());
  }

  @Test
  public void newPayload_doesNotStoreTheInclusionListStatusIfStoringTheBlockFails() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    stubBlockProcessingResult(
        InclusionListValidationResult.valid(),
        () -> {
          throw new IllegalStateException("storing the block failed");
        });

    fromSuccessResp(callNewPayload(payloadHeader, emptyList(), emptyList()));
    // runs the writes queued after the newPayload reply
    callForkchoiceUpdatedWithoutAttributes(payloadHeader);

    verify(blockchain, never()).putInclusionListStatus(any(), any());
  }

  @Test
  public void forkchoiceUpdated_reportsTheSatisfiedVerdictStoredForTheHead() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    final PayloadStatusV2 newPayloadStatus =
        (PayloadStatusV2) fromSuccessResp(callNewPayload(payloadHeader, emptyList(), emptyList()));
    assertThat(newPayloadStatus.getInclusionListSatisfied()).isTrue();

    final PayloadStatusV2 fcuStatus = callForkchoiceUpdatedWithoutAttributes(payloadHeader);
    assertThat(fcuStatus.getStatus()).isEqualTo(VALID);
    assertThat(fcuStatus.getInclusionListSatisfied()).isTrue();
  }

  @Test
  public void forkchoiceUpdated_reportsNoVerdictForAHeadNeverChecked() {
    // a valid head that was never checked against an inclusion list, e.g. imported by sync, has
    // no verdict: null is never read as satisfied by the consensus layer
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    final PayloadStatusV2 fcuStatus = callForkchoiceUpdatedWithoutAttributes(payloadHeader);
    assertThat(fcuStatus.getStatus()).isEqualTo(VALID);
    assertThat(fcuStatus.getInclusionListSatisfied()).isNull();
  }

  @Test
  public void getInclusionList_emptyMempool_returnsEmptyList() {
    final BlockHeader parentHeader = createParentBlockHeader();
    when(blockchain.getBlockHeader(parentHeader.getHash())).thenReturn(Optional.of(parentHeader));

    when(transactionPool.getInclusionListPendingTransactions()).thenReturn(List.of());

    final JsonRpcResponse response = callGetInclusionList();
    assertThat(response.getType()).isEqualTo(RpcResponseType.SUCCESS);

    @SuppressWarnings("unchecked")
    final List<String> result = (List<String>) ((JsonRpcSuccessResponse) response).getResult();
    assertThat(result).isEmpty();
  }

  @Test
  public void metricsTrackedAcrossWorkflow() {
    final Transaction tx = createLegacyTransaction(0, Wei.of(100));
    final PendingTransaction pt =
        PendingTransaction.newPendingTransaction(tx, false, false, (byte) 0);

    final BlockHeader parentHeader = createParentBlockHeader();
    when(blockchain.getBlockHeader(parentHeader.getHash())).thenReturn(Optional.of(parentHeader));

    when(transactionPool.getInclusionListPendingTransactions()).thenReturn(List.of(pt));

    var response = callGetInclusionList();
    System.out.println(response);
    assertThat(metricsSystem.getCounterValue("engine_inclusion_list_transactions_generated"))
        .isGreaterThan(0);
    assertThat(metricsSystem.getCounterValue("engine_inclusion_list_selector_duration_ms"))
        .isGreaterThanOrEqualTo(0);
  }

  // --- Helper methods ---

  private BlockHeader createParentBlockHeader() {
    return new BlockHeaderTestFixture().baseFeePerGas(Wei.of(7)).buildHeader();
  }

  private BlockHeader createChildBlockHeader(final BlockHeader parent) {
    final BlockHeaderTestFixture fixture =
        new BlockHeaderTestFixture()
            .baseFeePerGas(Wei.ONE)
            .parentHash(parent.getHash())
            .timestamp(AMSTERDAM_MILESTONE + 1);
    return fixture.buildHeader();
  }

  private BlockHeader setupValidPayloadHeader() {
    final BlockHeader parentBlockHeader =
        new BlockHeaderTestFixture()
            .baseFeePerGas(Wei.ONE)
            .timestamp(AMSTERDAM_MILESTONE - 2)
            .excessBlobGas(BlobGas.ZERO)
            .blobGasUsed(0L)
            .buildHeader();

    final BlockHeader header =
        new BlockHeaderTestFixture()
            .baseFeePerGas(Wei.ONE)
            .parentHash(parentBlockHeader.getParentHash())
            .number(parentBlockHeader.getNumber() + 1)
            .timestamp(AMSTERDAM_MILESTONE)
            .excessBlobGas(BlobGas.ZERO)
            .blobGasUsed(0L)
            .parentBeaconBlockRoot(Optional.of(MOCK_PBSR))
            .balHash(BodyValidation.balHash(BLOCK_ACCESS_LIST))
            .requestsHash(BodyValidation.requestsHash(VALID_REQUESTS))
            .slotNumber(1L)
            .buildHeader();

    when(blockchain.getBlockByHash(header.getHash())).thenReturn(Optional.empty());
    when(blockchain.getBlockHeader(header.getParentHash()))
        .thenReturn(Optional.of(mock(BlockHeader.class)));
    when(mergeCoordinator.getLatestValidAncestor(any(BlockHeader.class)))
        .thenReturn(Optional.of(header.getHash()));
    stubBlockProcessingResult(InclusionListValidationResult.valid());

    return header;
  }

  /**
   * The inclusion list is validated during block processing, stub the processing result to report
   * the given inclusion list validation result. Like the merge coordinator, the stub hands the
   * writes that store the valid block to the given writer.
   */
  private void stubBlockProcessingResult(
      final InclusionListValidationResult inclusionListValidationResult) {
    stubBlockProcessingResult(inclusionListValidationResult, () -> {});
  }

  private void stubBlockProcessingResult(
      final InclusionListValidationResult inclusionListValidationResult,
      final Runnable blockWrites) {
    doAnswer(
            invocation -> {
              invocation.<Executor>getArgument(3).execute(blockWrites);
              return new BlockProcessingResult(
                  Optional.of(
                      new BlockProcessingOutputs(
                          null,
                          List.of(),
                          Optional.of(VALID_REQUESTS),
                          Optional.empty(),
                          0,
                          Map.of(),
                          inclusionListValidationResult)));
            })
        .when(mergeCoordinator)
        .rememberBlock(any(), any(), any(), any());
  }

  private void setupValidForkchoiceUpdate(final BlockHeader header, final BlockHeader parent) {
    when(mergeCoordinator.getOrSyncHeadByHash(any(), any())).thenReturn(Optional.of(header));
    when(mergeCoordinator.updateForkChoice(any(), any(), any()))
        .thenReturn(ForkchoiceResult.withResult(Optional.empty(), Optional.of(header)));
    when(mergeCoordinator.isDescendantOf(any(), any())).thenReturn(true);
    when(blockchain.getBlockHeader(header.getHash())).thenReturn(Optional.of(header));
    when(blockchain.getBlockHeader(parent.getHash())).thenReturn(Optional.of(parent));
  }

  @Test
  public void newPayload_reportsStoredStatusOfAlreadyPresentPayloadWithSameInclusionList() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    stubBlockProcessingResult(InclusionListValidationResult.unsatisfied("unsatisfied"));
    final String ilTx = encode(createLegacyTransaction(0, Wei.of(100)));

    final PayloadStatusV2 firstStatus =
        (PayloadStatusV2)
            fromSuccessResp(callNewPayload(payloadHeader, emptyList(), List.of(ilTx)));
    assertThat(firstStatus.getInclusionListSatisfied()).isFalse();

    // the payload is now part of the chain
    when(blockchain.getBlockByHash(payloadHeader.getHash()))
        .thenReturn(Optional.of(mock(Block.class)));

    // sent again with the same inclusion list, answered with the stored status
    final PayloadStatusV2 resentStatus =
        (PayloadStatusV2)
            fromSuccessResp(callNewPayload(payloadHeader, emptyList(), List.of(ilTx)));
    assertThat(resentStatus.getStatus()).isEqualTo(VALID);
    assertThat(resentStatus.getInclusionListSatisfied()).isFalse();
    assertThat(callForkchoiceUpdatedWithoutAttributes(payloadHeader).getInclusionListSatisfied())
        .isFalse();

    // the block was processed only the first time
    verify(mergeCoordinator, times(1)).rememberBlock(any(), any(), any(), any());
  }

  @Test
  public void newPayload_processesAgainAlreadyPresentPayloadWithAnotherInclusionList() {
    // the same block can be sent with different inclusion lists, e.g. tests that share a genesis
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final Transaction notIncludableTx = createLegacyTransaction(0, Wei.of(100));
    final Transaction includableTx = createLegacyTransaction(1, Wei.of(100));

    final PayloadStatusV2 firstStatus =
        (PayloadStatusV2)
            fromSuccessResp(
                callNewPayload(payloadHeader, emptyList(), List.of(encode(notIncludableTx))));
    assertThat(firstStatus.getInclusionListSatisfied()).isTrue();

    // the payload is now part of the chain
    when(blockchain.getBlockByHash(payloadHeader.getHash()))
        .thenReturn(Optional.of(mock(Block.class)));
    stubBlockProcessingResult(InclusionListValidationResult.unsatisfied("unsatisfied"));

    // sent again with another inclusion list, it is processed again with it
    final PayloadStatusV2 resentStatus =
        (PayloadStatusV2)
            fromSuccessResp(
                callNewPayload(payloadHeader, emptyList(), List.of(encode(includableTx))));
    assertThat(resentStatus.getStatus()).isEqualTo(VALID);
    assertThat(resentStatus.getInclusionListSatisfied()).isFalse();
    // the forkchoice response reports the last stored verdict
    assertThat(callForkchoiceUpdatedWithoutAttributes(payloadHeader).getInclusionListSatisfied())
        .isFalse();

    verify(mergeCoordinator)
        .rememberBlock(
            any(), any(), eq(committeeInclusionListTransactions(notIncludableTx)), any());
    verify(mergeCoordinator)
        .rememberBlock(any(), any(), eq(committeeInclusionListTransactions(includableTx)), any());
  }

  @Test
  public void newPayload_processesAlreadyPresentPayloadWithoutInclusionListStatus() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    // present in the chain, e.g. imported by sync, but never validated against an inclusion list
    when(blockchain.getBlockByHash(payloadHeader.getHash()))
        .thenReturn(Optional.of(mock(Block.class)));
    stubBlockProcessingResult(InclusionListValidationResult.unsatisfied("unsatisfied"));

    final PayloadStatusV2 status =
        (PayloadStatusV2)
            fromSuccessResp(
                callNewPayload(
                    payloadHeader,
                    emptyList(),
                    List.of(encode(createLegacyTransaction(0, Wei.of(100))))));
    assertThat(status.getStatus()).isEqualTo(VALID);
    assertThat(status.getInclusionListSatisfied()).isFalse();
    assertThat(callForkchoiceUpdatedWithoutAttributes(payloadHeader).getInclusionListSatisfied())
        .isFalse();

    verify(mergeCoordinator, times(1)).rememberBlock(any(), any(), any(), any());
  }

  @Test
  public void newPayload_rejectsInclusionListsWithoutTheCommitteeSize() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    final JsonRpcResponse response =
        callNewPayload(payloadHeader, emptyList(), List.of(emptyList()), emptyList());

    assertInvalidParams(response, "expected 16 inclusion lists");
  }

  @Test
  public void newPayload_rejectsAnInclusionListThatIsNotAList() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final List<Object> inclusionLists = new ArrayList<>(inclusionListsParam(emptyList()));
    inclusionLists.set(3, "0x01");

    final JsonRpcResponse response =
        callNewPayload(payloadHeader, emptyList(), inclusionLists, emptyList());

    assertInvalidParams(response, "inclusion list 3 is not a list");
  }

  @Test
  public void newPayload_rejectsAnInclusionListWithAnEmptyEntry() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    final JsonRpcResponse response =
        callNewPayload(payloadHeader, emptyList(), inclusionListsParam(List.of("0x")), emptyList());

    assertInvalidParams(response, "inclusion list 0 has an empty entry");
  }

  @Test
  public void newPayload_rejectsAnInclusionListOverTheByteLimit() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    // two entries of 4096 bytes fit exactly, a third does not
    final String bigEntry = Bytes.repeat((byte) 1, 4096).toHexString();

    final JsonRpcResponse response =
        callNewPayload(
            payloadHeader,
            emptyList(),
            inclusionListsParam(List.of(bigEntry, bigEntry, "0x01")),
            emptyList());

    assertInvalidParams(response, "inclusion list 0 exceeds 8192 bytes");
  }

  @Test
  public void newPayload_toleratesInclusionListTransactionsThatCannotBeDecoded() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final Transaction ilTx = createLegacyTransaction(0, Wei.of(100));

    final PayloadStatusV2 status =
        (PayloadStatusV2)
            fromSuccessResp(
                callNewPayload(
                    payloadHeader,
                    emptyList(),
                    // a nonempty DATA entry that is not a transaction is tolerated and skipped
                    List.of("0x010203", encode(ilTx))));
    assertThat(status.getStatus()).isEqualTo(VALID);

    verify(mergeCoordinator)
        .rememberBlock(any(), any(), eq(committeeInclusionListTransactions(ilTx)), any());
  }

  @Test
  public void newPayload_rejectsTooManyOmissionClaims() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final List<Map<String, String>> omissionClaims = new ArrayList<>();
    for (int i = 0; i <= InclusionListLimits.MAX_OMISSION_CLAIMS; i++) {
      omissionClaims.add(omissionClaimParam(Hash.ZERO.toHexString(), i));
    }

    final JsonRpcResponse response =
        callNewPayload(
            payloadHeader, emptyList(), inclusionListsParam(emptyList()), omissionClaims);

    assertInvalidParams(response, "more than 4096 omission claims");
  }

  @Test
  public void newPayload_rejectsAMalformedOmissionClaim() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    final JsonRpcResponse response =
        callNewPayload(
            payloadHeader,
            emptyList(),
            inclusionListsParam(emptyList()),
            // the transaction hash of a claim must be 32 bytes
            List.of(omissionClaimParam("0x0102", 0)));

    assertInvalidParams(response, "Invalid omission claims parameter (index 5)");
  }

  @Test
  public void newPayload_rejectsAnOmissionClaimIndexThatIsNotAStrictQuantity() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();

    for (final String invalidIndex : List.of("0x01", "0x", "0x10000000000000000", "2")) {
      final JsonRpcResponse response =
          callNewPayload(
              payloadHeader,
              emptyList(),
              inclusionListsParam(emptyList()),
              List.of(
                  Map.of(
                      "transactionHash",
                      Hash.ZERO.toHexString(),
                      "evaluationIndex",
                      invalidIndex)));

      assertInvalidParams(response, "Invalid omission claims parameter (index 5)");
    }
  }

  @Test
  public void newPayload_processesAgainAlreadyPresentPayloadWithOtherOmissionClaims() {
    final BlockHeader payloadHeader = setupValidPayloadHeader();
    final Transaction ilTx = createLegacyTransaction(0, Wei.of(100));
    final List<String> inclusionListTxs = List.of(encode(ilTx));

    fromSuccessResp(
        callNewPayload(
            payloadHeader,
            emptyList(),
            inclusionListsParam(inclusionListTxs),
            List.of(omissionClaimParam(ilTx.getHash().toHexString(), 0))));
    // run the writes queued after the newPayload reply before stubbing, so they cannot touch the
    // blockchain mock while Mockito is in stubbing mode
    callForkchoiceUpdatedWithoutAttributes(payloadHeader);

    // the payload is now part of the chain
    when(blockchain.getBlockByHash(payloadHeader.getHash()))
        .thenReturn(Optional.of(mock(Block.class)));

    // sent again with other omission claims, it is processed again: the claims are part of the
    // checksum the stored status is for
    fromSuccessResp(
        callNewPayload(
            payloadHeader,
            emptyList(),
            inclusionListsParam(inclusionListTxs),
            List.of(omissionClaimParam(ilTx.getHash().toHexString(), 1))));

    verify(mergeCoordinator, times(2)).rememberBlock(any(), any(), any(), any());
  }

  private static void assertInvalidParams(final JsonRpcResponse response, final String detail) {
    assertThat(response.getType()).isEqualTo(RpcResponseType.ERROR);
    final JsonRpcErrorResponse errorResponse = (JsonRpcErrorResponse) response;
    assertThat(errorResponse.getErrorType())
        .isEqualTo(RpcErrorType.INVALID_ENGINE_NEW_PAYLOAD_PARAMS);
    assertThat(errorResponse.getError().getData()).asString().contains(detail);
  }

  @Test
  public void forkchoiceUpdated_rejectsPayloadAttributesWithInvalidInclusionLists() {
    final BlockHeader parentHeader = createParentBlockHeader();
    when(blockchain.getBlockHeader(parentHeader.getHash())).thenReturn(Optional.of(parentHeader));
    final BlockHeader childHeader = createChildBlockHeader(parentHeader);
    setupValidForkchoiceUpdate(childHeader, parentHeader);

    final PayloadAttributesV5 payloadAttrs =
        new PayloadAttributesV5(
            String.valueOf(childHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            null,
            MOCK_PBSR.toHexString(),
            "0x01",
            "0x1c9c380",
            // not the committee size
            List.of(List.of()));

    final JsonRpcResponse response = callForkchoiceUpdated(childHeader, parentHeader, payloadAttrs);

    assertThat(response.getType()).isEqualTo(RpcResponseType.ERROR);
    final JsonRpcErrorResponse errorResponse = (JsonRpcErrorResponse) response;
    assertThat(errorResponse.getErrorType()).isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
    verify(mergeCoordinator, never())
        .preparePayload(any(MergeMiningCoordinator.PreparePayloadArgs.class));
  }

  private static String encode(final Transaction transaction) {
    return TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY)
        .toHexString();
  }

  private Transaction createLegacyTransaction(final long nonce, final Wei gasPrice) {
    return new TransactionTestFixture()
        .to(Optional.of(Address.ZERO))
        .type(TransactionType.FRONTIER)
        .chainId(Optional.of(BigInteger.valueOf(42)))
        .nonce(nonce)
        .gasPrice(gasPrice)
        .gasLimit(21000)
        .createTransaction(KEYS);
  }

  private JsonRpcResponse callGetInclusionList() {
    return getInclusionListMethod.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0", RpcMethod.ENGINE_GET_INCLUSION_LIST_V1.getMethodName(), new Object[0])));
  }

  private JsonRpcResponse callForkchoiceUpdated(
      final BlockHeader header, final BlockHeader parent, final PayloadAttributesV5 payloadAttrs) {
    return forkchoiceUpdatedMethod.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0",
                RpcMethod.ENGINE_FORKCHOICE_UPDATED_V5.getMethodName(),
                new Object[] {
                  new ForkchoiceStateV1(header.getHash(), parent.getHash(), parent.getHash()),
                  payloadAttrs
                })));
  }

  private PayloadStatusV2 callForkchoiceUpdatedWithoutAttributes(final BlockHeader head) {
    when(mergeCoordinator.getOrSyncHeadByHash(any(), any())).thenReturn(Optional.of(head));
    when(mergeCoordinator.updateForkChoice(any(), any(), any()))
        .thenReturn(ForkchoiceResult.withResult(Optional.empty(), Optional.of(head)));
    final JsonRpcResponse response =
        forkchoiceUpdatedMethod.response(
            new JsonRpcRequestContext(
                new JsonRpcRequest(
                    "2.0",
                    RpcMethod.ENGINE_FORKCHOICE_UPDATED_V5.getMethodName(),
                    new Object[] {new ForkchoiceStateV1(head.getHash(), Hash.ZERO, Hash.ZERO)})));
    assertThat(response.getType()).isEqualTo(RpcResponseType.SUCCESS);
    return (PayloadStatusV2)
        ((ForkchoiceUpdatedResultV1) ((JsonRpcSuccessResponse) response).getResult())
            .getPayloadStatus();
  }

  private JsonRpcResponse callNewPayload(
      final BlockHeader header,
      final List<String> payloadTxs,
      final List<String> inclusionListTxs) {
    return callNewPayload(header, payloadTxs, inclusionListsParam(inclusionListTxs), emptyList());
  }

  private JsonRpcResponse callNewPayload(
      final BlockHeader header,
      final List<String> payloadTxs,
      final Object inclusionLists,
      final Object omissionClaims) {
    final Map<String, Object> payload = mockEnginePayloadParam(header, payloadTxs);
    final List<String> requestsWithoutRequestId =
        VALID_REQUESTS.stream()
            .sorted(Comparator.comparing(Request::getType))
            .map(
                r ->
                    Bytes.concatenate(Bytes.of(r.getType().getSerializedType()), r.getData())
                        .toHexString())
            .toList();

    final Object[] params =
        new Object[] {
          payload,
          emptyList(),
          MOCK_PBSR.toHexString(),
          requestsWithoutRequestId,
          inclusionLists,
          omissionClaims
        };
    return newPayloadStrictMethod.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", newPayloadStrictMethod.getName(), params)));
  }

  /** The inclusion lists the engine method builds: the given transactions in the first position. */
  private static InclusionListTransactions committeeInclusionListTransactions(
      final Transaction... transactions) {
    final List<List<Transaction>> positions = new ArrayList<>();
    positions.add(List.of(transactions));
    while (positions.size() < InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE) {
      positions.add(List.of());
    }
    return new InclusionListTransactions(positions, List.of());
  }

  /** The committee's inclusion lists: the given transactions in the first one, the others empty. */
  private static List<List<String>> inclusionListsParam(final List<String> inclusionListTxs) {
    final List<List<String>> inclusionLists = new ArrayList<>();
    inclusionLists.add(inclusionListTxs);
    while (inclusionLists.size() < InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE) {
      inclusionLists.add(emptyList());
    }
    return inclusionLists;
  }

  private static Map<String, String> omissionClaimParam(
      final String transactionHash, final long evaluationIndex) {
    return Map.of(
        "transactionHash",
        transactionHash,
        "evaluationIndex",
        // a strict QUANTITY: no leading zeros
        "0x" + Long.toUnsignedString(evaluationIndex, 16));
  }

  private Map<String, Object> mockEnginePayloadParam(
      final BlockHeader header, final List<String> txs) {
    final Map<String, Object> payload = new HashMap<>();
    payload.put("blockHash", header.getHash().toHexString());
    payload.put("parentHash", header.getParentHash().toHexString());
    payload.put("feeRecipient", header.getCoinbase().toHexString());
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
    payload.put(
        "blobGasUsed", Bytes.ofUnsignedLong(header.getBlobGasUsed().orElse(0L)).toHexString());
    payload.put("excessBlobGas", header.getExcessBlobGas().orElse(BlobGas.ZERO).toHexString());
    payload.put("blockAccessList", ENCODED_BLOCK_ACCESS_LIST);
    payload.put("slotNumber", Bytes.ofUnsignedLong(header.getSlotNumber()).toHexString());
    return payload;
  }

  private PayloadStatusV1 fromSuccessResp(final JsonRpcResponse resp) {
    assertThat(resp.getType()).isEqualTo(RpcResponseType.SUCCESS);
    return Optional.of(resp)
        .map(JsonRpcSuccessResponse.class::cast)
        .map(JsonRpcSuccessResponse::getResult)
        .map(PayloadStatusV1.class::cast)
        .get();
  }

  private static BlockAccessList createSampleBlockAccessList() {
    final Address address = Address.fromHexString("0x0000000000000000000000000000000000000001");
    final StorageSlotKey slotKey = new StorageSlotKey(UInt256.ONE);
    final SlotChanges slotChanges =
        new SlotChanges(slotKey, List.of(new StorageChange(0, UInt256.valueOf(2))));
    return new BlockAccessList(
        List.of(
            new AccountChanges(
                address,
                List.of(slotChanges),
                List.of(new SlotRead(slotKey)),
                List.of(new BalanceChange(0, Wei.ONE)),
                List.of(new NonceChange(0, 1L)),
                List.of(new CodeChange(0, Bytes.of(1))))));
  }

  private static String encodeBlockAccessList(final BlockAccessList blockAccessList) {
    final BytesValueRLPOutput output = new BytesValueRLPOutput();
    blockAccessList.writeTo(output);
    return output.encoded().toHexString();
  }
}
