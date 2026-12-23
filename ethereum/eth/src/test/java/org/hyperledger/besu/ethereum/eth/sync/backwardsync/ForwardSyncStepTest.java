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
package org.hyperledger.besu.ethereum.eth.sync.backwardsync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryBlockchain;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.StubGenesisConfigOptions;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.chain.BadBlockCause;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator.BlockWithAccessList;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManager;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManagerTestBuilder;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManagerTestUtil;
import org.hyperledger.besu.ethereum.eth.manager.RespondingEthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutor;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResponseCode;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutorResult;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetBlockAccessListsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncBlockBodiesFromPeerTask;
import org.hyperledger.besu.ethereum.eth.sync.SyncMode;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.MainnetProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.referencetests.ForestReferenceTestWorldState;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import jakarta.validation.constraints.NotNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class ForwardSyncStepTest {

  public static final int REMOTE_HEIGHT = 50;
  public static final int LOCAL_HEIGHT = 25;
  private static final BlockDataGenerator blockDataGenerator = new BlockDataGenerator();

  @Mock(answer = Answers.RETURNS_DEEP_STUBS)
  private BackwardSyncContext context;

  @Mock private SynchronizerConfiguration syncConfig;
  @Mock private PeerTaskExecutor peerTaskExecutor;

  private MutableBlockchain remoteBlockchain;
  private RespondingEthPeer peer;

  private final ProtocolSchedule protocolSchedule =
      MainnetProtocolSchedule.fromConfig(
          new StubGenesisConfigOptions(),
          MiningConfiguration.MINING_DISABLED,
          new BadBlockManager(),
          false,
          BalConfiguration.DEFAULT,
          new NoOpMetricsSystem());
  private MutableBlockchain localBlockchain;
  GenericKeyValueStorageFacade<Hash, BlockHeader> headersStorage;
  GenericKeyValueStorageFacade<Hash, Block> blocksStorage;
  GenericKeyValueStorageFacade<Hash, Hash> chainStorage;
  GenericKeyValueStorageFacade<String, BlockHeader> sessionDataStorage;
  GenericKeyValueStorageFacade<Hash, BlockAccessList> blockAccessListsStorage;

  @BeforeEach
  public void setup() {
    headersStorage =
        new GenericKeyValueStorageFacade<>(
            hash -> hash.getBytes().toArrayUnsafe(),
            new BlocksHeadersConvertor(new MainnetBlockHeaderFunctions()),
            new InMemoryKeyValueStorage());
    blocksStorage =
        new GenericKeyValueStorageFacade<>(
            hash -> hash.getBytes().toArrayUnsafe(),
            new BlocksConvertor(new MainnetBlockHeaderFunctions()),
            new InMemoryKeyValueStorage());
    chainStorage =
        new GenericKeyValueStorageFacade<>(
            hash -> hash.getBytes().toArrayUnsafe(),
            new HashConvertor(),
            new InMemoryKeyValueStorage());
    sessionDataStorage =
        new GenericKeyValueStorageFacade<>(
            key -> key.getBytes(StandardCharsets.UTF_8),
            new BlocksHeadersConvertor(new MainnetBlockHeaderFunctions()),
            new InMemoryKeyValueStorage());
    blockAccessListsStorage =
        new GenericKeyValueStorageFacade<>(
            hash -> hash.getBytes().toArrayUnsafe(),
            new BlockAccessListConvertor(),
            new InMemoryKeyValueStorage());

    Block genesisBlock = blockDataGenerator.genesisBlock();
    remoteBlockchain = createInMemoryBlockchain(genesisBlock);
    localBlockchain = createInMemoryBlockchain(genesisBlock);

    for (int i = 1; i <= REMOTE_HEIGHT; i++) {
      final BlockDataGenerator.BlockOptions options =
          new BlockDataGenerator.BlockOptions()
              .setBlockNumber(i)
              .setParentHash(remoteBlockchain.getBlockHashByNumber(i - 1).orElseThrow());
      final Block block = blockDataGenerator.block(options);
      final List<TransactionReceipt> receipts = blockDataGenerator.receipts(block);

      remoteBlockchain.appendBlock(block, receipts);
      if (i <= LOCAL_HEIGHT) {
        localBlockchain.appendBlock(block, receipts);
      }
    }
    when(syncConfig.getSyncMode()).thenReturn(SyncMode.FULL);

    when(context.getProtocolContext().getBlockchain()).thenReturn(localBlockchain);
    when(context.getProtocolSchedule()).thenReturn(protocolSchedule);
    when(context.getBatchSize()).thenReturn(2);
    doCallRealMethod().when(context).decodeOrMarkBad(any());
    when(context.getSynchronizerConfiguration()).thenReturn(syncConfig);
    EthProtocolManager ethProtocolManager =
        EthProtocolManagerTestBuilder.builder()
            .setSynchronizerConfiguration(syncConfig)
            .setPeerTaskExecutor(peerTaskExecutor)
            .build();

    peer = EthProtocolManagerTestUtil.createPeer(ethProtocolManager);
    EthContext ethContext = ethProtocolManager.ethContext();
    when(context.getEthContext()).thenReturn(ethContext);

    when(context
            .getBlockValidatorForBlock(any())
            .validateAndProcessBlock(any(), any(), any(), any(), any(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              final Object[] arguments = invocation.getArguments();
              Block block = (Block) arguments[1];
              return new BlockProcessingResult(
                  Optional.of(
                      new BlockProcessingOutputs(
                          ForestReferenceTestWorldState.create(Collections.emptyMap()),
                          blockDataGenerator.receipts(block))));
            });

    when(peerTaskExecutor.execute(any(GetSyncBlockBodiesFromPeerTask.class)))
        .thenAnswer(
            (invocationOnMock) -> {
              GetSyncBlockBodiesFromPeerTask task =
                  invocationOnMock.getArgument(0, GetSyncBlockBodiesFromPeerTask.class);
              List<SyncBlock> blocks =
                  task.getBlockHeaders().stream()
                      .map(
                          (bh) ->
                              blockToSyncBlock(
                                  new Block(
                                      bh, remoteBlockchain.getBlockBody(bh.getBlockHash()).get())))
                      .collect(Collectors.toList());
              return new PeerTaskExecutorResult<List<SyncBlock>>(
                  Optional.of(blocks),
                  PeerTaskExecutorResponseCode.SUCCESS,
                  List.of(peer.getEthPeer()));
            });
  }

  @Test
  public void shouldExecuteForwardSyncWhenPossible() throws Exception {
    final BackwardChain backwardChain = createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 3);
    ForwardSyncStep step = new ForwardSyncStep(context, backwardChain);

    final CompletableFuture<Void> completableFuture = step.executeAsync();

    completableFuture.get();
  }

  @Test
  public void shouldNotRequestWhenNull() {
    ForwardSyncStep phase = new ForwardSyncStep(context, null);
    final CompletableFuture<Void> completableFuture =
        phase.possibleRequestBodies(Collections.emptyList());
    assertThat(completableFuture.isDone()).isTrue();

    final CompletableFuture<Void> completableFuture1 =
        phase.possibleRequestBodies(Collections.emptyList());
    assertThat(completableFuture1.isDone()).isTrue();
  }

  @Test
  public void shouldFindBlockWhenRequested() throws Exception {
    ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT + 1, LOCAL_HEIGHT + 3));

    final CompletableFuture<List<SyncBlock>> future =
        step.requestBodies(List.of(getBlockByNumber(LOCAL_HEIGHT + 1).getHeader()));
    final List<SyncBlock> blocks = future.get();
    assertThat(blocks)
        .hasSize(1)
        .containsExactly(blockToSyncBlock(getBlockByNumber(LOCAL_HEIGHT + 1)));
  }

  @Test
  void possibleRequestBodies_downloadsBalsAndPassesThemToSaveBlock() throws Exception {
    final BlockWithAccessList first = blockWithBal(LOCAL_HEIGHT + 1);
    final BlockWithAccessList second =
        blockDataGenerator.blockWithAccessList(
            new BlockDataGenerator.BlockOptions()
                .setBlockNumber(LOCAL_HEIGHT + 2)
                .setParentHash(first.getBlock().getHash())
                .withGeneratedBlockAccessList(2));
    assertThat(first.getBlock().getHeader().getBalHash()).isPresent();
    assertThat(second.getBlock().getHeader().getBalHash()).isPresent();
    when(context.getBatchSize()).thenReturn(2);
    // saveBlock must advance the local chain so the next block's parent is found
    doAnswer(
            invocation -> {
              final Block block = invocation.getArgument(0);
              localBlockchain.appendBlock(block, blockDataGenerator.receipts(block));
              return null;
            })
        .when(context)
        .saveBlock(any(Block.class), any());
    when(peerTaskExecutor.execute(any(GetSyncBlockBodiesFromPeerTask.class)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(
                    new ArrayList<>(
                        List.of(
                            blockToSyncBlock(first.getBlock()),
                            blockToSyncBlock(second.getBlock())))),
                PeerTaskExecutorResponseCode.SUCCESS,
                List.of(peer.getEthPeer())));
    when(peerTaskExecutor.execute(any(GetBlockAccessListsFromPeerTask.class)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(List.of(first.getBlockAccessList(), second.getBlockAccessList())),
                PeerTaskExecutorResponseCode.SUCCESS,
                List.of(peer.getEthPeer())));

    final BackwardChain backwardChain =
        new BackwardChain(
            headersStorage,
            blocksStorage,
            chainStorage,
            sessionDataStorage,
            blockAccessListsStorage);
    backwardChain.appendTrustedBlock(second.getBlock());
    backwardChain.prependAncestorsHeader(first.getBlock().getHeader());

    final ForwardSyncStep step = new ForwardSyncStep(context, backwardChain);
    step.possibleRequestBodies(List.of(first.getBlock().getHeader(), second.getBlock().getHeader()))
        .get();

    @SuppressWarnings("unchecked")
    final ArgumentCaptor<Optional<BlockAccessList>> balCaptor =
        ArgumentCaptor.forClass(Optional.class);
    verify(context, times(2)).saveBlock(any(Block.class), balCaptor.capture());
    assertThat(balCaptor.getAllValues())
        .containsExactly(first.getBlockAccessList(), second.getBlockAccessList());
  }

  @Test
  void possibleRequestBodies_stillSavesBlocksWhenBalDownloadFails() throws Exception {
    final BlockWithAccessList withBal = blockWithBal(LOCAL_HEIGHT + 1);
    assertThat(withBal.getBlock().getHeader().getBalHash()).isPresent();
    when(context.getBatchSize()).thenReturn(1);
    when(peerTaskExecutor.execute(any(GetSyncBlockBodiesFromPeerTask.class)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.of(new ArrayList<>(List.of(blockToSyncBlock(withBal.getBlock())))),
                PeerTaskExecutorResponseCode.SUCCESS,
                List.of(peer.getEthPeer())));
    when(peerTaskExecutor.execute(any(GetBlockAccessListsFromPeerTask.class)))
        .thenReturn(
            new PeerTaskExecutorResult<>(
                Optional.empty(),
                PeerTaskExecutorResponseCode.NO_PEER_AVAILABLE,
                List.of(peer.getEthPeer())));

    final ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 1));
    step.possibleRequestBodies(List.of(withBal.getBlock().getHeader())).get();

    verify(context).saveBlock(eq(withBal.getBlock()), eq(Optional.empty()));
  }

  private BlockWithAccessList blockWithBal(final long number) {
    final Hash parentHash = remoteBlockchain.getBlockHashByNumber(number - 1).orElseThrow();
    return blockDataGenerator.blockWithAccessList(
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(number)
            .setParentHash(parentHash)
            .withGeneratedBlockAccessList(2));
  }

  @Test
  public void shouldFailWhenABlockCannotBeSaved() {
    doThrow(new BackwardSyncException("parent world state unavailable", false))
        .when(context)
        .saveBlock(any(), any());
    final ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 3));

    final CompletableFuture<Void> future =
        step.possibleRequestBodies(List.of(getBlockByNumber(LOCAL_HEIGHT + 1).getHeader()));

    assertThatThrownBy(future::get)
        .isInstanceOf(ExecutionException.class)
        .hasRootCauseInstanceOf(BackwardSyncException.class)
        .hasRootCauseMessage("parent world state unavailable");
    verify(context, never()).halveBatchSize();
  }

  @Test
  public void shouldReduceBatchSizeWhenBodiesCannotBeDownloaded() throws Exception {
    when(peerTaskExecutor.execute(any(GetSyncBlockBodiesFromPeerTask.class)))
        .thenReturn(
            new PeerTaskExecutorResult<List<SyncBlock>>(
                Optional.empty(), PeerTaskExecutorResponseCode.NO_PEER_AVAILABLE, List.of()));
    final ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 3));

    step.possibleRequestBodies(List.of(getBlockByNumber(LOCAL_HEIGHT + 1).getHeader())).get();

    verify(context).halveBatchSize();
    verify(context, never()).saveBlock(any(), any());
  }

  @Test
  public void shouldImportBlocksBeforeUndecodableBlockAndThenFail() throws Exception {
    final Block good = getBlockByNumber(LOCAL_HEIGHT + 1);
    final Block bad = getBlockByNumber(LOCAL_HEIGHT + 2);
    final BadBlockManager badBlockManager = new BadBlockManager();
    when(context.getProtocolContext().getBadBlockManager()).thenReturn(badBlockManager);
    doThrow(new BackwardSyncException("known bad block")).when(context).failIfBadBlock(any());
    doAnswer(
            invocation -> {
              badBlockManager.addBadHeader(
                  bad.getHeader(), BadBlockCause.fromValidationFailure("undecodable"));
              return Optional.empty();
            })
        .when(context)
        .decodeOrMarkBad(argThat(block -> block != null && block.getHash().equals(bad.getHash())));
    final ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 3));

    // the blocks before the bad one come from the same response, without another request
    step.possibleRequestBodies(List.of(good.getHeader(), bad.getHeader())).get();
    verify(context).saveBlock(eq(good), any());
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncBlockBodiesFromPeerTask.class));

    final CompletableFuture<Void> next = step.possibleRequestBodies(List.of(bad.getHeader()));

    assertThatThrownBy(next::get)
        .isInstanceOf(ExecutionException.class)
        .hasRootCauseInstanceOf(BackwardSyncException.class);
    verify(context, never()).saveBlock(eq(bad), any());
    verify(context).failIfBadBlock(bad.getHeader());
    verify(context, never()).halveBatchSize();
    verify(peerTaskExecutor, times(1)).execute(any(GetSyncBlockBodiesFromPeerTask.class));
  }

  @Test
  public void shouldOnlyRequestBlocksBeforeAKnownBadBlock() throws Exception {
    final Block good = getBlockByNumber(LOCAL_HEIGHT + 1);
    final Block bad = getBlockByNumber(LOCAL_HEIGHT + 2);
    final BadBlockManager badBlockManager = new BadBlockManager();
    badBlockManager.addBadHeader(bad.getHeader(), BadBlockCause.fromValidationFailure("bad"));
    when(context.getProtocolContext().getBadBlockManager()).thenReturn(badBlockManager);
    final ForwardSyncStep step =
        new ForwardSyncStep(context, createBackwardChain(LOCAL_HEIGHT, LOCAL_HEIGHT + 3));

    step.possibleRequestBodies(List.of(good.getHeader(), bad.getHeader())).get();

    final ArgumentCaptor<GetSyncBlockBodiesFromPeerTask> task =
        ArgumentCaptor.forClass(GetSyncBlockBodiesFromPeerTask.class);
    verify(peerTaskExecutor).execute(task.capture());
    assertThat(task.getValue().getBlockHeaders()).containsExactly(good.getHeader());
    verify(context).saveBlock(eq(good), any());
  }

  private SyncBlock blockToSyncBlock(final Block block) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    block.getBody().writeWrappedBodyTo(out);
    return new SyncBlock(
        block.getHeader(),
        SyncBlockBody.readWrappedBodyFrom(RLP.input(out.encoded()), false, protocolSchedule));
  }

  private BackwardChain createBackwardChain(final int from, final int until) {
    BackwardChain chain = backwardChainFromBlock(until);
    for (int i = until; i > from; --i) {
      chain.prependAncestorsHeader(getBlockByNumber(i - 1).getHeader());
    }
    return chain;
  }

  @NotNull
  private BackwardChain backwardChainFromBlock(final int number) {
    final BackwardChain backwardChain =
        new BackwardChain(
            headersStorage,
            blocksStorage,
            chainStorage,
            sessionDataStorage,
            blockAccessListsStorage);
    backwardChain.appendTrustedBlock(remoteBlockchain.getBlockByNumber(number).orElseThrow());
    return backwardChain;
  }

  @NotNull
  private Block getBlockByNumber(final int number) {
    return remoteBlockchain.getBlockByNumber(number).orElseThrow();
  }
}
