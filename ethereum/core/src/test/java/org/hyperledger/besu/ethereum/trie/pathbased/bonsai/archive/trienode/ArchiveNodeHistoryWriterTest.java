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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;
import org.hyperledger.besu.testutil.MockExecutorService;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ArchiveNodeHistoryWriterTest {

  private static final long HEAD = 9;

  private final SegmentedInMemoryKeyValueStorage db =
      spy(
          new SegmentedInMemoryKeyValueStorage(
              List.of(ACCOUNT_INFO_STATE_ARCHIVE, TRIE_BRANCH_STORAGE_ARCHIVE)));
  private final BonsaiWorldStateKeyValueStorage storage =
      mock(BonsaiWorldStateKeyValueStorage.class);
  private final Blockchain blockchain = mock(Blockchain.class);
  private final ArchiveHistoryTag tags = ArchiveHistoryTag.load(db);
  // writes at once, unless a test holds its tasks
  private MockExecutorService pool;
  private ArchiveNodeHistoryWriter writer;

  @BeforeEach
  void setUp() {
    when(storage.getComposedWorldStateStorage()).thenReturn(db);
    open(HEAD);
  }

  @Test
  void aChangedNodeIsStoredAsItsPriorWholeOrAsADiffThatRestoresIt() {
    final Bytes key = Bytes.of(1, 2);
    final Bytes prior = branch(1);
    final Bytes node = branch(2);
    final BlockHeader header = header(10);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, prior);
    capture.written(key, node);
    // the root refers to the node, so the node is the next version and not a stale write
    capture.written(Bytes.EMPTY, parentOf(node));
    assertThat(capture.stale()).isEmpty();

    writer.onNodesCaptured(header, capture);

    final byte[] row = nodeRow(key, header).orElseThrow();
    final Bytes body = Bytes.wrap(row, 1, row.length - 1);
    switch (row[0]) {
      case ArchiveNodeHistoryWriter.NODE_FULL -> assertThat(body).isEqualTo(prior);
      case ArchiveNodeHistoryWriter.NODE_DIFF ->
          assertThat(BinaryDiffCodec.apply(node, body)).isEqualTo(prior);
      default -> throw new AssertionError("unexpected row type " + row[0]);
    }
  }

  @Test
  void aNewNodeIsStoredAsAbsent() {
    // a root is never stale
    final Bytes key = Bytes.EMPTY;
    final BlockHeader header = header(10);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.written(key, branch(2));

    writer.onNodesCaptured(header, capture);

    assertThat(nodeRow(key, header)).contains(new byte[] {ArchiveNodeHistoryWriter.NODE_ABSENT});
  }

  @Test
  void aDroppedNodeIsStoredWhole() {
    final Bytes key = Bytes.of(1, 2);
    final BlockHeader header = header(10);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));

    writer.onNodesCaptured(header, capture);

    assertThat(nodeRow(key, header)).contains(full(branch(1)));
  }

  @Test
  void aStaleWriteKeepsThePriorWhole() {
    final Bytes key = Bytes.of(1, 2);
    final BlockHeader header = header(10);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));
    // no written node refers to it, so it is not the node's next version
    capture.written(key, branch(2));
    assertThat(capture.stale()).containsExactly(key);

    writer.onNodesCaptured(header, capture);

    assertThat(nodeRow(key, header)).contains(full(branch(1)));
  }

  @Test
  void anUnchangedNodeWritesNoRow() {
    // a root is never stale
    final Bytes key = Bytes.EMPTY;
    final BlockHeader header = header(10);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));
    capture.written(key, branch(1));

    writer.onNodesCaptured(header, capture);

    assertThat(nodeRow(key, header)).isEmpty();
  }

  @Test
  void coverageStartsAfterTheChainHeadAndGrowsWithEachBlock() {
    assertEarliestState(9);

    writer.onNodesCaptured(header(10), changedRoot());
    writer.onNodesCaptured(header(11), changedRoot());

    assertEarliestState(9);
  }

  @Test
  void aFailedWriteHoldsReadsAndIsGivenUpOnTheNextStart() {
    failNextHistoryWrite();

    writer.onNodesCaptured(header(10), changedRoot());
    assertEarliestState(10);

    canonical(header(10));
    open(10);

    assertThat(writer.coverage().pendingBlocks()).isEmpty();
    assertEarliestState(10);
  }

  @Test
  void aBlockWrittenBeforeACrashLosesNoHistory() {
    writer.onNodesCaptured(header(10), changedRoot());
    canonical(header(10));

    // the stored coverage still has the block pending
    open(10);

    assertThat(writer.coverage().pendingBlocks()).isEmpty();
    assertEarliestState(9);
  }

  @Test
  void aBlockThatKeptItsParentsStateRootLosesNoHistory() {
    final BlockHeader parent = header(9);
    final BlockHeader empty =
        new BlockHeaderTestFixture()
            .number(10)
            .parentHash(parent.getBlockHash())
            .stateRoot(parent.getStateRoot())
            .buildHeader();
    canonical(parent);
    canonical(empty);
    writer.onNodesCaptured(empty, new TrieNodeCapture());

    open(10);

    assertEarliestState(9);
  }

  // cut off before its rows were written: on the chain, saved but not on the chain, and neither
  @ParameterizedTest
  @CsvSource({"true, true, 10", "false, true, 10", "false, false, 9"})
  void aBlockCutOffByACrashIsGivenUpUnlessItRunsAgain(
      final boolean canonical, final boolean trieLogSaved, final long earliest) {
    pool.setAutoRun(false);
    final BlockHeader block = header(10);
    writer.onNodesCaptured(block, changedRoot());
    if (canonical) {
      canonical(block);
    }
    if (trieLogSaved) {
      when(storage.getTrieLog(block.getBlockHash())).thenReturn(Optional.of(new byte[1]));
    }

    open(canonical ? 10 : HEAD);

    assertThat(writer.coverage().pendingBlocks()).isEmpty();
    assertEarliestState(earliest);
  }

  @Test
  void closeWritesTheBlocksStillQueued() throws Exception {
    final ExecutorService busy = Executors.newSingleThreadExecutor();
    final CountDownLatch release = new CountDownLatch(1);
    open(HEAD, busy);
    busy.execute(() -> awaitUninterruptibly(release));
    writer.onNodesCaptured(header(10), changedRoot());
    canonical(header(10));

    final CompletableFuture<Void> closing = CompletableFuture.runAsync(writer::close);
    assertThatThrownBy(() -> closing.get(50, TimeUnit.MILLISECONDS))
        .isInstanceOf(TimeoutException.class);
    release.countDown();
    closing.get(10, TimeUnit.SECONDS);

    open(10);
    assertEarliestState(9);
  }

  @Test
  void aCaptureAfterCloseIsDropped() {
    writer.close();

    writer.onNodesCaptured(header(10), changedRoot());

    assertThat(db.streamKeys(TRIE_BRANCH_STORAGE_ARCHIVE)).isEmpty();
  }

  @Test
  void itAsksForCaptures() {
    assertThat(writer.capturesNodes()).isTrue();
    assertThat(new BonsaiTrieNodeStrategy().capturesNodes()).isFalse();
  }

  // a new writer on the same storage, as after a restart
  private void open(final long chainHead) {
    pool = new MockExecutorService();
    open(chainHead, pool);
  }

  private void open(final long chainHead, final ExecutorService writers) {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(chainHead);
    writer =
        new ArchiveNodeHistoryWriter(
            new BonsaiTrieNodeStrategy(), storage, tags, blockchain, writers);
  }

  private void canonical(final BlockHeader header) {
    when(blockchain.blockIsOnCanonicalChain(header.getBlockHash())).thenReturn(true);
    doReturn(Optional.of(header)).when(blockchain).getBlockHeader(header.getBlockHash());
  }

  // the first batch of a capture stores the coverage, and the second writes the history
  private void failNextHistoryWrite() {
    final SegmentedKeyValueStorageTransaction failing =
        mock(SegmentedKeyValueStorageTransaction.class);
    doThrow(new StorageException("disk")).when(failing).commit();
    doCallRealMethod().doReturn(failing).doCallRealMethod().when(db).startBatchTransaction();
  }

  // the state at this block can be rebuilt from history, and at the block before it can't
  private void assertEarliestState(final long block) {
    assertThat(writer.coverage().hasStateAt(block)).isTrue();
    assertThat(writer.coverage().hasStateAt(block - 1)).isFalse();
  }

  private static TrieNodeCapture changedRoot() {
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(Bytes.EMPTY, branch(1));
    capture.written(Bytes.EMPTY, branch(2));
    return capture;
  }

  private Optional<byte[]> nodeRow(final Bytes key, final BlockHeader header) {
    return db.get(
        TRIE_BRANCH_STORAGE_ARCHIVE,
        Bytes.concatenate(
                key,
                ArchiveNodeHistoryWriter.NODE_SEPARATOR,
                Bytes.ofUnsignedLong(header.getNumber()),
                tags.of(header.getBlockHash()))
            .toArrayUnsafe());
  }

  private static byte[] full(final Bytes node) {
    return Bytes.concatenate(Bytes.of(ArchiveNodeHistoryWriter.NODE_FULL), node).toArray();
  }

  private static BlockHeader header(final long number) {
    return new BlockHeaderTestFixture().number(number).buildHeader();
  }

  private static Bytes parentOf(final Bytes child) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(Hash.hash(child).getBytes());
    for (int i = 1; i < 17; i++) {
      out.writeBytes(Bytes.EMPTY);
    }
    out.endList();
    return out.encoded();
  }

  // a branch node with one child reference, distinct per seed
  private static Bytes branch(final int seed) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    for (int i = 0; i < 16; i++) {
      if (i == seed) {
        out.writeBytes(Hash.hash(Bytes.of(seed)).getBytes());
      } else {
        out.writeBytes(Bytes.EMPTY);
      }
    }
    out.writeBytes(Bytes.EMPTY);
    out.endList();
    return out.encoded();
  }
}
