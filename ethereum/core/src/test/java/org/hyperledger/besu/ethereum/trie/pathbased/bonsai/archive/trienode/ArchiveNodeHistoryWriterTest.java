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

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;
import java.util.Optional;

import com.google.common.util.concurrent.MoreExecutors;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ArchiveNodeHistoryWriterTest {

  private SegmentedInMemoryKeyValueStorage db;
  private ArchiveHistoryCoverage coverage;
  private ArchiveNodeHistoryWriter writer;

  @BeforeEach
  void setUp() {
    db =
        spy(
            new SegmentedInMemoryKeyValueStorage(
                List.of(ACCOUNT_INFO_STATE_ARCHIVE, TRIE_BRANCH_STORAGE_ARCHIVE)));
    coverage = new ArchiveHistoryCoverage(db);
    writer =
        new ArchiveNodeHistoryWriter(
            new BonsaiTrieNodeStrategy(),
            db,
            coverage,
            9,
            MoreExecutors.newDirectExecutorService());
  }

  @AfterEach
  void tearDown() {
    writer.close();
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
    assertThat(writer.hasStateAt(9)).isTrue();
    assertThat(writer.hasStateAt(8)).isFalse();

    writer.onNodesCaptured(header(10), droppedNode());
    writer.onNodesCaptured(header(11), droppedNode());

    assertThat(writer.hasStateAt(9)).isTrue();
  }

  @Test
  void aFailedWriteRaisesTheFloorAboveItsBlock() {
    final SegmentedKeyValueStorageTransaction failing =
        mock(SegmentedKeyValueStorageTransaction.class);
    doThrow(new StorageException("disk")).when(failing).commit();
    when(db.startBatchTransaction()).thenReturn(failing).thenCallRealMethod();

    writer.onNodesCaptured(header(10), droppedNode());

    assertThat(writer.hasStateAt(10)).isTrue();
    assertThat(writer.hasStateAt(9)).isFalse();
  }

  @Test
  void aCaptureAfterCloseIsDropped() {
    writer.close();

    writer.onNodesCaptured(header(10), droppedNode());

    assertThat(db.streamKeys(TRIE_BRANCH_STORAGE_ARCHIVE)).isEmpty();
  }

  @Test
  void itAsksForCaptures() {
    assertThat(writer.capturesNodes()).isTrue();
    assertThat(new BonsaiTrieNodeStrategy().capturesNodes()).isFalse();
  }

  private static TrieNodeCapture droppedNode() {
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(Bytes.of(1, 2), branch(1));
    return capture;
  }

  private Optional<byte[]> nodeRow(final Bytes key, final BlockHeader header) {
    return db.get(
        TRIE_BRANCH_STORAGE_ARCHIVE,
        Bytes.concatenate(
                key,
                ArchiveNodeHistoryWriter.NODE_SEPARATOR,
                Bytes.ofUnsignedLong(header.getNumber()),
                header.getBlockHash().getBytes().slice(0, 8))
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
