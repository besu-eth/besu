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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ArchiveHistoryWriterTest {
  private static final Address ADDRESS =
      Address.fromHexString("0x00000000000000000000000000000000000000aa");
  private static final StorageSlotKey SLOT = new StorageSlotKey(UInt256.valueOf(7));

  private SegmentedInMemoryKeyValueStorage db;
  private ArchiveHistoryWriter writer;

  @BeforeEach
  void setUp() {
    db =
        spy(
            new SegmentedInMemoryKeyValueStorage(
                List.of(
                    ACCOUNT_INFO_STATE_ARCHIVE,
                    ACCOUNT_STORAGE_ARCHIVE,
                    TRIE_BRANCH_STORAGE_ARCHIVE)));
    writer = new ArchiveHistoryWriter(db);
  }

  @AfterEach
  void tearDown() {
    writer.close();
  }

  @Test
  void writesThePriorValueUnderKeyWithBlockAndHashTag() {
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), account(2));
    log.addStorageChange(ADDRESS, SLOT, UInt256.valueOf(5), UInt256.valueOf(6));
    log.freeze();

    writer.onTrieLogSaved(header, log, null);
    writer.drain();

    final Bytes suffix = ArchiveHistoryWriter.suffix(header);
    assertThat(suffix.size()).isEqualTo(12);
    assertThat(suffix.slice(0, 8).toLong()).isEqualTo(10);
    assertThat(suffix.slice(8)).isEqualTo(header.getBlockHash().getBytes().slice(0, 4));
    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, key(ADDRESS.addressHash().getBytes(), suffix)))
        .contains(rlp(account(1)).toArrayUnsafe());
    assertThat(
            db.get(
                ACCOUNT_STORAGE_ARCHIVE,
                key(ADDRESS.addressHash().getBytes(), SLOT.getSlotHash().getBytes(), suffix)))
        .contains(UInt256.valueOf(5).toMinimalBytes().toArrayUnsafe());
  }

  @Test
  void anAbsentPriorIsAnEmptyValue() {
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, null, account(1));
    log.addStorageChange(ADDRESS, SLOT, null, UInt256.valueOf(6));
    log.freeze();

    writer.onTrieLogSaved(header, log, null);
    writer.drain();

    final Bytes suffix = ArchiveHistoryWriter.suffix(header);
    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, key(ADDRESS.addressHash().getBytes(), suffix)))
        .contains(new byte[0]);
    assertThat(
            db.get(
                ACCOUNT_STORAGE_ARCHIVE,
                key(ADDRESS.addressHash().getBytes(), SLOT.getSlotHash().getBytes(), suffix)))
        .contains(new byte[0]);
  }

  @Test
  void unchangedValuesAreSkipped() {
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), account(1));
    log.addStorageChange(ADDRESS, SLOT, UInt256.valueOf(5), UInt256.valueOf(5));
    log.freeze();

    writer.onTrieLogSaved(header, log, null);
    writer.drain();

    assertThat(db.streamKeys(ACCOUNT_STORAGE_ARCHIVE)).isEmpty();
    // only the coverage keys, which are shorter than any history key
    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length >= 44)).isEmpty();
  }

  @Test
  void blocksAtTheSameHeightKeepSeparateRows() {
    final BlockHeader first = header(10, 1);
    final BlockHeader second = header(10, 2);
    assertThat(first.getBlockHash()).isNotEqualTo(second.getBlockHash());

    writer.onTrieLogSaved(first, accountLog(1, 2), null);
    writer.onTrieLogSaved(second, accountLog(1, 3), null);
    writer.drain();

    final Bytes account = ADDRESS.addressHash().getBytes();
    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, key(account, ArchiveHistoryWriter.suffix(first))))
        .isPresent();
    assertThat(
            db.get(ACCOUNT_INFO_STATE_ARCHIVE, key(account, ArchiveHistoryWriter.suffix(second))))
        .isPresent();
    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count())
        .isEqualTo(2);
  }

  @Test
  void coverageStartsAtTheFirstBlockWritten() {
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2), null);
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3), null);
    writer.drain();

    assertThat(writer.lowestReadable()).isEqualTo(4);
  }

  @Test
  void aGapBeforeTheFirstBlockAfterRestartRaisesTheFloor() {
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2), null);
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3), null);
    writer.close();

    // a restart that saw no blocks 7 to 9
    final ArchiveHistoryWriter restarted = new ArchiveHistoryWriter(db);
    restarted.onTrieLogSaved(header(10, 0), accountLog(3, 4), null);
    restarted.close();

    assertThat(restarted.lowestReadable()).isEqualTo(9);
  }

  @Test
  void aContiguousRestartKeepsTheFloor() {
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2), null);
    writer.close();

    final ArchiveHistoryWriter restarted = new ArchiveHistoryWriter(db);
    restarted.onTrieLogSaved(header(6, 0), accountLog(2, 3), null);
    restarted.close();

    assertThat(restarted.lowestReadable()).isEqualTo(4);
  }

  @Test
  void aFailedWriteRaisesTheFloorAboveItsBlock() {
    final AtomicBoolean failNext = new AtomicBoolean();
    doAnswer(
            inv -> {
              if (failNext.getAndSet(false)) {
                final SegmentedKeyValueStorageTransaction tx =
                    mock(SegmentedKeyValueStorageTransaction.class);
                doThrow(new StorageException("disk")).when(tx).commit();
                return tx;
              }
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();

    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2), null);
    writer.drain();
    assertThat(writer.lowestReadable()).isEqualTo(4);

    failNext.set(true);
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3), null);
    writer.drain();
    // a read at block 6 needs no history of block 6, one at 5 does
    assertThat(writer.lowestReadable()).isEqualTo(6);

    writer.onTrieLogSaved(header(7, 0), accountLog(3, 4), null);
    writer.drain();
    assertThat(writer.lowestReadable()).isEqualTo(6);
  }

  @Test
  void snapshotIsRefusedWhileABlockAboveIsQueued() throws Exception {
    // coverage is set up by the first block, which must not wait on the latch
    writer.onTrieLogSaved(header(4, 0), accountLog(0, 1), null);
    writer.drain();
    final CountDownLatch release = new CountDownLatch(1);
    doAnswer(
            inv -> {
              release.await();
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();

    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2), null);
    // a write of block 5 is in flight: a read at 4 would miss its row
    assertThat(writer.snapshotFor(db, 4, 5)).isEmpty();
    // a read at 5 needs nothing above it
    assertThat(writer.snapshotFor(db, 5, 5)).isPresent().get().satisfies(s -> closeQuietly(s));
    release.countDown();
    writer.awaitWrittenAbove(4);
    assertThat(writer.snapshotFor(db, 4, 5)).isPresent().get().satisfies(s -> closeQuietly(s));
  }

  @Test
  void closeDrainsQueuedWrites() {
    for (int i = 1; i <= 50; i++) {
      writer.onTrieLogSaved(header(i, 0), accountLog(i, i + 1), null);
    }
    writer.close();

    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count())
        .isEqualTo(50);
  }

  @Test
  void aChangedNodeIsStoredAsItsPriorWholeOrAsADiffThatRestoresIt() {
    writer.close();
    writer = new ArchiveHistoryWriter(db, true);
    final Bytes key = Bytes.of(1, 2);
    final Bytes prior = branch(1);
    final Bytes node = branch(2);
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, prior);
    capture.written(key, node);
    // the root refers to the node, so the node is the next version and not a stale write
    capture.written(Bytes.EMPTY, parentOf(node));
    assertThat(capture.stale()).isEmpty();

    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    final byte[] row = nodeRow(key, header).orElseThrow();
    final Bytes body = Bytes.wrap(row, 1, row.length - 1);
    switch (row[0]) {
      case ArchiveHistoryWriter.NODE_FULL -> assertThat(body).isEqualTo(prior);
      case ArchiveHistoryWriter.NODE_DIFF ->
          assertThat(BinaryDiffCodec.apply(node, body)).isEqualTo(prior);
      default -> throw new AssertionError("unexpected row type " + row[0]);
    }
  }

  @Test
  void aNewNodeIsStoredAsAbsent() {
    writer.close();
    writer = new ArchiveHistoryWriter(db, true);
    // a root is never stale
    final Bytes key = Bytes.EMPTY;
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.written(key, branch(2));

    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    assertThat(nodeRow(key, header)).contains(new byte[] {ArchiveHistoryWriter.NODE_ABSENT});
  }

  @Test
  void aDroppedNodeIsStoredWhole() {
    writer.close();
    writer = new ArchiveHistoryWriter(db, true);
    final Bytes key = Bytes.of(1, 2);
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));

    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    assertThat(nodeRow(key, header))
        .contains(Bytes.concatenate(Bytes.of(ArchiveHistoryWriter.NODE_FULL), branch(1)).toArray());
  }

  @Test
  void aStaleWriteKeepsThePriorWhole() {
    writer.close();
    writer = new ArchiveHistoryWriter(db, true);
    final Bytes key = Bytes.of(1, 2);
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));
    // no written node refers to it, so it is not the node's next version
    capture.written(key, branch(2));
    assertThat(capture.stale()).containsExactly(key);

    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    assertThat(nodeRow(key, header))
        .contains(Bytes.concatenate(Bytes.of(ArchiveHistoryWriter.NODE_FULL), branch(1)).toArray());
  }

  @Test
  void anUnchangedNodeWritesNoRow() {
    writer.close();
    writer = new ArchiveHistoryWriter(db, true);
    // a root is never stale
    final Bytes key = Bytes.EMPTY;
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));
    capture.written(key, branch(1));

    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    assertThat(nodeRow(key, header)).isEmpty();
  }

  @Test
  void nodesAreNotWrittenUnlessNodeHistoryIsOn() {
    final Bytes key = Bytes.of(1, 2);
    final BlockHeader header = header(10, 0);
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.loaded(key, branch(1));

    assertThat(writer.wantsNodeHistory()).isFalse();
    writer.onTrieLogSaved(header, new TrieLogLayer(), capture);
    writer.drain();

    assertThat(db.streamKeys(TRIE_BRANCH_STORAGE_ARCHIVE)).isEmpty();
  }

  private Optional<byte[]> nodeRow(final Bytes key, final BlockHeader header) {
    return db.get(
        TRIE_BRANCH_STORAGE_ARCHIVE,
        Bytes.concatenate(
                key, ArchiveHistoryWriter.NODE_SEPARATOR, ArchiveHistoryWriter.suffix(header))
            .toArrayUnsafe());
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

  private static void closeQuietly(final AutoCloseable closeable) {
    try {
      closeable.close();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static TrieLogLayer accountLog(final long before, final long after) {
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(before), account(after));
    log.freeze();
    return log;
  }

  private static AccountValue account(final long nonce) {
    return new PatriciaTrieAccountValue(nonce, Wei.of(nonce), Hash.EMPTY_TRIE_HASH, Hash.EMPTY);
  }

  private static Bytes rlp(final AccountValue account) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeLongScalar(account.getNonce());
    out.writeUInt256Scalar(account.getBalance().toUInt256());
    out.writeBytes(account.getStorageRoot().getBytes());
    out.writeBytes(account.getCodeHash().getBytes());
    out.endList();
    return out.encoded();
  }

  private static byte[] key(final Bytes... parts) {
    return Bytes.concatenate(parts).toArrayUnsafe();
  }

  private static BlockHeader header(final long number, final int variant) {
    return new BlockHeaderTestFixture().number(number).extraData(Bytes.of(variant)).buildHeader();
  }
}
