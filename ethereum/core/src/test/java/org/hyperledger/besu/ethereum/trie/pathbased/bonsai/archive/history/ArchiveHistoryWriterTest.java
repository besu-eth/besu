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
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.List;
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
                List.of(ACCOUNT_INFO_STATE_ARCHIVE, ACCOUNT_STORAGE_ARCHIVE)));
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

    writer.onTrieLogSaved(header, log);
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

    writer.onTrieLogSaved(header, log);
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

    writer.onTrieLogSaved(header, log);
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

    writer.onTrieLogSaved(first, accountLog(1, 2));
    writer.onTrieLogSaved(second, accountLog(1, 3));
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
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2));
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3));
    writer.drain();

    assertThat(writer.lowestReadable()).isEqualTo(4);
  }

  @Test
  void aGapBeforeTheFirstBlockAfterRestartRaisesTheFloor() {
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2));
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3));
    writer.close();

    // a restart that saw no blocks 7 to 9
    final ArchiveHistoryWriter restarted = new ArchiveHistoryWriter(db);
    restarted.onTrieLogSaved(header(10, 0), accountLog(3, 4));
    restarted.close();

    assertThat(restarted.lowestReadable()).isEqualTo(9);
  }

  @Test
  void aContiguousRestartKeepsTheFloor() {
    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2));
    writer.close();

    final ArchiveHistoryWriter restarted = new ArchiveHistoryWriter(db);
    restarted.onTrieLogSaved(header(6, 0), accountLog(2, 3));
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

    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2));
    writer.drain();
    assertThat(writer.lowestReadable()).isEqualTo(4);

    failNext.set(true);
    writer.onTrieLogSaved(header(6, 0), accountLog(2, 3));
    writer.drain();
    // a read at block 6 needs no history of block 6, one at 5 does
    assertThat(writer.lowestReadable()).isEqualTo(6);

    writer.onTrieLogSaved(header(7, 0), accountLog(3, 4));
    writer.drain();
    assertThat(writer.lowestReadable()).isEqualTo(6);
  }

  @Test
  void snapshotIsRefusedWhileABlockAboveIsQueued() throws Exception {
    // coverage is set up by the first block, which must not wait on the latch
    writer.onTrieLogSaved(header(4, 0), accountLog(0, 1));
    writer.drain();
    final CountDownLatch release = new CountDownLatch(1);
    doAnswer(
            inv -> {
              release.await();
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();

    writer.onTrieLogSaved(header(5, 0), accountLog(1, 2));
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
      writer.onTrieLogSaved(header(i, 0), accountLog(i, i + 1));
    }
    writer.close();

    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count())
        .isEqualTo(50);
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
