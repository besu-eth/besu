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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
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
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogAddedEvent;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ArchiveFlatHistoryWriterTest {

  private static final Address ADDRESS =
      Address.fromHexString("0x00000000000000000000000000000000000000aa");
  private static final StorageSlotKey SLOT = new StorageSlotKey(UInt256.valueOf(7));
  private static final StorageSlotKey OTHER_SLOT = new StorageSlotKey(UInt256.valueOf(8));
  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final Duration SHORT = Duration.ofMillis(50);

  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();
  private SegmentedInMemoryKeyValueStorage db;
  private ArchiveHistoryCoverage coverage;
  private ArchiveFlatHistoryWriter writer;
  private final CountDownLatch release = new CountDownLatch(1);

  @BeforeEach
  void setUp() {
    db =
        spy(
            new SegmentedInMemoryKeyValueStorage(
                List.of(ACCOUNT_INFO_STATE_ARCHIVE, ACCOUNT_STORAGE_ARCHIVE)));
  }

  @AfterEach
  void tearDown() {
    release.countDown();
    if (writer != null) {
      writer.close();
    }
  }

  @Test
  void writesThePriorValueUnderKeyWithBlockAndHashTag() {
    open(9);
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), account(2));
    log.addStorageChange(ADDRESS, SLOT, UInt256.valueOf(5), UInt256.valueOf(6));

    save(header, log);
    writer.drain();

    final byte[] accountRow = db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(header)).orElseThrow();
    // decoded as the flat DB's account encoding
    final AccountValue prior = PatriciaTrieAccountValue.readFrom(RLP.input(Bytes.wrap(accountRow)));
    assertThat(prior.getNonce()).isEqualTo(1);
    assertThat(prior.getBalance()).isEqualTo(Wei.of(1));
    assertThat(prior.getStorageRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(prior.getCodeHash()).isEqualTo(Hash.EMPTY);
    assertThat(db.get(ACCOUNT_STORAGE_ARCHIVE, slotKey(SLOT, header)))
        .contains(UInt256.valueOf(5).toMinimalBytes().toArrayUnsafe());
  }

  @Test
  void anAbsentPriorIsAnEmptyValue() {
    open(9);
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, null, account(1));
    log.addStorageChange(ADDRESS, SLOT, null, UInt256.valueOf(6));

    save(header, log);
    writer.drain();

    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(header))).contains(new byte[0]);
    assertThat(db.get(ACCOUNT_STORAGE_ARCHIVE, slotKey(SLOT, header))).contains(new byte[0]);
  }

  @Test
  void aSelfDestructKeepsThePriorOfTheAccountAndEveryClearedSlot() {
    open(9);
    final BlockHeader header = header(10, 0);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), null);
    log.addStorageChange(ADDRESS, SLOT, UInt256.valueOf(5), null);
    log.addStorageChange(ADDRESS, OTHER_SLOT, UInt256.valueOf(6), null);

    save(header, log);
    writer.drain();

    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(header)))
        .contains(RLP.encode(account(1)::writeTo).toArrayUnsafe());
    assertThat(db.get(ACCOUNT_STORAGE_ARCHIVE, slotKey(SLOT, header)))
        .contains(UInt256.valueOf(5).toMinimalBytes().toArrayUnsafe());
    assertThat(db.get(ACCOUNT_STORAGE_ARCHIVE, slotKey(OTHER_SLOT, header)))
        .contains(UInt256.valueOf(6).toMinimalBytes().toArrayUnsafe());
  }

  @Test
  void unchangedValuesAreSkipped() {
    open(9);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), account(1));
    log.addStorageChange(ADDRESS, SLOT, UInt256.valueOf(5), UInt256.valueOf(5));

    save(header(10, 0), log);
    writer.drain();

    assertThat(db.streamKeys(ACCOUNT_STORAGE_ARCHIVE)).isEmpty();
    // only the coverage keys, which are shorter than any history key
    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length >= 44)).isEmpty();
  }

  @Test
  void blocksAtTheSameHeightKeepSeparateRows() {
    open(9);
    final BlockHeader first = header(10, 1);
    final BlockHeader second = header(10, 2);
    assertThat(first.getBlockHash()).isNotEqualTo(second.getBlockHash());

    save(first, accountLog(1, 2));
    save(second, accountLog(1, 3));
    writer.drain();

    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(first))).isPresent();
    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(second))).isPresent();
    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count())
        .isEqualTo(2);
  }

  @Test
  void coverageStartsAtTheChainHeadBeforeAnyBlock() {
    open(4);
    assertEarliestState(4);

    save(header(5, 0), accountLog(1, 2));
    save(header(6, 0), accountLog(2, 3));
    writer.drain();

    assertEarliestState(4);
  }

  @Test
  void aGapSinceTheLastRunRaisesTheFloorAtStart() {
    open(4);
    save(header(5, 0), accountLog(1, 2));
    save(header(6, 0), accountLog(2, 3));
    writer.close();

    // the chain moved on to block 9 without history
    open(9);

    assertEarliestState(9);
  }

  @Test
  void aContiguousRestartKeepsTheFloor() {
    open(4);
    save(header(5, 0), accountLog(1, 2));
    writer.close();

    open(5);
    save(header(6, 0), accountLog(2, 3));
    writer.drain();

    assertEarliestState(4);
  }

  @Test
  void aBlockWhoseHistoryWasNeverWrittenIsAGapAfterACrash() {
    open(4);
    holdWriterThreads();
    save(header(5, 0), accountLog(1, 2));

    // the node stops with block 5's state committed and its history not written
    final ArchiveFlatHistoryWriter crashed = writer;
    open(5);

    assertEarliestState(5);
    release.countDown();
    crashed.close();
  }

  @Test
  void aBlockExecutedAgainBelowTheCoveredHighIsAGapAfterACrash() {
    open(0);
    for (int i = 1; i <= 10; i++) {
      save(header(i, 0), accountLog(i, i + 1));
    }
    writer.drain();
    holdWriterThreads();

    // a reorg executes a fork block 8, and the node stops before its history is written
    save(header(8, 1), accountLog(8, 20));
    final ArchiveFlatHistoryWriter crashed = writer;
    open(8);

    assertEarliestState(8);
    release.countDown();
    crashed.close();
  }

  @Test
  void aBlockRunAgainBelowTheCoveredHighAfterCloseIsAGapOnTheNextStart() {
    open(0);
    for (int i = 1; i <= 10; i++) {
      save(header(i, 0), accountLog(i, i + 1));
    }
    writer.close();

    // a reorg runs a fork block 8 while the node shuts down
    save(header(8, 1), accountLog(8, 20));
    open(8);

    assertEarliestState(8);
  }

  @Test
  void aFailedWriteRaisesTheFloorAboveItsBlock() {
    open(4);
    final AtomicBoolean failNext = failNextWrite(() -> new StorageException("disk"));

    save(header(5, 0), accountLog(1, 2));
    writer.drain();
    assertEarliestState(4);

    failNext.set(true);
    save(header(6, 0), accountLog(2, 3));
    writer.drain();
    // a read at block 6 needs no history of block 6, one at 5 does
    assertEarliestState(6);

    save(header(7, 0), accountLog(3, 4));
    writer.drain();
    assertEarliestState(6);
  }

  @Test
  void theFloorNeverMovesDown() {
    open(0);
    final AtomicBoolean failNext = failNextWrite(() -> new StorageException("disk"));

    failNext.set(true);
    save(header(10, 0), accountLog(1, 2));
    writer.drain();
    assertEarliestState(10);

    // a lower block, here a fork block, fails after it
    failNext.set(true);
    save(header(5, 1), accountLog(1, 3));
    writer.drain();

    assertEarliestState(10);
  }

  @Test
  void anErrorCountsAsAFailedWrite() {
    open(4);
    final AtomicBoolean failNext = failNextWrite(() -> new AssertionError("simulated"));

    failNext.set(true);
    save(header(5, 0), accountLog(1, 2));
    writer.drain();

    assertEarliestState(5);
  }

  @Test
  void failingCoverageWritesNeitherReachTheImporterNorBlockWaiters() {
    open(9);
    doAnswer(
            inv -> {
              final SegmentedKeyValueStorageTransaction tx =
                  mock(SegmentedKeyValueStorageTransaction.class);
              doThrow(new StorageException("disk")).when(tx).commit();
              return tx;
            })
        .when(db)
        .startBatchTransaction();

    // below the covered high, so the importer stores the lowered high itself
    assertThatCode(() -> save(header(5, 1), accountLog(1, 2))).doesNotThrowAnyException();
    assertTimeoutPreemptively(TIMEOUT, writer::drain);

    // kept in memory although it could not be stored
    assertEarliestState(9);
  }

  @Test
  void aRawTrieLogSaveRaisesTheFloorAboveItsBlock() {
    open(4);
    save(header(5, 0), accountLog(1, 2));
    writer.drain();

    // a raw save reports a layer with only its block set, and no changes
    final TrieLogLayer raw =
        new TrieLogLayer().setBlockHash(header(6, 0).getBlockHash()).setBlockNumber(6);
    writer.onTrieLogAdded(new TrieLogAddedEvent(raw));
    writer.drain();

    assertEarliestState(6);
  }

  @Test
  void aTrieLogWithoutABlockNumberStopsPastReadsUntilTheNextBlock() {
    open(4);
    save(header(5, 0), accountLog(1, 2));
    writer.drain();

    // as a plugin trie log factory might report it
    final TrieLogLayer unnumbered = accountLog(2, 3).setBlockHash(header(6, 0).getBlockHash());
    unnumbered.freeze();
    writer.onTrieLogAdded(new TrieLogAddedEvent(unnumbered));
    assertThat(writer.hasStateAt(Long.MAX_VALUE)).isFalse();

    save(header(7, 0), accountLog(3, 4));
    writer.drain();
    assertEarliestState(7);
  }

  @Test
  void aSaveAfterCloseIsDroppedWithoutBlockingReads() {
    open(4);
    writer.close();

    assertThatCode(() -> save(header(5, 0), accountLog(1, 2))).doesNotThrowAnyException();

    assertTimeoutPreemptively(
        TIMEOUT,
        () ->
            assertThat(coverage.awaitSnapshot(db, 0, 5, TIMEOUT))
                .isPresent()
                .get()
                .satisfies(s -> closeQuietly(s)));
    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44)).isEmpty();
  }

  @Test
  void aSnapshotWaitsForHistoryUpToTheHead() throws Exception {
    open(4);
    holdWriterThreads();
    save(header(5, 0), accountLog(1, 2));

    // a write of block 5 is in flight: a read at 4 would miss its row
    assertThat(coverage.awaitSnapshot(db, 4, 5, SHORT)).isEmpty();
    // a read at 5 needs nothing above it
    assertThat(coverage.awaitSnapshot(db, 5, 5, SHORT))
        .isPresent()
        .get()
        .satisfies(s -> closeQuietly(s));

    final CompletableFuture<Optional<SnappedKeyValueStorage>> waiting =
        CompletableFuture.supplyAsync(() -> coverage.awaitSnapshot(db, 4, 5, TIMEOUT));
    release.countDown();
    final SnappedKeyValueStorage snapshot =
        waiting.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS).get();
    assertThat(snapshot.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(header(5, 0)))).isPresent();
    closeQuietly(snapshot);
  }

  @Test
  void blocksAboveTheHeadDontHoldUpASnapshot() {
    open(4);
    holdWriterThreads();
    save(header(5, 0), accountLog(1, 2));

    assertThat(coverage.awaitSnapshot(db, 3, 4, SHORT))
        .isPresent()
        .get()
        .satisfies(s -> closeQuietly(s));
  }

  @Test
  void anInterruptedSnapshotWaitIsEmptyAndKeepsTheInterrupt() {
    open(4);
    holdWriterThreads();
    save(header(5, 0), accountLog(1, 2));

    Thread.currentThread().interrupt();
    assertThat(coverage.awaitSnapshot(db, 4, 5, TIMEOUT)).isEmpty();
    assertThat(Thread.interrupted()).isTrue();
  }

  @Test
  void aWriteThePoolRejectsRunsOnTheImporter() {
    final ExecutorService rejecting = mock(ExecutorService.class);
    doThrow(new RejectedExecutionException("full")).when(rejecting).execute(any());
    coverage = new ArchiveHistoryCoverage(db);
    writer = new ArchiveFlatHistoryWriter(db, coverage, 9, rejecting);

    save(header(10, 0), accountLog(1, 2));

    // written before the save returns, with nothing left queued
    assertThat(db.get(ACCOUNT_INFO_STATE_ARCHIVE, accountKey(header(10, 0)))).isPresent();
    assertTimeoutPreemptively(TIMEOUT, writer::drain);
  }

  @Test
  void closeDrainsQueuedWrites() {
    open(0);
    for (int i = 1; i <= 50; i++) {
      save(header(i, 0), accountLog(i, i + 1));
    }
    writer.close();

    assertThat(db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count())
        .isEqualTo(50);
  }

  private void open(final long chainHead) {
    final AtomicInteger threadNumber = new AtomicInteger();
    final ExecutorService writers =
        new ThreadPoolExecutor(
            4,
            4,
            0L,
            TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(64),
            r -> {
              final Thread t = new Thread(r, "archive-history-" + threadNumber.incrementAndGet());
              t.setDaemon(true);
              return t;
            });
    coverage = new ArchiveHistoryCoverage(db);
    writer = new ArchiveFlatHistoryWriter(db, coverage, chainHead, writers);
  }

  // the state at this block can be rebuilt from history, and at the block before it can't
  private void assertEarliestState(final long block) {
    assertThat(writer.hasStateAt(block)).isTrue();
    assertThat(writer.hasStateAt(block - 1)).isFalse();
  }

  private void save(final BlockHeader header, final TrieLogLayer log) {
    log.setBlockHash(header.getBlockHash()).setBlockNumber(header.getNumber());
    log.freeze();
    writer.onTrieLogAdded(new TrieLogAddedEvent(log));
  }

  // history writes wait for the release; the importer and a new writer don't
  private void holdWriterThreads() {
    doAnswer(
            inv -> {
              if (isWriterThread()) {
                release.await();
              }
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();
  }

  // the next transaction a writer thread starts, its history write, fails to commit
  private AtomicBoolean failNextWrite(final Supplier<Throwable> failure) {
    final AtomicBoolean failNext = new AtomicBoolean();
    doAnswer(
            inv -> {
              if (isWriterThread() && failNext.getAndSet(false)) {
                final SegmentedKeyValueStorageTransaction tx =
                    mock(SegmentedKeyValueStorageTransaction.class);
                doThrow(failure.get()).when(tx).commit();
                return tx;
              }
              return inv.callRealMethod();
            })
        .when(db)
        .startBatchTransaction();
    return failNext;
  }

  private static boolean isWriterThread() {
    return Thread.currentThread().getName().startsWith("archive-history-");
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
    return log;
  }

  private static AccountValue account(final long nonce) {
    return new PatriciaTrieAccountValue(nonce, Wei.of(nonce), Hash.EMPTY_TRIE_HASH, Hash.EMPTY);
  }

  private byte[] accountKey(final BlockHeader header) {
    return keys.accountKey(ADDRESS.addressHash(), header.getNumber(), header.getBlockHash())
        .toArrayUnsafe();
  }

  private byte[] slotKey(final StorageSlotKey slot, final BlockHeader header) {
    return keys.storageKey(
            ADDRESS.addressHash(), slot.getSlotHash(), header.getNumber(), header.getBlockHash())
        .toArrayUnsafe();
  }

  private static BlockHeader header(final long number, final int variant) {
    return new BlockHeaderTestFixture().number(number).extraData(Bytes.of(variant)).buildHeader();
  }
}
