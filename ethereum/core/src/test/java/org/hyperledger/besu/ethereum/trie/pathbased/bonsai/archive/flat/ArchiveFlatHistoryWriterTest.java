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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.common.MptStorageRootStrategy;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryCoverage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.BonsaiTrieLogFactory;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogAddedEvent;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogLayer;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogManager;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;
import org.hyperledger.besu.testutil.MockExecutorService;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.stream.LongStream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ArchiveFlatHistoryWriterTest {

  private static final Address ADDRESS = Address.fromHexString("0xaa");
  private static final Address CREATED = Address.fromHexString("0xbb");
  private static final Address DESTROYED = Address.fromHexString("0xcc");
  private static final Address UNCHANGED = Address.fromHexString("0xdd");
  private static final Address READ = Address.fromHexString("0xee");
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();
  private final SegmentedInMemoryKeyValueStorage db =
      spy(
          new SegmentedInMemoryKeyValueStorage(
              List.of(ACCOUNT_INFO_STATE_ARCHIVE, ACCOUNT_STORAGE_ARCHIVE)));
  private final TrieLogManager trieLogs = mock(TrieLogManager.class);
  private final BonsaiTrieLogFactory trieLogFactory = new BonsaiTrieLogFactory();
  // writes at once, unless a test holds its tasks
  private MockExecutorService pool;
  private ArchiveHistoryTag tags;
  private ArchiveFlatHistoryWriter writer;
  private ArchiveHistoryCoverage coverage;

  @Test
  void eachChangedValueIsStoredAsItWasBeforeTheBlock() {
    open(9);
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(1), account(2));
    log.addAccountChange(CREATED, null, account(1));
    log.addAccountChange(DESTROYED, account(3), null);
    log.addAccountChange(UNCHANGED, account(4), account(4));
    // as a live trie log holds an account the block only read: two copies that aren't equal
    final BonsaiAccount read = liveAccount();
    log.addAccountChange(READ, read, new BonsaiAccount(read));
    log.addStorageChange(ADDRESS, slot(1), UInt256.valueOf(5), UInt256.valueOf(6));
    log.addStorageChange(ADDRESS, slot(2), null, UInt256.valueOf(6));
    log.addStorageChange(ADDRESS, slot(3), UInt256.valueOf(7), null);
    log.addStorageChange(ADDRESS, slot(4), UInt256.valueOf(8), UInt256.valueOf(8));
    // set and cleared within the block
    log.addStorageChange(ADDRESS, slot(5), null, UInt256.ZERO);
    final BlockHeader block = header(10, 0);

    save(block, log);

    // the flat DB's encodings, empty for an absent value, and no row for an unchanged one
    assertThat(accountRow(ADDRESS, block)).contains(RLP.encode(account(1)::writeTo));
    assertThat(accountRow(CREATED, block)).contains(Bytes.EMPTY);
    assertThat(accountRow(DESTROYED, block)).contains(RLP.encode(account(3)::writeTo));
    assertThat(accountRow(UNCHANGED, block)).isEmpty();
    assertThat(accountRow(READ, block)).isEmpty();
    assertThat(slotRow(1, block)).contains(Bytes.of(5));
    assertThat(slotRow(2, block)).contains(Bytes.EMPTY);
    assertThat(slotRow(3, block)).contains(Bytes.of(7));
    assertThat(slotRow(4, block)).isEmpty();
    assertThat(slotRow(5, block)).isEmpty();
  }

  @Test
  void blocksCutOffByACrashAreWrittenOnTheNextStartUnderTheirOwnTags() {
    open(4);
    saveBlocks(5, 6);
    // the node stops with these blocks' state committed and their history not written
    pool.setAutoRun(false);
    saveBlocks(7, 8);
    save(header(8, 1), accountLog(8));

    open(8);

    assertWritten(header(7, 0), header(8, 0), header(8, 1));
    assertEarliestState(4);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedWriteHoldsReadsUntilTheNextStartWritesIt(final boolean error) {
    // on the importer, where an exception would fail the block's import
    open(4, rejectingPool());
    saveBlocks(5, 5);

    final Throwable failure =
        error ? new AssertionError("simulated") : new StorageException("disk");
    failNextHistoryWrite(failure);
    // only an Error leaves the writer
    assertThat(catchThrowable(() -> saveBlocks(6, 6))).isSameAs(error ? failure : null);
    saveBlocks(7, 7);
    assertEarliestState(6);

    open(7);

    assertWritten(header(6, 0));
    assertEarliestState(4);
  }

  @Test
  void aPendingBlockIsKeptWhileItsLookupFailsAndGivenUpOnceItsTrieLogIsGone() {
    open(4);
    // a block left pending, whose trie log was since pruned
    assertThat(coverage.startWrite(5, header(5, 0).getBlockHash())).isTrue();

    when(trieLogs.getTrieLogLayer(any())).thenThrow(new IllegalStateException("lookup failed"));
    assertThatCode(() -> open(5)).doesNotThrowAnyException();
    assertThat(coverage.pendingBlocks()).hasSize(1);
    assertThat(coverage.hasStateAt(4, 5)).isFalse();

    doReturn(Optional.empty()).when(trieLogs).getTrieLogLayer(any());
    open(5);

    assertThat(coverage.pendingBlocks()).isEmpty();
    assertEarliestState(5);
  }

  // the next block, and a fork block at the head
  @ParameterizedTest
  @CsvSource({"6, 0", "5, 1"})
  void aBlockCutOffBeforeItsTrieLogWasSavedLosesNoHistory(final long number, final int variant) {
    final BlockHeader block = header(number, variant);
    open(4);
    saveBlocks(5, 5);
    // the writer hears of a block before its trie log commits, and the node stops in between
    assertThat(coverage.startWrite(number, block.getBlockHash())).isTrue();

    open(5);

    assertThat(coverage.pendingBlocks()).isEmpty();
    assertEarliestState(4);

    // the block is imported again
    save(block, accountLog(number));

    assertWritten(block);
    assertEarliestState(4);
  }

  @Test
  void aRawTrieLogSaveIsWrittenFromItsSavedTrieLog() {
    open(4);
    final BlockHeader block = header(5, 0);
    final TrieLogLayer log = accountLog(5);
    log.addStorageChange(ADDRESS, slot(1), UInt256.valueOf(5), UInt256.valueOf(6));
    store(block, log);

    // a raw save reports a layer with only its block set, after its bytes are saved
    writer.onTrieLogAdded(
        new TrieLogAddedEvent(
            new TrieLogLayer()
                .setBlockHash(block.getBlockHash())
                .setBlockNumber(block.getNumber())));

    assertThat(accountRow(ADDRESS, block)).contains(RLP.encode(account(5)::writeTo));
    assertThat(slotRow(1, block)).contains(Bytes.of(5));
    assertEarliestState(4);
  }

  @Test
  void aQueuedWriteKeepsItsChangesAfterTheImportClearsThem() {
    open(4);
    pool.setAutoRun(false);
    final BlockHeader block = header(5, 0);
    // a plugin's trie log can share the accumulator's maps, which are cleared as the import ends
    final Map<Address, TrieLog.LogTuple<AccountValue>> accounts = new HashMap<>();
    accounts.put(ADDRESS, new BonsaiValue<>(account(5), account(6)));
    final Map<Address, Map<StorageSlotKey, TrieLog.LogTuple<UInt256>>> storage = new HashMap<>();
    storage.put(
        ADDRESS, Map.of(slot(1), new BonsaiValue<>(UInt256.valueOf(5), UInt256.valueOf(6))));
    final TrieLog log = mock(TrieLog.class);
    when(log.getBlockHash()).thenReturn(block.getBlockHash());
    when(log.getBlockNumber()).thenReturn(Optional.of(block.getNumber()));
    doReturn(accounts).when(log).getAccountChanges();
    doReturn(storage).when(log).getStorageChanges();

    writer.onTrieLogAdded(new TrieLogAddedEvent(log));
    accounts.clear();
    storage.clear();
    pool.runPendingFutures();

    assertThat(accountRow(ADDRESS, block)).contains(RLP.encode(account(5)::writeTo));
    assertThat(slotRow(1, block)).contains(Bytes.of(5));
    assertEarliestState(4);
  }

  @Test
  void aTrieLogWithoutABlockNumberIsAGapToTheNextBlock() {
    open(4);
    saveBlocks(5, 6);

    final TrieLogLayer unnumbered = accountLog(7).setBlockHash(header(7, 0).getBlockHash());
    unnumbered.freeze();
    writer.onTrieLogAdded(new TrieLogAddedEvent(unnumbered));
    saveBlocks(8, 8);

    assertEarliestState(7);
    assertThat(accountRows()).isEqualTo(3);
  }

  @Test
  void writesQueuedAtCloseAreAllWrittenByTheNextStart() {
    // real threads, so writes overlap each other and the close
    open(0, Executors.newFixedThreadPool(4));
    saveBlocks(1, 50);
    writer.close();

    open(50);

    assertThat(accountRows()).isEqualTo(50);
    assertEarliestState(0);
  }

  @Test
  void aSaveAfterCloseIsNotWritten() {
    open(4);
    writer.close();

    saveBlocks(5, 5);

    assertThat(accountRows()).isZero();
  }

  @Test
  void aWriteThePoolRejectsRunsOnTheImporter() {
    open(9, rejectingPool());

    saveBlocks(10, 10);

    assertWritten(header(10, 0));
    // nothing is left queued
    assertTimeoutPreemptively(TIMEOUT, writer::drain);
  }

  @Test
  void writesPastTheQueueLimitRunOnTheImporter() {
    open(0);
    pool.setAutoRun(false);
    final int limit = ArchiveFlatHistoryWriter.MAX_QUEUED;

    saveBlocks(1, limit + 5);

    // no more are queued, as Besu's bounded pools drop the oldest task when full
    assertThat(pool.getPendingFuturesCount()).isEqualTo(limit);
    assertThat(accountRows()).isEqualTo(5);

    pool.runPendingFutures();

    assertThat(accountRows()).isEqualTo(limit + 5);
    assertEarliestState(0);
  }

  // a new writer on the same storage, as after a restart
  private void open(final long chainHead) {
    pool = new MockExecutorService();
    open(chainHead, pool);
  }

  private void open(final long chainHead, final ExecutorService writers) {
    final BonsaiWorldStateKeyValueStorage storage = mock(BonsaiWorldStateKeyValueStorage.class);
    when(storage.getComposedWorldStateStorage()).thenReturn(db);
    tags = ArchiveHistoryTag.load(db);
    writer = new ArchiveFlatHistoryWriter(storage, tags, chain(chainHead), trieLogs, writers);
    coverage = writer.coverage();
  }

  private ExecutorService rejectingPool() {
    final ExecutorService rejecting = mock(ExecutorService.class);
    doThrow(new RejectedExecutionException("full")).when(rejecting).execute(any());
    return rejecting;
  }

  // the canonical blocks are those of variant 0
  private Blockchain chain(final long head) {
    final Blockchain blockchain = mock(Blockchain.class);
    when(blockchain.getChainHeadBlockNumber()).thenReturn(head);
    LongStream.rangeClosed(0, head)
        .mapToObj(number -> header(number, 0).getBlockHash())
        .forEach(hash -> when(blockchain.blockIsOnCanonicalChain(hash)).thenReturn(true));
    return blockchain;
  }

  // the first batch of a save stores the coverage, and the second writes the history
  private void failNextHistoryWrite(final Throwable failure) {
    final SegmentedKeyValueStorageTransaction failing =
        mock(SegmentedKeyValueStorageTransaction.class);
    doThrow(failure).when(failing).commit();
    doCallRealMethod().doReturn(failing).doCallRealMethod().when(db).startBatchTransaction();
  }

  // the state at this block can be rebuilt from history, and at the block before it can't
  private void assertEarliestState(final long block) {
    assertThat(coverage.hasStateAt(block, block)).isTrue();
    assertThat(coverage.hasStateAt(block - 1, block)).isFalse();
  }

  private void assertWritten(final BlockHeader... blocks) {
    for (final BlockHeader block : blocks) {
      assertThat(accountRow(ADDRESS, block)).as("block %s", block.getNumber()).isPresent();
    }
  }

  private void saveBlocks(final long from, final long to) {
    for (long n = from; n <= to; n++) {
      save(header(n, 0), accountLog(n));
    }
  }

  private void save(final BlockHeader header, final TrieLogLayer log) {
    store(header, log);
    writer.onTrieLogAdded(new TrieLogAddedEvent(log));
  }

  // a saved trie log the writer isn't told of, read back without its block number and slot keys
  private void store(final BlockHeader header, final TrieLogLayer log) {
    log.setBlockHash(header.getBlockHash()).setBlockNumber(header.getNumber());
    log.freeze();
    final TrieLogLayer saved = trieLogFactory.deserialize(trieLogFactory.serialize(log));
    when(trieLogs.getTrieLogLayer(header.getBlockHash())).thenReturn(Optional.of(saved));
  }

  // moves the account's nonce up by one
  private static TrieLogLayer accountLog(final long nonce) {
    final TrieLogLayer log = new TrieLogLayer();
    log.addAccountChange(ADDRESS, account(nonce), account(nonce + 1));
    return log;
  }

  private static AccountValue account(final long nonce) {
    return new PatriciaTrieAccountValue(nonce, Wei.of(nonce), Hash.EMPTY_TRIE_HASH, Hash.EMPTY);
  }

  private static BonsaiAccount liveAccount() {
    return new BonsaiAccount(
        null,
        READ,
        READ.addressHash(),
        1,
        Wei.ONE,
        new MptStorageRootStrategy(Hash.EMPTY_TRIE_HASH),
        Hash.EMPTY,
        true,
        new BonsaiCodeCache());
  }

  private static StorageSlotKey slot(final int n) {
    return new StorageSlotKey(UInt256.valueOf(n));
  }

  private static BlockHeader header(final long number, final int variant) {
    return new BlockHeaderTestFixture().number(number).extraData(Bytes.of(variant)).buildHeader();
  }

  private long accountRows() {
    return db.streamKeys(ACCOUNT_INFO_STATE_ARCHIVE).filter(k -> k.length == 44).count();
  }

  private Optional<Bytes> accountRow(final Address address, final BlockHeader block) {
    final Bytes key =
        keys.accountKey(address.addressHash(), block.getNumber(), tags.of(block.getBlockHash()));
    return db.get(ACCOUNT_INFO_STATE_ARCHIVE, key.toArrayUnsafe()).map(Bytes::wrap);
  }

  private Optional<Bytes> slotRow(final int slot, final BlockHeader block) {
    final Bytes key =
        keys.storageKey(
            ADDRESS.addressHash(),
            slot(slot).getSlotHash(),
            block.getNumber(),
            tags.of(block.getBlockHash()));
    return db.get(ACCOUNT_STORAGE_ARCHIVE, key.toArrayUnsafe()).map(Bytes::wrap);
  }
}
