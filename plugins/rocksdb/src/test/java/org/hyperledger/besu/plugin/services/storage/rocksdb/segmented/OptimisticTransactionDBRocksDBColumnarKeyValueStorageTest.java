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
package org.hyperledger.besu.plugin.services.storage.rocksdb.segmented;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBMetricsFactory;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfigurationBuilder;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.FlushOptions;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.TickerType;

@ExtendWith(MockitoExtension.class)
public class OptimisticTransactionDBRocksDBColumnarKeyValueStorageTest
    extends RocksDBColumnarKeyValueStorageTest {

  @Override
  protected SegmentedKeyValueStorage createSegmentedStore() throws Exception {
    return new OptimisticRocksDBColumnarKeyValueStorage(
        new RocksDBConfigurationBuilder().databaseDir(getTempSubFolder(folder)).build(),
        Arrays.asList(TestSegment.DEFAULT, TestSegment.FOO, TestSegment.BAR),
        List.of(),
        new NoOpMetricsSystem(),
        RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
  }

  @Override
  protected SegmentedKeyValueStorage createSegmentedStore(
      final Path path,
      final List<SegmentIdentifier> segments,
      final List<SegmentIdentifier> ignorableSegments) {
    return new OptimisticRocksDBColumnarKeyValueStorage(
        new RocksDBConfigurationBuilder().databaseDir(path).build(),
        segments,
        ignorableSegments,
        new NoOpMetricsSystem(),
        RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
  }

  @Override
  protected SegmentedKeyValueStorage createSegmentedStore(
      final Path path,
      final MetricsSystem metricsSystem,
      final List<SegmentIdentifier> segments,
      final List<SegmentIdentifier> ignorableSegments) {
    return new OptimisticRocksDBColumnarKeyValueStorage(
        new RocksDBConfigurationBuilder().databaseDir(path).build(),
        segments,
        ignorableSegments,
        metricsSystem,
        RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
  }

  @Test
  public void snapshotMultigetReadsStableSnapshotState() throws Exception {
    final OptimisticRocksDBColumnarKeyValueStorage store =
        (OptimisticRocksDBColumnarKeyValueStorage) createSegmentedStore();

    final SegmentedKeyValueStorageTransaction initialTx = store.startTransaction();
    initialTx.put(TestSegment.FOO, bytesOf(1), bytesOf(10));
    initialTx.commit();

    final RocksDBColumnarKeyValueSnapshot snapshot = store.takeSnapshot();
    try {
      final SegmentedKeyValueStorageTransaction updateTx = store.startTransaction();
      updateTx.put(TestSegment.FOO, bytesOf(1), bytesOf(11));
      updateTx.put(TestSegment.FOO, bytesOf(2), bytesOf(20));
      updateTx.commit();

      final List<Optional<byte[]>> values =
          snapshot.multiget(TestSegment.FOO, List.of(bytesOf(1), bytesOf(2), bytesOf(1)));

      assertThat(values).hasSize(3);
      assertThat(values.get(0)).isPresent();
      assertThat(values.get(0).get()).isEqualTo(bytesOf(10));
      assertThat(values.get(1)).isEmpty();
      assertThat(values.get(2)).isPresent();
      assertThat(values.get(2).get()).isEqualTo(bytesOf(10));
    } finally {
      snapshot.close();
      store.close();
    }
  }

  @Test
  public void snapshotScansLeaveTheBlockCacheToReads() throws Exception {
    final OptimisticRocksDBColumnarKeyValueStorage store =
        (OptimisticRocksDBColumnarKeyValueStorage) createSegmentedStore();
    final ColumnFamilyHandle foo = store.safeColumnHandle(TestSegment.FOO);
    final SegmentedKeyValueStorageTransaction tx = store.startTransaction();
    for (int i = 0; i < 1_000; i++) {
      tx.put(TestSegment.FOO, Bytes.ofUnsignedInt(i).toArrayUnsafe(), new byte[100]);
    }
    tx.commit();
    try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
      store.getDB().flush(flush, foo);
    }

    final RocksDBColumnarKeyValueSnapshot snapshot = store.takeSnapshot();
    try {
      final long usage = blockCacheUsage(store, foo);
      try (Stream<Pair<byte[], byte[]>> scan =
          snapshot.streamFromKey(TestSegment.FOO, new byte[] {0})) {
        assertThat(scan.count()).isEqualTo(1_000);
      }
      assertThat(blockCacheUsage(store, foo)).isEqualTo(usage);

      assertThat(snapshot.get(TestSegment.FOO, Bytes.ofUnsignedInt(999).toArrayUnsafe()))
          .isPresent();
      assertThat(blockCacheUsage(store, foo)).isGreaterThan(usage);
    } finally {
      snapshot.close();
      store.close();
    }
  }

  private static long blockCacheUsage(
      final OptimisticRocksDBColumnarKeyValueStorage store, final ColumnFamilyHandle segment)
      throws RocksDBException {
    return Long.parseLong(store.getDB().getProperty(segment, "rocksdb.block-cache-usage"));
  }

  @Test
  public void batchTransactionCommitsWithoutCheckingConflicts() throws Exception {
    final SegmentedKeyValueStorage store = createSegmentedStore();
    final byte[] key = bytesFromHexString("0001");

    final SegmentedKeyValueStorageTransaction batch = store.startBatchTransaction();
    batch.put(TestSegment.FOO, key, bytesFromHexString("0FFF"));
    // the same key is written meanwhile, which fails an optimistic transaction
    final SegmentedKeyValueStorageTransaction other = store.startTransaction();
    other.put(TestSegment.FOO, key, bytesFromHexString("1337"));
    other.commit();
    batch.commit();

    assertThat(store.get(TestSegment.FOO, key)).contains(bytesFromHexString("0FFF"));
    store.close();
  }

  @Test
  public void tableCacheWarmUpWarmsOnlyTheUpperLevelFilesTheTableCacheHolds() throws Exception {
    final Path databaseDir = getTempSubFolder(folder);
    writeFilesAtTwoLevels(databaseDir);
    // RocksDB raises max open files to 20, which leaves 10 for the table cache
    final OptimisticRocksDBColumnarKeyValueStorage store = storeAt(databaseDir, 1);

    final List<LiveFileMetaData> filesToWarm =
        RocksDBColumnarKeyValueStorage.filesToWarmUp(
            store.getDB().getLiveFilesMetaData(), store.getDB().getDBOptions().maxOpenFiles());
    final long fileOpens = store.warmUpTableCache();

    assertThat(filesToWarm).hasSize(10).allMatch(file -> file.level() == 0);
    // Some of them were opened with the database; a seek would also open the files below them
    assertThat(fileOpens).isBetween(1L, 10L);
    store.close();
  }

  @Test
  public void tableCacheWarmUpWarmsAllFilesWhenTheTableCacheHoldsThem() throws Exception {
    final Path databaseDir = getTempSubFolder(folder);
    writeFilesAtTwoLevels(databaseDir);
    final OptimisticRocksDBColumnarKeyValueStorage store = storeAt(databaseDir, 1024);

    final long fileOpens = store.warmUpTableCache();

    assertThat(fileOpens).isPositive();
    assertThat(fileOpensToReadEverything(store)).isZero();
    store.close();
  }

  @Test
  public void tableCacheWarmUpWarmsNoFileWhenTheTableCacheHoldsNone() throws Exception {
    final Path databaseDir = getTempSubFolder(folder);
    writeFilesAtTwoLevels(databaseDir);
    final OptimisticRocksDBColumnarKeyValueStorage store = storeAt(databaseDir, 1024);

    final List<LiveFileMetaData> filesToWarm =
        RocksDBColumnarKeyValueStorage.filesToWarmUp(store.getDB().getLiveFilesMetaData(), 5);

    assertThat(filesToWarm).isEmpty();
    store.close();
  }

  private OptimisticRocksDBColumnarKeyValueStorage storeAt(
      final Path databaseDir, final int maxOpenFiles) {
    return new OptimisticRocksDBColumnarKeyValueStorage(
        new RocksDBConfigurationBuilder()
            .databaseDir(databaseDir)
            .maxOpenFiles(maxOpenFiles)
            .build(),
        Arrays.asList(TestSegment.values()),
        List.of(),
        new NoOpMetricsSystem(),
        RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
  }

  /**
   * Writes a file below level 0 in each segment and 3 files at level 0 above it, fewer than RocksDB
   * compacts on its own. The first of them has a newer version of the smallest key below.
   */
  private void writeFilesAtTwoLevels(final Path databaseDir) throws Exception {
    final OptimisticRocksDBColumnarKeyValueStorage store = storeAt(databaseDir, 1024);
    for (final TestSegment segment : TestSegment.values()) {
      put(store, segment, bytesOf(0), bytesOf(255));
      flush(store, segment);
      store.getDB().compactRange(store.safeColumnHandle(segment));

      for (int i = 0; i < 3; i++) {
        put(store, segment, bytesOf(10 * i));
        flush(store, segment);
      }
    }

    store.close();
  }

  private static void put(
      final OptimisticRocksDBColumnarKeyValueStorage store,
      final TestSegment segment,
      final byte[]... keys) {
    final SegmentedKeyValueStorageTransaction tx = store.startTransaction();
    for (final byte[] key : keys) {
      tx.put(segment, key, key);
    }
    tx.commit();
  }

  /** Reads every segment from start to end, which opens every live file not cached. */
  private static long fileOpensToReadEverything(
      final OptimisticRocksDBColumnarKeyValueStorage store) {
    final long fileOpensBefore = store.stats.getTickerCount(TickerType.NO_FILE_OPENS);
    for (final TestSegment segment : TestSegment.values()) {
      try (final RocksIterator iterator =
          store.getDB().newIterator(store.safeColumnHandle(segment))) {
        iterator.seekToFirst();
        while (iterator.isValid()) {
          iterator.next();
        }
      }
    }

    return store.stats.getTickerCount(TickerType.NO_FILE_OPENS) - fileOpensBefore;
  }
}
