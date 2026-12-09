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
package org.hyperledger.besu.plugin.services.storage.rocksdb.segmented;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.Env;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksMemEnv;
import org.rocksdb.RocksObject;
import org.rocksdb.Transaction;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * Times writing a block's worth of state to an {@code OptimisticTransactionDB}, as Bonsai opens
 * RocksDB: puts of hash-like keys in no particular order, then one commit, into a memtable that
 * already holds recent writes.
 *
 * <p>Three ways to write them are compared:
 *
 * <ul>
 *   <li>{@code TRACKED}: an optimistic transaction, as {@code RocksDBTransaction} writes. Each put
 *       is indexed in a write batch with index and has its key tracked, and the commit looks every
 *       key up in the memtables again to check it for conflicts.
 *   <li>{@code UNTRACKED}: an optimistic transaction written with {@code putUntracked}, which keeps
 *       the index but skips the tracking and the conflict check.
 *   <li>{@code WRITE_BATCH}: a plain write batch, as {@code RocksDBWriteBatchTransaction} writes,
 *       with neither.
 * </ul>
 *
 * <p>With {@code sorted}, the writes are sorted by key before they are put, and {@link
 * #putAndCommit} counts the sort: the memtable inserts a key close to the one it inserted before
 * more cheaply. {@link #commitOnly} puts the writes before it is timed and times the commit alone.
 * {@link #sortOnly} times the sort alone.
 *
 * <p>The database lives in memory, through {@link RocksMemEnv}, so the write-ahead log, flushes and
 * compactions cost no disk. It keeps taking writes for the whole run, so its memtables fill, switch
 * and flush as on a node, though much more often. The writes cycle over a fixed pool of keys, which
 * compactions keep the database to the size of.
 */
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class RocksDBCommitBenchmark {

  /** How the writes are committed. */
  public enum WriteMode {
    /** An optimistic transaction that tracks its keys and checks them for conflicts. */
    TRACKED,
    /** An optimistic transaction whose writes are not tracked. */
    UNTRACKED,
    /** A plain write batch. */
    WRITE_BATCH
  }

  private static final int KEY_SIZE = 33;
  private static final int MIN_VALUE_SIZE = 100;
  private static final int MAX_VALUE_SIZE = 500;
  private static final int VALUE_POOL_SIZE = 4096;
  private static final Comparator<byte[][]> BY_KEY = (a, b) -> Arrays.compareUnsigned(a[0], b[0]);

  /** The database, its memtable filled with one write of every key of the pool. */
  @State(Scope.Benchmark)
  public static class Database {

    @Param({"TRACKED", "UNTRACKED", "WRITE_BATCH"})
    public WriteMode mode;

    @Param({"false", "true"})
    public boolean sorted;

    @Param({"20000"})
    public int writesPerCommit;

    // about 70 MB at an average of 300 bytes a value: a full 64 MB memtable
    @Param({"200000"})
    public int keyPoolSize;

    private Env env;
    private DBOptions dbOptions;
    private ColumnFamilyOptions columnFamilyOptions;
    private final List<ColumnFamilyHandle> handles = new ArrayList<>();
    private OptimisticTransactionDB db;
    private ColumnFamilyHandle handle;
    private WriteOptions writeOptions;
    private byte[][] keys;
    private byte[][] values;
    private int nextKey;

    @Setup(Level.Trial)
    public void setUp() throws RocksDBException {
      RocksDB.loadLibrary();
      env = new RocksMemEnv(Env.getDefault());
      dbOptions =
          new DBOptions().setEnv(env).setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
      // the options of Bonsai's column families that bear on writes are RocksDB's defaults
      columnFamilyOptions =
          new ColumnFamilyOptions()
              .setCompressionType(CompressionType.LZ4_COMPRESSION)
              .setLevelCompactionDynamicLevelBytes(true);
      db =
          OptimisticTransactionDB.open(
              dbOptions,
              "/rocksdb-commit-benchmark",
              List.of(
                  new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions),
                  new ColumnFamilyDescriptor(
                      "TRIE_BRANCH_STORAGE".getBytes(StandardCharsets.UTF_8), columnFamilyOptions)),
              handles);
      handle = handles.get(1);
      writeOptions = new WriteOptions().setIgnoreMissingColumnFamilies(true);

      final Random random = new Random(42);
      values = new byte[VALUE_POOL_SIZE][];
      for (int i = 0; i < VALUE_POOL_SIZE; i++) {
        values[i] = new byte[MIN_VALUE_SIZE + random.nextInt(MAX_VALUE_SIZE - MIN_VALUE_SIZE + 1)];
        random.nextBytes(values[i]);
      }
      keys = new byte[keyPoolSize][];
      for (int i = 0; i < keyPoolSize; i++) {
        keys[i] = key(i);
      }
      for (int i = 0; i < keyPoolSize / writesPerCommit; i++) {
        commit(put(nextWrites(), WriteMode.WRITE_BATCH));
      }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
      writeOptions.close();
      handles.forEach(ColumnFamilyHandle::close);
      db.close();
      columnFamilyOptions.close();
      dbOptions.close();
      env.close();
    }

    /** Returns the next commit's writes, as {key, value} pairs, cycling over the key pool. */
    byte[][][] nextWrites() {
      final byte[][][] writes = new byte[writesPerCommit][][];
      for (int i = 0; i < writesPerCommit; i++) {
        final int n = nextKey;
        nextKey = (nextKey + 1) % keyPoolSize;
        writes[i] = new byte[][] {keys[n], values[n % VALUE_POOL_SIZE]};
      }
      return writes;
    }

    /** Sorts the writes if asked, and puts them in a new transaction or batch. */
    RocksObject put(final byte[][][] writes) throws RocksDBException {
      if (sorted) {
        Arrays.sort(writes, BY_KEY);
      }
      return put(writes, mode);
    }

    private RocksObject put(final byte[][][] writes, final WriteMode writeMode)
        throws RocksDBException {
      switch (writeMode) {
        case TRACKED -> {
          final Transaction tx = db.beginTransaction(writeOptions);
          for (final byte[][] write : writes) {
            tx.put(handle, write[0], write[1]);
          }
          return tx;
        }
        case UNTRACKED -> {
          final Transaction tx = db.beginTransaction(writeOptions);
          for (final byte[][] write : writes) {
            tx.putUntracked(handle, write[0], write[1]);
          }
          return tx;
        }
        default -> {
          final WriteBatch batch = new WriteBatch();
          for (final byte[][] write : writes) {
            batch.put(handle, write[0], write[1]);
          }
          return batch;
        }
      }
    }

    void commit(final RocksObject writes) throws RocksDBException {
      try {
        if (writes instanceof Transaction tx) {
          tx.commit();
        } else {
          db.write(writeOptions, (WriteBatch) writes);
        }
      } finally {
        writes.close();
      }
    }
  }

  /** The writes of the next {@link #putAndCommit}. */
  @State(Scope.Thread)
  public static class Writes {
    byte[][][] writes;

    @Setup(Level.Invocation)
    public void next(final Database database) {
      writes = database.nextWrites();
    }
  }

  /** The writes of the next {@link #commitOnly}, already put. */
  @State(Scope.Thread)
  public static class PutWrites {
    RocksObject writes;

    @Setup(Level.Invocation)
    public void put(final Database database) throws RocksDBException {
      writes = database.put(database.nextWrites());
    }
  }

  /** Sorts the writes if asked, puts them and commits them. */
  @Benchmark
  public void putAndCommit(final Database database, final Writes writes) throws RocksDBException {
    database.commit(database.put(writes.writes));
  }

  /** Commits writes put before it is timed. */
  @Benchmark
  public void commitOnly(final Database database, final PutWrites putWrites)
      throws RocksDBException {
    database.commit(putWrites.writes);
  }

  /** Sorts the writes, without writing them. */
  @Benchmark
  public byte[][][] sortOnly(final Writes writes) {
    Arrays.sort(writes.writes, BY_KEY);
    return writes.writes;
  }

  // spreads the keys over the key space like hashes, keeping n in the low bytes so keys are unique
  private static byte[] key(final long n) {
    final byte[] key = new byte[KEY_SIZE];
    final long spread = n * 0x9E3779B97F4A7C15L;
    for (int i = 0; i < Long.BYTES; i++) {
      key[i] = (byte) (spread >>> (8 * i));
      key[KEY_SIZE - 1 - i] = (byte) (n >>> (8 * i));
    }
    return key;
  }
}
