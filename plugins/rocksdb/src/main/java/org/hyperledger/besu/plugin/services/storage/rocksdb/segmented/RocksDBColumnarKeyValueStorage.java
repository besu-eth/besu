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

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toUnmodifiableSet;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.BLOCKCHAIN;

import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.metrics.OperationTimer;
import org.hyperledger.besu.plugin.services.storage.SegmentBulkLoad;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SortedWriter;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBMetrics;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBMetricsFactory;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBWriteBatchTransaction;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDbIterator;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDbSegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDbUtil;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfiguration;
import org.hyperledger.besu.services.kvstore.SegmentedKeyValueStorageTransactionValidatorDecorator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Splitter;
import com.google.common.collect.Streams;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;
import org.jspecify.annotations.Nullable;
import org.rocksdb.AbstractRocksIterator;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompressionType;
import org.rocksdb.ConfigOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.Env;
import org.rocksdb.FlushOptions;
import org.rocksdb.IngestExternalFileOptions;
import org.rocksdb.LRUCache;
import org.rocksdb.LiveFileMetaData;
import org.rocksdb.MutableColumnFamilyOptions;
import org.rocksdb.Options;
import org.rocksdb.OptionsUtil;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Statistics;
import org.rocksdb.Status;
import org.rocksdb.TickerType;
import org.rocksdb.TransactionDBOptions;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The RocksDb columnar key value storage. */
public abstract class RocksDBColumnarKeyValueStorage implements SegmentedKeyValueStorage {

  private static final Logger LOG = LoggerFactory.getLogger(RocksDBColumnarKeyValueStorage.class);
  private static final int ROCKSDB_FORMAT_VERSION = 5;
  private static final long ROCKSDB_BLOCK_SIZE = 32768;

  // experiment: the block size of the flat state column families, whose point reads pull a whole
  // block for one entry; applies to the SSTs written from then on (see compactSegments)
  private static final long EXP_BLOCK_SIZE = Long.getLong("besu.rocksdb.exp.blockSize", 0L);
  private static final List<String> EXP_BLOCK_SIZE_SEGMENTS =
      Splitter.on(',')
          .omitEmptyStrings()
          .trimResults()
          .splitToList(
              System.getProperty(
                  "besu.rocksdb.exp.blockSizeSegments",
                  "ACCOUNT_INFO_STATE,ACCOUNT_STORAGE_STORAGE"));
  // experiment: compact these column families at startup, which rewrites them with the options in
  // place
  private static final String EXP_COMPACT_SEGMENTS =
      System.getProperty("besu.rocksdb.exp.compactSegments", "");
  private static final int EXP_COMPACT_THREADS =
      Integer.getInteger("besu.rocksdb.exp.compactThreads", 8);

  /** RocksDb blockcache size when using the high spec option */
  protected static final long ROCKSDB_BLOCKCACHE_SIZE_HIGH_SPEC =
      RocksDBCLIOptions.HIGH_SPEC_CACHE_CAPACITY;

  /** Max total size of all WAL file, after which a flush is triggered */
  protected static final long WAL_MAX_TOTAL_SIZE = 1_073_741_824L;

  /** RocksDb number of log files to keep on disk */
  private static final long NUMBER_OF_LOG_FILES_TO_KEEP = 7;

  /** RocksDb Time to roll a log file (1 day = 3600 * 24 seconds) */
  private static final long TIME_TO_ROLL_LOG_FILE = 86_400L;

  /** Number of threads used to parallelize the table cache warm-up */
  private static final int TABLE_CACHE_WARMUP_THREAD_COUNT = 8;

  /** Files RocksDB keeps out of the table cache, which holds max open files minus these */
  private static final int NON_TABLE_CACHE_FILES = 10;

  /** Values from this size on go to blob files, in the column families that use them */
  static final long MIN_BLOB_SIZE = 100;

  private static final String IMMUTABLE_MEMTABLES_PROPERTY = "rocksdb.num-immutable-mem-table";
  private static final String DELAYED_WRITE_RATE_PROPERTY = "rocksdb.actual-delayed-write-rate";
  private static final String WRITE_STOPPED_PROPERTY = "rocksdb.is-write-stopped";

  static {
    RocksDbUtil.loadNativeLibrary();
  }

  /** atomic boolean to track if the storage is closed */
  protected final AtomicBoolean closed = new AtomicBoolean(false);

  // held by the work on the column families beside their reads and writes, which clear() and
  // close() wait for: RocksJava does not check its handles, so a dropped or closed one would crash
  // the JVM
  final ReentrantLock columnFamilyWork = new ReentrantLock();

  final RocksDBLevel0Drain level0Drain = new RocksDBLevel0Drain(this);

  final RocksDBSmallFileMerge smallFileMerge = new RocksDBSmallFileMerge(this);

  // the segments whose bulk load, or the merge after it, was interrupted when the database closed
  private final Set<SegmentIdentifier> interruptedBulkLoads;

  // the segments in a bulk load that has not ended for them, changed under columnFamilyWork; the
  // merges of small files read it without
  final Set<SegmentIdentifier> segmentsInBulkLoad = ConcurrentHashMap.newKeySet();

  // an interrupted bulk load opens its column family with other options
  private final Map<SegmentIdentifier, ColumnFamilyOptions> configuredColumnFamilyOptions =
      new HashMap<>();

  // the database options a merge of level 0 changes, as configured
  final long configuredCompactionReadahead;
  final int configuredBackgroundJobs;

  private final WriteOptions tryDeleteOptions =
      new WriteOptions().setNoSlowdown(true).setIgnoreMissingColumnFamilies(true);
  private final ReadOptions readOptions = new ReadOptions().setVerifyChecksums(false);
  private final MetricsSystem metricsSystem;
  private final RocksDBMetricsFactory rocksDBMetricsFactory;

  /** RocksDB DB configuration */
  protected final RocksDBConfiguration configuration;

  /** RocksDB DB options */
  protected final DBOptions options;

  /** RocksDb transactionDB options */
  protected TransactionDBOptions txOptions;

  private final List<LRUCache> blockCaches = new ArrayList<>();
  private final List<ColumnFamilyOptions> columnFamilyOptionsList = new ArrayList<>();

  /** RocksDb statistics */
  protected final Statistics stats = new Statistics();

  /** RocksDB metrics */
  protected @Nullable RocksDBMetrics metrics;

  /** Map of the columns handles by name */
  protected @Nullable Map<SegmentIdentifier, RocksDbSegmentIdentifier>
      columnHandlesBySegmentIdentifier;

  /** Column descriptors */
  protected List<ColumnFamilyDescriptor> columnDescriptors;

  /** Column handles */
  protected List<ColumnFamilyHandle> columnHandles;

  /** Trimmed segments */
  protected List<SegmentIdentifier> trimmedSegments;

  /**
   * Instantiates a new Rocks db columnar key value storage.
   *
   * @param configuration the configuration
   * @param defaultSegments the segments
   * @param ignorableSegments the ignorable segments
   * @param metricsSystem the metrics system
   * @param rocksDBMetricsFactory the rocks db metrics factory
   * @throws StorageException the storage exception
   */
  public RocksDBColumnarKeyValueStorage(
      final RocksDBConfiguration configuration,
      final List<SegmentIdentifier> defaultSegments,
      final List<SegmentIdentifier> ignorableSegments,
      final MetricsSystem metricsSystem,
      final RocksDBMetricsFactory rocksDBMetricsFactory)
      throws StorageException {

    this.configuration = configuration;
    this.metricsSystem = metricsSystem;
    this.rocksDBMetricsFactory = rocksDBMetricsFactory;

    try {
      trimmedSegments = new ArrayList<>(defaultSegments);
      final List<byte[]> existingColumnFamilies =
          RocksDB.listColumnFamilies(new Options(), configuration.getDatabaseDir().toString());
      // Only ignore if not existed currently
      ignorableSegments.stream()
          .filter(
              ignorableSegment ->
                  existingColumnFamilies.stream()
                      .noneMatch(existed -> Arrays.equals(existed, ignorableSegment.getId())))
          .forEach(trimmedSegments::remove);
      interruptedBulkLoads =
          RocksDBLevel0Drain.interruptedBulkLoads(configuration.getDatabaseDir(), trimmedSegments);
      columnDescriptors =
          trimmedSegments.stream()
              .map(segment -> createColumnDescriptor(segment, configuration))
              .collect(Collectors.toList());

      options = createGlobalOptions(configuration, stats);
      configuredCompactionReadahead = options.compactionReadaheadSize();
      configuredBackgroundJobs = options.maxBackgroundJobs();
      if (!interruptedBulkLoads.isEmpty()) {
        // the database starts merging level 0 down as soon as it is open
        RocksDBLevel0Drain.useDrainOptions(options);
      }

      txOptions = new TransactionDBOptions();
      columnHandles = new ArrayList<>(columnDescriptors.size());
    } catch (RocksDBException e) {
      throw parseRocksDBException(e, defaultSegments, ignorableSegments);
    }
  }

  /**
   * Create a Column Family Descriptor for a given segment It defines basically the different
   * options to apply to the corresponding Column Family
   *
   * @param segment the segment identifier
   * @param configuration RocksDB configuration
   * @return a column family descriptor
   */
  private ColumnFamilyDescriptor createColumnDescriptor(
      final SegmentIdentifier segment, final RocksDBConfiguration configuration) {
    boolean dynamicLevelBytes = true;
    try {
      final ConfigOptions configOptions = new ConfigOptions();
      final DBOptions dbOptions = new DBOptions();
      final List<ColumnFamilyDescriptor> cfDescriptors = new ArrayList<>();

      try {
        String latestOptionsFileName =
            OptionsUtil.getLatestOptionsFileName(
                configuration.getDatabaseDir().toString(), Env.getDefault());
        LOG.trace("Latest OPTIONS file detected: {}", latestOptionsFileName);

        String optionsFilePath =
            configuration.getDatabaseDir().toString() + "/" + latestOptionsFileName;
        OptionsUtil.loadOptionsFromFile(configOptions, optionsFilePath, dbOptions, cfDescriptors);

        LOG.trace("RocksDB options loaded successfully from: {}", optionsFilePath);

        if (!cfDescriptors.isEmpty()) {
          for (ColumnFamilyDescriptor descriptor : cfDescriptors) {
            if (Arrays.equals(descriptor.getName(), segment.getId())) {
              dynamicLevelBytes = descriptor.getOptions().levelCompactionDynamicLevelBytes();
              LOG.trace("dynamicLevelBytes is set to an existing value : {}", dynamicLevelBytes);
              break;
            }
          }
        }
      } finally {
        cfDescriptors.forEach(d -> d.getOptions().close());
        dbOptions.close();
        configOptions.close();
      }
    } catch (RocksDBException ex) {
      // Options file is not found in the database
    }
    BlockBasedTableConfig basedTableConfig = createBlockBasedTableConfig(segment, configuration);

    final var cfOptions =
        new ColumnFamilyOptions()
            .setTtl(0)
            .setCompressionType(CompressionType.LZ4_COMPRESSION)
            // for a bulk load that switches blob files on: RocksJava cannot set it on an open
            // database
            .setBlobCompressionType(CompressionType.LZ4_COMPRESSION)
            .setTableFormatConfig(basedTableConfig)
            .setLevelCompactionDynamicLevelBytes(dynamicLevelBytes);
    columnFamilyOptionsList.add(cfOptions);
    if (segment.containsStaticData()) {
      configureBlobDBForSegment(segment, configuration, cfOptions);
    }
    configuredColumnFamilyOptions.put(segment, cfOptions);
    if (interruptedBulkLoads.contains(segment)) {
      // RocksDB saves the options it opens with, so a start that fails before the merge still finds
      // the load interrupted, and the files in level 0 stop no write meanwhile
      final ColumnFamilyOptions lifted = RocksDBLevel0Drain.withLimitsLifted(cfOptions);
      columnFamilyOptionsList.add(lifted);
      return new ColumnFamilyDescriptor(segment.getId(), lifted);
    }

    return new ColumnFamilyDescriptor(segment.getId(), cfOptions);
  }

  private static void configureBlobDBForSegment(
      final SegmentIdentifier segment,
      final RocksDBConfiguration configuration,
      final ColumnFamilyOptions options) {
    options
        .setEnableBlobFiles(true)
        .setEnableBlobGarbageCollection(
            isStaticDataGarbageCollectionEnabled(segment, configuration))
        .setMinBlobSize(MIN_BLOB_SIZE)
        .setBlobCompressionType(CompressionType.LZ4_COMPRESSION);
    if (configuration.getBlobGarbageCollectionAgeCutoff().isPresent()) {
      // fraction of file age to be considered eligible for GC;
      // 0.25 = oldest 25% of files eligible;
      // 1 = all files eligible
      options.setBlobGarbageCollectionAgeCutoff(
          configuration.getBlobGarbageCollectionAgeCutoff().get());
    }
    if (configuration.getBlobGarbageCollectionForceThreshold().isPresent()) {
      // fraction of garbage in eligible blob files to trigger GC;
      // 1 = trigger when eligible file contains 100% garbage;
      // 0 = trigger for all eligible files;
      options.setBlobGarbageCollectionForceThreshold(
          configuration.getBlobGarbageCollectionForceThreshold().get());
    }
  }

  private static boolean isStaticDataGarbageCollectionEnabled(
      final SegmentIdentifier segment, final RocksDBConfiguration configuration) {
    if (BLOCKCHAIN.getName().equals(segment.getName())
        && configuration.isBlockchainGarbageCollectionEnabled()) {
      return true;
    } else {
      return segment.isStaticDataGarbageCollectionEnabled();
    }
  }

  /***
   * Create a Block Base Table configuration for each segment, depending on the configuration in place
   * and the segment itself
   *
   * @param segment The segment related to the column family
   * @param config RocksDB configuration
   * @return Block Base Table configuration
   */
  private BlockBasedTableConfig createBlockBasedTableConfig(
      final SegmentIdentifier segment, final RocksDBConfiguration config) {
    final LRUCache cache =
        new LRUCache(
            config.isHighSpec() && segment.isEligibleToHighSpecFlag()
                ? ROCKSDB_BLOCKCACHE_SIZE_HIGH_SPEC
                : config.getCacheCapacity());
    blockCaches.add(cache);
    return new BlockBasedTableConfig()
        .setFormatVersion(ROCKSDB_FORMAT_VERSION)
        .setBlockCache(cache)
        .setFilterPolicy(new BloomFilter(10, false))
        .setCacheIndexAndFilterBlocks(segment.isCacheIndexAndFilterBlocks())
        .setBlockSize(blockSizeFor(segment));
  }

  private static long blockSizeFor(final SegmentIdentifier segment) {
    return EXP_BLOCK_SIZE > 0 && EXP_BLOCK_SIZE_SEGMENTS.contains(segment.getName())
        ? EXP_BLOCK_SIZE
        : ROCKSDB_BLOCK_SIZE;
  }

  /***
   * Set Global options (DBOptions)
   *
   * @param configuration RocksDB configuration
   * @param stats The statistics object
   */
  private static DBOptions createGlobalOptions(
      final RocksDBConfiguration configuration, final Statistics stats) {
    final DBOptions options = new DBOptions();
    return options
        .setCreateIfMissing(true)
        .setMaxOpenFiles(configuration.getMaxOpenFiles())
        .setStatistics(stats)
        // Disable RocksDB's periodic DumpStats() to LOG (default is often 600s). Besu already
        // exposes Statistics via Prometheus; the native dump path has been a source of JNI SIGSEGVs
        // on some versions/platforms under load.
        .setStatsDumpPeriodSec(0)
        .setCreateMissingColumnFamilies(true)
        .setLogFileTimeToRoll(TIME_TO_ROLL_LOG_FILE)
        .setKeepLogFileNum(NUMBER_OF_LOG_FILES_TO_KEEP)
        .setEnv(Env.getDefault().setBackgroundThreads(configuration.getBackgroundThreadCount()))
        .setMaxTotalWalSize(WAL_MAX_TOTAL_SIZE)
        // RocksDB refuses the writes of unlogged batch transactions while it reuses log files
        .setRecycleLogFileNum(0)
        // after an unlogged write RocksDB would flush every column family on close; what such a
        // write left in memory is lost by design, and the rest is in the log
        .setAvoidFlushDuringShutdown(true);
  }

  /**
   * Parse RocksDBException and wrap in StorageException
   *
   * @param ex RocksDBException
   * @param defaultSegments segments requested to open
   * @param ignorableSegments segments which are ignorable if not present
   * @return StorageException wrapping the RocksDB Exception
   */
  protected static StorageException parseRocksDBException(
      final RocksDBException ex,
      final List<SegmentIdentifier> defaultSegments,
      final List<SegmentIdentifier> ignorableSegments) {
    String message = ex.getMessage();
    List<SegmentIdentifier> knownSegments =
        Streams.concat(defaultSegments.stream(), ignorableSegments.stream()).distinct().toList();

    // parse out unprintable segment names for a more useful exception:
    String columnExceptionMessagePrefix = "Column families not opened: ";
    if (message != null && message.contains(columnExceptionMessagePrefix)) {
      String substring = message.substring(message.indexOf(": ") + 2);

      List<String> unHandledSegments = new ArrayList<>();
      Splitter.on(", ")
          .splitToStream(substring)
          .forEach(
              part -> {
                byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
                unHandledSegments.add(
                    knownSegments.stream()
                        .filter(seg -> Arrays.equals(seg.getId(), bytes))
                        .findFirst()
                        .map(seg -> new SegmentRecord(seg.getName(), seg.getId()))
                        .orElse(new SegmentRecord(part, bytes))
                        .forDisplay());
              });

      return new StorageException(
          "RocksDBException: Unhandled column families: ["
              + unHandledSegments.stream().collect(Collectors.joining(", "))
              + "]");
    } else {
      return new StorageException(ex);
    }
  }

  void initMetrics() {
    metrics = rocksDBMetricsFactory.create(metricsSystem, configuration, getDB(), stats);
  }

  void initColumnHandles() throws RocksDBException {
    // will not include the DEFAULT columnHandle, we do not use it:
    columnHandlesBySegmentIdentifier =
        trimmedSegments.stream()
            .collect(
                Collectors.toMap(
                    segmentId -> segmentId,
                    segment -> {
                      var columnHandle =
                          columnHandles.stream()
                              .filter(
                                  ch -> {
                                    try {
                                      return Arrays.equals(ch.getName(), segment.getId());
                                    } catch (RocksDBException e) {
                                      throw new RuntimeException(e);
                                    }
                                  })
                              .findFirst()
                              .orElseThrow(
                                  () ->
                                      new RuntimeException(
                                          "Column handle not found for segment "
                                              + segment.getName()));
                      return new RocksDbSegmentIdentifier(getDB(), columnHandle);
                    }));
    try {
      RocksDBSegmentRewrite.completeInterrupted(this);
      RocksDBSortedWriter.deleteLeftovers(configuration.getDatabaseDir());
    } catch (final RuntimeException e) {
      // the constructor fails with this, which leaves nobody to release the database
      close();
      throw e;
    }
    level0Drain.resumeInterrupted(interruptedBulkLoads);
    smallFileMerge.mergeMarked();
  }

  // a new native handle, which the caller has to close
  Options segmentOptions(final SegmentIdentifier segment) {
    return new Options(options, columnFamilyOptions(segment));
  }

  // the options the column family of the segment is configured with
  ColumnFamilyOptions columnFamilyOptions(final SegmentIdentifier segment) {
    final ColumnFamilyOptions configured = configuredColumnFamilyOptions.get(segment);
    if (configured == null) {
      throw new RuntimeException("Column descriptor not found for segment " + segment.getName());
    }
    return configured;
  }

  // adds SST files to the segment, moving them in when they may be
  void ingest(final SegmentIdentifier segment, final List<String> files, final boolean move)
      throws RocksDBException {
    // RocksJava does not check its handles, so a closed database would crash the JVM
    throwIfClosed();
    try (final IngestExternalFileOptions ingest =
        new IngestExternalFileOptions().setMoveFiles(move)) {
      getDB().ingestExternalFile(safeColumnHandle(segment), files, ingest);
    }
  }

  /** Runs the configured startup warm-ups when enabled. */
  public void warmUpAtStartup() {
    compactSegmentsForExperiment();
    if (configuration.isTableCacheWarmupEnabled()) {
      warmUpTableCache();
    }
  }

  private void compactSegmentsForExperiment() {
    for (final String name : Splitter.on(',').omitEmptyStrings().split(EXP_COMPACT_SEGMENTS)) {
      final SegmentIdentifier segment =
          trimmedSegments.stream()
              .filter(s -> s.getName().equals(name))
              .findFirst()
              .orElseThrow(() -> new IllegalArgumentException("Unknown segment " + name));
      final ColumnFamilyHandle handle = safeColumnHandle(segment);
      try (org.rocksdb.CompactRangeOptions compactOptions =
          new org.rocksdb.CompactRangeOptions()
              .setBottommostLevelCompaction(
                  org.rocksdb.CompactRangeOptions.BottommostLevelCompaction.kForce)
              .setExclusiveManualCompaction(true)
              .setMaxSubcompactions(EXP_COMPACT_THREADS)) {
        final long start = System.currentTimeMillis();
        LOG.info(
            "Experiment: compacting {}, {} bytes of SSTs",
            name,
            getDB().getLongProperty(handle, "rocksdb.total-sst-files-size"));
        getDB().compactRange(handle, null, null, compactOptions);
        LOG.info(
            "Experiment: compacted {} in {} s, {} bytes of SSTs",
            name,
            (System.currentTimeMillis() - start) / 1000,
            getDB().getLongProperty(handle, "rocksdb.total-sst-files-size"));
      } catch (final RocksDBException e) {
        throw new StorageException(e);
      }
    }
  }

  /**
   * Warms the RocksDB table cache by opening the table readers of the live SST files.
   *
   * <p>When they don't all fit, only as many upper-level files as the table cache holds are warmed,
   * with a point lookup instead of a seek: a seek opens a file in every level and would evict the
   * upper levels again. When they all fit, seeks are kept, since a lookup stops at the newest
   * version of a key and never opens the files with older ones.
   *
   * <p>Best-effort: any failure is logged and never fails startup.
   *
   * @return the number of files opened during the warm-up
   */
  protected long warmUpTableCache() {
    final long fileOpensBefore = stats.getTickerCount(TickerType.NO_FILE_OPENS);
    ExecutorService pool = null;
    ReadOptions warmUpReadOptions = null;
    try {
      final long start = System.currentTimeMillis();
      final List<LiveFileMetaData> files = getDB().getLiveFilesMetaData();
      LOG.debug("Table cache warm-up starting: {} live files", files.size());

      // RocksDB raises the configured value to at least 20 and caps it at the open-file limit
      final int maxOpenFiles = getDB().getDBOptions().maxOpenFiles();
      final List<LiveFileMetaData> filesToWarm = filesToWarmUp(files, maxOpenFiles);
      final boolean allFilesFit = filesToWarm.size() == files.size();
      if (!allFilesFit) {
        LOG.info(
            "Table cache warm-up: {} live files and max open files {}, warming only the {} files of the upper levels, as many as the table cache holds",
            files.size(),
            maxOpenFiles,
            filesToWarm.size());
      }

      // A segment reset closes the handle that columnHandles still holds
      final Map<Bytes, ColumnFamilyHandle> handlesByName = new HashMap<>();
      getColumnHandlesBySegmentIdentifier()
          .forEach(
              (segment, handle) -> handlesByName.put(Bytes.wrap(segment.getId()), handle.get()));

      final AtomicInteger processed = new AtomicInteger();
      final AtomicInteger failures = new AtomicInteger();
      pool =
          Executors.newFixedThreadPool(
              TABLE_CACHE_WARMUP_THREAD_COUNT,
              runnable -> {
                final Thread thread = new Thread(runnable, "rocksdb-table-cache-warmup");
                thread.setDaemon(true);
                return thread;
              });
      warmUpReadOptions = new ReadOptions().setVerifyChecksums(false);
      final ReadOptions readOptionsForWarmup = warmUpReadOptions;
      for (final LiveFileMetaData file : filesToWarm) {
        final ColumnFamilyHandle handle = handlesByName.get(Bytes.of(file.columnFamilyName()));
        if (handle == null) {
          continue;
        }
        pool.execute(
            () -> {
              try {
                if (allFilesFit) {
                  try (final RocksIterator it = getDB().newIterator(handle, readOptionsForWarmup)) {
                    it.seek(file.smallestKey());
                    it.status();
                  }
                } else {
                  // In a column family with blob files this also opens the blob file of the value,
                  // which takes a table cache entry too
                  getDB().get(handle, readOptionsForWarmup, file.smallestKey());
                }
              } catch (final RocksDBException e) {
                if (failures.getAndIncrement() == 0) {
                  LOG.warn("Table cache warm-up could not read {}", file.fileName(), e);
                }
              }

              final int done = processed.incrementAndGet();
              if (done % 1000 == 0) {
                LOG.debug("Table cache warm-up progress: {}/{} files", done, filesToWarm.size());
              }
            });
      }
      pool.shutdown();
      if (!pool.awaitTermination(30, TimeUnit.MINUTES)) {
        LOG.warn("Table cache warm-up did not complete in time, continuing startup");
      } else {
        LOG.debug(
            "Table cache warm-up complete: {} files opened in {} ms; table readers mem: {}",
            stats.getTickerCount(TickerType.NO_FILE_OPENS) - fileOpensBefore,
            System.currentTimeMillis() - start,
            getDB().getProperty("rocksdb.estimate-table-readers-mem"));
      }
      if (failures.get() > 1) {
        LOG.warn("Table cache warm-up could not read {} files", failures.get());
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("Table cache warm-up interrupted, continuing startup");
    } catch (final Throwable t) {
      LOG.error("Table cache warm-up failed", t);
    } finally {
      if (pool != null) {
        pool.shutdownNow();
      }
      if (warmUpReadOptions != null && (pool == null || pool.isTerminated())) {
        warmUpReadOptions.close();
      }
    }

    return stats.getTickerCount(TickerType.NO_FILE_OPENS) - fileOpensBefore;
  }

  /**
   * Returns the live files the warm-up opens, deepest level first: all of them when the table cache
   * holds them, otherwise as many of the upper levels as it holds.
   *
   * @param files the live files
   * @param maxOpenFiles the max open files RocksDB uses, -1 for no limit
   * @return the files to warm up
   */
  static List<LiveFileMetaData> filesToWarmUp(
      final List<LiveFileMetaData> files, final int maxOpenFiles) {
    final List<LiveFileMetaData> sorted = new ArrayList<>(files);
    // Deepest level first, L0 last, so the files of the upper levels are at the end
    sorted.sort(Comparator.comparingInt(LiveFileMetaData::level).reversed());

    final int tableCacheCapacity = Math.max(0, maxOpenFiles - NON_TABLE_CACHE_FILES);
    if (maxOpenFiles < 0 || sorted.size() <= tableCacheCapacity) {
      return sorted;
    }

    // The cache's shards evict on their own, so a few of these are evicted again, but warming
    // fewer would leave fewer of them cached
    return sorted.subList(sorted.size() - tableCacheCapacity, sorted.size());
  }

  /**
   * Returns the metrics initialized after the database is opened.
   *
   * @return the initialized RocksDB metrics
   */
  protected RocksDBMetrics getMetrics() {
    return requireNonNull(metrics);
  }

  Map<SegmentIdentifier, RocksDbSegmentIdentifier> getColumnHandlesBySegmentIdentifier() {
    return requireNonNull(columnHandlesBySegmentIdentifier);
  }

  /**
   * Safe method to map segment identifier to column handle.
   *
   * @param segment segment identifier
   * @return column handle
   */
  protected ColumnFamilyHandle safeColumnHandle(final SegmentIdentifier segment) {
    RocksDbSegmentIdentifier safeRef = getColumnHandlesBySegmentIdentifier().get(segment);
    if (safeRef == null) {
      throw new RuntimeException("Column handle not found for segment " + segment.getName());
    }
    return safeRef.get();
  }

  @Override
  public Optional<byte[]> get(final SegmentIdentifier segment, final byte[] key)
      throws StorageException {
    throwIfClosed();

    try (final OperationTimer.TimingContext ignored = getMetrics().getReadLatency().startTimer()) {
      return Optional.ofNullable(getDB().get(safeColumnHandle(segment), readOptions, key));
    } catch (final RocksDBException e) {
      throw new StorageException(e);
    }
  }

  @Override
  public List<Optional<byte[]>> multiget(final SegmentIdentifier segment, final List<byte[]> keys)
      throws StorageException {
    throwIfClosed();
    if (keys.isEmpty()) {
      return List.of();
    }
    final ColumnFamilyHandle columnHandle = safeColumnHandle(segment);
    try (final OperationTimer.TimingContext ignored =
        getMetrics().getMultiReadLatency().startTimer()) {
      final List<byte[]> rawResult =
          getDB().multiGetAsList(readOptions, Collections.nCopies(keys.size(), columnHandle), keys);
      if (rawResult == null) {
        return Collections.nCopies(keys.size(), Optional.empty());
      }
      final List<Optional<byte[]>> result = new ArrayList<>(rawResult.size());
      for (final byte[] value : rawResult) {
        result.add(Optional.ofNullable(value));
      }
      return result;
    } catch (final RocksDBException e) {
      throw new StorageException(e);
    }
  }

  @Override
  public Optional<NearestKeyValue> getNearestBefore(
      final SegmentIdentifier segmentIdentifier, final Bytes key) throws StorageException {

    try (final RocksIterator rocksIterator =
        getDB().newIterator(safeColumnHandle(segmentIdentifier))) {
      rocksIterator.seekForPrev(key.toArrayUnsafe());
      return Optional.of(rocksIterator)
          .filter(AbstractRocksIterator::isValid)
          .map(it -> new NearestKeyValue(Bytes.of(it.key()), Optional.of(it.value())));
    }
  }

  @Override
  public Optional<NearestKeyValue> getNearestAfter(
      final SegmentIdentifier segmentIdentifier, final Bytes key) throws StorageException {

    try (final RocksIterator rocksIterator =
        getDB().newIterator(safeColumnHandle(segmentIdentifier))) {
      rocksIterator.seek(key.toArrayUnsafe());
      return Optional.of(rocksIterator)
          .filter(AbstractRocksIterator::isValid)
          .map(it -> new NearestKeyValue(Bytes.of(it.key()), Optional.of(it.value())));
    }
  }

  @Override
  public Stream<Pair<byte[], byte[]>> stream(final SegmentIdentifier segmentIdentifier) {
    final RocksIterator rocksIterator = getDB().newIterator(safeColumnHandle(segmentIdentifier));
    rocksIterator.seekToFirst();
    return RocksDbIterator.create(rocksIterator).toStream();
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segmentIdentifier, final byte[] startKey) {
    final RocksIterator rocksIterator = getDB().newIterator(safeColumnHandle(segmentIdentifier));
    rocksIterator.seek(startKey);
    return RocksDbIterator.create(rocksIterator).toStream();
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segmentIdentifier, final byte[] startKey, final byte[] endKey) {
    final Bytes endKeyBytes = Bytes.wrap(endKey);
    final RocksIterator rocksIterator = getDB().newIterator(safeColumnHandle(segmentIdentifier));
    rocksIterator.seek(startKey);
    return RocksDbIterator.create(rocksIterator)
        .toStream()
        .takeWhile(e -> endKeyBytes.compareTo(Bytes.wrap(e.getKey())) >= 0);
  }

  @Override
  public Stream<byte[]> streamKeys(final SegmentIdentifier segmentIdentifier) {
    final RocksIterator rocksIterator = getDB().newIterator(safeColumnHandle(segmentIdentifier));
    rocksIterator.seekToFirst();
    return RocksDbIterator.create(rocksIterator).toStreamKeys();
  }

  @Override
  public boolean tryDelete(final SegmentIdentifier segmentIdentifier, final byte[] key) {
    try {
      getDB().delete(safeColumnHandle(segmentIdentifier), tryDeleteOptions, key);
      return true;
    } catch (RocksDBException e) {
      if (e.getStatus().getCode() == Status.Code.Incomplete) {
        return false;
      } else {
        throw new StorageException(e);
      }
    }
  }

  @Override
  public Set<byte[]> getAllKeysThat(
      final SegmentIdentifier segmentIdentifier, final Predicate<byte[]> returnCondition) {
    return stream(segmentIdentifier)
        .filter(pair -> returnCondition.test(pair.getKey()))
        .map(Pair::getKey)
        .collect(toUnmodifiableSet());
  }

  @Override
  public Set<byte[]> getAllValuesFromKeysThat(
      final SegmentIdentifier segmentIdentifier, final Predicate<byte[]> returnCondition) {
    return stream(segmentIdentifier)
        .filter(pair -> returnCondition.test(pair.getKey()))
        .map(Pair::getValue)
        .collect(toUnmodifiableSet());
  }

  @Override
  public void clear(final SegmentIdentifier segmentIdentifier) {
    // a merge of small files under way uses the handle the reset closes; it is waited for first,
    // so that the work on the other column families goes on meanwhile
    smallFileMerge.excludingMerges(
        segmentIdentifier,
        () -> {
          // the new column family takes over the options the old one has at the time
          columnFamilyWork.lock();
          try {
            Optional.ofNullable(getColumnHandlesBySegmentIdentifier().get(segmentIdentifier))
                .ifPresent(RocksDbSegmentIdentifier::reset);
          } finally {
            columnFamilyWork.unlock();
          }
        });
  }

  @Override
  public void rewrite(
      final SegmentIdentifier segmentIdentifier,
      final BiFunction<byte[], byte[], byte[]> transform,
      final List<Pair<byte[], byte[]>> additions) {
    throwIfClosed();
    new RocksDBSegmentRewrite(this, segmentIdentifier).run(transform, additions);
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      // waits for the work on the column families, which finds the storage closed from now on
      level0Drain.close();
      smallFileMerge.close();
      txOptions.close();
      tryDeleteOptions.close();
      getColumnHandlesBySegmentIdentifier().values().stream()
          .map(RocksDbSegmentIdentifier::get)
          .forEach(ColumnFamilyHandle::close);
      getDB().close();
      options.close();
      columnFamilyOptionsList.forEach(ColumnFamilyOptions::close);
      blockCaches.forEach(LRUCache::close);
    }
  }

  @Override
  public boolean isClosed() {
    return closed.get();
  }

  void setOptions(
      final SegmentIdentifier segment,
      final MutableColumnFamilyOptions.MutableColumnFamilyOptionsBuilder options) {
    // RocksJava does not check its handles, and clear() and close() drop them under this lock
    if (!columnFamilyWork.isHeldByCurrentThread()) {
      throw new IllegalStateException("Column family options are set under columnFamilyWork");
    }
    throwIfClosed();
    try {
      getDB().setOptions(safeColumnHandle(segment), options.build());
    } catch (final RocksDBException e) {
      throw new StorageException(e);
    }
  }

  // writes that never conflict skip the conflict checks of a transaction
  @Override
  public SegmentedKeyValueStorageTransaction startBatchTransaction() throws StorageException {
    return startBatchTransaction(false);
  }

  @Override
  public SegmentedKeyValueStorageTransaction startUnloggedBatchTransaction()
      throws StorageException {
    return startBatchTransaction(true);
  }

  private SegmentedKeyValueStorageTransaction startBatchTransaction(final boolean unlogged) {
    throwIfClosed();
    final WriteOptions writeOptions = new WriteOptions();
    writeOptions.setIgnoreMissingColumnFamilies(true);
    writeOptions.setDisableWAL(unlogged);
    return new SegmentedKeyValueStorageTransactionValidatorDecorator(
        new RocksDBWriteBatchTransaction(
            this::safeColumnHandle, getDB(), writeOptions, getMetrics()),
        this.closed::get);
  }

  @Override
  public void flush(final SegmentIdentifier segmentIdentifier) throws StorageException {
    throwIfClosed();
    try (FlushOptions options = new FlushOptions().setWaitForFlush(true)) {
      getDB().flush(options, safeColumnHandle(segmentIdentifier));
    } catch (final RocksDBException e) {
      throw new StorageException(e);
    }
  }

  // a full memtable waits in memory until it is flushed, and RocksDB stops the writes to the whole
  // database once the next one fills up as well; it also slows them down, then stops them, while
  // the files to compact pile up in any column family
  @Override
  public boolean isBehindOnWrites(final SegmentIdentifier segmentIdentifier) {
    throwIfClosed();
    try {
      final RocksDB db = getDB();
      return db.getLongProperty(safeColumnHandle(segmentIdentifier), IMMUTABLE_MEMTABLES_PROPERTY)
              > 0
          || db.getLongProperty(DELAYED_WRITE_RATE_PROPERTY) > 0
          || db.getLongProperty(WRITE_STOPPED_PROPERTY) > 0;
    } catch (final RocksDBException e) {
      throw new StorageException(e);
    }
  }

  @Override
  public SegmentBulkLoad startBulkLoad(final List<SegmentIdentifier> segmentIdentifiers) {
    return startBulkLoad(segmentIdentifiers, List.of());
  }

  @Override
  public SegmentBulkLoad startBulkLoad(
      final List<SegmentIdentifier> segmentIdentifiers,
      final List<SegmentIdentifier> separateValueSegments) {
    throwIfClosed();
    return new RocksDBSegmentBulkLoad(this, segmentIdentifiers, separateValueSegments);
  }

  @Override
  public SortedWriter startSortedWriter(final SegmentIdentifier segment) throws StorageException {
    throwIfClosed();
    return new RocksDBSortedWriter(
        this, segment, RocksDBSortedWriter.directory(configuration.getDatabaseDir()));
  }

  void throwIfClosed() {
    if (closed.get()) {
      LOG.error("Attempting to use a closed RocksDbKeyValueStorage");
      throw new IllegalStateException("Storage has been closed");
    }
  }

  abstract RocksDB getDB();

  record SegmentRecord(String name, byte[] id) {
    public String forDisplay() {
      return String.format("'%s'(%s)", name, Bytes.of(id).toHexString());
    }
  }
}
