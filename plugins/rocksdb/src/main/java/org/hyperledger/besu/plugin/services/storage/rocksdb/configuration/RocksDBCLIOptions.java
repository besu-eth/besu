/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.plugin.services.storage.rocksdb.configuration;

import java.lang.management.ManagementFactory;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Supplier;

import com.google.common.base.MoreObjects;
import com.google.common.base.Suppliers;
import com.sun.management.OperatingSystemMXBean;
import picocli.CommandLine;

/** The RocksDb cli options. */
public class RocksDBCLIOptions {

  /** The constant DEFAULT_MAX_OPEN_FILES. */
  public static final int DEFAULT_MAX_OPEN_FILES = 1024;

  /** Number of bytes in one gibibyte (GiB), {@code 1024^3}. */
  public static final long GIB = 1024L * 1024L * 1024L;

  /** Minimum derived max open files. */
  private static final int MIN_MAX_OPEN_FILES = 1024;

  /** Maximum derived max open files. */
  private static final int MAX_MAX_OPEN_FILES = 16384;

  /**
   * Scale factor used to derive max open files from the memory left for table readers ({@code 800}
   * files per GiB). An open mainnet SST holds about 1.2 MiB of index and filter blocks, a little
   * less than the 1.28 MiB budgeted here.
   */
  private static final int OPEN_FILES_PER_GIB = 800;

  /**
   * Memory left out when deriving max open files for what the derivation does not count: a
   * consensus client on the same host, the JVM's native memory, the memtables, allocator overhead
   * and the OS. A mainnet node next to Nimbus used about 9 GiB for these; the other 3 GiB are a
   * margin for consensus clients that use more memory than Nimbus.
   */
  private static final long RESERVED_MEMORY_BYTES = 12 * GIB;

  /**
   * Column families whose block caches fill up: the chain and the Bonsai state, which are also the
   * ones that get the high spec cache.
   */
  private static final int FILLED_BLOCK_CACHES = 4;

  /** The constant DEFAULT_CACHE_CAPACITY. */
  public static final long DEFAULT_CACHE_CAPACITY = 134217728;

  /** The block cache capacity of a column family eligible for the high spec flag. */
  public static final long HIGH_SPEC_CACHE_CAPACITY = GIB;

  /**
   * Total memory below which the high spec block caches may not fit next to a consensus client.
   * They add 3.5 GiB, while a 16 GiB node next to Nimbus kept 2.2 GiB free with 1,024 open files,
   * so with a quarter of the memory as heap they fit, with the 3 GiB margin of the reserve, from
   * about 21 GiB. The flag's description asks for 24 GiB, which a 24 GiB host shows the JVM a
   * little less of.
   */
  private static final long HIGH_SPEC_MIN_TOTAL_MEMORY_BYTES = 22 * GIB;

  /** The constant DEFAULT_BACKGROUND_THREAD_COUNT. */
  public static final int DEFAULT_BACKGROUND_THREAD_COUNT = 4;

  /** The constant DEFAULT_IS_HIGH_SPEC. */
  public static final boolean DEFAULT_IS_HIGH_SPEC = false;

  /** The default value indicating whether the startup table cache warm-up is enabled. */
  public static final boolean DEFAULT_IS_TABLE_CACHE_WARMUP_ENABLED = true;

  /** The constant MAX_OPEN_FILES_FLAG. */
  public static final String MAX_OPEN_FILES_FLAG = "--Xplugin-rocksdb-max-open-files";

  /** The constant CACHE_CAPACITY_FLAG. */
  public static final String CACHE_CAPACITY_FLAG = "--Xplugin-rocksdb-cache-capacity";

  /** The constant BACKGROUND_THREAD_COUNT_FLAG. */
  public static final String BACKGROUND_THREAD_COUNT_FLAG =
      "--Xplugin-rocksdb-background-thread-count";

  /** The constant IS_HIGH_SPEC. */
  public static final String IS_HIGH_SPEC = "--Xplugin-rocksdb-high-spec-enabled";

  /** The constant TABLE_CACHE_WARMUP_ENABLED_FLAG. */
  public static final String TABLE_CACHE_WARMUP_ENABLED_FLAG =
      "--Xplugin-rocksdb-table-cache-warmup-enabled";

  /** Key name for configuring blockchain_blob_garbage_collection_enabled */
  public static final String BLOB_BLOCKCHAIN_GARBAGE_COLLECTION_ENABLED =
      "--Xplugin-rocksdb-blockchain-blob-garbage-collection-enabled";

  /** Key name for configuring blob_garbage_collection_age_cutoff */
  public static final String BLOB_GARBAGE_COLLECTION_AGE_CUTOFF =
      "--Xplugin-rocksdb-blob-garbage-collection-age-cutoff";

  /** Key name for configuring blob_garbage_collection_force_threshold */
  public static final String BLOB_GARBAGE_COLLECTION_FORCE_THRESHOLD =
      "--Xplugin-rocksdb-blob-garbage-collection-force-threshold";

  /** The Max open files. */
  @CommandLine.Option(
      names = {MAX_OPEN_FILES_FLAG},
      hidden = true,
      paramLabel = "<INTEGER>",
      description =
          "Max number of files RocksDB will open. If unset, derives a value from the total memory minus the maximum heap, the block caches and a 12 GiB reserve for a consensus client and other memory. Set a lower value if a consensus client on the same host uses more than about 8 GiB.")
  Optional<Integer> maxOpenFiles = Optional.empty();

  /** The Cache capacity. */
  @CommandLine.Option(
      names = {CACHE_CAPACITY_FLAG},
      hidden = true,
      defaultValue = "134217728",
      paramLabel = "<LONG>",
      description = "Cache capacity of RocksDB (default: ${DEFAULT-VALUE})")
  long cacheCapacity;

  /** The Background thread count. */
  @CommandLine.Option(
      names = {BACKGROUND_THREAD_COUNT_FLAG},
      hidden = true,
      defaultValue = "4",
      paramLabel = "<INTEGER>",
      description = "Number of RocksDB background threads (default: ${DEFAULT-VALUE})")
  int backgroundThreadCount;

  /** The Is high spec. */
  @CommandLine.Option(
      names = {IS_HIGH_SPEC},
      hidden = true,
      paramLabel = "<BOOLEAN>",
      description =
          "Use this flag to boost Besu performance if you have 24 GiB of memory or more (default: ${DEFAULT-VALUE})")
  boolean isHighSpec;

  /** Enables the startup table cache warm-up. */
  @CommandLine.Option(
      names = {TABLE_CACHE_WARMUP_ENABLED_FLAG},
      hidden = true,
      paramLabel = "<BOOLEAN>",
      description =
          "At startup, open the table readers of all live SST files to populate the RocksDB table cache with their footers, indexes and filters (default: ${DEFAULT-VALUE})")
  boolean isTableCacheWarmupEnabled = DEFAULT_IS_TABLE_CACHE_WARMUP_ENABLED;

  /** The Blob blockchain garbage collection enabled. */
  @CommandLine.Option(
      names = {BLOB_BLOCKCHAIN_GARBAGE_COLLECTION_ENABLED},
      hidden = true,
      paramLabel = "<BOOLEAN>",
      description =
          "Enable garbage collection for the BLOCKCHAIN column family (default: ${DEFAULT-VALUE})")
  boolean isBlockchainGarbageCollectionEnabled = false;

  /**
   * The Blob garbage collection age cutoff. The fraction of file age to be considered eligible for
   * GC; e.g. 0.25 = oldest 25% of files eligible; e.g. 1 = all files eligible When unspecified, use
   * RocksDB default
   */
  @CommandLine.Option(
      names = {BLOB_GARBAGE_COLLECTION_AGE_CUTOFF},
      hidden = true,
      paramLabel = "<DOUBLE>",
      description = "Blob garbage collection age cutoff (default: ${DEFAULT-VALUE})")
  Optional<Double> blobGarbageCollectionAgeCutoff = Optional.empty();

  /**
   * The Blob garbage collection force threshold. The fraction of garbage inside eligible blob files
   * to trigger GC; e.g. 1 = trigger when eligible file contains 100% garbage; e.g. 0 = trigger for
   * all eligible files; When unspecified, use Rocksdb default
   */
  @CommandLine.Option(
      names = {BLOB_GARBAGE_COLLECTION_FORCE_THRESHOLD},
      hidden = true,
      paramLabel = "<DOUBLE>",
      description = "Blob garbage collection force threshold (default: ${DEFAULT-VALUE})")
  Optional<Double> blobGarbageCollectionForceThreshold = Optional.empty();

  private final Supplier<Optional<Long>> totalMemorySupplier =
      Suppliers.memoize(RocksDBCLIOptions::readTotalMemoryBytes);

  private final Supplier<Optional<MaxOpenFilesDerivation>> maxOpenFilesDerivationSupplier =
      Suppliers.memoize(this::deriveMaxOpenFiles);

  private RocksDBCLIOptions() {}

  /**
   * Create RocksDb cli options.
   *
   * @return the RocksDb cli options
   */
  public static RocksDBCLIOptions create() {
    return new RocksDBCLIOptions();
  }

  /**
   * RocksDb cli options from config.
   *
   * @param config the config
   * @return the RocksDb cli options
   */
  public static RocksDBCLIOptions fromConfig(final RocksDBConfiguration config) {
    final RocksDBCLIOptions options = create();
    options.maxOpenFiles = Optional.of(config.getMaxOpenFiles());
    options.cacheCapacity = config.getCacheCapacity();
    options.backgroundThreadCount = config.getBackgroundThreadCount();
    options.isHighSpec = config.isHighSpec();
    options.isTableCacheWarmupEnabled = config.isTableCacheWarmupEnabled();
    options.isBlockchainGarbageCollectionEnabled = config.isBlockchainGarbageCollectionEnabled();
    options.blobGarbageCollectionAgeCutoff = config.getBlobGarbageCollectionAgeCutoff();
    options.blobGarbageCollectionForceThreshold = config.getBlobGarbageCollectionForceThreshold();
    return options;
  }

  /**
   * To domain object rocks db factory configuration.
   *
   * @return the rocks db factory configuration
   */
  public RocksDBFactoryConfiguration toDomainObject() {
    return new RocksDBFactoryConfiguration(
        resolveMaxOpenFiles(),
        backgroundThreadCount,
        cacheCapacity,
        isHighSpec,
        isTableCacheWarmupEnabled,
        isBlockchainGarbageCollectionEnabled,
        blobGarbageCollectionAgeCutoff,
        blobGarbageCollectionForceThreshold);
  }

  private int resolveMaxOpenFiles() {
    return maxOpenFiles.orElseGet(
        () ->
            maxOpenFilesDerivationSupplier
                .get()
                .map(MaxOpenFilesDerivation::maxOpenFiles)
                .orElse(DEFAULT_MAX_OPEN_FILES));
  }

  /**
   * Is high spec.
   *
   * @return the boolean
   */
  public boolean isHighSpec() {
    return isHighSpec;
  }

  /**
   * Returns the max open files value that will be used, either explicitly set or derived from the
   * memory.
   *
   * @return the resolved max open files value
   */
  public int getResolvedMaxOpenFiles() {
    return resolveMaxOpenFiles();
  }

  /**
   * Returns whether max open files was explicitly set via CLI.
   *
   * @return true if max open files was set via CLI, false if derived from the memory
   */
  public boolean isMaxOpenFilesExplicitlySet() {
    return maxOpenFiles.isPresent();
  }

  /**
   * Returns the memory that max open files is derived from.
   *
   * @return the derivation, or empty if max open files is set via CLI or memory information is
   *     unavailable
   */
  public Optional<MaxOpenFilesDerivation> getMaxOpenFilesDerivation() {
    return maxOpenFiles.isPresent() ? Optional.empty() : maxOpenFilesDerivationSupplier.get();
  }

  /**
   * Returns a warning if the high spec block caches are enabled with too little memory for them.
   *
   * @return the warning, or empty if the high spec flag is off, there is enough memory or memory
   *     information is unavailable
   */
  public Optional<String> getHighSpecMemoryWarning() {
    if (!isHighSpec) {
      return Optional.empty();
    }

    return totalMemorySupplier
        .get()
        .filter(totalMemory -> totalMemory < HIGH_SPEC_MIN_TOTAL_MEMORY_BYTES)
        .map(
            totalMemory ->
                String.format(
                    Locale.ROOT,
                    "%s is meant for 24 GiB of memory or more, but the host or container has %.1f GiB, where its %d GiB of block caches may not fit next to a consensus client. --profile=PERFORMANCE and PERFORMANCE_RPC turn it on too.",
                    IS_HIGH_SPEC,
                    (double) totalMemory / GIB,
                    FILLED_BLOCK_CACHES * HIGH_SPEC_CACHE_CAPACITY / GIB));
  }

  /**
   * Derives max open files from the memory left for RocksDB table readers: the total memory of the
   * host or container minus the maximum heap, the block caches and a reserve for other processes.
   * The value depends neither on how much of the heap is committed at startup nor on the page
   * cache.
   *
   * @return the memory max open files is derived from, or empty if memory information is
   *     unavailable
   */
  private Optional<MaxOpenFilesDerivation> deriveMaxOpenFiles() {
    // -1 when the maximum heap is undefined
    final long maxHeapBytes = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getMax();
    final long blockCacheBytes =
        FILLED_BLOCK_CACHES * (isHighSpec ? HIGH_SPEC_CACHE_CAPACITY : cacheCapacity);

    return totalMemorySupplier
        .get()
        .map(
            totalMemory ->
                new MaxOpenFilesDerivation(
                    totalMemory,
                    Math.max(0, maxHeapBytes),
                    blockCacheBytes,
                    RESERVED_MEMORY_BYTES));
  }

  /** The total memory of the host or container, empty if the JVM doesn't report it. */
  private static Optional<Long> readTotalMemoryBytes() {
    if (ManagementFactory.getOperatingSystemMXBean()
        instanceof OperatingSystemMXBean operatingSystemMXBean) {
      return Optional.of(operatingSystemMXBean.getTotalMemorySize());
    }

    return Optional.empty();
  }

  /**
   * Calculates max open files for the memory left for table readers using a continuous scale of 800
   * files per GiB, clamped between 1024 and 16384.
   *
   * @param tableReaderMemoryBytes the memory left for table readers in bytes
   * @return the derived max open files value
   */
  public static int calculateMaxOpenFiles(final long tableReaderMemoryBytes) {
    final long computed = (tableReaderMemoryBytes * OPEN_FILES_PER_GIB) / GIB;
    return (int) Math.min(MAX_MAX_OPEN_FILES, Math.max(MIN_MAX_OPEN_FILES, computed));
  }

  /**
   * Gets blob db settings.
   *
   * @return the blob db settings
   */
  public BlobDBSettings getBlobDBSettings() {
    return new BlobDBSettings(
        isBlockchainGarbageCollectionEnabled,
        blobGarbageCollectionAgeCutoff,
        blobGarbageCollectionForceThreshold);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("maxOpenFiles", maxOpenFiles)
        .add("cacheCapacity", cacheCapacity)
        .add("backgroundThreadCount", backgroundThreadCount)
        .add("isHighSpec", isHighSpec)
        .add("isTableCacheWarmupEnabled", isTableCacheWarmupEnabled)
        .add("isBlockchainGarbageCollectionEnabled", isBlockchainGarbageCollectionEnabled)
        .add("blobGarbageCollectionAgeCutoff", blobGarbageCollectionAgeCutoff)
        .add("blobGarbageCollectionForceThreshold", blobGarbageCollectionForceThreshold)
        .toString();
  }

  /**
   * A container type BlobDBSettings
   *
   * @param isBlockchainGarbageCollectionEnabled the is blockchain garbage collection enabled
   * @param blobGarbageCollectionAgeCutoff the blob garbage collection age cutoff
   * @param blobGarbageCollectionForceThreshold the blob garbage collection force threshold
   */
  public record BlobDBSettings(
      boolean isBlockchainGarbageCollectionEnabled,
      Optional<Double> blobGarbageCollectionAgeCutoff,
      Optional<Double> blobGarbageCollectionForceThreshold) {}

  /**
   * The memory that max open files is derived from. What is left of the total memory after the
   * maximum heap, the block caches and the reserve goes to table readers.
   *
   * @param totalMemoryBytes the total memory of the host or container
   * @param maxHeapBytes the maximum heap, 0 if it is undefined
   * @param blockCacheBytes the block caches of the column families that fill them
   * @param reservedMemoryBytes the reserve for a consensus client and other memory
   */
  public record MaxOpenFilesDerivation(
      long totalMemoryBytes, long maxHeapBytes, long blockCacheBytes, long reservedMemoryBytes) {

    /**
     * Max open files for the memory left for table readers.
     *
     * @return the derived max open files
     */
    public int maxOpenFiles() {
      return calculateMaxOpenFiles(
          totalMemoryBytes - maxHeapBytes - blockCacheBytes - reservedMemoryBytes);
    }
  }
}
