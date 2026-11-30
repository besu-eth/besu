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
package org.hyperledger.besu.plugin.services.storage.rocksdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.CACHE_CAPACITY_FLAG;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.DEFAULT_BACKGROUND_THREAD_COUNT;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.DEFAULT_CACHE_CAPACITY;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.DEFAULT_IS_HIGH_SPEC;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.DEFAULT_MAX_OPEN_FILES;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.GIB;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.IS_HIGH_SPEC;
import static org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions.MAX_OPEN_FILES_FLAG;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBCLIOptions;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBFactoryConfiguration;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;

import com.sun.management.OperatingSystemMXBean;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import picocli.CommandLine;

public class RocksDBCLIOptionsTest {

  private static final long MIB = 1024L * 1024L;
  private static final long RESERVED_MEMORY = 12L * GIB;
  // the four column families whose block caches fill up
  private static final long DEFAULT_BLOCK_CACHES = 4 * DEFAULT_CACHE_CAPACITY;
  private static final int MAX_OPEN_FILES_4GB = 3200;
  private static final int MAX_OPEN_FILES_8GB = 6400;
  private static final int MAX_OPEN_FILES_16GB = 12800;
  private static final int MAX_OPEN_FILES_32GB = 16384;

  @Test
  public void defaultValues() {
    final RocksDBFactoryConfiguration configuration = toDomainObjectWithTableReaderMemory(8L * GIB);

    assertThat(configuration).isNotNull();
    assertThat(configuration.getBackgroundThreadCount()).isEqualTo(DEFAULT_BACKGROUND_THREAD_COUNT);
    assertThat(configuration.getCacheCapacity()).isEqualTo(DEFAULT_CACHE_CAPACITY);
    assertThat(configuration.getMaxOpenFiles()).isEqualTo(MAX_OPEN_FILES_8GB);
    assertThat(configuration.isHighSpec()).isEqualTo(DEFAULT_IS_HIGH_SPEC);
  }

  @Test
  public void customBackgroundThreadCount() {
    final int expectedBackgroundThreadCount = 99;

    final RocksDBFactoryConfiguration configuration =
        toDomainObjectWithTableReaderMemory(
            8L * GIB,
            RocksDBCLIOptions.BACKGROUND_THREAD_COUNT_FLAG,
            "" + expectedBackgroundThreadCount);

    assertThat(configuration).isNotNull();
    assertThat(configuration.getBackgroundThreadCount()).isEqualTo(expectedBackgroundThreadCount);
    assertThat(configuration.getCacheCapacity()).isEqualTo(DEFAULT_CACHE_CAPACITY);
    assertThat(configuration.getMaxOpenFiles()).isEqualTo(MAX_OPEN_FILES_8GB);
    assertThat(configuration.isHighSpec()).isEqualTo(DEFAULT_IS_HIGH_SPEC);
  }

  @Test
  public void customCacheCapacity() {
    final long expectedCacheCapacity = 400050006000L;

    final RocksDBFactoryConfiguration configuration =
        toDomainObjectWithTableReaderMemory(
            8L * GIB, CACHE_CAPACITY_FLAG, "" + expectedCacheCapacity);

    assertThat(configuration).isNotNull();
    assertThat(configuration.getBackgroundThreadCount()).isEqualTo(DEFAULT_BACKGROUND_THREAD_COUNT);
    assertThat(configuration.getCacheCapacity()).isEqualTo(expectedCacheCapacity);
    // four block caches of that size leave no memory for table readers
    assertThat(configuration.getMaxOpenFiles()).isEqualTo(DEFAULT_MAX_OPEN_FILES);
    assertThat(configuration.isHighSpec()).isEqualTo(DEFAULT_IS_HIGH_SPEC);
  }

  @Test
  public void customMaxOpenFiles() {
    final RocksDBCLIOptions options = RocksDBCLIOptions.create();
    final int expectedMaxOpenFiles = 65;

    new CommandLine(options).parseArgs(MAX_OPEN_FILES_FLAG, "" + expectedMaxOpenFiles);

    final RocksDBFactoryConfiguration configuration = options.toDomainObject();
    assertThat(configuration).isNotNull();
    assertThat(configuration.getBackgroundThreadCount()).isEqualTo(DEFAULT_BACKGROUND_THREAD_COUNT);
    assertThat(configuration.getCacheCapacity()).isEqualTo(DEFAULT_CACHE_CAPACITY);
    assertThat(configuration.getMaxOpenFiles()).isEqualTo(expectedMaxOpenFiles);
    assertThat(configuration.isHighSpec()).isEqualTo(DEFAULT_IS_HIGH_SPEC);
    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(expectedMaxOpenFiles);
    assertThat(options.isMaxOpenFilesExplicitlySet()).isTrue();
  }

  @Test
  public void derivedMaxOpenFilesIsNotExplicitlySet() {
    final RocksDBCLIOptions options = toOptionsWithTableReaderMemory(8L * GIB);

    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(MAX_OPEN_FILES_8GB);
    assertThat(options.isMaxOpenFilesExplicitlySet()).isFalse();
  }

  @Test
  public void maxOpenFilesDerivationHasTheMemoryItIsDerivedFrom() {
    final RocksDBCLIOptions options = toOptionsWithMemory(32L * GIB, heapWithMax(8L * GIB));

    assertThat(options.getMaxOpenFilesDerivation())
        .contains(
            new RocksDBCLIOptions.MaxOpenFilesDerivation(
                32L * GIB, 8L * GIB, DEFAULT_BLOCK_CACHES, RESERVED_MEMORY));
    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(9200);
  }

  @Test
  public void noMaxOpenFilesDerivationWhenExplicitlySet() {
    final RocksDBCLIOptions options =
        toOptionsWithMemory(32L * GIB, heapWithMax(8L * GIB), MAX_OPEN_FILES_FLAG, "2048");

    assertThat(options.getMaxOpenFilesDerivation()).isEmpty();
    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(2048);
  }

  @Test
  public void resolvedMaxOpenFilesIsCachedAcrossCalls() {
    final RocksDBCLIOptions options = toOptionsWithTableReaderMemory(8L * GIB);

    final int resolvedForDisplay = options.getResolvedMaxOpenFiles();
    final int resolvedForRocksDb = options.toDomainObject().getMaxOpenFiles();

    assertThat(resolvedForDisplay).isEqualTo(resolvedForRocksDb);
  }

  @Test
  public void customIsHighSpec() {
    final RocksDBCLIOptions options = RocksDBCLIOptions.create();

    new CommandLine(options).parseArgs(IS_HIGH_SPEC);

    final RocksDBFactoryConfiguration configuration = options.toDomainObject();
    assertThat(configuration).isNotNull();
    assertThat(configuration.getBackgroundThreadCount()).isEqualTo(DEFAULT_BACKGROUND_THREAD_COUNT);
    assertThat(configuration.getCacheCapacity()).isEqualTo(DEFAULT_CACHE_CAPACITY);
    assertThat(configuration.isHighSpec()).isEqualTo(Boolean.TRUE);
  }

  @Test
  public void autoMaxOpenFilesUsesMemoryTiers() {
    assertMaxOpenFilesDerivedFromTableReaderMemory(GIB, DEFAULT_MAX_OPEN_FILES);
    assertMaxOpenFilesDerivedFromTableReaderMemory(4L * GIB, MAX_OPEN_FILES_4GB);
    assertMaxOpenFilesDerivedFromTableReaderMemory(8L * GIB, MAX_OPEN_FILES_8GB);
    assertMaxOpenFilesDerivedFromTableReaderMemory(16L * GIB, MAX_OPEN_FILES_16GB);
    assertMaxOpenFilesDerivedFromTableReaderMemory(32L * GIB, MAX_OPEN_FILES_32GB);
  }

  @Test
  public void autoMaxOpenFilesAroundSixteenGibBoundary() {
    // Continuous scale: 800 files per GiB, so values near 16 GiB are not snapped to 12800.
    final long fifteenPointNineGib = (159L * GIB) / 10;
    final long sixteenPointOneGib = (161L * GIB) / 10;

    assertMaxOpenFilesDerivedFromTableReaderMemory(fifteenPointNineGib, 12719);
    assertMaxOpenFilesDerivedFromTableReaderMemory(sixteenPointOneGib, 12879);
  }

  @Test
  public void autoMaxOpenFilesLeavesOutMaxHeap() {
    final long maxHeap = 8L * GIB;
    final MemoryUsage fullyCommittedHeap = new MemoryUsage(maxHeap, 512L * MIB, maxHeap, maxHeap);
    final MemoryUsage partlyCommittedHeap =
        new MemoryUsage(512L * MIB, 256L * MIB, 512L * MIB, maxHeap);

    final long totalMemory = 16L * GIB + DEFAULT_BLOCK_CACHES + RESERVED_MEMORY;

    assertThat(toOptionsWithMemory(totalMemory, fullyCommittedHeap).getResolvedMaxOpenFiles())
        .isEqualTo(MAX_OPEN_FILES_8GB);
    assertThat(toOptionsWithMemory(totalMemory, partlyCommittedHeap).getResolvedMaxOpenFiles())
        .isEqualTo(MAX_OPEN_FILES_8GB);
  }

  @Test
  public void autoMaxOpenFilesLeavesOutBlockCachesAndReserve() {
    // 24 GiB minus a 6 GiB heap, 512 MiB of block caches and the reserve leave 5.5 GiB
    final RocksDBCLIOptions options = toOptionsWithMemory(24L * GIB, heapWithMax(6L * GIB));

    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(4400);
  }

  @Test
  public void autoMaxOpenFilesLeavesOutHighSpecBlockCaches() {
    // 32 GiB minus an 8 GiB heap, four 1 GiB block caches and the reserve leave 8 GiB
    final RocksDBCLIOptions options =
        toOptionsWithMemory(32L * GIB, heapWithMax(8L * GIB), IS_HIGH_SPEC);

    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(MAX_OPEN_FILES_8GB);
  }

  @Test
  public void highSpecWarnsOnSixteenGibHost() {
    // what a 16 GiB AWS host shows the JVM
    final long totalMemory = (153L * GIB) / 10;
    final RocksDBCLIOptions options =
        toOptionsWithMemory(totalMemory, heapWithMax(totalMemory / 4), IS_HIGH_SPEC);

    assertThat(options.getHighSpecMemoryWarning())
        .hasValueSatisfying(
            warning ->
                assertThat(warning)
                    .startsWith(IS_HIGH_SPEC)
                    .contains("15.3 GiB")
                    .contains("4 GiB of block caches"));
  }

  @Test
  public void highSpecDoesNotWarnOnTwentyFourGibHost() {
    // a 24 GiB host shows the JVM a little less
    final long totalMemory = 23L * GIB;
    final RocksDBCLIOptions options =
        toOptionsWithMemory(totalMemory, heapWithMax(totalMemory / 4), IS_HIGH_SPEC);

    assertThat(options.getHighSpecMemoryWarning()).isEmpty();
  }

  @Test
  public void noHighSpecMemoryWarningWithoutHighSpec() {
    final RocksDBCLIOptions options = toOptionsWithMemory(8L * GIB, heapWithMax(2L * GIB));

    assertThat(options.getHighSpecMemoryWarning()).isEmpty();
  }

  @Test
  public void autoMaxOpenFilesWithMaxHeapAboveTotalMemory() {
    final RocksDBCLIOptions options = toOptionsWithMemory(4L * GIB, heapWithMax(16L * GIB));

    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(DEFAULT_MAX_OPEN_FILES);
  }

  @Test
  public void autoMaxOpenFilesWithUndefinedMaxHeapUsesTotalMemory() {
    final RocksDBCLIOptions options =
        toOptionsWithMemory(8L * GIB + DEFAULT_BLOCK_CACHES + RESERVED_MEMORY, heapWithMax(-1));

    assertThat(options.getResolvedMaxOpenFiles()).isEqualTo(MAX_OPEN_FILES_8GB);
    assertThat(options.getMaxOpenFilesDerivation())
        .hasValueSatisfying(derivation -> assertThat(derivation.maxHeapBytes()).isZero());
  }

  private static RocksDBFactoryConfiguration toDomainObjectWithTableReaderMemory(
      final long tableReaderMemoryBytes, final String... cliArgs) {
    return toOptionsWithTableReaderMemory(tableReaderMemoryBytes, cliArgs).toDomainObject();
  }

  private static RocksDBCLIOptions toOptionsWithTableReaderMemory(
      final long tableReaderMemoryBytes, final String... cliArgs) {
    // a 1 GiB heap, the default block caches and the reserve on top of the table reader memory
    return toOptionsWithMemory(
        tableReaderMemoryBytes + GIB + DEFAULT_BLOCK_CACHES + RESERVED_MEMORY,
        heapWithMax(GIB),
        cliArgs);
  }

  private static MemoryUsage heapWithMax(final long maxHeapBytes) {
    return new MemoryUsage(0, 0, 0, maxHeapBytes);
  }

  private static RocksDBCLIOptions toOptionsWithMemory(
      final long totalMemoryBytes, final MemoryUsage heap, final String... cliArgs) {
    try (MockedStatic<ManagementFactory> managementFactory = mockStatic(ManagementFactory.class)) {
      final OperatingSystemMXBean osBean = mock(OperatingSystemMXBean.class);
      when(osBean.getTotalMemorySize()).thenReturn(totalMemoryBytes);
      managementFactory.when(ManagementFactory::getOperatingSystemMXBean).thenReturn(osBean);
      final MemoryMXBean memoryBean = mock(MemoryMXBean.class);
      when(memoryBean.getHeapMemoryUsage()).thenReturn(heap);
      managementFactory.when(ManagementFactory::getMemoryMXBean).thenReturn(memoryBean);

      final RocksDBCLIOptions options = RocksDBCLIOptions.create();
      new CommandLine(options).parseArgs(cliArgs);
      options.getResolvedMaxOpenFiles();
      options.getHighSpecMemoryWarning();
      return options;
    }
  }

  private static void assertMaxOpenFilesDerivedFromTableReaderMemory(
      final long tableReaderMemoryBytes, final int expectedMaxOpenFiles) {
    final RocksDBFactoryConfiguration configuration =
        toDomainObjectWithTableReaderMemory(tableReaderMemoryBytes);
    assertThat(configuration.getMaxOpenFiles()).isEqualTo(expectedMaxOpenFiles);
  }
}
