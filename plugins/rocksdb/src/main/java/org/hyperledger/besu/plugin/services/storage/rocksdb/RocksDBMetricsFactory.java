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

import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.metrics.rocksdb.RocksDBStats;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.Histogram;
import org.hyperledger.besu.plugin.services.metrics.MetricCategory;
import org.hyperledger.besu.plugin.services.metrics.OperationTimer;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfiguration;

import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Statistics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The Rocks db metrics factory. */
public class RocksDBMetricsFactory {

  /** The constant PUBLIC_ROCKS_DB_METRICS. */
  public static final RocksDBMetricsFactory PUBLIC_ROCKS_DB_METRICS =
      new RocksDBMetricsFactory(
          BesuMetricCategory.KVSTORE_ROCKSDB, BesuMetricCategory.KVSTORE_ROCKSDB_STATS);

  private static final Logger LOG = LoggerFactory.getLogger(RocksDBMetricsFactory.class);

  /**
   * Upper bounds, in seconds, of the latency histogram buckets: 5 microseconds to 2.5 seconds. A
   * read served from the block cache takes a few microseconds, a commit can take seconds.
   */
  static final double[] LATENCY_BUCKETS = {
    0.000005, 0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01,
    0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5
  };

  private static final double NANOS_PER_SECOND = 1_000_000_000d;

  private final MetricCategory rocksDbMetricCategory;
  private final MetricCategory statsDbMetricCategory;

  /**
   * Instantiates a new RocksDb metrics factory.
   *
   * @param rocksDbMetricCategory the rocks db metric category
   * @param statsDbMetricCategory the stats db metric category
   */
  public RocksDBMetricsFactory(
      final MetricCategory rocksDbMetricCategory, final MetricCategory statsDbMetricCategory) {
    this.rocksDbMetricCategory = rocksDbMetricCategory;
    this.statsDbMetricCategory = statsDbMetricCategory;
  }

  /**
   * Create RocksDb metrics.
   *
   * @param metricsSystem the metrics system
   * @param rocksDbConfiguration the rocks db configuration
   * @param db the db
   * @param stats the stats
   * @return the rocks db metrics
   */
  public RocksDBMetrics create(
      final MetricsSystem metricsSystem,
      final RocksDBConfiguration rocksDbConfiguration,
      final RocksDB db,
      final Statistics stats) {
    final OperationTimer readLatency =
        latencyTimer(
            metricsSystem,
            "read_latency_seconds",
            "Latency for read from RocksDB.",
            rocksDbConfiguration.getLabel());
    final OperationTimer multiReadLatency =
        latencyTimer(
            metricsSystem,
            "multi_read_latency_seconds",
            "Latency for multi read from RocksDB.",
            rocksDbConfiguration.getLabel());
    final OperationTimer removeLatency =
        latencyTimer(
            metricsSystem,
            "remove_latency_seconds",
            "Latency of remove requests from RocksDB.",
            rocksDbConfiguration.getLabel());
    final OperationTimer writeLatency =
        latencyTimer(
            metricsSystem,
            "write_latency_seconds",
            "Latency for write to RocksDB.",
            rocksDbConfiguration.getLabel());
    final OperationTimer commitLatency =
        latencyTimer(
            metricsSystem,
            "commit_latency_seconds",
            "Latency for commits to RocksDB.",
            rocksDbConfiguration.getLabel());

    RocksDBStats.registerRocksDBMetrics(stats, metricsSystem, statsDbMetricCategory);

    metricsSystem.createLongGauge(
        rocksDbMetricCategory,
        "rocks_db_table_readers_memory_bytes",
        "Estimated memory used for RocksDB index and filter blocks in bytes",
        () -> {
          try {
            return db.getLongProperty("rocksdb.estimate-table-readers-mem");
          } catch (final RocksDBException e) {
            LOG.debug("Failed to get RocksDB metric", e);
            return 0L;
          }
        });

    metricsSystem.createLongGauge(
        rocksDbMetricCategory,
        "rocks_db_files_size_bytes",
        "Estimated database size in bytes",
        () -> {
          try {
            return db.getLongProperty("rocksdb.live-sst-files-size");
          } catch (final RocksDBException e) {
            LOG.debug("Failed to get RocksDB metric", e);
            return 0L;
          }
        });

    final Counter rollbackCount =
        metricsSystem
            .createLabelledCounter(
                rocksDbMetricCategory,
                "rollback_count",
                "Number of RocksDB transactions rolled back.",
                "database")
            .labels(rocksDbConfiguration.getLabel());

    return new RocksDBMetrics(
        readLatency, multiReadLatency, removeLatency, writeLatency, commitLatency, rollbackCount);
  }

  /**
   * Creates a latency timer backed by a histogram.
   *
   * <p>Every RocksDB read is timed, from every thread that reads the world state. A timer from
   * {@link MetricsSystem#createLabelledTimer} is a summary with quantiles, which takes a lock for
   * each observation, so the block import thread, the parallel transaction workers and the trie
   * workers queue behind each other on it. A histogram only adds to counters.
   */
  private OperationTimer latencyTimer(
      final MetricsSystem metricsSystem,
      final String name,
      final String help,
      final String databaseLabel) {
    final Histogram histogram =
        metricsSystem
            .createLabelledHistogram(rocksDbMetricCategory, name, help, LATENCY_BUCKETS, "database")
            .labels(databaseLabel);
    return () -> {
      final long start = System.nanoTime();
      return () -> {
        final double elapsedSeconds = (System.nanoTime() - start) / NANOS_PER_SECOND;
        histogram.observe(elapsedSeconds);
        return elapsedSeconds;
      };
    };
  }
}
