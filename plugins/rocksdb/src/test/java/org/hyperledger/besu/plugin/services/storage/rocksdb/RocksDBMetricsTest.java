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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.metrics.ObservableMetricsSystem;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.metrics.prometheus.PrometheusMetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;
import org.hyperledger.besu.plugin.services.metrics.OperationTimer;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfiguration;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfigurationBuilder;

import java.nio.file.Path;
import java.util.Set;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.Statistics;

@ExtendWith(MockitoExtension.class)
public class RocksDBMetricsTest {

  @Mock private ObservableMetricsSystem metricsSystemMock;
  @Mock private LabelledMetric<OperationTimer> labelledMetricOperationTimerMock;
  @Mock private LabelledMetric<Counter> labelledMetricCounterMock;
  @Mock private OperationTimer operationTimerMock;
  @Mock private OptimisticTransactionDB db;
  @Mock private Statistics stats;

  @TempDir public Path folder;

  @Test
  public void createStoreMustCreateMetrics() throws Exception {
    // Prepare mocks
    when(labelledMetricOperationTimerMock.labels(any())).thenReturn(operationTimerMock);
    when(metricsSystemMock.createSimpleLabelledTimer(
            eq(BesuMetricCategory.KVSTORE_ROCKSDB),
            anyString(),
            anyString(),
            any(double[].class),
            any()))
        .thenReturn(labelledMetricOperationTimerMock);
    when(metricsSystemMock.createLabelledCounter(
            eq(BesuMetricCategory.KVSTORE_ROCKSDB), anyString(), anyString(), any()))
        .thenReturn(labelledMetricCounterMock);
    // Prepare argument captors
    final ArgumentCaptor<String> labelledTimersMetricsNameArgs =
        ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<String> labelledTimersHelpArgs = ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<String> labelledCountersMetricsNameArgs =
        ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<String> labelledCountersHelpArgs = ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<String> longGaugesMetricsNameArgs = ArgumentCaptor.forClass(String.class);
    final ArgumentCaptor<String> longGaugesHelpArgs = ArgumentCaptor.forClass(String.class);

    RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS.create(metricsSystemMock, config(), db, stats);

    verify(metricsSystemMock, times(5))
        .createSimpleLabelledTimer(
            eq(BesuMetricCategory.KVSTORE_ROCKSDB),
            labelledTimersMetricsNameArgs.capture(),
            labelledTimersHelpArgs.capture(),
            eq(RocksDBMetricsFactory.LATENCY_BUCKETS),
            any());
    assertThat(labelledTimersMetricsNameArgs.getAllValues())
        .containsExactly(
            "read_latency_seconds",
            "multi_read_latency_seconds",
            "remove_latency_seconds",
            "write_latency_seconds",
            "commit_latency_seconds");
    assertThat(labelledTimersHelpArgs.getAllValues())
        .containsExactly(
            "Latency for read from RocksDB.",
            "Latency for multi read from RocksDB.",
            "Latency of remove requests from RocksDB.",
            "Latency for write to RocksDB.",
            "Latency for commits to RocksDB.");

    verify(metricsSystemMock, times(2))
        .createLongGauge(
            eq(BesuMetricCategory.KVSTORE_ROCKSDB),
            longGaugesMetricsNameArgs.capture(),
            longGaugesHelpArgs.capture(),
            any(LongSupplier.class));
    assertThat(longGaugesMetricsNameArgs.getAllValues())
        .containsExactly("rocks_db_table_readers_memory_bytes", "rocks_db_files_size_bytes");
    assertThat(longGaugesHelpArgs.getAllValues())
        .containsExactly(
            "Estimated memory used for RocksDB index and filter blocks in bytes",
            "Estimated database size in bytes");

    verify(metricsSystemMock)
        .createLabelledCounter(
            eq(BesuMetricCategory.KVSTORE_ROCKSDB),
            labelledCountersMetricsNameArgs.capture(),
            labelledCountersHelpArgs.capture(),
            any());
    assertThat(labelledCountersMetricsNameArgs.getValue()).isEqualTo("rollback_count");
    assertThat(labelledCountersHelpArgs.getValue())
        .isEqualTo("Number of RocksDB transactions rolled back.");
  }

  @Test
  public void latencyTimersObserveElapsedSecondsInTheHistogram() throws Exception {
    final PrometheusMetricsSystem prometheusMetricsSystem =
        new PrometheusMetricsSystem(Set.of(BesuMetricCategory.KVSTORE_ROCKSDB), true);
    try {
      final RocksDBMetrics metrics =
          RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS.create(
              prometheusMetricsSystem, config(), db, stats);

      final double elapsedSeconds = metrics.getReadLatency().startTimer().stopTimer();

      assertThat(elapsedSeconds).isGreaterThanOrEqualTo(0d);
      assertThat(
              prometheusMetricsSystem
                  .streamObservations(BesuMetricCategory.KVSTORE_ROCKSDB)
                  .filter(o -> o.metricName().equals("read_latency_seconds"))
                  .toList())
          .anySatisfy(
              o -> {
                assertThat(o.labels()).containsExactly("blockchain", "count");
                assertThat(o.value()).isEqualTo(1L);
              })
          .anySatisfy(
              o -> {
                assertThat(o.labels()).containsExactly("blockchain", "sum");
                assertThat(o.value()).isEqualTo(elapsedSeconds);
              })
          .anySatisfy(o -> assertThat(o.labels()).containsExactly("blockchain", "bucket", "5.0E-6"))
          .anySatisfy(o -> assertThat(o.labels()).containsExactly("blockchain", "bucket", "2.5"));
    } finally {
      prometheusMetricsSystem.shutdown();
    }
  }

  @Test
  public void latencyTimersAreNoOpWhenCategoryOrTimersDisabled() throws Exception {
    final PrometheusMetricsSystem categoryDisabled =
        new PrometheusMetricsSystem(BesuMetricCategory.DEFAULT_METRIC_CATEGORIES, true);
    final PrometheusMetricsSystem timersDisabled =
        new PrometheusMetricsSystem(Set.of(BesuMetricCategory.KVSTORE_ROCKSDB), false);
    try {
      final RocksDBMetrics defaultMetrics =
          RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS.create(
              categoryDisabled, config(), db, stats);
      assertThat(defaultMetrics.getReadLatency()).isSameAs(NoOpMetricsSystem.NO_OP_OPERATION_TIMER);

      final RocksDBMetrics disabledTimerMetrics =
          RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS.create(timersDisabled, config(), db, stats);
      assertThat(disabledTimerMetrics.getReadLatency())
          .isSameAs(NoOpMetricsSystem.NO_OP_OPERATION_TIMER);
    } finally {
      categoryDisabled.shutdown();
      timersDisabled.shutdown();
    }
  }

  @Test
  public void latencyBucketsAreSortedAndCoverMicrosecondsToSeconds() {
    assertThat(RocksDBMetricsFactory.LATENCY_BUCKETS).isSorted().doesNotHaveDuplicates();
    assertThat(RocksDBMetricsFactory.LATENCY_BUCKETS[0]).isLessThanOrEqualTo(0.00001);
    assertThat(
            RocksDBMetricsFactory.LATENCY_BUCKETS[RocksDBMetricsFactory.LATENCY_BUCKETS.length - 1])
        .isGreaterThanOrEqualTo(1.0);
  }

  private RocksDBConfiguration config() throws Exception {
    return new RocksDBConfigurationBuilder().databaseDir(folder).build();
  }
}
