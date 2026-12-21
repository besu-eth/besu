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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;

import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class ArchiveHistoryCoverageTest {

  private static final Duration SHORT = Duration.ofMillis(50);

  private final SegmentedInMemoryKeyValueStorage db =
      new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_INFO_STATE_ARCHIVE));

  @Test
  void eachRangeStartsWhereItWasFirstOpened() {
    final ArchiveHistoryCoverage coverage = new ArchiveHistoryCoverage(db);
    final ArchiveHistoryCoverage.Range values = coverage.openRange("values", "Values", 4);
    queueAndFinish(values, 5);
    queueAndFinish(values, 6);

    // a second kind of history turned on later starts at the head then
    final ArchiveHistoryCoverage.Range nodes = coverage.openRange("nodes", "Nodes", 6);

    assertThat(values.hasStateAt(4)).isTrue();
    assertThat(nodes.hasStateAt(5)).isFalse();
    assertThat(nodes.hasStateAt(6)).isTrue();
  }

  @Test
  void aGapInOneRangeLeavesTheOtherAlone() {
    final ArchiveHistoryCoverage coverage = new ArchiveHistoryCoverage(db);
    final ArchiveHistoryCoverage.Range values = coverage.openRange("values", "Values", 4);
    final ArchiveHistoryCoverage.Range nodes = coverage.openRange("nodes", "Nodes", 4);

    queueAndFinish(values, 5);
    nodes.queueWrite(5);
    nodes.finishWrite(5, false);

    assertThat(values.hasStateAt(4)).isTrue();
    assertThat(nodes.hasStateAt(4)).isFalse();
    assertThat(nodes.hasStateAt(5)).isTrue();
  }

  @Test
  void eachRangeKeepsItsOwnKeys() {
    final ArchiveHistoryCoverage coverage = new ArchiveHistoryCoverage(db);
    coverage.openRange("values", "Values", 4);
    coverage.openRange("nodes", "Nodes", 9);

    assertThat(stored("values-low")).contains(5L);
    assertThat(stored("values-high")).contains(4L);
    assertThat(stored("nodes-low")).contains(10L);
    assertThat(stored("nodes-high")).contains(9L);
  }

  @Test
  void aSnapshotWaitsForEveryRange() throws Exception {
    final ArchiveHistoryCoverage coverage = new ArchiveHistoryCoverage(db);
    final ArchiveHistoryCoverage.Range values = coverage.openRange("values", "Values", 4);
    final ArchiveHistoryCoverage.Range nodes = coverage.openRange("nodes", "Nodes", 4);

    queueAndFinish(values, 5);
    nodes.queueWrite(5);
    assertThat(coverage.awaitSnapshot(db, 4, 5, SHORT)).isEmpty();

    nodes.finishWrite(5, true);
    final Optional<SnappedKeyValueStorage> snapshot = coverage.awaitSnapshot(db, 4, 5, SHORT);
    assertThat(snapshot).isPresent();
    snapshot.get().close();
  }

  @Test
  void closingOneRangeWaitsOnlyForItsOwnWrites() {
    final ArchiveHistoryCoverage coverage = new ArchiveHistoryCoverage(db);
    final ArchiveHistoryCoverage.Range values = coverage.openRange("values", "Values", 4);
    final ArchiveHistoryCoverage.Range nodes = coverage.openRange("nodes", "Nodes", 4);
    nodes.queueWrite(5);

    values.close();

    assertThat(values.queueWrite(6)).isFalse();
    assertThat(nodes.queueWrite(6)).isTrue();
  }

  private static void queueAndFinish(final ArchiveHistoryCoverage.Range range, final long block) {
    assertThat(range.queueWrite(block)).isTrue();
    range.finishWrite(block, true);
  }

  private Optional<Long> stored(final String key) {
    return db.get(ACCOUNT_INFO_STATE_ARCHIVE, key.getBytes(StandardCharsets.UTF_8))
        .map(v -> Bytes.wrap(v).toLong());
  }
}
