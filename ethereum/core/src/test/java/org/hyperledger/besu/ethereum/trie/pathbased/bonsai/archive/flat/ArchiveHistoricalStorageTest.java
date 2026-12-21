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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.Arrays;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class ArchiveHistoricalStorageTest {

  private static final long HEAD = 10;

  @Test
  void aNodeWalkDoesNotStreamTheRowsOfOtherNodesSharingItsPrefix() {
    final BonsaiWorldStateKeyValueStorage headStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_ARCHIVE_CONFIG);
    final var tx = headStorage.getComposedWorldStateStorage().startTransaction();
    final Random random = new Random(1);
    // Storage trie nodes of every account whose hash starts with 0x10 share the root's row prefix.
    for (int i = 0; i < 2000; i++) {
      final byte[] account = new byte[31];
      random.nextBytes(account);
      final byte[] key =
          Bytes.concatenate(
                  Bytes.of(0x10),
                  Bytes.wrap(account),
                  Bytes.of(0x10),
                  Bytes.ofUnsignedLong(1 + random.nextInt(8)),
                  Bytes.wrap(new byte[4]))
              .toArrayUnsafe();
      tx.put(TRIE_BRANCH_STORAGE_ARCHIVE, key, new byte[] {2});
    }
    // and a few whose hash puts them inside the block range of the walk
    for (int i = 0; i < 3; i++) {
      final byte[] key =
          Bytes.concatenate(
                  Bytes.of(0x10),
                  Bytes.ofUnsignedLong(3 + i),
                  Bytes.of(i),
                  Bytes.of(0x10),
                  Bytes.ofUnsignedLong(1),
                  Bytes.wrap(new byte[4]))
              .toArrayUnsafe();
      tx.put(TRIE_BRANCH_STORAGE_ARCHIVE, key, new byte[] {2});
    }
    tx.commit();

    final SegmentedInMemoryKeyValueStorage snapshot =
        spy(
            ((SegmentedInMemoryKeyValueStorage) headStorage.getComposedWorldStateStorage())
                .takeSnapshot());
    final AtomicInteger streamed = new AtomicInteger();
    // the in-memory store compares keys by length first, a real one by bytes
    doAnswer(
            invocation -> {
              final SegmentIdentifier segment = invocation.getArgument(0);
              final byte[] from = invocation.getArgument(1);
              final byte[] to = invocation.getArgument(2);
              return snapshot.stream(segment)
                  .filter(row -> Arrays.compareUnsigned(from, row.getKey()) <= 0)
                  .filter(row -> Arrays.compareUnsigned(to, row.getKey()) >= 0)
                  .peek(row -> streamed.incrementAndGet());
            })
        .when(snapshot)
        .streamFromKey(any(), any(byte[].class), any(byte[].class));
    final ArchiveHistoricalStorage storage =
        new ArchiveHistoricalStorage(
            headStorage,
            snapshot,
            2,
            HEAD,
            block -> Optional.of(Hash.ZERO),
            ArchiveHistoryTag.load(headStorage.getComposedWorldStateStorage()));

    // the node is not in the head and has no versions: the walk finds nothing
    assertThat(storage.getTrieNode(Bytes.EMPTY, Bytes32.wrap(Hash.hash(Bytes.of(1)).getBytes())))
        .isEmpty();

    // only the rows inside the node's own block range, not all 2000
    assertThat(streamed.get()).isLessThanOrEqualTo(3);
  }

  @Test
  void aNodeWalkStopsAtARowOfAnotherNodePastTheHead() {
    final BonsaiWorldStateKeyValueStorage headStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_ARCHIVE_CONFIG);
    final var tx = headStorage.getComposedWorldStateStorage().startTransaction();
    // an account hash that reads as a negative block number
    tx.put(
        TRIE_BRANCH_STORAGE_ARCHIVE,
        Bytes.concatenate(
                Bytes.of(0x10),
                Bytes.repeat((byte) 0xff, 31),
                Bytes.of(0x10),
                Bytes.ofUnsignedLong(1),
                Bytes.wrap(new byte[4]))
            .toArrayUnsafe(),
        new byte[] {2});
    tx.commit();
    final SegmentedInMemoryKeyValueStorage snapshot =
        spy(
            ((SegmentedInMemoryKeyValueStorage) headStorage.getComposedWorldStateStorage())
                .takeSnapshot());
    final ArchiveHistoricalStorage storage =
        new ArchiveHistoricalStorage(
            headStorage,
            snapshot,
            2,
            HEAD,
            block -> Optional.of(Hash.ZERO),
            ArchiveHistoryTag.load(headStorage.getComposedWorldStateStorage()));

    assertThat(storage.getTrieNodeUnsafe(Bytes.EMPTY)).isEmpty();

    verify(snapshot, times(1)).getNearestAfter(any(), any());
  }
}
