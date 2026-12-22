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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE;

import org.hyperledger.besu.ethereum.core.BlockchainSetupUtil;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

/** Runs the writer on the trie logs a real import saves, and checks rows against the flat DB. */
class ArchiveFlatHistoryWriterChainTest {
  @Test
  void rowsHoldEachChangedValueAsItWasBeforeTheBlock() {
    final BlockchainSetupUtil setup = BlockchainSetupUtil.forTesting(DataStorageFormat.BONSAI);
    final BonsaiWorldStateProvider archive = (BonsaiWorldStateProvider) setup.getWorldArchive();
    final SegmentedKeyValueStorage db =
        archive.getWorldStateKeyValueStorage().getComposedWorldStateStorage();
    final ExecutorService pool = Executors.newFixedThreadPool(2);
    final ArchiveFlatHistoryWriter writer =
        new ArchiveFlatHistoryWriter(
            archive.getWorldStateKeyValueStorage(),
            ArchiveHistoryTag.load(db),
            setup.getBlockchain(),
            archive.getTrieLogManager(),
            pool);
    archive.getTrieLogManager().subscribe(writer);

    long changedValues = 0;
    for (int i = 0; i < setup.blockCount(); i++) {
      final Map<Bytes, Bytes> accountsBefore = flat(db, ACCOUNT_INFO_STATE);
      final Map<Bytes, Bytes> slotsBefore = flat(db, ACCOUNT_STORAGE_STORAGE);
      setup.importBlockAtIndex(i);
      writer.drain();
      final long block = setup.getBlock(i).getHeader().getNumber();

      changedValues +=
          assertRowsMatch(
              db, ACCOUNT_INFO_STATE, ACCOUNT_INFO_STATE_ARCHIVE, block, accountsBefore);
      changedValues +=
          assertRowsMatch(db, ACCOUNT_STORAGE_STORAGE, ACCOUNT_STORAGE_ARCHIVE, block, slotsBefore);
    }
    writer.close();

    // the test chain changes accounts and slots, so the check saw real rows
    assertThat(changedValues).isGreaterThan(setup.blockCount());
  }

  // Every flat value the block changed has exactly one row at the block, holding the prior value.
  private long assertRowsMatch(
      final SegmentedKeyValueStorage db,
      final KeyValueSegmentIdentifier flatSegment,
      final KeyValueSegmentIdentifier historySegment,
      final long block,
      final Map<Bytes, Bytes> before) {
    final Map<Bytes, Bytes> after = flat(db, flatSegment);
    final Map<Bytes, Bytes> rows = rowsAt(db, historySegment, block, after);
    final Map<Bytes, Bytes> changed = new HashMap<>();
    after.forEach(
        (key, value) -> {
          if (!value.equals(before.get(key))) {
            changed.put(key, before.getOrDefault(key, Bytes.EMPTY));
          }
        });
    before.forEach(
        (key, value) -> {
          if (!after.containsKey(key)) {
            changed.put(key, value);
          }
        });

    assertThat(rows).as("rows at block %d", block).isEqualTo(changed);
    return changed.size();
  }

  // rows at a block, by flat key; rows holding the current value read right, so are skipped
  private Map<Bytes, Bytes> rowsAt(
      final SegmentedKeyValueStorage db,
      final KeyValueSegmentIdentifier segment,
      final long block,
      final Map<Bytes, Bytes> after) {
    final int suffix = Long.BYTES + ArchiveHistoryTag.TAG_BYTES;
    return db.stream(segment)
        .filter(row -> row.getKey().length == 44 || row.getKey().length == 76)
        .filter(
            row ->
                Bytes.wrap(row.getKey(), row.getKey().length - suffix, Long.BYTES).toLong()
                    == block)
        .map(
            row ->
                Map.entry(
                    Bytes.wrap(row.getKey(), 0, row.getKey().length - suffix),
                    value(segment, row.getValue())))
        .filter(row -> !row.getValue().equals(after.getOrDefault(row.getKey(), Bytes.EMPTY)))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private Map<Bytes, Bytes> flat(
      final SegmentedKeyValueStorage db, final KeyValueSegmentIdentifier segment) {
    return db.stream(segment)
        .collect(
            Collectors.toMap(
                pair -> Bytes.wrap(pair.getKey()), pair -> value(segment, pair.getValue())));
  }

  // the flat DB keeps a slot as 32 bytes and history as minimal bytes; both read as one number
  private Bytes value(final KeyValueSegmentIdentifier segment, final byte[] value) {
    final boolean slot = segment == ACCOUNT_STORAGE_STORAGE || segment == ACCOUNT_STORAGE_ARCHIVE;
    return slot ? UInt256.fromBytes(Bytes.wrap(value)).toMinimalBytes() : Bytes.wrap(value);
  }
}
