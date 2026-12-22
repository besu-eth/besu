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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.util.Arrays;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ArchiveHistoryTagTest {

  private static final Bytes32 SALT = Bytes32.fromHexString("0x" + "ab".repeat(32));

  @Test
  void theTagIsTheFirstFourBytesOfTheSaltedHash() {
    final Hash hash = Hash.hash(Bytes.of(4, 5, 6));

    assertThat(new ArchiveHistoryTag(SALT).of(hash))
        .isEqualTo(
            Hash.hash(Bytes.concatenate(SALT, hash.getBytes()))
                .getBytes()
                .slice(0, ArchiveHistoryTag.TAG_BYTES));
  }

  @Test
  void theSaltIsKeptAcrossRestarts() {
    final SegmentedInMemoryKeyValueStorage db = storage();
    final Hash hash = Hash.hash(Bytes.of(1));

    assertThat(ArchiveHistoryTag.load(db).of(hash)).isEqualTo(ArchiveHistoryTag.load(db).of(hash));
  }

  @Test
  void twoDatabasesGetDifferentSalts() {
    final Hash hash = Hash.hash(Bytes.of(1));

    assertThat(ArchiveHistoryTag.load(storage()).of(hash))
        .isNotEqualTo(ArchiveHistoryTag.load(storage()).of(hash));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 32, 34})
  void aDamagedSaltRefusesToStart(final int length) {
    final byte[] value = new byte[length];
    Arrays.fill(value, ArchiveHistoryTag.FORMAT);

    assertRefusesToStart(value);
  }

  @Test
  void anUnknownFormatRefusesToStart() {
    final byte[] value = new byte[1 + Bytes32.SIZE];
    value[0] = ArchiveHistoryTag.FORMAT + 1;

    assertRefusesToStart(value);
  }

  private void assertRefusesToStart(final byte[] stored) {
    final SegmentedInMemoryKeyValueStorage db = storage();
    final var tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, "archive-history-tag".getBytes(UTF_8), stored);
    tx.commit();

    assertThatThrownBy(() -> ArchiveHistoryTag.load(db))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("archive history format");
  }

  private SegmentedInMemoryKeyValueStorage storage() {
    return new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_INFO_STATE_ARCHIVE));
  }
}
