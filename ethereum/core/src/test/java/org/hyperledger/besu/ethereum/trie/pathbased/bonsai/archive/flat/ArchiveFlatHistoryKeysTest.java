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

import org.hyperledger.besu.datatypes.Hash;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class ArchiveFlatHistoryKeysTest {

  private static final Hash ACCOUNT = Hash.hash(Bytes.of(1));
  private static final Hash SLOT = Hash.hash(Bytes.of(2));
  private static final Bytes TAG = Bytes.fromHexString("0x0a0b0c0d");
  private static final Bytes OTHER_TAG = Bytes.fromHexString("0x0a0b0c0e");

  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();

  @Test
  void accountKeyIsAccountHashBlockAndTag() {
    final Bytes key = keys.accountKey(ACCOUNT, 10, TAG);

    assertThat(key).isEqualTo(Bytes.concatenate(ACCOUNT.getBytes(), Bytes.ofUnsignedLong(10), TAG));
    assertThat(key.size()).isEqualTo(44);
  }

  @Test
  void storageKeyIsAccountAndSlotHashBlockAndTag() {
    final Bytes key = keys.storageKey(ACCOUNT, SLOT, 10, TAG);

    assertThat(key)
        .isEqualTo(
            Bytes.concatenate(ACCOUNT.getBytes(), SLOT.getBytes(), Bytes.ofUnsignedLong(10), TAG));
    assertThat(key.size()).isEqualTo(76);
  }

  @Test
  void parseSuffixReadsBackTheBlockAndTag() {
    final ArchiveFlatHistoryKeys.RowSuffix suffix =
        keys.parseSuffix(ACCOUNT.getBytes(), keys.accountKey(ACCOUNT, 10, TAG)).orElseThrow();

    assertThat(suffix.block()).isEqualTo(10);
    assertThat(suffix.matchesTag(TAG)).isTrue();
    assertThat(suffix.matchesTag(OTHER_TAG)).isFalse();
  }

  @Test
  void rowsOfTwoTagsAtOneHeightGetDifferentKeys() {
    assertThat(keys.accountKey(ACCOUNT, 10, OTHER_TAG))
        .isNotEqualTo(keys.accountKey(ACCOUNT, 10, TAG));
    assertThat(keys.storageKey(ACCOUNT, SLOT, 10, OTHER_TAG))
        .isNotEqualTo(keys.storageKey(ACCOUNT, SLOT, 10, TAG));
  }

  @Test
  void parseSuffixReadsAStorageRowUnderItsAccountAndSlot() {
    final Bytes prefix = Bytes.concatenate(ACCOUNT.getBytes(), SLOT.getBytes());
    final ArchiveFlatHistoryKeys.RowSuffix suffix =
        keys.parseSuffix(prefix, keys.storageKey(ACCOUNT, SLOT, 10, TAG)).orElseThrow();

    assertThat(suffix.block()).isEqualTo(10);
    assertThat(suffix.matchesTag(TAG)).isTrue();
  }

  @Test
  void parseSuffixRejectsKeysThatAreNotRowsUnderThePrefix() {
    // another account's row
    assertThat(keys.parseSuffix(ACCOUNT.getBytes(), keys.accountKey(SLOT, 10, TAG))).isEmpty();
    // a storage row, under its account's hash only
    assertThat(keys.parseSuffix(ACCOUNT.getBytes(), keys.storageKey(ACCOUNT, SLOT, 10, TAG)))
        .isEmpty();
    // a row of the earlier archive format, keyed hash ‖ block
    assertThat(
            keys.parseSuffix(
                ACCOUNT.getBytes(),
                Bytes.concatenate(ACCOUNT.getBytes(), Bytes.ofUnsignedLong(10))))
        .isEmpty();
  }

  @Test
  void firstKeyAfterABlockFallsBetweenItsRowsAndTheNextBlocks() {
    final Bytes seek = keys.firstKeyAfter(ACCOUNT.getBytes(), 10);
    final Bytes highestAtBlock =
        Bytes.concatenate(ACCOUNT.getBytes(), Bytes.ofUnsignedLong(10), Bytes.repeat((byte) -1, 4));
    final Bytes lowestAtNextBlock =
        Bytes.concatenate(ACCOUNT.getBytes(), Bytes.ofUnsignedLong(11), Bytes.repeat((byte) 0, 4));

    assertThat(seek.compareTo(highestAtBlock)).isPositive();
    assertThat(seek.compareTo(lowestAtNextBlock)).isNotPositive();
    assertThat(seek.compareTo(keys.accountKey(ACCOUNT, 11, TAG))).isNotPositive();
  }
}
