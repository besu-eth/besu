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

import org.hyperledger.besu.datatypes.Hash;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

/**
 * The keys of the archive's history rows: {@code accountHash[‖slotHash] ‖ block(8) ‖ tag(8)}, where
 * the tag is the first bytes of the block hash. Rows of one account or slot sort by block, so a
 * read at a block seeks to the first row after it.
 *
 * <p>Two blocks at one height whose tags match write the same keys, and the later write wins. For
 * siblings that is harmless, as both rows hold their shared parent's values; for a deeper fork it
 * would replace canonical history, so the tag is long enough that no one can grind a match.
 */
final class ArchiveFlatHistoryKeys {
  private static final int BLOCK_BYTES = 8;
  static final int TAG_BYTES = 8;
  static final int SUFFIX_BYTES = BLOCK_BYTES + TAG_BYTES;
  private static final Bytes NO_TAG = Bytes.wrap(new byte[TAG_BYTES]);

  /** The block and tag of a history row. */
  record RowSuffix(long block, Bytes tag) {

    /**
     * Whether the row's tag matches this block hash. Pass the hash of the block at the row's
     * height, as the tag only tells apart blocks of one height.
     *
     * @param blockHash the block's hash
     * @return true if the tag matches the block hash
     */
    boolean matchesTag(final Hash blockHash) {
      return tag.equals(blockHash.getBytes().slice(0, TAG_BYTES));
    }
  }

  /**
   * The key of an account's row for a block.
   *
   * @param accountHash the account's address hash
   * @param block the block number
   * @param blockHash the block hash
   * @return the key
   */
  Bytes accountKey(final Hash accountHash, final long block, final Hash blockHash) {
    return Bytes.concatenate(accountHash.getBytes(), suffix(block, blockHash));
  }

  /**
   * The key of a storage slot's row for a block.
   *
   * @param accountHash the account's address hash
   * @param slotHash the slot's hash
   * @param block the block number
   * @param blockHash the block hash
   * @return the key
   */
  Bytes storageKey(
      final Hash accountHash, final Hash slotHash, final long block, final Hash blockHash) {
    return Bytes.concatenate(accountHash.getBytes(), slotHash.getBytes(), suffix(block, blockHash));
  }

  /**
   * The lowest possible key of a row after {@code block}, where a read at {@code block} starts.
   *
   * @param prefix the account hash, or the account and slot hashes
   * @param block the block read at, below {@code Long.MAX_VALUE}, whose next block would overflow
   * @return the key to seek from
   */
  Bytes firstKeyAfter(final Bytes prefix, final long block) {
    return Bytes.concatenate(prefix, Bytes.ofUnsignedLong(block + 1), NO_TAG);
  }

  /**
   * The block and tag of a row under {@code prefix}.
   *
   * @param prefix the account hash, or the account and slot hashes
   * @param key a key from the history column family
   * @return the suffix, or empty if the key is not a history row under {@code prefix}
   */
  Optional<RowSuffix> parseSuffix(final Bytes prefix, final Bytes key) {
    if (key.size() != prefix.size() + SUFFIX_BYTES || !key.slice(0, prefix.size()).equals(prefix)) {
      return Optional.empty();
    }
    return Optional.of(
        new RowSuffix(
            key.slice(prefix.size(), BLOCK_BYTES).toLong(),
            key.slice(prefix.size() + BLOCK_BYTES, TAG_BYTES)));
  }

  private Bytes suffix(final long block, final Hash blockHash) {
    return Bytes.concatenate(Bytes.ofUnsignedLong(block), blockHash.getBytes().slice(0, TAG_BYTES));
  }
}
