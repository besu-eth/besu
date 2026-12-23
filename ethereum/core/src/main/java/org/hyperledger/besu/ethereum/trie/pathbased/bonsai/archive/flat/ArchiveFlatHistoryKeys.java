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

import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag.TAG_BYTES;

import org.hyperledger.besu.datatypes.Hash;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

/**
 * The keys of the archive's history rows: {@code accountHash[‖slotHash] ‖ block(8) ‖ tag(4)}. Rows
 * of one key sort by block, so a read at a block seeks to the first row after it.
 *
 * <p>Two blocks at one height with the same tag share keys, and the later write wins, which on a
 * deeper fork would replace canonical history. The salt keeps anyone from grinding such a match.
 */
final class ArchiveFlatHistoryKeys {
  private static final int BLOCK_BYTES = 8;
  private static final int SUFFIX_BYTES = BLOCK_BYTES + TAG_BYTES;
  private static final Bytes NO_TAG = Bytes.wrap(new byte[TAG_BYTES]);

  /** The block and tag of a history row. */
  record RowSuffix(long block, Bytes tag) {

    /**
     * Whether the row's tag is the expected one, the tag of the block at the row's height.
     *
     * @param expected the tag of the block
     * @return true if the tag matches
     */
    boolean matchesTag(final Bytes expected) {
      return tag.equals(expected);
    }
  }

  /**
   * The key of an account's row for a block.
   *
   * @param accountHash the account's address hash
   * @param block the block number
   * @param tag the block's tag
   * @return the key
   */
  Bytes accountKey(final Hash accountHash, final long block, final Bytes tag) {
    return Bytes.concatenate(accountHash.getBytes(), suffix(block, tag));
  }

  /**
   * The key of a storage slot's row for a block.
   *
   * @param accountHash the account's address hash
   * @param slotHash the slot's hash
   * @param block the block number
   * @param tag the block's tag
   * @return the key
   */
  Bytes storageKey(final Hash accountHash, final Hash slotHash, final long block, final Bytes tag) {
    return Bytes.concatenate(accountHash.getBytes(), slotHash.getBytes(), suffix(block, tag));
  }

  /**
   * The lowest possible key of a row after {@code block}, where a read at {@code block} starts.
   *
   * @param prefix the account hash, or the account and slot hashes
   * @param block the block read at, below {@code Long.MAX_VALUE}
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

  private Bytes suffix(final long block, final Bytes tag) {
    return Bytes.concatenate(Bytes.ofUnsignedLong(block), tag);
  }
}
