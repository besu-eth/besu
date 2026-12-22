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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;

import org.hyperledger.besu.crypto.SecureRandomProvider;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/** Names a block in history rows by four bytes of its salted hash, so tags can't be ground. */
public final class ArchiveHistoryTag {
  public static final int TAG_BYTES = 4;

  // the history format, also in coverage keys so older coverage is never read
  static final byte FORMAT = 1;
  private static final byte[] KEY = "archive-history-tag".getBytes(UTF_8);

  private final Bytes32 salt;

  ArchiveHistoryTag(final Bytes32 salt) {
    this.salt = salt;
  }

  /**
   * Reads the database's salt, creating it on first use. An unknown history format or a damaged
   * salt refuses to start.
   *
   * @param db the storage the history is written to
   * @return the tag
   */
  public static ArchiveHistoryTag load(final SegmentedKeyValueStorage db) {
    final byte[] stored = db.get(ACCOUNT_INFO_STATE_ARCHIVE, KEY).orElseGet(() -> create(db));
    if (stored.length != 1 + Bytes32.SIZE || stored[0] != FORMAT) {
      throw new IllegalStateException("Unsupported or damaged archive history format");
    }
    return new ArchiveHistoryTag(Bytes32.wrap(stored, 1));
  }

  // the format, then a new random salt
  private static byte[] create(final SegmentedKeyValueStorage db) {
    final byte[] value = new byte[1 + Bytes32.SIZE];
    SecureRandomProvider.createSecureRandom().nextBytes(value);
    value[0] = FORMAT;
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, KEY, value);
    tx.commit();
    return value;
  }

  /**
   * The tag of a block.
   *
   * @param blockHash the block hash
   * @return the first four bytes of the salted hash
   */
  public Bytes of(final Hash blockHash) {
    return Hash.hash(Bytes.concatenate(salt, blockHash.getBytes())).getBytes().slice(0, TAG_BYTES);
  }
}
