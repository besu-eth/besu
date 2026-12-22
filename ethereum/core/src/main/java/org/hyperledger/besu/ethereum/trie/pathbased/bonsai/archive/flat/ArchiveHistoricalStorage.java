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

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_ARCHIVE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.FlatDbCacheManager;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage.NearestKeyValue;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;
import org.hyperledger.besu.services.kvstore.LayeredKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;

/**
 * Read-only state at one past block, served from the value history written by {@link
 * ArchiveFlatHistoryWriter}. A key's value at the block is the prior value in its first canonical
 * history row after the block, or its head value if no canonical block after it changed it.
 */
public class ArchiveHistoricalStorage extends BonsaiWorldStateKeyValueStorage {

  /** The hash of the canonical block at a height. */
  @FunctionalInterface
  public interface CanonicalHashes {
    Optional<Hash> hashAt(long block);
  }

  private final SnappedKeyValueStorage db;
  private final long block;
  private final CanonicalHashes canonical;
  private final ArchiveHistoryTag tags;
  private final ArchiveFlatHistoryKeys keys = new ArchiveFlatHistoryKeys();

  /**
   * Reads everything through {@code snapshot}, which this storage closes, so the head and history
   * it sees stay those of one moment.
   *
   * @param head the head storage, which supplies the flat DB strategy and the trie log storage
   * @param snapshot a snapshot of the head storage that holds the history after {@code block}
   * @param block the block to read at
   * @param canonical the canonical chain, which tells the history rows that belong to it
   * @param tags the tag that names blocks in history rows
   */
  public ArchiveHistoricalStorage(
      final BonsaiWorldStateKeyValueStorage head,
      final SnappedKeyValueStorage snapshot,
      final long block,
      final CanonicalHashes canonical,
      final ArchiveHistoryTag tags) {
    super(
        head.getFlatDbStrategyProvider(),
        snapshot,
        head.getTrieLogStorage(),
        FlatDbCacheManager.NO_OP_CACHE,
        0,
        head.getTrieNodeStrategy());
    this.db = snapshot;
    this.block = block;
    this.canonical = canonical;
    this.tags = tags;
  }

  private Optional<Bytes> valueAt(final SegmentIdentifier history, final Bytes key) {
    final SegmentIdentifier head =
        history.equals(ACCOUNT_STORAGE_ARCHIVE) ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE;
    // empty: no canonical change after the block, so the head value holds; else the prior value
    final Optional<byte[]> prior = firstCanonicalAfter(history, key);
    if (prior.isPresent()) {
      return prior.get().length == 0 ? Optional.empty() : Optional.of(Bytes.wrap(prior.get()));
    }
    return db.get(head, key.toArrayUnsafe()).map(Bytes::wrap);
  }

  private Optional<byte[]> firstCanonicalAfter(
      final SegmentIdentifier history, final Bytes prefix) {
    Optional<NearestKeyValue> row = rowFrom(history, prefix, keys.firstKeyAfter(prefix, block));
    while (row.isPresent() && !isCanonical(prefix, row.get().key())) {
      // step past a row of a block off the canonical chain
      row = rowFrom(history, prefix, Bytes.concatenate(row.get().key(), Bytes.of(0)));
    }
    return row.map(found -> found.value().orElse(new byte[0]));
  }

  // the first history row of the prefix at or after a key
  private Optional<NearestKeyValue> rowFrom(
      final SegmentIdentifier history, final Bytes prefix, final Bytes from) {
    return db.getNearestAfter(history, from)
        .filter(row -> keys.parseSuffix(prefix, row.key()).isPresent());
  }

  private boolean isCanonical(final Bytes prefix, final Bytes key) {
    return keys.parseSuffix(prefix, key)
        .filter(
            suffix ->
                canonical
                    .hashAt(suffix.block())
                    .map(tags::of)
                    .filter(suffix::matchesTag)
                    .isPresent())
        .isPresent();
  }

  @Override
  public Optional<Bytes> getAccount(final Hash accountHash) {
    return valueAt(ACCOUNT_INFO_STATE_ARCHIVE, accountHash.getBytes());
  }

  @Override
  public Optional<Bytes> getStorageValueByStorageSlotKey(
      final Supplier<Optional<Hash>> storageRootSupplier,
      final Hash accountHash,
      final StorageSlotKey storageSlotKey) {
    return valueAt(
        ACCOUNT_STORAGE_ARCHIVE,
        Bytes.concatenate(accountHash.getBytes(), storageSlotKey.getSlotHash().getBytes()));
  }

  @Override
  public List<Optional<Bytes>> getMultipleFlat(
      final SegmentIdentifier segmentIdentifier, final List<byte[]> keys) {
    final SegmentIdentifier history =
        segmentIdentifier.equals(ACCOUNT_STORAGE_STORAGE)
            ? ACCOUNT_STORAGE_ARCHIVE
            : ACCOUNT_INFO_STATE_ARCHIVE;
    final List<Optional<Bytes>> values = new ArrayList<>(keys.size());
    for (final byte[] key : keys) {
      values.add(valueAt(history, Bytes.wrap(key)));
    }
    return values;
  }

  /**
   * A block can be run on a past state, for a fork off it. The world state is frozen, so nothing it
   * writes is kept: the updater writes to memory that is dropped.
   */
  @Override
  public Updater updater() {
    return new Updater(
        new SegmentedInMemoryKeyValueStorage().startTransaction(),
        new InMemoryKeyValueStorage().startTransaction(),
        getFlatDbStrategy(),
        db,
        getTrieNodeStrategy());
  }

  @Override
  public boolean isHistorical() {
    return true;
  }

  @Override
  public BonsaiWorldStateLayerStorage newLayer() {
    return new Layer(this);
  }

  @Override
  protected synchronized void doClose() throws Exception {
    // the trie log storage is the head's; only the snapshot is ours
    if (!isClosed.get()) {
      subscribers.forEach(s -> s.onCloseStorage());
      try {
        db.close();
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
      isClosed.set(true);
    }
  }

  /**
   * The layer a frozen world state writes to. The base layer reads flat values through the flat DB
   * strategy of the persistent storage; here they go to the history reads of the parent.
   */
  static class Layer extends BonsaiWorldStateLayerStorage {

    Layer(final ArchiveHistoricalStorage parent) {
      super(parent);
    }

    private Layer(
        final SnappedKeyValueStorage composed,
        final KeyValueStorage trieLog,
        final BonsaiWorldStateKeyValueStorage parent) {
      super(composed, trieLog, parent);
    }

    @Override
    public Optional<Bytes> getAccount(final Hash accountHash) {
      if (isClosedGet()) {
        return Optional.empty();
      }
      return getComposedWorldStateStorage()
          .get(
              ACCOUNT_INFO_STATE,
              accountHash.getBytes(),
              persistent -> parentWorldStateStorage.getAccount(accountHash));
    }

    @Override
    public Optional<Bytes> getStorageValueByStorageSlotKey(
        final Supplier<Optional<Hash>> storageRootSupplier,
        final Hash accountHash,
        final StorageSlotKey storageSlotKey) {
      if (isClosedGet()) {
        return Optional.empty();
      }
      return getComposedWorldStateStorage()
          .get(
              ACCOUNT_STORAGE_STORAGE,
              Bytes.concatenate(accountHash.getBytes(), storageSlotKey.getSlotHash().getBytes()),
              persistent ->
                  parentWorldStateStorage.getStorageValueByStorageSlotKey(
                      storageRootSupplier, accountHash, storageSlotKey));
    }

    @Override
    public boolean isHistorical() {
      return true;
    }

    @Override
    public Layer clone() {
      return new Layer(
          ((LayeredKeyValueStorage) composedWorldStateStorage).clone(),
          trieLogStorage,
          parentWorldStateStorage);
    }
  }
}
