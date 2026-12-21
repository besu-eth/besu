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
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag.TAG_BYTES;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_DIFF;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_FULL;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_SEPARATOR;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.FlatDbCacheManager;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage.NearestKeyValue;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.worldstate.TrieBranchType;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;
import org.hyperledger.besu.services.kvstore.LayeredKeyValueStorage;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Read-only state at one past block, served from the value history written by {@link
 * ArchiveFlatHistoryWriter} and the node history written by {@link
 * org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter}. A
 * key's value at the block is the prior value in its first canonical history row after the block,
 * or its head value if no canonical block after it changed it.
 */
public class ArchiveHistoricalStorage extends BonsaiWorldStateKeyValueStorage {

  /** The hash of the canonical block at a height. */
  @FunctionalInterface
  public interface CanonicalHashes {
    Optional<Hash> hashAt(long block);
  }

  private final SnappedKeyValueStorage db;
  private final long block;
  private final long head;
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
   * @param headBlock the block the snapshot's head state is at: no history row is above it
   * @param canonical the canonical chain, which tells the history rows that belong to it
   * @param tags the tag that names blocks in history rows
   */
  public ArchiveHistoricalStorage(
      final BonsaiWorldStateKeyValueStorage head,
      final SnappedKeyValueStorage snapshot,
      final long block,
      final long headBlock,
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
    this.head = headBlock;
    this.canonical = canonical;
    this.tags = tags;
  }

  private Optional<Bytes> valueAt(final SegmentIdentifier history, final Bytes key) {
    final SegmentIdentifier head =
        history.equals(ACCOUNT_STORAGE_ARCHIVE) ? ACCOUNT_STORAGE_STORAGE : ACCOUNT_INFO_STATE;
    // empty: no canonical change after the block, so the head value holds; else the prior value
    final Optional<Bytes> prior = firstCanonicalAfter(history, key, block).map(this::valueOf);
    if (prior.isPresent()) {
      return prior.filter(value -> !value.isEmpty());
    }
    return db.get(head, key.toArrayUnsafe()).map(Bytes::wrap);
  }

  private Optional<NearestKeyValue> firstCanonicalAfter(
      final SegmentIdentifier history, final Bytes prefix, final long after) {
    Optional<NearestKeyValue> row = rowFrom(history, prefix, keys.firstKeyAfter(prefix, after));
    while (row.isPresent() && !isCanonical(prefix, row.get().key())) {
      // step past a row of a block off the canonical chain, or of another node
      row = rowFrom(history, prefix, Bytes.concatenate(row.get().key(), Bytes.of(0)));
    }
    return row;
  }

  // The first row at or after a key that starts with the prefix, up to the head block. A storage
  // trie node's key starts with an account hash, so an account node's prefix can match its rows.
  private Optional<NearestKeyValue> rowFrom(
      final SegmentIdentifier history, final Bytes prefix, final Bytes from) {
    return db.getNearestAfter(history, from)
        .filter(row -> row.key().size() >= prefix.size() + Long.BYTES)
        .filter(row -> row.key().slice(0, prefix.size()).equals(prefix))
        .filter(row -> Long.compareUnsigned(row.key().getLong(prefix.size()), head) <= 0);
  }

  private Bytes valueOf(final NearestKeyValue row) {
    return row.value().map(Bytes::wrap).orElse(Bytes.EMPTY);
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
   * The node at the block with this hash. A head node with that hash is the answer. Otherwise the
   * key's versions after the block are read in one pass without canonical checks; if that misses
   * and some version walked was not canonical, they are read again skipping those.
   */
  @Override
  public Optional<Bytes> getTrieNode(final Bytes key, final Bytes32 nodeHash) {
    if (nodeHash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH)) {
      return Optional.of(MerkleTrie.EMPTY_TRIE_NODE);
    }
    final Optional<Bytes> head = db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
    if (head.filter(n -> hasHash(n, nodeHash)).isPresent()) {
      return head;
    }
    final Bytes prefix = Bytes.concatenate(key, NODE_SEPARATOR);
    final List<Bytes> walked = new ArrayList<>();
    final Optional<Bytes> node = nodeAtFast(prefix, head, walked).filter(n -> hasHash(n, nodeHash));
    if (node.isPresent() || walked.stream().allMatch(row -> isCanonical(prefix, row))) {
      return node;
    }
    return nodeAt(key, block).filter(n -> hasHash(n, nodeHash));
  }

  @Override
  public Optional<Bytes> getTrieNodeFromCacheOrStorage(final Bytes key, final Bytes32 nodeHash) {
    return getTrieNode(key, nodeHash);
  }

  @Override
  public Optional<Bytes> getTrieNodeUnsafe(final Bytes key) {
    return nodeAt(key, block);
  }

  private static boolean hasHash(final Bytes node, final Bytes32 nodeHash) {
    return Hash.hash(node).getBytes().equals(nodeHash);
  }

  // The node's first canonical version after a block, or the head node if it has none.
  private Optional<Bytes> nodeAt(final Bytes key, final long at) {
    final Bytes prefix = Bytes.concatenate(key, NODE_SEPARATOR);
    final Optional<NearestKeyValue> row =
        firstCanonicalAfter(TRIE_BRANCH_STORAGE_ARCHIVE, prefix, at);
    if (row.isEmpty()) {
      return db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
    }
    final Bytes value = valueOf(row.get());
    final Bytes body = value.slice(1);
    return switch (value.get(0)) {
      case NODE_FULL -> Optional.of(body);
      case NODE_DIFF ->
          nodeAt(key, row.get().key().getLong(prefix.size()))
              .map(newer -> BinaryDiffCodec.apply(newer, body));
      default -> Optional.empty();
    };
  }

  // Every version after the block up to the head in one pass, with no canonical checks. A hash
  // mismatch sends the caller to check the versions walked.
  private Optional<Bytes> nodeAtFast(
      final Bytes prefix, final Optional<Bytes> headNode, final List<Bytes> walked) {
    // both bounds are full row keys: the in-memory store orders keys of different length by length
    final byte[] from = keys.firstKeyAfter(prefix, block).toArrayUnsafe();
    final byte[] to =
        Bytes.concatenate(prefix, Bytes.ofUnsignedLong(head), Bytes.repeat((byte) 0xff, TAG_BYTES))
            .toArrayUnsafe();
    final Deque<Bytes> patches = new ArrayDeque<>();
    Bytes whole = null;
    try (var rows = db.streamFromKey(TRIE_BRANCH_STORAGE_ARCHIVE, from, to)) {
      final var iterator = rows.iterator();
      while (iterator.hasNext()) {
        final var row = iterator.next();
        final Bytes rowKey = Bytes.wrap(row.getKey());
        // another node whose key starts with this one
        if (keys.parseSuffix(prefix, rowKey).isEmpty()) {
          continue;
        }
        walked.add(rowKey);
        final byte[] value = row.getValue();
        if (value[0] == NODE_DIFF) {
          patches.push(Bytes.wrap(value, 1, value.length - 1));
          continue;
        }
        if (value[0] != NODE_FULL) {
          return Optional.empty();
        }
        whole = Bytes.wrap(value, 1, value.length - 1);
        break;
      }
    }
    Optional<Bytes> node = whole != null ? Optional.of(whole) : headNode;
    try {
      while (!patches.isEmpty() && node.isPresent()) {
        final Bytes patch = patches.pop();
        node = node.map(n -> BinaryDiffCodec.apply(n, patch));
      }
    } catch (final IllegalArgumentException e) {
      // a diff from a reorged-out fork doesn't fit its base: a miss, so the caller walks canonical
      return Optional.empty();
    }
    return node;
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

  // The provider hands out a view only for a canonical block at or above the coverage floor. The
  // head's root and a kept trie log say nothing about this block: a synced head has no trie logs.
  @Override
  public boolean isWorldStateAvailable(
      final TrieBranchType trieBranchType, final Bytes32 rootHash, final Hash blockHash) {
    return true;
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
    public Optional<Bytes> getTrieNode(final Bytes key, final Bytes32 nodeHash) {
      if (nodeHash.equals(MerkleTrie.EMPTY_TRIE_NODE_HASH)) {
        return Optional.of(MerkleTrie.EMPTY_TRIE_NODE);
      }
      if (isClosedGet()) {
        return Optional.empty();
      }
      // what the frozen block wrote, else the history at the parent's block
      return getComposedWorldStateStorage()
          .get(
              TRIE_BRANCH_STORAGE,
              key,
              persistent -> parentWorldStateStorage.getTrieNode(key, nodeHash))
          .filter(n -> hasHash(n, nodeHash));
    }

    @Override
    public Optional<Bytes> getTrieNodeFromCacheOrStorage(final Bytes key, final Bytes32 nodeHash) {
      return getTrieNode(key, nodeHash);
    }

    @Override
    public Optional<Bytes> getTrieNodeUnsafe(final Bytes key) {
      if (isClosedGet()) {
        return Optional.empty();
      }
      return getComposedWorldStateStorage()
          .get(
              TRIE_BRANCH_STORAGE,
              key,
              persistent -> parentWorldStateStorage.getTrieNodeUnsafe(key));
    }

    @Override
    public boolean isWorldStateAvailable(
        final TrieBranchType trieBranchType, final Bytes32 rootHash, final Hash blockHash) {
      return true;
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
