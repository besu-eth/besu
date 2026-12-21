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
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveFlatHistoryKeys.SUFFIX_BYTES;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.flat.ArchiveFlatHistoryKeys.TAG_BYTES;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_DIFF;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_FULL;
import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter.NODE_SEPARATOR;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.BinaryDiffCodec;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.cache.FlatDbCacheManager;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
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
   */
  public ArchiveHistoricalStorage(
      final BonsaiWorldStateKeyValueStorage head,
      final SnappedKeyValueStorage snapshot,
      final long block,
      final long headBlock,
      final CanonicalHashes canonical) {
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
    Bytes seek = keys.firstKeyAfter(prefix, block);
    while (true) {
      final Optional<SegmentedKeyValueStorage.NearestKeyValue> entry =
          db.getNearestAfter(history, seek);
      if (entry.isEmpty()) {
        return Optional.empty();
      }
      final Bytes key = entry.get().key();
      final Optional<ArchiveFlatHistoryKeys.RowSuffix> suffix = keys.parseSuffix(prefix, key);
      if (suffix.isEmpty()) {
        return Optional.empty();
      }
      if (canonical.hashAt(suffix.get().block()).filter(suffix.get()::matchesTag).isPresent()) {
        return Optional.of(entry.get().value().orElse(new byte[0]));
      }
      // a row of a block off the canonical chain: step past it
      seek = Bytes.concatenate(key, Bytes.of(0));
    }
  }

  private boolean isCanonical(final long rowBlock, final Bytes tag) {
    final ArchiveFlatHistoryKeys.RowSuffix suffix =
        new ArchiveFlatHistoryKeys.RowSuffix(rowBlock, tag);
    return canonical.hashAt(rowBlock).filter(suffix::matchesTag).isPresent();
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
    final List<Bytes> walked = new ArrayList<>();
    final Optional<Bytes> raw = nodeAtFast(key, head, walked);
    Optional<Bytes> node = raw.filter(n -> hasHash(n, nodeHash));
    if (node.isEmpty() && !allCanonical(walked)) {
      node = nodeAt(key, block).filter(n -> hasHash(n, nodeHash));
    }
    return node;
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

  // The node's first canonical version after the block, or the head node if it has none. A storage
  // trie node's key starts with an account hash, so an account node's prefix can match the rows of
  // other nodes: those are skipped, and the walk ends at the head block, past which no row of
  // this node exists.
  private Optional<Bytes> nodeAt(final Bytes key, final long at) {
    final Bytes prefix = Bytes.concatenate(key, NODE_SEPARATOR);
    Bytes seek =
        Bytes.concatenate(prefix, Bytes.ofUnsignedLong(at + 1), Bytes.wrap(new byte[TAG_BYTES]));
    while (true) {
      final Optional<SegmentedKeyValueStorage.NearestKeyValue> entry =
          db.getNearestAfter(TRIE_BRANCH_STORAGE_ARCHIVE, seek)
              .filter(n -> n.key().size() >= prefix.size() + 8)
              .filter(n -> n.key().slice(0, prefix.size()).equals(prefix))
              .filter(n -> n.key().slice(prefix.size(), 8).toLong() <= head);
      if (entry.isEmpty()) {
        return db.get(TRIE_BRANCH_STORAGE, key.toArrayUnsafe()).map(Bytes::wrap);
      }
      final Bytes rowKey = entry.get().key();
      final long rowBlock = rowKey.slice(prefix.size(), 8).toLong();
      if (rowKey.size() != prefix.size() + SUFFIX_BYTES
          || !isCanonical(rowBlock, rowKey.slice(prefix.size() + 8, TAG_BYTES))) {
        seek = Bytes.concatenate(rowKey, Bytes.of(0));
        continue;
      }
      final Bytes value = Bytes.wrap(entry.get().value().orElse(new byte[0]));
      final Bytes body = value.slice(1);
      return switch (value.get(0)) {
        case NODE_FULL -> Optional.of(body);
        case NODE_DIFF -> nodeAt(key, rowBlock).map(newer -> BinaryDiffCodec.apply(newer, body));
        default -> Optional.empty();
      };
    }
  }

  // Every version after the block up to the head in one pass, with no canonical checks. A hash
  // mismatch sends the caller to check the versions walked.
  private Optional<Bytes> nodeAtFast(
      final Bytes key, final Optional<Bytes> headNode, final List<Bytes> walked) {
    final Bytes prefix = Bytes.concatenate(key, NODE_SEPARATOR);
    // both bounds are full row keys: the in-memory store orders keys of different length by length
    final byte[] from =
        Bytes.concatenate(prefix, Bytes.ofUnsignedLong(block + 1), Bytes.wrap(new byte[TAG_BYTES]))
            .toArrayUnsafe();
    final byte[] to =
        Bytes.concatenate(prefix, Bytes.ofUnsignedLong(head), Bytes.repeat((byte) 0xff, TAG_BYTES))
            .toArrayUnsafe();
    final Deque<Bytes> patches = new ArrayDeque<>();
    Bytes whole = null;
    try (var rows = db.streamFromKey(TRIE_BRANCH_STORAGE_ARCHIVE, from, to)) {
      final var iterator = rows.iterator();
      while (iterator.hasNext()) {
        final var row = iterator.next();
        // another node whose key starts with this one
        if (row.getKey().length != prefix.size() + SUFFIX_BYTES) {
          continue;
        }
        walked.add(Bytes.wrap(row.getKey(), prefix.size(), SUFFIX_BYTES));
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

  // each walked version is block(8) followed by the tag
  private boolean allCanonical(final List<Bytes> walked) {
    for (final Bytes version : walked) {
      if (!isCanonical(version.slice(0, 8).toLong(), version.slice(8, TAG_BYTES))) {
        return false;
      }
    }
    return true;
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
