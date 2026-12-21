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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.TrieNodeCapture;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;

import java.util.Optional;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Defines the strategy for storing and retrieving trie nodes in key-value storage. Nodes are
 * addressed by a {@link TrieNodeKey}; implementations can use different key formats or storage
 * segments. This is independent of the flat account/storage database strategies under {@code
 * storage.flat}.
 */
public interface TrieNodeStrategy {

  Optional<Bytes> getTrieNode(SegmentedKeyValueStorage storage, Bytes key, Bytes32 nodeHash);

  void putTrieNode(
      SegmentedKeyValueStorage storage,
      SegmentedKeyValueStorageTransaction transaction,
      Bytes key,
      Bytes32 nodeHash,
      Bytes node);

  void removeTrieNode(
      SegmentedKeyValueStorage storage, SegmentedKeyValueStorageTransaction transaction, Bytes key);

  default NodeLoader wrapNodeLoader(
      final Hash stateRoot, final NodeLoader loader, final Function<Bytes, Bytes> keyOf) {
    return loader;
  }

  default void onBlockPersist(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction,
      final BlockHeader blockHeader) {}

  default void onBeforeCommit(
      final SegmentedKeyValueStorage storage,
      final SegmentedKeyValueStorageTransaction transaction) {}

  default void onRollback(final SegmentedKeyValueStorageTransaction transaction) {}

  /**
   * Whether a persist should capture the trie nodes its state root computation loads and writes,
   * for {@link #onNodesCaptured}. Frozen persists capture too, since a block validated on a frozen
   * copy is not computed again when it later becomes canonical.
   *
   * @return true if captures are wanted
   */
  default boolean capturesNodes() {
    return false;
  }

  /**
   * Called with a block's capture once its state root is verified, before the persist commits.
   *
   * @param blockHeader the block
   * @param capture the nodes the block's state root computation loaded and wrote
   */
  default void onNodesCaptured(final BlockHeader blockHeader, final TrieNodeCapture capture) {}
}
