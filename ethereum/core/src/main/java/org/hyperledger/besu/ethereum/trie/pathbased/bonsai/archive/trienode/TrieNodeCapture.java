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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The trie nodes one state root computation loaded and wrote, keyed by trie node key. A written
 * node's prior is the node loaded at its key, since every node on a changed path is loaded first; a
 * loaded node that was not written was dropped by the block.
 */
public class TrieNodeCapture {
  private static final int BRANCH_ITEMS = 17;
  private final Map<Bytes, Bytes> loaded = new ConcurrentHashMap<>();
  private final Map<Bytes, Bytes> written = new ConcurrentHashMap<>();

  public void loaded(final Bytes key, final Bytes node) {
    // the first load is the parent state's node
    loaded.putIfAbsent(key, node);
  }

  public void written(final Bytes key, final Bytes node) {
    written.put(key, node);
  }

  /** Adds what another computation of the same block captured. */
  public void addAll(final TrieNodeCapture other) {
    other.loaded.forEach(loaded::putIfAbsent);
    written.putAll(other.written);
  }

  public Map<Bytes, Bytes> loaded() {
    return loaded;
  }

  public Map<Bytes, Bytes> written() {
    return written;
  }

  /**
   * Written nodes no written node references. A changed node's parent changes too, so a node in the
   * new trie is referenced by a written node or is a root; the parallel trie also writes a child
   * before folding it into its parent extension, leaving it unreached.
   */
  public Set<Bytes> stale() {
    final Set<Bytes> referenced = new HashSet<>();
    written.values().forEach(node -> addChildHashes(node, referenced));
    final Set<Bytes> stale = new HashSet<>();
    written.forEach(
        (key, node) -> {
          if (!TrieNodeKey.location(key).isEmpty()
              && !referenced.contains(Hash.hash(node).getBytes())) {
            stale.add(key);
          }
        });
    return stale;
  }

  private static void addChildHashes(final Bytes node, final Set<Bytes> out) {
    final RLPInput in = RLP.input(node);
    // an emptied storage trie writes the empty node as its root, which has no children
    if (!in.nextIsList()) {
      return;
    }
    final int items = in.enterList();
    if (items == BRANCH_ITEMS) {
      for (int i = 0; i < BRANCH_ITEMS - 1; i++) {
        addIfHash(in, out);
      }
    } else if (items == 2) {
      final Bytes path = in.readBytes();
      // an extension's flag nibble is 0 or 1; a leaf has no child
      if (!path.isEmpty() && (path.get(0) & 0xf0) < 0x20) {
        addIfHash(in, out);
      }
    }
  }

  private static void addIfHash(final RLPInput in, final Set<Bytes> out) {
    if (in.nextIsList()) {
      // an embedded child is under 32 bytes, too short to hold a hash
      in.skipNext();
      return;
    }
    final Bytes child = in.readBytes();
    if (child.size() == Bytes32.SIZE) {
      out.add(child);
    }
  }
}
