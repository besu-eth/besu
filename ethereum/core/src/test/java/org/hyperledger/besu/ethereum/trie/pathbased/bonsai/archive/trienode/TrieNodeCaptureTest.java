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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.TrieNodeKey;
import org.hyperledger.besu.ethereum.trie.patricia.ParallelStoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TrieNodeCaptureTest {
  private static final Hash ACCOUNT = Hash.hash(Bytes.of(1));
  private static final Bytes VALUE = Bytes.repeat((byte) 0xab, 20);
  // the slot whose removal collapses the branch at 070c0902 into the extension above it
  private static final Bytes32 COLLAPSING = key("070c09020d", 202);

  private final Map<Bytes, Bytes> stored = new HashMap<>();
  private Bytes32 root;

  @BeforeEach
  void storeTrie() {
    final List<Bytes32> keys = new ArrayList<>();
    for (int i = 0; i < 64; i++) {
      keys.add(key(Integer.toHexString(i % 16) + Integer.toHexString(i / 16 + 3), i));
    }
    // siblings of 070c09, so 070c0 is a branch and 070c09 an extension
    for (final String nibble : List.of("1", "2", "3", "4", "5", "6", "7", "f")) {
      keys.add(key("070c0" + nibble, nibble.hashCode()));
    }
    // a branch at 070c090209 and a leaf beside it, under a branch at 070c0902
    keys.add(key("070c090290", 200));
    keys.add(key("070c090291", 201));
    keys.add(COLLAPSING);
    final StoredMerklePatriciaTrie<Bytes, Bytes> trie =
        new StoredMerklePatriciaTrie<>(
            this::load, MerkleTrie.EMPTY_TRIE_NODE_HASH, Function.identity(), Function.identity());
    keys.forEach(k -> trie.put(k, VALUE));
    trie.commit((location, hash, value) -> stored.put(location, value));
    root = trie.getRootHash();
  }

  @Test
  void parallelTrieWriteOfACollapsedChildIsStale() {
    final TrieNodeCapture capture =
        removeAndCommit(
            new ParallelStoredMerklePatriciaTrie<>(
                this::load,
                root,
                Function.identity(),
                Function.identity(),
                ForkJoinPool.commonPool()));

    final Bytes collapsed = TrieNodeKey.of(ACCOUNT, nibbles("070c0902"));
    assertThat(capture.written()).containsKey(collapsed);
    assertThat(capture.stale()).containsExactly(collapsed);
  }

  @Test
  void serialTrieWritesNothingStale() {
    final TrieNodeCapture capture =
        removeAndCommit(
            new StoredMerklePatriciaTrie<>(
                this::load, root, Function.identity(), Function.identity()));

    assertThat(capture.written()).isNotEmpty();
    assertThat(capture.stale()).isEmpty();
  }

  @Test
  void updateWithoutCollapseWritesNothingStale() {
    final MerkleTrie<Bytes, Bytes> trie =
        new ParallelStoredMerklePatriciaTrie<>(
            this::load, root, Function.identity(), Function.identity(), ForkJoinPool.commonPool());
    trie.put(COLLAPSING, Bytes.repeat((byte) 0xcd, 20));
    trie.put(key("070c090290", 200), Bytes.repeat((byte) 0xcd, 20));
    final TrieNodeCapture capture = commit(trie);

    assertThat(capture.written()).hasSizeGreaterThan(3);
    assertThat(capture.stale()).isEmpty();
  }

  @Test
  void emptiedStorageTrieRootIsNotAList() {
    final TrieNodeCapture capture = new TrieNodeCapture();
    capture.written(TrieNodeKey.of(ACCOUNT, Bytes.EMPTY), MerkleTrie.EMPTY_TRIE_NODE);

    assertThat(capture.stale()).isEmpty();
  }

  private TrieNodeCapture removeAndCommit(final MerkleTrie<Bytes, Bytes> trie) {
    trie.remove(COLLAPSING);
    return commit(trie);
  }

  private TrieNodeCapture commit(final MerkleTrie<Bytes, Bytes> trie) {
    final TrieNodeCapture capture = new TrieNodeCapture();
    trie.commit(
        (location, hash, value) -> capture.written(TrieNodeKey.of(ACCOUNT, location), value));
    return capture;
  }

  private Optional<Bytes> load(final Bytes location, final Bytes32 hash) {
    return Optional.ofNullable(stored.get(location));
  }

  private static Bytes32 key(final String prefix, final int seed) {
    final StringBuilder hex = new StringBuilder(prefix);
    final Random random = new Random(seed);
    while (hex.length() < 64) {
      hex.append(Integer.toHexString(random.nextInt(16)));
    }
    return Bytes32.fromHexString(hex.toString());
  }

  private static Bytes nibbles(final String hex) {
    final byte[] out = new byte[hex.length()];
    for (int i = 0; i < out.length; i++) {
      out[i] = (byte) Character.digit(hex.charAt(i), 16);
    }
    return Bytes.wrap(out);
  }
}
