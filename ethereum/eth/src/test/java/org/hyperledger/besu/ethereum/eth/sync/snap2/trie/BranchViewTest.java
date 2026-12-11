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
package org.hyperledger.besu.ethereum.eth.sync.snap2.trie;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.BranchView.Child;
import org.hyperledger.besu.ethereum.trie.patricia.AscendingCollapsePatriciaTrie;

import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BranchViewTest {

  // walking any trie as branches reaches its leaves, and the subtrie under a location is equal in
  // two tries whose keys under it are the same, whatever the shapes above it
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 17, 300})
  void seesTriesOfAnyShapeAsBranches(final int size) {
    final Random random = new Random(size);
    final NavigableMap<Bytes32, Bytes> leaves = randomLeaves(random, size);
    final Trie trie = Trie.of(leaves);

    final NavigableMap<Bytes32, Bytes> walked = new TreeMap<>();
    trie.walk(trie.root(), Bytes.EMPTY, walked);
    assertThat(walked).isEqualTo(leaves);

    // a second trie with one more key, under the same first nibble as some of the others
    final NavigableMap<Bytes32, Bytes> more = new TreeMap<>(leaves);
    final Bytes32 extra = randomKey(random);
    more.put(extra, Bytes.of(7));
    final Trie other = Trie.of(more);
    final Child[] before = BranchView.children(trie.rootNode());
    final Child[] after = BranchView.children(other.rootNode());
    final int changed = (extra.get(0) >>> 4) & 0x0f;
    for (int i = 0; i < 16; i++) {
      if (i != changed) {
        assertThat(after[i] == null ? null : after[i].ref())
            .as("child %d", i)
            .isEqualTo(before[i] == null ? null : before[i].ref());
      } else {
        assertThat(after[i].ref()).isNotEqualTo(before[i] == null ? null : before[i].ref());
      }
    }
  }

  @Test
  void spreadsTheKeyOfALocation() {
    final Bytes location = Bytes.of(0xa, 0x1);
    assertThat(BranchView.firstKey(location))
        .isEqualTo(Bytes32.fromHexString("0xa1" + "00".repeat(31)));
    assertThat(BranchView.lastKey(location))
        .isEqualTo(Bytes32.fromHexString("0xa1" + "ff".repeat(31)));
    final Bytes32 key = Bytes32.fromHexString("0x" + "5c".repeat(32));
    final byte[] nibbles = new byte[64];
    for (int i = 0; i < 64; i++) {
      nibbles[i] = (byte) (i % 2 == 0 ? 5 : 0xc);
    }
    assertThat(BranchView.key(Bytes.wrap(nibbles))).isEqualTo(key);
    assertThatThrownBy(() -> BranchView.key(location)).isInstanceOf(IllegalArgumentException.class);
  }

  private record Trie(Bytes32 root, Map<Bytes32, Bytes> nodes) {

    static Trie of(final NavigableMap<Bytes32, Bytes> leaves) {
      final Map<Bytes32, Bytes> nodes = new HashMap<>();
      final AscendingCollapsePatriciaTrie trie =
          new AscendingCollapsePatriciaTrie((location, hash, node) -> nodes.put(hash, node));
      leaves.forEach(trie::insert);
      return new Trie(trie.rootHash(), nodes);
    }

    Bytes rootNode() {
      return nodes.get(root);
    }

    void walk(final Bytes32 hash, final Bytes location, final Map<Bytes32, Bytes> leaves) {
      walkNode(nodes.get(hash), location, leaves);
    }

    private void walkNode(
        final Bytes node, final Bytes location, final Map<Bytes32, Bytes> leaves) {
      if (location.size() == BranchView.KEY_NIBBLES) {
        leaves.put(BranchView.key(location), BranchView.leafValue(node));
        return;
      }
      final Child[] children = BranchView.children(node);
      for (int i = 0; i < 16; i++) {
        if (children[i] != null) {
          final Bytes child =
              children[i].node() != null ? children[i].node() : nodes.get(children[i].hash());
          walkNode(child, Bytes.concatenate(location, Bytes.of(i)), leaves);
        }
      }
    }
  }

  private static NavigableMap<Bytes32, Bytes> randomLeaves(final Random random, final int size) {
    final NavigableMap<Bytes32, Bytes> leaves = new TreeMap<>();
    while (leaves.size() < size) {
      final byte[] value = new byte[1 + random.nextInt(70)];
      random.nextBytes(value);
      leaves.put(randomKey(random), Bytes.wrap(value));
    }
    return leaves;
  }

  private static Bytes32 randomKey(final Random random) {
    final byte[] key = new byte[32];
    random.nextBytes(key);
    return Bytes32.wrap(key);
  }
}
