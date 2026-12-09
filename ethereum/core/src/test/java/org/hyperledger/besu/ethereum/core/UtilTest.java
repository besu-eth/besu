/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.core;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.patricia.SimpleMerklePatriciaTrie;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

public class UtilTest {
  @Test
  public void testFastDivCeil() {
    assertThat(Util.fastDivCeiling(0, 3)).isEqualTo(1);
    assertThat(Util.fastDivCeiling(1, 3)).isEqualTo(1);
    assertThat(Util.fastDivCeiling(2, 3)).isEqualTo(1);
    assertThat(Util.fastDivCeiling(3, 3)).isEqualTo(1);

    assertThat(Util.fastDivCeiling(4, 3)).isEqualTo(2);
    assertThat(Util.fastDivCeiling(5, 3)).isEqualTo(2);
    assertThat(Util.fastDivCeiling(6, 3)).isEqualTo(2);

    assertThat(Util.fastDivCeiling(7, 3)).isEqualTo(3);
  }

  @Test
  public void rootFromListOfBytesIsTheRootOfTheIndexedTrie() {
    // around the length from which the list is hashed in parallel, the ends of the runs of 256
    // indices that are built in parallel, where the keys grow a byte, and a large block's length
    for (final int size :
        new int[] {
          1, 127, 128, 129, 255, 256, 257, 511, 512, 513, 767, 768, 769, 25_000, 65_535, 65_536,
          65_537, 65_792, 70_000
        }) {
      final List<Bytes> entries = randomEntries(size);

      assertThat(Util.getRootFromListOfBytes(entries))
          .as("size %d", size)
          .isEqualTo(rootOfIndexedTrie(entries));
    }
  }

  @Test
  public void rootFromListOfBytesWithShortEntriesIsTheRootOfTheIndexedTrie() {
    // nodes shorter than a hash are inlined in their parent
    final List<Bytes> entries = new ArrayList<>();
    for (int i = 0; i < 1_000; i++) {
      entries.add(Bytes.of((byte) i));
    }

    assertThat(Util.getRootFromListOfBytes(entries)).isEqualTo(rootOfIndexedTrie(entries));
  }

  @Test
  public void rootFromListOfBytesWithAnEmptyEntryIsTheRootOfTheIndexedTrie() {
    final List<Bytes> entries = randomEntries(1_000);
    entries.set(600, Bytes.EMPTY);

    assertThat(Util.getRootFromListOfBytes(entries)).isEqualTo(rootOfIndexedTrie(entries));
  }

  @Test
  public void rootFromListOfBytesIsTheSameWithParallelHashingDisabled() {
    final List<Bytes> entries = randomEntries(25_000);
    final Hash parallelRoot = Util.getRootFromListOfBytes(entries);

    Util.setParallelRootHashingEnabled(false);
    try {
      assertThat(Util.getRootFromListOfBytes(entries)).isEqualTo(parallelRoot);
    } finally {
      Util.setParallelRootHashingEnabled(true);
    }
  }

  private static List<Bytes> randomEntries(final int size) {
    final Random random = new Random(size);
    final List<Bytes> entries = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      entries.add(Bytes.random(1 + random.nextInt(200), random));
    }

    return entries;
  }

  private static Hash rootOfIndexedTrie(final List<Bytes> entries) {
    final SimpleMerklePatriciaTrie<Bytes, Bytes> trie = new SimpleMerklePatriciaTrie<>(b -> b);
    for (int i = 0; i < entries.size(); i++) {
      trie.put(Util.indexKey(i), entries.get(i));
    }

    return Hash.wrap(trie.getRootHash());
  }
}
