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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes32;
import org.junit.jupiter.api.Test;

class NodeHashKeyTest {

  @Test
  void equalHashesGiveEqualKeys() {
    final Bytes32 hash = Bytes32.random(new Random(1));
    // the same bytes sliced out of a parent node's RLP
    final Bytes parent = Bytes.concatenate(Bytes.of(0xf9, 0x02, 0x11, 0xa0), hash, Bytes.of(0x80));
    final Bytes32 slice = Bytes32.wrap(parent.slice(4, Bytes32.SIZE));

    assertThat(NodeHashKey.of(slice)).isEqualTo(NodeHashKey.of(hash));
    assertThat(NodeHashKey.of(slice).hashCode()).isEqualTo(NodeHashKey.of(hash).hashCode());
  }

  @Test
  void hashesDifferingInAnyByteGiveDifferentKeys() {
    final Bytes32 hash = Bytes32.random(new Random(2));
    for (int i = 0; i < Bytes32.SIZE; i++) {
      final MutableBytes32 other = hash.mutableCopy();
      other.set(i, (byte) (hash.get(i) ^ 0x01));
      assertThat(NodeHashKey.of(other)).isNotEqualTo(NodeHashKey.of(hash));
    }
  }
}
