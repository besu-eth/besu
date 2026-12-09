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

import org.apache.tuweni.bytes.Bytes32;

/**
 * The hash of a trie node as a cache key: its 32 bytes in four longs.
 *
 * <p>A {@link Bytes32} key is hashed and compared a byte at a time through {@link Bytes32#get}, and
 * a node hash sliced out of its parent's RLP hashes anew on each lookup. This key is hashed and
 * compared in four longs, and holds no other object, which saves a memory read per comparison.
 */
final class NodeHashKey {
  private final long first;
  private final long second;
  private final long third;
  private final long fourth;

  private NodeHashKey(final long first, final long second, final long third, final long fourth) {
    this.first = first;
    this.second = second;
    this.third = third;
    this.fourth = fourth;
  }

  static NodeHashKey of(final Bytes32 hash) {
    return new NodeHashKey(hash.getLong(0), hash.getLong(8), hash.getLong(16), hash.getLong(24));
  }

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) {
      return true;
    }
    return obj instanceof NodeHashKey other
        && first == other.first
        && second == other.second
        && third == other.third
        && fourth == other.fourth;
  }

  @Override
  public int hashCode() {
    // a node hash is a keccak hash: all its bits are evenly spread
    return Long.hashCode(first);
  }
}
