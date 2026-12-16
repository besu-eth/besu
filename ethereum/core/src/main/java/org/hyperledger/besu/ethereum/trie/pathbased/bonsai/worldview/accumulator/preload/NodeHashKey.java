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

/** A trie node hash as a cache key, hashed and compared as four longs. */
record NodeHashKey(long first, long second, long third, long fourth) {

  static NodeHashKey of(final Bytes32 hash) {
    return new NodeHashKey(hash.getLong(0), hash.getLong(8), hash.getLong(16), hash.getLong(24));
  }

  @Override
  public int hashCode() {
    // a node hash is a keccak hash: all its bits are evenly spread
    return Long.hashCode(first);
  }
}
