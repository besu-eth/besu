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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Trie nodes fetched by the heals, by hash, the least recently used dropped past a size. A node is
 * the same in every trie that holds it, so a heal tried again at a newer pivot fetches only what
 * changed since the attempt that failed.
 */
final class TrieNodeCache {

  private final long maxBytes;
  // guarded by this, in access order
  private final LinkedHashMap<Bytes32, Bytes> nodes = new LinkedHashMap<>(1024, 0.75f, true);
  private long bytes;

  TrieNodeCache(final long maxBytes) {
    this.maxBytes = maxBytes;
  }

  synchronized Bytes get(final Bytes32 hash) {
    return nodes.get(hash);
  }

  synchronized void put(final Bytes32 hash, final Bytes node) {
    if (nodes.putIfAbsent(hash, node) != null) {
      return;
    }
    bytes += Bytes32.SIZE + node.size();
    final Iterator<Map.Entry<Bytes32, Bytes>> eldest = nodes.entrySet().iterator();
    while (bytes > maxBytes && eldest.hasNext()) {
      bytes -= Bytes32.SIZE + eldest.next().getValue().size();
      eldest.remove();
    }
  }

  synchronized void clear() {
    nodes.clear();
    bytes = 0;
  }
}
