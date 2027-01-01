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
package org.hyperledger.besu.ethereum.trie;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.jspecify.annotations.Nullable;

/** A stored child of a branch, which builds its location only when asked for it. */
final class StoredBranchChild<V> extends StoredNode<V> {

  private final byte index;

  StoredBranchChild(
      final NodeFactory<V> nodeFactory,
      final @Nullable Bytes branchLocation,
      final byte index,
      final Bytes32 hash) {
    // holds its branch's location, so it takes no more memory than a StoredNode
    super(nodeFactory, branchLocation, hash);
    this.index = index;
  }

  @Override
  @Nullable Bytes location() {
    final Bytes branchLocation = super.location();
    return branchLocation == null ? null : TrieBytes.append(branchLocation, index);
  }
}
