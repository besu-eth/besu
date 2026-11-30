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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * What a heal found between the persisted state and a newer pivot: the flat changes within the
 * persisted ranges, the nodes of the new tries there, and the storages and bytecodes the download
 * must fetch or rebase. Filled by one walk at a time, then applied at once.
 */
final class HealedState {

  /**
   * A node of a new trie, of the storage trie of {@code account} or of the account trie if null.
   */
  record Node(Bytes32 account, Bytes location, Bytes32 hash, Bytes rlp) {}

  /**
   * The new root of a pending storage whose persisted ranges the heal brought to it.
   *
   * @param root the storage root at the new pivot
   * @param rootNode the root node of the trie of the persisted ranges, null when none is persisted
   */
  record Rebase(Bytes32 root, Bytes rootNode) {}

  // accounts written, by hash, and accounts removed
  final TreeMap<Bytes32, Bytes> accounts = new TreeMap<>();
  final TreeSet<Bytes32> removedAccounts = new TreeSet<>();
  // slots written, or removed when null, by account then slot
  final TreeMap<Bytes32, TreeMap<Bytes32, Bytes32>> slots = new TreeMap<>();
  // storages to drop before the slots are written: removed, emptied or downloaded again
  final Set<Bytes32> droppedStorages = new LinkedHashSet<>();
  final List<Node> nodes = new ArrayList<>();
  // root nodes of complete storages, written after every other node
  final List<Node> storageRoots = new ArrayList<>();
  final Map<Bytes32, Rebase> rebases = new LinkedHashMap<>();
  // storages to download by ranges, by account, with their root at the new pivot
  final Map<Bytes32, Bytes32> newStorages = new LinkedHashMap<>();
  final Set<Bytes32> codeHashes = new LinkedHashSet<>();
  long healedStorages;
  long fetchedNodes;
  long fetchedBytes;

  void putSlot(final Bytes32 account, final Bytes32 slot, final Bytes32 value) {
    slots.computeIfAbsent(account, unused -> new TreeMap<>()).put(slot, value);
  }

  long slotCount() {
    return slots.values().stream().mapToLong(Map::size).sum();
  }
}
