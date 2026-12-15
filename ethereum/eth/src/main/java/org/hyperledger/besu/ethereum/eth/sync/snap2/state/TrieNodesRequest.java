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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SnapMessages;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SyncRequest;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Requests trie nodes by path at a state root, over snap/1 only. The nodes come back in the order
 * asked and may skip some, as a server leaves out those it lacks; each is matched by its hash.
 */
final class TrieNodesRequest implements SyncRequest<List<Bytes>> {

  /**
   * A node to fetch.
   *
   * @param account the account of the storage trie, null for the account trie
   * @param location the nibbles of its path
   * @param hash its hash
   */
  record NodeRef(Bytes32 account, Bytes location, Bytes32 hash) {}

  private final BlockHeader target;
  private final List<NodeRef> nodes;
  private final long bytes;

  /**
   * Creates a request; the storage nodes of one account asked one after the other share a path set.
   */
  TrieNodesRequest(final BlockHeader target, final List<NodeRef> nodes, final long bytes) {
    this.target = target;
    this.nodes = List.copyOf(nodes);
    this.bytes = bytes;
  }

  /** Returns the nodes asked, in the order of the response. */
  List<NodeRef> nodes() {
    return nodes;
  }

  @Override
  public Protocol protocol() {
    return Protocol.SNAP1;
  }

  @Override
  public Priority priority() {
    return Priority.PIVOT;
  }

  @Override
  public long minimumPeerHeight() {
    return target.getNumber();
  }

  @Override
  public String name() {
    return "trie_nodes";
  }

  @Override
  public MessageData message(final EthPeer peer) {
    final List<List<Bytes>> pathSets = new ArrayList<>();
    List<Bytes> storagePaths = null;
    Bytes32 storageAccount = null;
    for (final NodeRef node : nodes) {
      final Bytes path = CompactEncoding.encode(node.location());
      if (node.account() == null) {
        pathSets.add(List.of(path));
        storagePaths = null;
      } else {
        if (storagePaths == null || !node.account().equals(storageAccount)) {
          storagePaths = new ArrayList<>();
          storagePaths.add(node.account());
          storageAccount = node.account();
          pathSets.add(storagePaths);
        }
        storagePaths.add(path);
      }
    }
    return SnapMessages.getTrieNodes(
        Bytes32.wrap(target.getStateRoot().getBytes()), pathSets, bytes);
  }

  /** Returns the nodes served, aligned with {@link #nodes()}, null for those left out. */
  @Override
  public List<Bytes> decode(final MessageData response, final EthPeer peer) {
    final Bytes[] served = new Bytes[nodes.size()];
    int next = 0;
    int count = 0;
    for (final Bytes node : SnapMessages.trieNodes(response)) {
      if (node.isEmpty()) {
        // a server marks a node it lacks so
        continue;
      }
      final Bytes32 hash = Bytes32.wrap(Hash.hash(node).getBytes());
      while (next < nodes.size() && !nodes.get(next).hash().equals(hash)) {
        next++;
      }
      if (next == nodes.size()) {
        throw new InvalidResponseException("unrequested or unordered trie node", true);
      }
      // a copy, as the node slices the whole message
      served[next++] = node.copy();
      count++;
    }
    if (count == 0) {
      throw new EmptyResponseException("no trie node at root " + target.getStateRoot());
    }
    return Arrays.asList(served);
  }
}
