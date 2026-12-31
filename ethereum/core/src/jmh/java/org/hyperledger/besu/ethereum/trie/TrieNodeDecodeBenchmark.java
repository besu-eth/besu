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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.patricia.BranchNode;
import org.hyperledger.besu.ethereum.trie.patricia.LeafNode;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.StoredNodeFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Decodes stored trie nodes, as {@link org.hyperledger.besu.ethereum.trie.StoredNode} does when the
 * state root computation loads them.
 *
 * <p>The nodes come from an account trie of {@link #ACCOUNTS} random accounts and a storage trie of
 * {@link #SLOTS} random slots: its top levels are branches with all 16 children, the level above
 * the leaves holds sparse branches, as on mainnet. One operation decodes one node of {@link
 * #nodeType}, cycling over all the distinct nodes of that type.
 */
@State(Scope.Benchmark)
@Fork(
    value = 3,
    jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class TrieNodeDecodeBenchmark {

  private static final int ACCOUNTS = 200_000;
  private static final int SLOTS = 50_000;
  private static final int MAX_NODES_PER_TYPE = 4096;

  /** The kind of node to decode. */
  public enum NodeType {
    /** An account-trie branch with all 16 children referenced by hash. */
    FULL_BRANCH,
    /** A branch with fewer than 16 children, the others empty. */
    SPARSE_BRANCH,
    /** An account-trie leaf. */
    ACCOUNT_LEAF,
    /** A storage-trie leaf. */
    STORAGE_LEAF
  }

  @Param({"FULL_BRANCH", "SPARSE_BRANCH", "ACCOUNT_LEAF", "STORAGE_LEAF"})
  public NodeType nodeType;

  private final StoredNodeFactory<Bytes> nodeFactory =
      new StoredNodeFactory<>(
          (location, hash) -> Optional.empty(), Function.identity(), Function.identity());

  private Bytes[] locations;
  private Bytes[] rlps;
  private int next;

  @Setup(Level.Trial)
  public void setUp() {
    final Random random = new Random(42);
    final Map<NodeType, List<Bytes[]>> nodes = new HashMap<>();
    collect(nodes, accountTrieNodes(random), false);
    collect(nodes, storageTrieNodes(random), true);

    final List<Bytes[]> selected = new ArrayList<>(nodes.getOrDefault(nodeType, List.of()));
    if (selected.isEmpty()) {
      throw new IllegalStateException("no node of type " + nodeType);
    }
    Collections.shuffle(selected, random);
    final int count = Math.min(MAX_NODES_PER_TYPE, selected.size());
    locations = new Bytes[count];
    rlps = new Bytes[count];
    for (int i = 0; i < count; i++) {
      locations[i] = selected.get(i)[0];
      // a node read from storage wraps a whole array
      rlps[i] = Bytes.wrap(selected.get(i)[1].toArray());
    }
  }

  @Benchmark
  public void decode(final Blackhole bh) {
    final int i = next;
    next = (i + 1 == rlps.length) ? 0 : i + 1;
    bh.consume(nodeFactory.decode(locations[i], rlps[i]));
  }

  private void collect(
      final Map<NodeType, List<Bytes[]>> nodes,
      final List<Bytes[]> committed,
      final boolean storage) {
    for (final Bytes[] node : committed) {
      final Node<Bytes> decoded = nodeFactory.decode(node[0], node[1]);
      final NodeType type;
      if (decoded instanceof BranchNode<Bytes> branch) {
        final long children =
            branch.getChildren().stream().filter(c -> !(c instanceof NullNode)).count();
        type = children == 16 ? NodeType.FULL_BRANCH : NodeType.SPARSE_BRANCH;
        if (type == NodeType.FULL_BRANCH && storage) {
          continue;
        }
      } else if (decoded instanceof LeafNode) {
        type = storage ? NodeType.STORAGE_LEAF : NodeType.ACCOUNT_LEAF;
      } else {
        continue;
      }
      nodes.computeIfAbsent(type, t -> new ArrayList<>()).add(node);
    }
  }

  private static List<Bytes[]> accountTrieNodes(final Random random) {
    final StoredMerklePatriciaTrie<Bytes, Bytes> trie =
        new StoredMerklePatriciaTrie<>(
            (location, hash) -> Optional.empty(), Function.identity(), Function.identity());
    for (int i = 0; i < ACCOUNTS; i++) {
      final PatriciaTrieAccountValue account =
          new PatriciaTrieAccountValue(
              random.nextInt(1_000),
              Wei.of(random.nextLong(Long.MAX_VALUE)),
              random.nextInt(4) == 0 ? Hash.wrap(Bytes32.random(random)) : Hash.EMPTY_TRIE_HASH,
              random.nextInt(4) == 0 ? Hash.wrap(Bytes32.random(random)) : Hash.EMPTY);
      trie.put(Bytes32.random(random), RLP.encode(account::writeTo));
    }
    return commit(trie);
  }

  private static List<Bytes[]> storageTrieNodes(final Random random) {
    final StoredMerklePatriciaTrie<Bytes, Bytes> trie =
        new StoredMerklePatriciaTrie<>(
            (location, hash) -> Optional.empty(), Function.identity(), Function.identity());
    for (int i = 0; i < SLOTS; i++) {
      final UInt256 value =
          random.nextBoolean()
              ? UInt256.valueOf(random.nextInt(1_000_000))
              : UInt256.fromBytes(Bytes32.random(random));
      trie.put(Bytes32.random(random), RLP.encode(out -> out.writeBytes(value.toMinimalBytes())));
    }
    return commit(trie);
  }

  private static List<Bytes[]> commit(final StoredMerklePatriciaTrie<Bytes, Bytes> trie) {
    final List<Bytes[]> committed = new ArrayList<>();
    trie.commit((location, hash, value) -> committed.add(new Bytes[] {location, value}));
    return committed;
  }
}
