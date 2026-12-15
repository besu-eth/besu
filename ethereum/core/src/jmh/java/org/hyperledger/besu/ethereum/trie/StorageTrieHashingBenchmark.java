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

import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.trie.patricia.ParallelStoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;

import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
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

/** Commits the storage tries a block changes, each in a task of the storage trie pool. */
@State(Scope.Benchmark)
@Fork(jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class StorageTrieHashingBenchmark {

  private static final int BLOCKS = 32;
  private static final NodeUpdater DISCARD = (location, hash, value) -> {};

  @Param({"300"})
  public int storageTries;

  @Param({"3"})
  public int slotsPerTrie;

  private final Map<Bytes32, Bytes> nodes = new ConcurrentHashMap<>();
  private Bytes32[] storageRoots;
  private Bytes32[][][] blockSlots;
  private int block;

  @Setup(Level.Trial)
  public void setUp() {
    final Random random = new Random(42);
    storageRoots = new Bytes32[storageTries];
    final Bytes32[][] slots = new Bytes32[storageTries][];
    for (int t = 0; t < storageTries; t++) {
      // tries of 50 to 5,049 slots
      slots[t] = new Bytes32[50 + random.nextInt(5000)];
      final MerkleTrie<Bytes, Bytes> trie =
          new StoredMerklePatriciaTrie<>(this::loadNode, Function.identity(), Function.identity());
      for (int i = 0; i < slots[t].length; i++) {
        slots[t][i] = Bytes32.random(random);
        trie.put(slots[t][i], Bytes.random(1 + random.nextInt(32), random));
      }
      trie.commit((location, hash, value) -> nodes.put(hash, value));
      storageRoots[t] = trie.getRootHash();
    }

    blockSlots = new Bytes32[BLOCKS][storageTries][slotsPerTrie];
    for (int b = 0; b < BLOCKS; b++) {
      for (int t = 0; t < storageTries; t++) {
        for (int s = 0; s < slotsPerTrie; s++) {
          blockSlots[b][t][s] = slots[t][random.nextInt(slots[t].length)];
        }
      }
    }
  }

  @Benchmark
  public int storageRoots() {
    block = (block + 1) % BLOCKS;
    final int b = block;
    final CompletableFuture<?>[] roots = new CompletableFuture<?>[storageTries];
    for (int t = 0; t < storageTries; t++) {
      final int trieIndex = t;
      roots[t] =
          CompletableFuture.supplyAsync(
              () -> storageRoot(b, trieIndex), BlockProcessingExecutors.storageTrieExecutor());
    }
    int hashes = 0;
    for (final CompletableFuture<?> root : roots) {
      hashes += ((Bytes32) root.join()).get(0);
    }
    return hashes;
  }

  private Bytes32 storageRoot(final int b, final int trieIndex) {
    final MerkleTrie<Bytes, Bytes> trie =
        new ParallelStoredMerklePatriciaTrie<>(
            this::loadNode,
            storageRoots[trieIndex],
            Function.identity(),
            Function.identity(),
            BlockProcessingExecutors.storageTrieForkJoinPool());
    for (final Bytes32 slot : blockSlots[b][trieIndex]) {
      trie.put(slot, Bytes.of(b + 1, trieIndex & 0xff));
    }
    trie.commit(DISCARD);
    return trie.getRootHash();
  }

  private Optional<Bytes> loadNode(final Bytes location, final Bytes32 hash) {
    return Optional.ofNullable(nodes.get(hash));
  }
}
