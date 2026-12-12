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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Reads account trie nodes through {@link BonsaiCachedMerkleTrieLoader} after the preloader cached
 * them, as the state root computation does.
 *
 * <p>The preloader walks to each of {@link #ACCOUNTS} accounts, which caches every node of the
 * trie. Each read looks a node up with a hash freshly sliced out of its parent's RLP, as a node
 * decoded from storage references its children. All reads hit the cache.
 */
@State(Scope.Benchmark)
@Fork(
    value = 3,
    jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class CachedMerkleTrieLoaderBenchmark {

  // ~80k trie nodes, which fit the loader's 100k account node cache
  private static final int ACCOUNTS = 60_000;
  private static final int HASH_REF_SIZE = 33;

  private BonsaiWorldStateKeyValueStorage storage;
  private BonsaiCachedMerkleTrieLoader loader;
  private Bytes[] locations;
  // the nodes' hashes, each behind a 0xa0 prefix as in a branch node's RLP
  private byte[] hashRefs;

  @Setup(Level.Trial)
  public void setUp() {
    final Random random = new Random(42);
    storage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG);
    final MerkleTrie<Bytes, Bytes> trie =
        new StoredMerklePatriciaTrie<>(
            (location, hash) -> Optional.empty(), Function.identity(), Function.identity());
    final List<Address> addresses = new ArrayList<>(ACCOUNTS);
    for (int i = 0; i < ACCOUNTS; i++) {
      final Address address = Address.wrap(Bytes.random(Address.SIZE, random));
      addresses.add(address);
      final PatriciaTrieAccountValue account =
          new PatriciaTrieAccountValue(
              random.nextInt(1_000),
              Wei.of(random.nextLong(Long.MAX_VALUE)),
              Hash.EMPTY_TRIE_HASH,
              Hash.EMPTY);
      trie.put(address.addressHash().getBytes(), RLP.encode(account::writeTo));
    }
    final List<Bytes> nodeLocations = new ArrayList<>();
    final List<Bytes32> nodeHashes = new ArrayList<>();
    final BonsaiWorldStateKeyValueStorage.Updater updater = storage.updater();
    trie.commit(
        (location, hash, value) -> {
          updater.putTrieNode(location, hash, value);
          nodeLocations.add(location);
          nodeHashes.add(hash);
        });
    updater.commit();

    loader = new BonsaiCachedMerkleTrieLoader(new NoOpMetricsSystem());
    final Hash root = Hash.wrap(trie.getRootHash());
    for (final Address address : addresses) {
      loader.cacheAccountNodes(storage, root, address);
    }

    locations = nodeLocations.toArray(Bytes[]::new);
    hashRefs = new byte[nodeHashes.size() * HASH_REF_SIZE];
    final MutableBytes refs = MutableBytes.wrap(hashRefs);
    for (int i = 0; i < nodeHashes.size(); i++) {
      hashRefs[i * HASH_REF_SIZE] = (byte) 0xa0;
      nodeHashes.get(i).copyTo(refs, i * HASH_REF_SIZE + 1);
    }

    // every read must hit, or this measures the storage instead: check against an empty one
    try (BonsaiWorldStateKeyValueStorage emptyStorage =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG)) {
      for (int i = 0; i < locations.length; i++) {
        if (loader
            .getAccountStateTrieNode(
                emptyStorage, locations[i], Bytes32.wrap(hashRefs, i * HASH_REF_SIZE + 1))
            .isEmpty()) {
          throw new IllegalStateException("node " + i + " was not cached");
        }
      }
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws Exception {
    storage.close();
  }

  /** The reading thread's position in a random walk over the nodes. */
  @State(Scope.Thread)
  public static class Cursor {
    private long seed = System.nanoTime() | 1;

    int next(final int bound) {
      // xorshift: cheap next to a cache read
      seed ^= seed << 13;
      seed ^= seed >>> 7;
      seed ^= seed << 17;
      return (int) ((seed >>> 1) % bound);
    }
  }

  @Benchmark
  @Threads(1)
  public Optional<Bytes> cachedNodeOneThread(final Cursor cursor) {
    return read(cursor);
  }

  @Benchmark
  @Threads(8)
  public Optional<Bytes> cachedNodeEightThreads(final Cursor cursor) {
    return read(cursor);
  }

  private Optional<Bytes> read(final Cursor cursor) {
    final int i = cursor.next(locations.length);
    return loader.getAccountStateTrieNode(
        storage, locations[i], Bytes32.wrap(hashRefs, i * HASH_REF_SIZE + 1));
  }
}
