/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.proof;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.TrieGenerator;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.RangeStorageEntriesCollector;
import org.hyperledger.besu.ethereum.trie.TrieIterator;
import org.hyperledger.besu.ethereum.trie.forest.storage.ForestWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.patricia.SimpleMerklePatriciaTrie;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class WorldStateRangeProofProviderTest {

  private static final Bytes32 MAX_RANGE =
      Bytes32.wrap(
          Hash.fromHexString("0x0fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
              .getBytes());
  private static final ForestWorldStateKeyValueStorage worldStateKeyValueStorage =
      new ForestWorldStateKeyValueStorage(new InMemoryKeyValueStorage());

  private WorldStateStorageCoordinator worldStateStorageCoordinator;
  private static WorldStateProofProvider worldStateProofProvider;

  @BeforeEach
  public void setup() {
    worldStateStorageCoordinator = new WorldStateStorageCoordinator(worldStateKeyValueStorage);
    worldStateProofProvider = new WorldStateProofProvider(worldStateStorageCoordinator);
  }

  @Test
  public void rangeProofValidationNominalCase() {
    final MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);
    // collect accounts in range
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 10, Integer.MAX_VALUE);
    final TrieIterator<Bytes> visitor = RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> accounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, visitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));
    // generate the proof
    final List<Bytes> proofs =
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), Bytes32.wrap(Hash.ZERO.getBytes()));
    proofs.addAll(
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), accounts.lastKey()));

    // validate the range proof
    boolean isValidRangeProof =
        worldStateProofProvider.isValidRangeProof(
            Bytes32.ZERO, accounts.lastKey(), accountStateTrie.getRootHash(), proofs, accounts);
    assertThat(isValidRangeProof).isTrue();
  }

  @Test
  public void rangeProofValidationMissingAccount() {
    MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);
    // collect accounts in range
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 10, Integer.MAX_VALUE);
    final TrieIterator<Bytes> visitor = RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> accounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, visitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));

    // generate the proof
    final List<Bytes> proofs =
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), Bytes32.wrap(Hash.ZERO.getBytes()));
    proofs.addAll(
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), accounts.lastKey()));

    // remove an account
    final Iterator<Map.Entry<Bytes32, Bytes>> iterator = accounts.entrySet().iterator();
    int i = 0;
    while (iterator.hasNext()) {
      iterator.next();
      i++;
      if (i == 7) iterator.remove();
    }
    // validate the range proof
    boolean isValidRangeProof =
        worldStateProofProvider.isValidRangeProof(
            Bytes32.ZERO, accounts.lastKey(), accountStateTrie.getRootHash(), proofs, accounts);
    assertThat(isValidRangeProof).isFalse();
  }

  @Test
  public void rangeProofValidationNoMonotonicIncreasing() {
    MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);

    // generate the invalid proof
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 12, Integer.MAX_VALUE);
    final TrieIterator<Bytes> invalidVisitor =
        RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> accounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, invalidVisitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));
    final List<Bytes> proofs =
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), Bytes32.wrap(Hash.ZERO.getBytes()));
    proofs.addAll(
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(accountStateTrie.getRootHash()), accounts.lastKey()));

    accounts.remove(Bytes32.wrap(Hash.ZERO.getBytes()));

    accounts.putIfAbsent(Bytes32.wrap(Hash.ZERO.getBytes()), Bytes.EMPTY);
    // validate the range proof
    boolean isValidRangeProof =
        worldStateProofProvider.isValidRangeProof(
            Bytes32.ZERO,
            accounts.lastKey(),
            accountStateTrie.getRootHash(),
            new ArrayList<>(),
            accounts);
    assertThat(isValidRangeProof).isFalse();
  }

  @Test
  public void rangeProofValidationEmptyProof() {
    MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);

    // generate the invalid proof
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 15, Integer.MAX_VALUE);
    final TrieIterator<Bytes> invalidVisitor =
        RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> accounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, invalidVisitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));

    // validate the range proof
    boolean isValidRangeProof =
        worldStateProofProvider.isValidRangeProof(
            Bytes32.ZERO,
            accounts.lastKey(),
            accountStateTrie.getRootHash(),
            new ArrayList<>(),
            accounts);
    assertThat(isValidRangeProof).isTrue();
  }

  @Test
  public void rangeProofValidationInvalidEmptyProof() {
    MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);

    // generate the invalid proof
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 9, Integer.MAX_VALUE);
    final TrieIterator<Bytes> invalidVisitor =
        RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> accounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, invalidVisitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));

    // validate the range proof
    boolean isValidRangeProof =
        worldStateProofProvider.isValidRangeProof(
            Bytes32.ZERO,
            accounts.lastKey(),
            accountStateTrie.getRootHash(),
            new ArrayList<>(),
            accounts);
    assertThat(isValidRangeProof).isFalse();
  }

  @Test
  public void rangeProofValidationKeyBeforeStartKey() {
    final MerkleTrie<Bytes, Bytes> accountStateTrie =
        TrieGenerator.generateTrie(worldStateStorageCoordinator, 15);
    final Bytes32 rootHash = accountStateTrie.getRootHash();
    // collect all accounts
    final RangeStorageEntriesCollector collector =
        RangeStorageEntriesCollector.createCollector(
            Bytes32.wrap(Hash.ZERO.getBytes()), MAX_RANGE, 15, Integer.MAX_VALUE);
    final TrieIterator<Bytes> visitor = RangeStorageEntriesCollector.createVisitor(collector);
    final TreeMap<Bytes32, Bytes> allAccounts =
        (TreeMap<Bytes32, Bytes>)
            accountStateTrie.entriesFrom(
                root ->
                    RangeStorageEntriesCollector.collectEntries(
                        collector, visitor, root, Bytes32.wrap(Hash.ZERO.getBytes())));

    // the start key is absent and directly follows an existing key, so its proof of absence
    // ends at the leaf of that preceding key
    final Bytes32 precedingKey = (Bytes32) allAccounts.keySet().toArray()[5];
    final Bytes32 startKey = UInt256.fromBytes(precedingKey).add(1).toBytes();
    final TreeMap<Bytes32, Bytes> accounts =
        new TreeMap<>(allAccounts.subMap(precedingKey, true, allAccounts.lastKey(), true));

    final List<Bytes> proofs =
        worldStateProofProvider.getAccountProofRelatedNodes(Hash.wrap(rootHash), startKey);
    proofs.addAll(
        worldStateProofProvider.getAccountProofRelatedNodes(
            Hash.wrap(rootHash), accounts.lastKey()));

    // the range starting at the start key is valid
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey,
                accounts.lastKey(),
                rootHash,
                proofs,
                new TreeMap<>(accounts.tailMap(startKey))))
        .isTrue();
    // the same range led by the preceding key is not
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, accounts.lastKey(), rootHash, proofs, accounts))
        .isFalse();
  }

  @Test
  public void rangeProofValidationMissingStartKeyProof() {
    final Bytes32 key1 = Bytes32.fromHexString("0x30" + "00".repeat(30) + "01");
    final Bytes32 key2 = Bytes32.fromHexString("0x5a" + "00".repeat(30) + "02");
    final Bytes32 key3 = Bytes32.fromHexString("0x5c" + "00".repeat(30) + "03");
    final Bytes32 key4 = Bytes32.fromHexString("0x70" + "00".repeat(30) + "04");
    // the start key shares its first nibble with key2 and key3
    final Bytes32 startKey = Bytes32.fromHexString("0x58" + "00".repeat(30) + "01");
    final SimpleMerklePatriciaTrie<Bytes, Bytes> trie =
        new SimpleMerklePatriciaTrie<>(Function.identity());
    final TreeMap<Bytes32, Bytes> accounts = new TreeMap<>();
    for (Bytes32 key : List.of(key1, key2, key3, key4)) {
      trie.put(key, key);
      accounts.put(key, key);
    }
    final Bytes32 rootHash = trie.getRootHash();
    final List<Bytes> startProof =
        new ArrayList<>(trie.getValueWithProof(startKey).getProofRelatedNodes());
    final List<Bytes> lastProof =
        new ArrayList<>(trie.getValueWithProof(key4).getProofRelatedNodes());

    // the range from the start key with both proofs is valid
    final List<Bytes> proofs = new ArrayList<>(startProof);
    proofs.addAll(lastProof);
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, MAX_RANGE, rootHash, proofs, new TreeMap<>(accounts.tailMap(startKey))))
        .isTrue();
    // without the proof of the start key, a range that skips key2 and key3 is not
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, MAX_RANGE, rootHash, lastProof, new TreeMap<>(accounts.tailMap(key4))))
        .isFalse();
    // nor is an empty range proven by the root node alone
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, MAX_RANGE, rootHash, startProof.subList(0, 1), new TreeMap<>()))
        .isFalse();

    // a range that continues after key2 starts at key2 + 1, whose path ends at the leaf of key2
    final Bytes32 continuationKey = Bytes32.fromHexString("0x5a" + "00".repeat(30) + "03");
    final TreeMap<Bytes32, Bytes> continuation = new TreeMap<>(accounts.tailMap(key3));
    final List<Bytes> continuationProofs =
        new ArrayList<>(trie.getValueWithProof(continuationKey).getProofRelatedNodes());
    continuationProofs.addAll(lastProof);
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                continuationKey, MAX_RANGE, rootHash, continuationProofs, continuation))
        .isTrue();
    // the proof of key3, the first key, does not hold the leaf of key2
    final List<Bytes> firstKeyProofs =
        new ArrayList<>(trie.getValueWithProof(key3).getProofRelatedNodes());
    firstKeyProofs.addAll(lastProof);
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                continuationKey, MAX_RANGE, rootHash, firstKeyProofs, continuation))
        .isFalse();
  }

  @ParameterizedTest
  @CsvSource({"0x50, 0x5710, 0x5720", "0x57, 0x57a1, 0x57a2"})
  public void rangeProofValidationSkippedExtensionNode(
      final String startPrefix, final String firstPrefix, final String secondPrefix) {
    // The absent start key diverges at an extension with path 7 or 7a under branch child 5.
    final Bytes32 startKey = Bytes32.rightPad(Bytes.fromHexString(startPrefix));
    final Bytes32 firstKey = Bytes32.rightPad(Bytes.fromHexString(firstPrefix));
    final Bytes32 secondKey = Bytes32.rightPad(Bytes.fromHexString(secondPrefix));
    final Bytes32 lastKey = Bytes32.rightPad(Bytes.of(0x70));
    final SimpleMerklePatriciaTrie<Bytes, Bytes> trie =
        new SimpleMerklePatriciaTrie<>(Function.identity());
    final TreeMap<Bytes32, Bytes> accounts = new TreeMap<>();
    for (Bytes32 key : List.of(firstKey, secondKey, lastKey)) {
      trie.put(key, key);
      accounts.put(key, key);
    }
    final Bytes32 rootHash = trie.getRootHash();
    final List<Bytes> proofs =
        new ArrayList<>(trie.getValueWithProof(startKey).getProofRelatedNodes());
    proofs.addAll(trie.getValueWithProof(lastKey).getProofRelatedNodes());

    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, lastKey, rootHash, proofs, accounts))
        .isTrue();
    // The same boundary proofs must not validate a range missing both keys under the extension.
    assertThat(
            worldStateProofProvider.isValidRangeProof(
                startKey, lastKey, rootHash, proofs, accounts.tailMap(lastKey)))
        .isFalse();
  }
}
