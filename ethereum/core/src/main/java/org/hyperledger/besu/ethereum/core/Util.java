/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.core;

import org.hyperledger.besu.crypto.SECPPublicKey;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.NodeUpdater;
import org.hyperledger.besu.ethereum.trie.patricia.AscendingCollapsePatriciaTrie;
import org.hyperledger.besu.ethereum.trie.patricia.AscendingCollapsePatriciaTrie.Subtree;
import org.hyperledger.besu.ethereum.trie.patricia.AscendingCollapsePatriciaTrie.SubtreeBuilder;
import org.hyperledger.besu.ethereum.trie.patricia.SimpleMerklePatriciaTrie;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Futures;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;

public class Util {

  // A list this long, such as the transactions or receipts of a large block, is hashed in parallel.
  private static final int MIN_ENTRIES_TO_HASH_IN_PARALLEL = 512;

  private static final NodeUpdater NO_SINK = (location, hash, node) -> {};

  private static volatile boolean parallelRootHashingEnabled = true;

  /**
   * Sets whether the root of a long list, such as the transactions or receipts of a large block, is
   * hashed in parallel.
   *
   * @param enabled true to hash it in parallel, false to hash it on the calling thread
   */
  public static void setParallelRootHashingEnabled(final boolean enabled) {
    parallelRootHashingEnabled = enabled;
  }

  /**
   * Whether the root of a long list is hashed in parallel.
   *
   * @return true if it is hashed in parallel
   */
  public static boolean isParallelRootHashingEnabled() {
    return parallelRootHashingEnabled;
  }

  /**
   * Converts a Signature to an Address, underlying math requires the hash of the data used to
   * create the signature.
   *
   * @param seal the signature from which an address is to be extracted
   * @param dataHash the hash of the data which was signed.
   * @return The Address of the Ethereum node which signed the data defined by the supplied dataHash
   */
  public static Address signatureToAddress(final SECPSignature seal, final Hash dataHash) {
    return SignatureAlgorithmFactory.getInstance()
        .recoverPublicKeyFromSignature(Bytes32.wrap(dataHash.getBytes()), seal)
        .map(Util::publicKeyToAddress)
        .orElse(null);
  }

  public static Address publicKeyToAddress(final SECPPublicKey publicKey) {
    return publicKeyToAddress(publicKey.getEncodedBytes());
  }

  public static Address publicKeyToAddress(final Bytes publicKeyBytes) {
    return Address.extract(Bytes32.wrap(Hash.hash(publicKeyBytes).getBytes()));
  }

  /**
   * Implements a fast version of ceiling(numerator/denominator) that does not require using
   * floating point math
   *
   * @param numerator Numerator
   * @param denominator Denominator
   * @return result of ceiling(numerator/denominator)
   */
  public static int fastDivCeiling(final int numerator, final int denominator) {
    return ((numerator - 1) / denominator) + 1;
  }

  /**
   * RLP encoded index for an MPT based on the index.
   *
   * @param i index of the index key
   * @return the RLP encoded index key
   */
  public static Bytes indexKey(final int i) {
    return RLP.encodeOne(UInt256.valueOf(i).trimLeadingZeros());
  }

  /**
   * Calculates the root of an MPT based on it's entries.
   *
   * @param bytes list of the entries strictly ordered by index, starting at 0
   * @return the root hash of the MPT
   */
  public static Hash getRootFromListOfBytes(final List<Bytes> bytes) {
    if (bytes.isEmpty()) {
      return Hash.EMPTY_TRIE_HASH;
    }

    // the ascending trie rejects an empty entry, which a peer can send
    if (parallelRootHashingEnabled
        && bytes.size() >= MIN_ENTRIES_TO_HASH_IN_PARALLEL
        && bytes.stream().noneMatch(Bytes::isEmpty)) {
      return getRootInParallel(bytes);
    }

    final MerkleTrie<Bytes, Bytes> trie = new SimpleMerklePatriciaTrie<>(b -> b);
    IntStream.range(0, bytes.size())
        .forEach(
            i -> {
              trie.put(indexKey(i), bytes.get(i));
            });
    return Hash.wrap(trie.getRootHash());
  }

  // The keys sort as the indices 1 to 127, 0, then 128 on. The indices 128 to 255 share their
  // first byte, and from 256 on each run of 256 indices shares all but its last byte, so every run
  // is a complete subtrie that a pool thread can build and hash on its own.
  private static Hash getRootInParallel(final List<Bytes> bytes) {
    final AscendingCollapsePatriciaTrie trie = new AscendingCollapsePatriciaTrie();
    final List<Future<Subtree>> runs = new ArrayList<>();
    for (int start = 128; start < bytes.size(); start = nextRunStart(start)) {
      final int from = start;
      final int to = Math.min(nextRunStart(start), bytes.size());
      runs.add(
          BlockProcessingExecutors.cpuExecutor().submit(() -> buildRun(trie, bytes, from, to)));
    }

    for (int i = 1; i < Math.min(128, bytes.size()); i++) {
      trie.insert(indexKey(i), bytes.get(i));
    }
    trie.insert(indexKey(0), bytes.get(0));

    for (final Future<Subtree> run : runs) {
      trie.insert(Futures.getUnchecked(run));
    }

    return Hash.wrap(trie.rootHash());
  }

  private static int nextRunStart(final int start) {
    return start < 256 ? 256 : start + 256;
  }

  private static Subtree buildRun(
      final AscendingCollapsePatriciaTrie trie,
      final List<Bytes> bytes,
      final int from,
      final int to) {
    final SubtreeBuilder run = trie.subtreeBuilder(NO_SINK);
    for (int i = from; i < to; i++) {
      run.insert(indexKey(i), bytes.get(i));
    }

    return run.build();
  }
}
