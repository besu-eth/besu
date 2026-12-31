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
package org.hyperledger.besu.ethereum.eth.transactions;

import org.hyperledger.besu.crypto.SecureRandomProvider;
import org.hyperledger.besu.datatypes.Hash;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.security.SecureRandom;

/**
 * A transaction hash as the key of the peer transaction tracker's seen-state map, and the seeded
 * hash code its other maps bucket transaction hashes by.
 *
 * <p>Peers announce arbitrary 32-byte hashes, and {@link Hash#hashCode()} is a polynomial in which
 * colliding values are cheap to make, so the hash is pair-multiply-shift with seeds drawn once per
 * process. Apache Commons maps never turn a bucket into a tree, so the seeds are what keep their
 * buckets short.
 *
 * <p>The key copies the hash, so the seen-state map doesn't keep the {@link Hash} alive after the
 * transaction is gone. Maps whose values already hold the {@link Hash} key by it instead, and use
 * {@link #seededHashCode(Hash)} as their hash.
 */
final class TransactionHashKey {

  private static final long LOW_32_BITS = 0xffffffffL;

  private static final VarHandle LONG_BIG_ENDIAN =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  private static final long[] HASH_SEEDS = new long[9];

  static {
    final SecureRandom random = SecureRandomProvider.createSecureRandom();
    for (int i = 0; i < HASH_SEEDS.length; i++) {
      HASH_SEEDS[i] = random.nextLong();
    }
  }

  private final long word0;
  private final long word1;
  private final long word2;
  private final long word3;
  private final int hash;

  TransactionHashKey(final Hash transactionHash) {
    final byte[] bytes = transactionHash.getBytes().toArrayUnsafe();
    word0 = word(bytes, 0);
    word1 = word(bytes, 8);
    word2 = word(bytes, 16);
    word3 = word(bytes, 24);
    hash = seededHashCode(word0, word1, word2, word3, HASH_SEEDS);
  }

  /**
   * Returns the hash code the key of a transaction hash has, without making the key.
   *
   * @param transactionHash the transaction hash
   * @return the same value as {@code new TransactionHashKey(transactionHash).hashCode()}
   */
  static int seededHashCode(final Hash transactionHash) {
    final byte[] bytes = transactionHash.getBytes().toArrayUnsafe();
    return seededHashCode(
        word(bytes, 0), word(bytes, 8), word(bytes, 16), word(bytes, 24), HASH_SEEDS);
  }

  /**
   * Returns this key's hash code under the given seeds instead of the process-wide ones.
   *
   * @param seeds nine seeds, used as {@code hashCode()} uses its own
   * @return the hash code under {@code seeds}
   */
  int seededHashCode(final long[] seeds) {
    return seededHashCode(word0, word1, word2, word3, seeds);
  }

  private static int seededHashCode(
      final long word0, final long word1, final long word2, final long word3, final long[] seeds) {
    // pairing the 32-bit halves of a word keeps keys that differ only in the top bits of two
    // words apart, which summing one product per word would collide whatever the seeds
    final long sum =
        seeds[8]
            + pair(word0, seeds[0], seeds[1])
            + pair(word1, seeds[2], seeds[3])
            + pair(word2, seeds[4], seeds[5])
            + pair(word3, seeds[6], seeds[7]);
    return (int) (sum >>> 32);
  }

  private static long word(final byte[] bytes, final int offset) {
    return (long) LONG_BIG_ENDIAN.get(bytes, offset);
  }

  private static long pair(final long word, final long highSeed, final long lowSeed) {
    return (highSeed + (word >>> 32)) * (lowSeed + (word & LOW_32_BITS));
  }

  @Override
  public int hashCode() {
    return hash;
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof TransactionHashKey key
        && word0 == key.word0
        && word1 == key.word1
        && word2 == key.word2
        && word3 == key.word3;
  }
}
