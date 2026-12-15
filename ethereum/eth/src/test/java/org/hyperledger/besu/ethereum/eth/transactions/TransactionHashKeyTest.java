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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.eth.transactions.PeerTransactionTracker.SeededHashLRUMap;
import org.hyperledger.besu.ethereum.eth.transactions.PeerTransactionTracker.SeededHashedMap;

import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TransactionHashKeyTest {

  private static final byte[] FIRST_BYTES = {0, 1, -1};
  private static final byte[] SECOND_BYTES = {0, -31, 31};

  /**
   * Returns distinct hashes that all share one {@code hashCode()}: each is 16 byte pairs drawn from
   * (0, 0), (1, -31) and (-1, 31), and each such pair adds nothing to a {@code 31 * h + b} fold.
   */
  static List<Hash> collidingHashes(final int count) {
    return LongStream.range(0, count).mapToObj(TransactionHashKeyTest::collidingHash).toList();
  }

  private static Hash collidingHash(final long index) {
    final byte[] bytes = new byte[32];
    long digits = index;
    for (int pair = 0; pair < 16; pair++) {
      final int digit = (int) (digits % 3);
      digits /= 3;
      bytes[2 * pair] = FIRST_BYTES[digit];
      bytes[2 * pair + 1] = SECOND_BYTES[digit];
    }
    return Hash.wrap(Bytes32.wrap(bytes));
  }

  static IntStream seeds() {
    return IntStream.range(0, 16);
  }

  @ParameterizedTest
  @MethodSource("seeds")
  void spreadsHashesThatShareAHashCode(final int seed) {
    final List<Hash> hashes = collidingHashes(4096);
    assertThat(hashes).doesNotHaveDuplicates();
    // Hash.hashCode() is the hash code of its bytes
    assertThat(hashes.stream().map(hash -> hash.getBytes().hashCode()).distinct()).hasSize(1);

    final long[] hashSeeds = new SplittableRandom(seed).longs(9).toArray();
    assertThat(
            hashes.stream()
                .map(TransactionHashKey::new)
                .map(key -> key.seededHashCode(hashSeeds))
                .distinct())
        .hasSize(hashes.size());
  }

  @Test
  void spreadsHashesThatShareAHashCodeUnderTheProcessSeeds() {
    final List<Hash> hashes = collidingHashes(4096);

    // the seeds are random, so a few codes can collide, but an unseeded hash gives one code
    assertThat(
            hashes.stream()
                .map(TransactionHashKey::new)
                .map(TransactionHashKey::hashCode)
                .distinct()
                .count())
        .isGreaterThan(hashes.size() / 2L);
  }

  @Test
  void seededMapsBucketTransactionHashesAsTheirKeysHash() {
    final List<Hash> hashes = collidingHashes(64);
    final List<Integer> keyHashCodes =
        hashes.stream().map(TransactionHashKey::new).map(TransactionHashKey::hashCode).toList();

    assertThat(hashes.stream().map(TransactionHashKey::seededHashCode))
        .containsExactlyElementsOf(keyHashCodes);
    assertThat(hashes.stream().map(new SeededHashLRUMap<Boolean>(1, 1)::hash))
        .containsExactlyElementsOf(keyHashCodes);
    assertThat(hashes.stream().map(new SeededHashedMap<Boolean>()::hash))
        .containsExactlyElementsOf(keyHashCodes);
  }

  @Test
  void equalityFollowsTheHashBytes() {
    final Hash hash =
        Hash.fromHexString("0x0000000000000000000000000000000000000000000000000000000000000001");
    final Hash same =
        Hash.fromHexString("0x0000000000000000000000000000000000000000000000000000000000000001");
    final Hash other =
        Hash.fromHexString("0x8000000000000000000000000000000000000000000000000000000000000000");
    final TransactionHashKey key = new TransactionHashKey(hash);

    assertThat(key).isEqualTo(new TransactionHashKey(same));
    assertThat(key.hashCode()).isEqualTo(new TransactionHashKey(same).hashCode());
    assertThat(key).isNotEqualTo(new TransactionHashKey(other));
  }
}
