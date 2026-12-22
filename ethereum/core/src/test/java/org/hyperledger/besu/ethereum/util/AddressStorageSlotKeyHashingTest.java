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
package org.hyperledger.besu.ethereum.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.internal.AddressStorageSlotKey;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class AddressStorageSlotKeyHashingTest {

  private static final int KEYS = 300_000;

  private static Stream<Arguments> addressArgs() {
    final Random rand = new Random(234234L);
    return Stream.concat(
        Stream.of(Arguments.of(Address.ZERO)),
        IntStream.range(0, 10).mapToObj(__ -> Arguments.of(Address.wrap(Bytes.random(20, rand)))));
  }

  @ParameterizedTest
  @MethodSource("addressArgs")
  void hashCodeKeysCollide(final Address address) throws Exception {
    final Set<Integer> hashCodes = new HashSet<>();
    final Set<Bytes32> slots = new HashSet<>();
    final Set<AddressStorageSlotKey> keys = new HashSet<>();

    for (int i = 0; i < KEYS; i++) {
      final Bytes32 slot = AddressStorageSlotKeyHashing.collidingHash(address, i);
      slots.add(slot);
      final AddressStorageSlotKey key = new AddressStorageSlotKey(address, slot);
      hashCodes.add(key.hashCode());
      keys.add(key);
    }

    assertThat(slots).hasSize(KEYS);
    assertThat(keys).hasSize(KEYS);
    assertThat(hashCodes).hasSize(1);
  }

  @ParameterizedTest
  @MethodSource("addressArgs")
  void hashCodeKeysAreDistinct(final Address address) throws Exception {
    final Set<Integer> hashCodes = new HashSet<>();
    final Set<Bytes32> slots = new HashSet<>();

    for (int i = 0; i < KEYS; i++) {
      final Bytes32 slot = AddressStorageSlotKeyHashing.distinctHash(address, i);
      slots.add(slot);
      hashCodes.add(new AddressStorageSlotKey(address, slot).hashCode());
    }

    assertThat(slots).hasSize(KEYS);
    assertThat(hashCodes).hasSize(KEYS);
  }

  /**
   * The seeds are drawn per JVM, so a seed set that defeats the helper only shows up as an
   * occasional CI failure. This one did: slot lane 0's seed has a skewed lattice that leaves almost
   * every 2^32 x 2^32 box empty, which made a helper hard-wired to lane 0 give up on every address.
   */
  @Test
  void craftsSlotsForSeedsWithBadlyConditionedLane() throws Exception {
    final long[] badSeeds = new long[14];
    for (int i = 0; i < badSeeds.length; i++) {
      badSeeds[i] = 0x9E3779B97F4A7C15L * (i + 1);
    }
    badSeeds[0] = 0x4610B597C5847960L;

    final Field field = AddressStorageSlotKey.class.getDeclaredField("SEEDS");
    field.setAccessible(true);
    final long[] seeds = (long[]) field.get(null);
    final long[] original = seeds.clone();
    System.arraycopy(badSeeds, 0, seeds, 0, seeds.length);
    AddressStorageSlotKeyHashing.reset();
    try {
      final int keys = 10_000;
      final Set<Integer> distinctHashCodes = new HashSet<>();
      final Set<Integer> collidingHashCodes = new HashSet<>();
      final Set<Bytes32> collidingSlots = new HashSet<>();
      for (int i = 0; i < keys; i++) {
        final Bytes32 distinct = AddressStorageSlotKeyHashing.distinctHash(Address.ZERO, i);
        distinctHashCodes.add(new AddressStorageSlotKey(Address.ZERO, distinct).hashCode());
        final Bytes32 colliding = AddressStorageSlotKeyHashing.collidingHash(Address.ZERO, i);
        collidingSlots.add(colliding);
        collidingHashCodes.add(new AddressStorageSlotKey(Address.ZERO, colliding).hashCode());
      }
      assertThat(distinctHashCodes).hasSize(keys);
      assertThat(collidingSlots).hasSize(keys);
      assertThat(collidingHashCodes).hasSize(1);
    } finally {
      System.arraycopy(original, 0, seeds, 0, seeds.length);
      AddressStorageSlotKeyHashing.reset();
    }
  }
}
