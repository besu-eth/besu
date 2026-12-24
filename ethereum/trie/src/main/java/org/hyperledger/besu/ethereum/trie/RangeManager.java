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
package org.hyperledger.besu.ethereum.trie;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.trie.InnerNodeDiscoveryManager.InnerNode;
import org.hyperledger.besu.ethereum.trie.patricia.StoredMerklePatriciaTrie;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;

/**
 * This class helps to generate ranges according to several parameters (the start and the end of the
 * range, its size)
 */
public class RangeManager {

  public static final Bytes32 MIN_RANGE = Bytes32.ZERO;
  public static final Bytes32 MAX_RANGE =
      Bytes32.fromHexString("0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");

  public static final BigInteger MAX_RANGE_BIG_INTEGER = MAX_RANGE.toUnsignedBigInteger();

  /**
   * Upper bound on the number of sub-ranges {@link #getRangeCount} will ever return, preventing an
   * unbounded (or, after {@code int} truncation, negative) split count from a peer that returns a
   * partial range whose largest key has many leading zero bits.
   */
  public static final int MAX_RANGE_COUNT = 16;

  private RangeManager() {}

  public static int getRangeCount(
      final Bytes32 min, final Bytes32 max, final NavigableMap<Bytes32, Bytes> items) {
    if (min.equals(MIN_RANGE) && max.equals(MAX_RANGE)) {
      // items may be empty (findNewBeginElementInRange can report a missing element from proofs
      // alone), so guard before dereferencing lastKey().
      if (items.isEmpty()) {
        return 1;
      }
      final BigInteger lastKey = items.lastKey().toUnsignedBigInteger();
      if (lastKey.signum() == 0) {
        // A largest key of zero would make the division throw; degrade to a single follow-up range.
        return 1;
      }
      // Clamp with BigInteger arithmetic before narrowing: the raw quotient can far exceed
      // Integer.MAX_VALUE for a tiny divisor, and BigInteger.intValue() would silently truncate it
      // to a huge or negative int. Bounding it to [1, MAX_RANGE_COUNT] keeps it safely narrowable.
      return MAX_RANGE_BIG_INTEGER
          .divide(lastKey)
          .max(BigInteger.ONE)
          .min(BigInteger.valueOf(MAX_RANGE_COUNT))
          .intValue();
    }
    return 1;
  }

  public static Map<Bytes32, Bytes32> generateAllRanges(final int sizeRange) {
    if (sizeRange == 1) {
      return Map.ofEntries(Map.entry(MIN_RANGE, MAX_RANGE));
    }
    return generateRanges(BigInteger.ZERO, MAX_RANGE_BIG_INTEGER, sizeRange);
  }

  /**
   * Generate a range
   *
   * @param min start of the range in bytes
   * @param max the max end of the range in bytes
   * @param nbRange number of ranges
   * @return the start and end of the generated range
   */
  public static Map<Bytes32, Bytes32> generateRanges(
      final Bytes32 min, final Bytes32 max, final int nbRange) {
    return generateRanges(min.toUnsignedBigInteger(), max.toUnsignedBigInteger(), nbRange);
  }

  /**
   * Generate a range
   *
   * @param min start of the range
   * @param max the max end of the range
   * @param nbRange number of ranges
   * @return the start and end of the generated range
   */
  public static Map<Bytes32, Bytes32> generateRanges(
      final BigInteger min, final BigInteger max, final int nbRange) {
    final BigInteger rangeSize = max.subtract(min).divide(BigInteger.valueOf(nbRange));
    final TreeMap<Bytes32, Bytes32> ranges = new TreeMap<>();
    if (min.compareTo(max) > 0) {
      return ranges;
    }
    if (min.equals(max) || nbRange == 1) {
      ranges.put(format(min), format(max));
      return ranges;
    }
    BigInteger currentStart = min;
    BigInteger currentEnd = min;
    while (max.subtract(currentEnd).compareTo(rangeSize) > 0) {
      currentEnd = currentStart.add(rangeSize);
      ranges.put(format(currentStart), format(currentEnd));
      currentStart = currentStart.add(rangeSize).add(BigInteger.ONE);
    }
    if (max.subtract(currentEnd).compareTo(BigInteger.ZERO) > 0) {
      currentEnd = currentStart.add(max.subtract(currentEnd)).subtract(BigInteger.ONE);
      ranges.put(format(currentStart), format(currentEnd));
    }
    return ranges;
  }

  /**
   * Helps to create a new range according to the last data obtained. This happens when a peer
   * doesn't return all of the data in a range.
   *
   * @param worldstateRootHash the root hash
   * @param proofs proof received
   * @param endKeyHash the end of the range initially wanted
   * @param receivedKeys the keys already returned by the responder
   * @return begin of the new range
   */
  public static Optional<Bytes32> findNewBeginElementInRange(
      final Bytes32 worldstateRootHash,
      final List<Bytes> proofs,
      final NavigableMap<Bytes32, Bytes> receivedKeys,
      final Bytes32 endKeyHash) {
    return findNewBeginElementInRange(
        worldstateRootHash, proofs, receivedKeys, MIN_RANGE, endKeyHash);
  }

  /**
   * Helps to create a new range according to the last data obtained. This happens when a peer
   * doesn't return all of the data in a range.
   *
   * @param worldstateRootHash the root hash
   * @param proofs proof received
   * @param receivedKeys the keys already returned by the responder
   * @param startKeyHash the start of the range initially wanted (used as the probe origin when no
   *     keys were returned)
   * @param endKeyHash the end of the range initially wanted
   * @return begin of the new range
   */
  public static Optional<Bytes32> findNewBeginElementInRange(
      final Bytes32 worldstateRootHash,
      final List<Bytes> proofs,
      final NavigableMap<Bytes32, Bytes> receivedKeys,
      final Bytes32 startKeyHash,
      final Bytes32 endKeyHash) {
    if (!receivedKeys.isEmpty() && receivedKeys.lastKey().compareTo(endKeyHash) >= 0) {
      return Optional.empty();
    }
    final Bytes32 probeStart = receivedKeys.isEmpty() ? startKeyHash : receivedKeys.lastKey();
    final Map<Bytes32, Bytes> proofsEntries = new HashMap<>();
    for (Bytes proof : proofs) {
      proofsEntries.put(Bytes32.wrap(Hash.hash(proof).getBytes()), proof);
    }
    final InnerNodeDiscoveryManager<Bytes> manager =
        new InnerNodeDiscoveryManager<>(
            (location, key) -> Optional.ofNullable(proofsEntries.get(key)),
            Function.identity(),
            Function.identity(),
            probeStart,
            endKeyHash,
            false);
    final StoredMerklePatriciaTrie<Bytes, Bytes> storageTrie =
        new StoredMerklePatriciaTrie<>(manager, worldstateRootHash);

    try {
      storageTrie.visitAll(bytesNode -> {});
    } catch (MerkleTrieException e) {
      final Bytes location = e.getLocation();
      if (location == null) {
        throw e;
      }
      return Optional.of(InnerNodeDiscoveryManager.decodePath(location));
    }

    // visitAll completes whenever every node it touches resolves through the supplied node
    // source. If the source itself encodes leaves the responder did not include in
    // receivedKeys, the walk silently visits them — so scan the discovered inner nodes for
    // any in-range leaf the responder omitted.
    Bytes32 firstOmitted = null;
    for (InnerNode innerNode : manager.getInnerNodes()) {
      final Bytes concatenated = Bytes.concatenate(innerNode.location(), innerNode.path());
      if (concatenated.size() != Bytes32.SIZE * 2 + 1) {
        continue;
      }
      final Bytes32 leafKey =
          InnerNodeDiscoveryManager.decodePath(concatenated.slice(0, concatenated.size() - 1));
      if (leafKey.compareTo(probeStart) <= 0 || leafKey.compareTo(endKeyHash) > 0) {
        continue;
      }
      if (receivedKeys.containsKey(leafKey)) {
        continue;
      }
      if (firstOmitted == null || leafKey.compareTo(firstOmitted) < 0) {
        firstOmitted = leafKey;
      }
    }
    return Optional.ofNullable(firstOmitted);
  }

  private static Bytes32 format(final BigInteger data) {
    return Bytes32.leftPad(Bytes.of(data.toByteArray()).trimLeadingZeros());
  }

  /**
   * Checks if a given location is within a specified range. This method determines whether a given
   * location (represented as {@link Bytes}) falls within the range defined by a start key path and
   * an end key path.
   *
   * @param location The location to check, represented as {@link Bytes}.
   * @param startKeyPath The start of the range as path, represented as {@link Bytes}.
   * @param endKeyPath The end of the range as path, represented as {@link Bytes}.
   * @return {@code true} if the location is within the range (inclusive); {@code false} otherwise.
   */
  public static boolean isInRange(
      final @Nullable Bytes location, final Bytes startKeyPath, final Bytes endKeyPath) {
    if (location == null || location.isEmpty()) {
      return false;
    }
    final MutableBytes path = MutableBytes.create(Bytes32.SIZE * 2);
    path.set(0, location);
    return Arrays.compare(path.toArrayUnsafe(), startKeyPath.toArrayUnsafe()) >= 0
        && Arrays.compare(path.toArrayUnsafe(), endKeyPath.toArrayUnsafe()) <= 0;
  }

  /**
   * Transforms a list of bytes into a path. This method processes a sequence of bytes, expanding
   * each byte into two separate bytes to form a new path. The resulting path will have twice the
   * length of the input byte sequence.
   *
   * @param bytes The byte sequence to be transformed into a path.
   * @return A {@link Bytes} object representing the newly formed path.
   */
  public static Bytes createPath(final Bytes bytes) {
    final MutableBytes path = MutableBytes.create(bytes.size() * 2);
    int j = 0;
    for (int i = 0; i < bytes.size(); i += 1, j += 2) {
      final byte b = bytes.get(i);
      path.set(j, (byte) ((b >>> 4) & 0x0f));
      path.set(j + 1, (byte) (b & 0x0f));
    }
    return path;
  }

  public static Bytes32 nextKey(final Bytes32 key) {
    final UInt256 next = UInt256.fromBytes(key).add(UInt256.ONE);
    if (next.isZero()) {
      throw new IllegalArgumentException("Hash overflow: " + key);
    }
    return next;
  }

  /**
   * Returns the next 32-byte key after {@code key}, or {@link Optional#empty()} if {@code key} was
   * the maximum value (overflow). Unlike {@link #nextKey(Bytes32)}, this never throws — callers
   * paginating trie entries use the empty result to terminate the loop.
   */
  public static Optional<Bytes32> incrementBytes32(final Bytes32 value) {
    final UInt256 incremented = UInt256.fromBytes(value).add(UInt256.ONE);
    return incremented.isZero() ? Optional.empty() : Optional.of(incremented);
  }
}
