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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.internal.AddressStorageSlotKey;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.tuweni.bytes.Bytes32;

/**
 * Crafts storage slots whose {@link AddressStorageSlotKey} hash codes either all coincide or are
 * all distinct, so the TLOAD/TSTORE benchmarks can measure the degenerate and the ordinary case.
 *
 * <p>The hash is {@code h = additive + SUM(lane_i * seed_i) (mod 2^64)} over the key's 32-bit
 * lanes, with {@code hashCode == (int)(h >>> 32)}. Fix every lane but one and the hash code becomes
 * {@code (K + x * S) >>> 32}, where {@code K} folds in the address and the fixed lanes, {@code S}
 * is the free lane's seed and {@code x} that lane's value. Pinning the hash code to a chosen {@code
 * u} is therefore exactly
 *
 * <pre>  find x in [0, 2^32) with (K + x*S) mod 2^64 in [u * 2^32, (u+1) * 2^32)</pre>
 *
 * <p>a lattice point inside a 2^32 x 2^32 box, where the lattice is {@code {(x, x*S mod 2^64)}}.
 * The box holds one point on average, so a Gauss-reduced basis plus Babai rounding lands on it in
 * O(log) time - deterministic, no scanning. Varying the other lanes gives a fresh {@code K} and
 * therefore a fresh key on the same hash code; the pools below just skip the {@code K} for which
 * the box happens to be empty.
 *
 * <p>How often the box is empty depends on the shape of the lattice, and so on the seed. A seed
 * whose reduced basis is close to square misses rarely; for a small fraction of seeds (about one in
 * 400) the basis is so skewed that the box is empty for nearly every {@code K}, and no number of
 * retries helps. Every slot lane has its own independent seed, so the lane solved for is chosen per
 * seed set: the one whose shortest reduced vector is longest, i.e. whose lattice is closest to
 * square. The nonce goes into two of the remaining lanes.
 *
 * <p><strong>This class reads the seeds by reflection, and that is the whole point.</strong> The
 * hash it attacks used to sum 64-bit words, which let anyone solve for a colliding slot in closed
 * form with no seed knowledge at all: a change confined to the top bits of a word could only reach
 * the top bits of the accumulator, so flipping the top bit of two words canceled for every possible
 * seed. Lanes narrower than the seeds remove that shortcut, and the strongest adversary left is the
 * one modeled here - one who already knows the seeds and still has to solve a lattice problem per
 * key.
 */
public final class AddressStorageSlotKeyHashing {

  private AddressStorageSlotKeyHashing() {
    throw new UnsupportedOperationException("utility class");
  }

  /** A 32-byte slot is 8 lanes, a 20-byte address is 5. */
  private static final int SLOT_LANES = 8;

  private static final int ADDRESS_LANES = 5;

  /** Index of the additive seed in the production seed array. */
  private static final int BASE_LANE = SLOT_LANES + ADDRESS_LANES;

  /** Hash code every colliding key is forced onto. The value itself is arbitrary. */
  private static final int COLLIDING_HASH_CODE = 0x2BADF00D;

  /**
   * Bound on consecutive misses. On the best-conditioned lane a nonce misses with probability well
   * under one half, so 64 misses in a row do not happen.
   */
  private static final int MAX_NONCE_RETRIES = 64;

  private static final BigInteger TWO_64 = BigInteger.ONE.shiftLeft(64);
  private static final BigInteger TWO_32 = BigInteger.ONE.shiftLeft(32);
  private static final BigInteger MASK_64 = TWO_64.subtract(BigInteger.ONE);

  private static long[] seeds;

  private static Solver solver;

  private static final Map<Address, Crafter> CRAFTERS = new HashMap<>();

  /**
   * The lane solved for, its seed's reduced lattice basis, and the two lanes carrying the nonce.
   * Depends only on the seeds, so it is computed once.
   */
  private record Solver(
      int lane, int nonceLowLane, int nonceHighLane, BigInteger multiplier, BigInteger[][] basis) {

    /** Picks the slot lane whose lattice is best conditioned for the 2^32 x 2^32 box. */
    static Solver choose(final long[] s) {
      int bestLane = -1;
      BigInteger bestShortest = null;
      BigInteger[][] bestBasis = null;
      for (int lane = 0; lane < SLOT_LANES; lane++) {
        final BigInteger[][] basis = basis(unsigned(s[lane]));
        // Same determinant (2^64) for every lane, so the longer the shortest vector, the closer
        // the lattice is to square and the fewer boxes it leaves empty.
        final BigInteger shortest = norm(basis[0]).min(norm(basis[1]));
        if (bestShortest == null || shortest.compareTo(bestShortest) > 0) {
          bestLane = lane;
          bestShortest = shortest;
          bestBasis = basis;
        }
      }
      return new Solver(
          bestLane,
          (bestLane + 1) % SLOT_LANES,
          (bestLane + 2) % SLOT_LANES,
          unsigned(s[bestLane]),
          bestBasis);
    }

    private static BigInteger[][] basis(final BigInteger multiplier) {
      return reduce(new BigInteger[][] {{BigInteger.ONE, multiplier}, {BigInteger.ZERO, TWO_64}});
    }
  }

  /** Everything that depends only on the address, so it is computed once per address. */
  private static final class Crafter {
    private final long addressPart;
    private final List<Bytes32> collidingPool = new ArrayList<>();
    private final Map<Integer, Bytes32> distinctPool = new HashMap<>();
    private long collidingNonce;

    Crafter(final long addressPart) {
      this.addressPart = addressPart;
    }
  }

  /** Lane multipliers occupy 0..12, the additive seed sits at {@link #BASE_LANE}. */
  private static synchronized long[] seeds() throws Exception {
    if (seeds == null) {
      final Field field = AddressStorageSlotKey.class.getDeclaredField("SEEDS");
      field.setAccessible(true);
      seeds = ((long[]) field.get(null)).clone();
      solver = Solver.choose(seeds);
    }
    return seeds;
  }

  private static synchronized Solver solver() throws Exception {
    seeds();
    return solver;
  }

  /**
   * Forgets the seeds and every slot crafted so far, so the next call re-reads the seeds. Only
   * needed by tests that swap the production seeds.
   */
  static synchronized void reset() {
    seeds = null;
    solver = null;
    CRAFTERS.clear();
  }

  private static synchronized Crafter crafter(final Address address) throws Exception {
    Crafter crafter = CRAFTERS.get(address);
    if (crafter == null) {
      final long[] s = seeds();
      final ByteBuffer bytes =
          ByteBuffer.wrap(address.getBytes().toArrayUnsafe()).order(ByteOrder.LITTLE_ENDIAN);
      long addressPart = s[BASE_LANE];
      for (int lane = 0; lane < ADDRESS_LANES; lane++) {
        addressPart +=
            Integer.toUnsignedLong(bytes.getInt(lane * Integer.BYTES)) * s[SLOT_LANES + lane];
      }
      crafter = new Crafter(addressPart);
      CRAFTERS.put(address, crafter);
    }
    return crafter;
  }

  /**
   * SplitMix64's finalizer: a bijection, so distinct nonces still give distinct keys, but one that
   * makes successive nonces move {@code K} pseudo-randomly. Writing the nonce in directly would
   * step {@code K} by the nonce lane's seed each time, and if that seed sits close to the solver's
   * lattice every step lands on an equally empty box.
   */
  private static long mix(final long nonce) {
    long z = nonce;
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
    return z ^ (z >>> 31);
  }

  private static int scatter(final int index) {
    int h = index;
    h ^= h >>> 16;
    h *= 0x85EBCA6B;
    h ^= h >>> 13;
    h *= 0xC2B2AE35;
    h ^= h >>> 16;
    return h;
  }

  /**
   * A slot whose hash code under this address is unique to {@code index}, so distinct indices never
   * share a bucket. Hash codes generated by this method are scattered instead of sequential to work
   * around certain optimizations that rarely happen in a real life workload.
   *
   * @param address address the slot will be looked up under
   * @param index free variable selecting which slot to return
   * @return the slot
   * @throws Exception if the seeds cannot be read or no distinct slot has been found
   */
  public static synchronized Bytes32 distinctHash(final Address address, final int index)
      throws Exception {
    final Crafter crafter = crafter(address);
    final Bytes32 cached = crafter.distinctPool.get(index);
    if (cached != null) {
      return cached;
    }
    final int hashCode = scatter(index);
    // Some nonces leave the box empty; on the chosen lane a handful of retries is always enough.
    for (long nonce = 0; nonce < MAX_NONCE_RETRIES; nonce++) {
      final Bytes32 slot = craft(crafter, hashCode, nonce);
      if (slot != null) {
        crafter.distinctPool.put(index, slot);
        return slot;
      }
    }
    throw new IllegalStateException("no distinct slot found for hash code " + hashCode);
  }

  /**
   * A slot that shares its hash code - and therefore its bucket, at every table size - with every
   * other index under this address, while remaining a different key.
   *
   * @param address address the slot will be looked up under
   * @param index free variable selecting which slot to return
   * @return the slot
   * @throws Exception if the seeds cannot be read or no colliding slot has been found
   */
  public static synchronized Bytes32 collidingHash(final Address address, final int index)
      throws Exception {
    final Crafter crafter = crafter(address);
    // Counted consecutively rather than in total: filling a large pool legitimately needs about
    // one nonce per key plus the misses, so a total bound would trip on a healthy run.
    int misses = 0;
    while (crafter.collidingPool.size() <= index) {
      final long nonce = crafter.collidingNonce++;
      final Bytes32 slot = craft(crafter, COLLIDING_HASH_CODE, nonce);
      if (slot != null) {
        crafter.collidingPool.add(slot);
        misses = 0;
      } else if (++misses >= MAX_NONCE_RETRIES) {
        throw new IllegalStateException(
            "no colliding slot found for hash code " + COLLIDING_HASH_CODE);
      }
    }
    return crafter.collidingPool.get(index);
  }

  /**
   * Builds the slot with the given hash code, carrying {@code nonce} in the lanes that are not
   * being solved for. Returns null when the box holds no lattice point; callers simply try the next
   * nonce.
   */
  private static Bytes32 craft(final Crafter crafter, final int hashCode, final long nonce)
      throws Exception {
    final long[] s = seeds();
    final Solver solver = solver();
    final int[] lanes = new int[SLOT_LANES];
    final long mixed = mix(nonce);
    lanes[solver.nonceLowLane()] = (int) mixed;
    lanes[solver.nonceHighLane()] = (int) (mixed >>> 32);

    long fixed = crafter.addressPart;
    for (int lane = 0; lane < SLOT_LANES; lane++) {
      if (lane != solver.lane()) {
        fixed += Integer.toUnsignedLong(lanes[lane]) * s[lane];
      }
    }

    final BigInteger window = BigInteger.valueOf(Integer.toUnsignedLong(hashCode)).shiftLeft(32);
    final long solved = solve(unsigned(fixed), solver.multiplier(), window, solver.basis());
    if (solved < 0) {
      return null;
    }
    lanes[solver.lane()] = (int) solved;

    final ByteBuffer slot = ByteBuffer.wrap(new byte[Bytes32.SIZE]).order(ByteOrder.LITTLE_ENDIAN);
    for (int lane = 0; lane < SLOT_LANES; lane++) {
      slot.putInt(lane * Integer.BYTES, lanes[lane]);
    }
    return Bytes32.wrap(slot.array());
  }

  /**
   * Finds {@code x} in {@code [0, 2^32)} with {@code (fixed + x * multiplier) mod 2^64} inside the
   * 2^32-wide window starting at {@code window}, or -1 if the box is empty.
   */
  private static long solve(
      final BigInteger fixed,
      final BigInteger multiplier,
      final BigInteger window,
      final BigInteger[][] basis) {
    final BigInteger yCentre = window.subtract(fixed).add(TWO_32.shiftRight(1));
    final BigInteger xCentre = TWO_32.shiftRight(1);

    BigInteger det = basis[0][0].multiply(basis[1][1]).subtract(basis[0][1].multiply(basis[1][0]));
    if (det.signum() == 0) {
      return -1;
    }
    BigInteger n0 = xCentre.multiply(basis[1][1]).subtract(yCentre.multiply(basis[1][0]));
    BigInteger n1 = yCentre.multiply(basis[0][0]).subtract(xCentre.multiply(basis[0][1]));
    if (det.signum() < 0) {
      det = det.negate();
      n0 = n0.negate();
      n1 = n1.negate();
    }
    final BigInteger c0 = roundDiv(n0, det);
    final BigInteger c1 = roundDiv(n1, det);

    // The reduced basis puts the right point within a step or two of the rounded coefficients.
    for (int d0 = -2; d0 <= 2; d0++) {
      for (int d1 = -2; d1 <= 2; d1++) {
        final BigInteger x =
            c0.add(BigInteger.valueOf(d0))
                .multiply(basis[0][0])
                .add(c1.add(BigInteger.valueOf(d1)).multiply(basis[1][0]));
        if (x.signum() < 0 || x.compareTo(TWO_32) >= 0) {
          continue;
        }
        final BigInteger h = fixed.add(x.multiply(multiplier)).and(MASK_64);
        if (h.subtract(window).and(MASK_64).compareTo(TWO_32) < 0) {
          return x.longValueExact();
        }
      }
    }
    return -1;
  }

  /** Lagrange-Gauss reduction of a two dimensional basis. */
  private static BigInteger[][] reduce(final BigInteger[][] basis) {
    BigInteger[][] b = basis;
    while (true) {
      if (norm(b[1]).compareTo(norm(b[0])) < 0) {
        final BigInteger[] swap = b[0];
        b[0] = b[1];
        b[1] = swap;
      }
      final BigInteger n0 = norm(b[0]);
      if (n0.signum() == 0) {
        return b;
      }
      final BigInteger dot = b[1][0].multiply(b[0][0]).add(b[1][1].multiply(b[0][1]));
      final BigInteger mu = roundDiv(dot, n0);
      if (mu.signum() == 0) {
        return b;
      }
      b[1] =
          new BigInteger[] {
            b[1][0].subtract(mu.multiply(b[0][0])), b[1][1].subtract(mu.multiply(b[0][1]))
          };
    }
  }

  private static BigInteger norm(final BigInteger[] vector) {
    return vector[0].multiply(vector[0]).add(vector[1].multiply(vector[1]));
  }

  /** Round-half-away division, for a strictly positive divisor. */
  private static BigInteger roundDiv(final BigInteger a, final BigInteger b) {
    final BigInteger[] quotientRemainder = a.divideAndRemainder(b);
    BigInteger quotient = quotientRemainder[0];
    final BigInteger remainder = quotientRemainder[1];
    if (remainder.abs().shiftLeft(1).compareTo(b) >= 0) {
      quotient =
          remainder.signum() >= 0
              ? quotient.add(BigInteger.ONE)
              : quotient.subtract(BigInteger.ONE);
    }
    return quotient;
  }

  private static BigInteger unsigned(final long value) {
    return BigInteger.valueOf(value).and(MASK_64);
  }
}
