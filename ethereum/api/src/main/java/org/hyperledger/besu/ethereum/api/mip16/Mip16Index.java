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
package org.hyperledger.besu.ethereum.api.mip16;

import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongFunction;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

/**
 * Single-commit HMAN0002 + HIST0003 + LVWL0003 + MIPF0001 + MIPB0001 tiered chain index engine.
 * Byte-for-byte wire-compatible with mip16d, Go (go-ethereum/erigon), Rust (reth/ethrex), and C#
 * (nethermind). Uses JDK 25 MemorySegment for 64-bit zero-copy mmap (&gt;2 GiB segments).
 */
final class Mip16Index {

  public static final long DEFAULT_SEED = 0x9e3779b97f4a7c15L;
  public static final long H42_MASK = (1L << 42) - 1L;
  public static final int SUBBLOCK_LEN = 128;
  public static final int MAX_BLOCK_TXS = (1 << 22) - 1;

  public static final byte TAG_LOG_ADDR = 0x01;
  public static final byte TAG_LOG_T0 = 0x02;
  public static final byte TAG_LOG_T1 = 0x03;
  public static final byte TAG_LOG_T2 = 0x04;
  public static final byte TAG_LOG_T3 = 0x05;
  public static final byte TAG_LOG_ADDR_T0 = 0x06;
  public static final byte TAG_LOG_T0_T1 = 0x07;
  public static final byte TAG_LOG_T0_T2 = 0x08;
  public static final byte TAG_LOG_TOPIC_ANY = 0x09;
  public static final byte TAG_TX_FROM = 0x10;
  public static final byte TAG_TX_TO = 0x11;
  public static final byte TAG_TX_TO_SEL = 0x12;
  public static final byte TAG_TX_ETH_OUT = 0x13;
  public static final byte TAG_TX_ETH_IN = 0x14;
  public static final byte TAG_TRACE_FROM = 0x20;
  public static final byte TAG_TRACE_TO = 0x21;
  public static final byte TAG_TRACE_TO_SEL = 0x22;
  public static final byte TAG_ETH_OUT = 0x23;
  public static final byte TAG_ETH_IN = 0x24;
  public static final byte TAG_INT_ETH_OUT = 0x25;
  public static final byte TAG_INT_ETH_IN = 0x26;

  public static final int HIST_FLAG_UNTYPED_TOPICS = 1 << 0;
  public static final int HIST_FLAG_NO_TX = 1 << 1;
  public static final int HIST_FLAG_HAS_BLK = 1 << 2;
  private static final int HIST_KNOWN_FLAGS =
      HIST_FLAG_UNTYPED_TOPICS | HIST_FLAG_NO_TX | HIST_FLAG_HAS_BLK;

  private static final byte[] HIST_MAGIC = "HIST0003".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] BLK_MAGIC = "MIPB0001".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] MANIFEST_MAGIC = "HMAN0002".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] FOOTER_MAGIC = "HEND".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] FUSE_MAGIC = "MIPF0001".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] WAL_MAGIC = "LVWL0003".getBytes(StandardCharsets.US_ASCII);

  private static final int HIST_HDR_LEN = 112;
  private static final int BLK_HDR_LEN = 32;
  private static final int BREF_REC_LEN = 92;
  private static final int MANIFEST_HDR_LEN = 32;
  private static final int MANIFEST_FOOTER_LEN = 8;
  private static final int MAX_MANIFEST_SEGMENTS = 65536;
  private static final int WAL_HEADER_LEN = 16;
  private static final int WAL_BLOCK_HDR_LEN = 112;
  private static final byte WAL_TAG_BLOCK = 1;
  private static final byte WAL_FLAG_TRACED = 1;

  private static final int NUM_SHARDS = 256;
  private static final int INNER_BUCKETS = 1024;
  private static final int NUM_BUCKETS = NUM_SHARDS * INNER_BUCKETS;
  private static final long VAL40_MASK = (1L << 40) - 1L;
  private static final long OFF39_MASK = (1L << 39) - 1L;
  private static final long ARENA_BIT = 1L << 39;
  private static final int CHUNKED_BIT = 1 << 31;
  private static final int CNT_MASK = ~CHUNKED_BIT;
  private static final int CHUNK_BITMAP_BIT = 1 << 31;
  private static final int CHUNK_U16_BIT = 1 << 30;
  private static final int CHUNK_LAZY_MASK = CHUNK_BITMAP_BIT | CHUNK_U16_BIT;
  private static final int CHUNK_CNT_MASK = ~CHUNK_LAZY_MASK;
  private static final long BITMAP_MAX_SPAN = 2048L;
  private static final int TX_IDX_BITS = 22;
  private static final long TX_IDX_MASK = (1L << TX_IDX_BITS) - 1L;

  private static final long WY_S0 = 0xa0761d6478bd642fL;
  private static final long WY_S1 = 0xe7037ed1a0b428dbL;
  private static final long WY_S2 = 0x8ebc6af09c88c6e3L;
  private static final long WY_S3 = 0x589965cc75374cc3L;

  private static final ValueLayout.OfByte BYTE_L = ValueLayout.JAVA_BYTE;
  private static final ValueLayout.OfShort LE_SHORT =
      ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfInt LE_INT =
      ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfLong LE_LONG =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

  @FunctionalInterface
  interface FailPointHook {
    void check(String op) throws IOException;
  }

  static volatile FailPointHook failPointHook;

  private static void checkFailPoint(final String op) throws IOException {
    final FailPointHook h = failPointHook;
    if (h != null) h.check(op);
  }

  private Mip16Index() {}

  // --- CRC32C, CRC32CCombine & wyhash64 v4 ---

  public static int crc32c(final byte[] data, final int off, final int len) {
    final CRC32C c = new CRC32C();
    c.update(data, off, len);
    return (int) c.getValue();
  }

  public static int crc32c(final byte[] data) {
    return crc32c(data, 0, data.length);
  }

  private static int gf2MatrixTimes(final int[] mat, final int vecIn) {
    int vec = vecIn;
    int sum = 0;
    for (int i = 0; vec != 0; i++, vec >>>= 1) {
      if ((vec & 1) != 0) sum ^= mat[i];
    }
    return sum;
  }

  private static void gf2MatrixSquare(final int[] dst, final int[] src) {
    for (int i = 0; i < 32; i++) dst[i] = gf2MatrixTimes(src, src[i]);
  }

  public static int crc32cCombine(final int crc1In, final int crc2, final long len2In) {
    int crc1 = crc1In;
    long len2 = len2In;
    if (len2 <= 0) return crc1;
    final int[] odd = new int[32];
    final int[] even = new int[32];
    odd[0] = 0x82F63B78;
    int row = 1;
    for (int i = 1; i < 32; i++) {
      odd[i] = row;
      row <<= 1;
    }
    gf2MatrixSquare(even, odd);
    gf2MatrixSquare(odd, even);
    while (len2 != 0) {
      gf2MatrixSquare(even, odd);
      if ((len2 & 1L) != 0) crc1 = gf2MatrixTimes(even, crc1);
      len2 >>>= 1;
      if (len2 == 0) break;
      gf2MatrixSquare(odd, even);
      if ((len2 & 1L) != 0) crc1 = gf2MatrixTimes(odd, crc1);
      len2 >>>= 1;
    }
    return crc1 ^ crc2;
  }

  private static long wymix(final long a, final long b) {
    return (a * b) ^ Math.unsignedMultiplyHigh(a, b);
  }

  private static long r4(final byte[] p, final int off) {
    return Integer.toUnsignedLong(getI32(p, off));
  }

  private static long r8(final byte[] p, final int off) {
    return getI64(p, off);
  }

  private static int getI32(final byte[] p, final int off) {
    return (p[off] & 0xff)
        | ((p[off + 1] & 0xff) << 8)
        | ((p[off + 2] & 0xff) << 16)
        | ((p[off + 3] & 0xff) << 24);
  }

  private static long getI64(final byte[] p, final int off) {
    return (p[off] & 0xffL)
        | ((p[off + 1] & 0xffL) << 8)
        | ((p[off + 2] & 0xffL) << 16)
        | ((p[off + 3] & 0xffL) << 24)
        | ((p[off + 4] & 0xffL) << 32)
        | ((p[off + 5] & 0xffL) << 40)
        | ((p[off + 6] & 0xffL) << 48)
        | ((p[off + 7] & 0xffL) << 56);
  }

  private static void putI32(final byte[] p, final int off, final int v) {
    p[off] = (byte) v;
    p[off + 1] = (byte) (v >>> 8);
    p[off + 2] = (byte) (v >>> 16);
    p[off + 3] = (byte) (v >>> 24);
  }

  private static void putI64(final byte[] p, final int off, final long v) {
    p[off] = (byte) v;
    p[off + 1] = (byte) (v >>> 8);
    p[off + 2] = (byte) (v >>> 16);
    p[off + 3] = (byte) (v >>> 24);
    p[off + 4] = (byte) (v >>> 32);
    p[off + 5] = (byte) (v >>> 40);
    p[off + 6] = (byte) (v >>> 48);
    p[off + 7] = (byte) (v >>> 56);
  }

  public static long wyhash64(final byte[] data, final long seed) {
    final int len = data.length;
    long s = seed ^ wymix(seed ^ WY_S0, WY_S1);
    final long a;
    final long b;
    if (len <= 16) {
      if (len >= 4) {
        a = (r4(data, 0) << 32) | r4(data, (len >>> 3) << 2);
        b = (r4(data, len - 4) << 32) | r4(data, len - 4 - ((len >>> 3) << 2));
      } else if (len > 0) {
        a = ((data[0] & 0xffL) << 16) | ((data[len >>> 1] & 0xffL) << 8) | (data[len - 1] & 0xffL);
        b = 0L;
      } else {
        a = 0L;
        b = 0L;
      }
    } else {
      int i = len;
      int p = 0;
      if (i > 48) {
        long see1 = s;
        long see2 = s;
        while (i > 48) {
          s = wymix(r8(data, p) ^ WY_S1, r8(data, p + 8) ^ s);
          see1 = wymix(r8(data, p + 16) ^ WY_S2, r8(data, p + 24) ^ see1);
          see2 = wymix(r8(data, p + 32) ^ WY_S3, r8(data, p + 40) ^ see2);
          p += 48;
          i -= 48;
        }
        s ^= see1 ^ see2;
      }
      while (i > 16) {
        s = wymix(r8(data, p) ^ WY_S1, r8(data, p + 8) ^ s);
        p += 16;
        i -= 16;
      }
      a = r8(data, len - 16);
      b = r8(data, len - 8);
    }
    return wymix(WY_S1 ^ Integer.toUnsignedLong(len), wymix(a ^ WY_S1, b ^ s));
  }

  public static long hash42(final byte[] key, final long seed) {
    return wyhash64(key, seed) & H42_MASK;
  }

  public static long hashTagAddr(final byte tag, final byte[] addr) {
    final byte[] k = new byte[21];
    k[0] = tag;
    System.arraycopy(addr, 0, k, 1, 20);
    return hash42(k, DEFAULT_SEED);
  }

  public static long hashTagTopic(final int pos, final byte[] topic) {
    final byte tag =
        switch (pos) {
          case 0 -> TAG_LOG_T0;
          case 1 -> TAG_LOG_T1;
          case 2 -> TAG_LOG_T2;
          default -> TAG_LOG_T3;
        };
    final byte[] k = new byte[33];
    k[0] = tag;
    System.arraycopy(topic, 0, k, 1, 32);
    return hash42(k, DEFAULT_SEED);
  }

  public static long hashTagTopicAny(final byte[] topic) {
    final byte[] k = new byte[33];
    k[0] = TAG_LOG_TOPIC_ANY;
    System.arraycopy(topic, 0, k, 1, 32);
    return hash42(k, DEFAULT_SEED);
  }

  @FunctionalInterface
  public interface ClausePlan {
    List<long[]> plan(int flags, boolean allTraced);
  }

  public static List<long[]> buildTxClauses(
      final int flags,
      final boolean allTraced,
      final List<byte[]> froms,
      final List<byte[]> tos,
      final List<byte[]> sels) {
    final List<long[]> clauses = new ArrayList<>();
    if ((flags & HIST_FLAG_NO_TX) != 0) {
      if (!allTraced) return null;
      if (froms != null && !froms.isEmpty()) {
        final long[] cl = new long[froms.size()];
        for (int i = 0; i < froms.size(); i++) cl[i] = hashTagAddr(TAG_TRACE_FROM, froms.get(i));
        clauses.add(cl);
      }
      if (tos != null && !tos.isEmpty()) {
        final long[] cl = new long[tos.size()];
        for (int i = 0; i < tos.size(); i++) cl[i] = hashTagAddr(TAG_TRACE_TO, tos.get(i));
        clauses.add(cl);
      }
    } else {
      if (froms != null && !froms.isEmpty()) {
        final long[] cl = new long[froms.size()];
        for (int i = 0; i < froms.size(); i++) cl[i] = hashTagAddr(TAG_TX_FROM, froms.get(i));
        clauses.add(cl);
      }
      if (tos != null
          && !tos.isEmpty()
          && sels != null
          && !sels.isEmpty()
          && tos.size() * sels.size() <= 32) {
        final long[] cl = new long[tos.size() * sels.size()];
        int k = 0;
        for (final byte[] a : tos) {
          for (final byte[] s : sels) cl[k++] = hashTagAddrSel(TAG_TX_TO_SEL, a, s);
        }
        clauses.add(cl);
      } else if (tos != null && !tos.isEmpty()) {
        final long[] cl = new long[tos.size()];
        for (int i = 0; i < tos.size(); i++) cl[i] = hashTagAddr(TAG_TX_TO, tos.get(i));
        clauses.add(cl);
      }
    }
    return clauses.isEmpty() ? null : clauses;
  }

  public static List<long[]> buildLogClauses(
      final int flags, final List<byte[]> addrs, final List<List<byte[]>> topics) {
    final List<long[]> clauses = new ArrayList<>();
    if ((flags & HIST_FLAG_UNTYPED_TOPICS) != 0) {
      if (addrs != null && !addrs.isEmpty()) {
        final long[] cl = new long[addrs.size()];
        for (int i = 0; i < addrs.size(); i++) cl[i] = hashTagAddr(TAG_LOG_ADDR, addrs.get(i));
        clauses.add(cl);
      }
      if (topics != null) {
        for (final List<byte[]> ts : topics) {
          if (ts == null || ts.isEmpty()) continue;
          final long[] cl = new long[ts.size()];
          for (int i = 0; i < ts.size(); i++) cl[i] = hashTagTopicAny(ts.get(i));
          clauses.add(cl);
        }
      }
      return clauses.isEmpty() ? null : clauses;
    }
    final List<byte[]> t0s =
        (topics != null && !topics.isEmpty() && topics.get(0) != null && !topics.get(0).isEmpty())
            ? topics.get(0)
            : null;
    if (addrs != null && !addrs.isEmpty() && t0s != null && addrs.size() * t0s.size() <= 32) {
      final long[] cl = new long[addrs.size() * t0s.size()];
      int k = 0;
      for (final byte[] a : addrs) {
        for (final byte[] t0 : t0s) cl[k++] = hashTagAddrT0(a, t0);
      }
      clauses.add(cl);
    } else {
      if (addrs != null && !addrs.isEmpty()) {
        final long[] cl = new long[addrs.size()];
        for (int i = 0; i < addrs.size(); i++) cl[i] = hashTagAddr(TAG_LOG_ADDR, addrs.get(i));
        clauses.add(cl);
      }
      if (t0s != null) {
        final long[] cl = new long[t0s.size()];
        for (int i = 0; i < t0s.size(); i++) cl[i] = hashTagTopic(0, t0s.get(i));
        clauses.add(cl);
      }
    }
    if (topics != null) {
      for (int pos = 1; pos < topics.size(); pos++) {
        final List<byte[]> ts = topics.get(pos);
        if (ts == null || ts.isEmpty()) continue;
        if (t0s != null && (pos == 1 || pos == 2) && t0s.size() * ts.size() <= 32) {
          final byte tag = pos == 1 ? TAG_LOG_T0_T1 : TAG_LOG_T0_T2;
          final long[] cl = new long[t0s.size() * ts.size()];
          int k = 0;
          for (final byte[] t0 : t0s) {
            for (final byte[] ti : ts) cl[k++] = hashTagT0Ti(tag, t0, ti);
          }
          clauses.add(cl);
        } else {
          final long[] cl = new long[ts.size()];
          for (int i = 0; i < ts.size(); i++) cl[i] = hashTagTopic(pos, ts.get(i));
          clauses.add(cl);
        }
      }
    }
    return clauses.isEmpty() ? null : clauses;
  }

  public static List<long[]> buildFrameClauses(
      final int flags,
      final boolean transfersOnly,
      final List<byte[]> froms,
      final List<byte[]> tos,
      final List<byte[]> sels) {
    final List<long[]> clauses = new ArrayList<>();
    if (froms != null && !froms.isEmpty()) {
      final long[] cl = new long[froms.size()];
      for (int i = 0; i < froms.size(); i++) cl[i] = hashTagAddr(TAG_TRACE_FROM, froms.get(i));
      clauses.add(cl);
    }
    if (tos != null && !tos.isEmpty()) {
      final long[] cl = new long[tos.size()];
      for (int i = 0; i < tos.size(); i++) cl[i] = hashTagAddr(TAG_TRACE_TO, tos.get(i));
      clauses.add(cl);
    }
    return clauses.isEmpty() ? null : clauses;
  }

  record Anchor(long block, byte[] hash) {}

  private static final Pattern ANCHOR =
      Pattern.compile("\\{\"block\":(0|[1-9][0-9]*),\"hash\":\"0x([0-9a-fA-F]{64})\"\\}");

  static Anchor readAnchor(final Path dir) throws IOException {
    try {
      final String body = Files.readString(dir.resolve("anchor.json"), StandardCharsets.UTF_8);
      final var match = ANCHOR.matcher(body.strip());
      if (!match.matches()) throw new IOException("Invalid anchor.json");
      return new Anchor(Long.parseLong(match.group(1)), HexFormat.of().parseHex(match.group(2)));
    } catch (NoSuchFileException e) {
      return null;
    } catch (IllegalArgumentException e) {
      throw new IOException("Invalid anchor.json", e);
    }
  }

  static void saveAnchor(final Path dir, final long block, final byte[] hash) throws IOException {
    final Path tmp = dir.resolve("anchor.json.tmp");
    final Path dst = dir.resolve("anchor.json");
    final StringBuilder sb = new StringBuilder(96);
    sb.append("{\"block\":").append(block).append(",\"hash\":\"0x");
    for (final byte b : hash) {
      sb.append(Character.forDigit((b >>> 4) & 0xf, 16));
      sb.append(Character.forDigit(b & 0xf, 16));
    }
    sb.append("\"}");
    final byte[] body = sb.toString().getBytes(StandardCharsets.UTF_8);
    try (FileChannel ch =
        FileChannel.open(
            tmp,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE)) {
      final java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(body);
      while (bb.hasRemaining()) ch.write(bb);
      ch.force(true);
    }
    Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    syncDir(dir);
  }

  private static void clearAnchor(final Path dir) {
    for (final String name :
        new String[] {
          "anchor.json", "anchor.json.tmp", "base_anchor.json", "base_anchor.json.tmp"
        }) {
      deleteQuietly(dir.resolve(name));
    }
  }

  public static long hashTagAddrT0(final byte[] addr, final byte[] t0) {
    final byte[] k = new byte[53];
    k[0] = TAG_LOG_ADDR_T0;
    System.arraycopy(addr, 0, k, 1, 20);
    System.arraycopy(t0, 0, k, 21, 32);
    return hash42(k, DEFAULT_SEED);
  }

  public static long hashTagT0Ti(final byte tag, final byte[] t0, final byte[] ti) {
    final byte[] k = new byte[65];
    k[0] = tag;
    System.arraycopy(t0, 0, k, 1, 32);
    System.arraycopy(ti, 0, k, 33, 32);
    return hash42(k, DEFAULT_SEED);
  }

  public static long hashTagAddrSel(final byte tag, final byte[] addr, final byte[] sel) {
    final byte[] k = new byte[25];
    k[0] = tag;
    System.arraycopy(addr, 0, k, 1, 20);
    System.arraycopy(sel, 0, k, 21, 4);
    return hash42(k, DEFAULT_SEED);
  }

  private static int bucketOf(final long h42) {
    return (int) (((h42 & 0xffL) << 10) | ((h42 >>> 8) & 0x3ffL));
  }

  private static long h42Of(final int b, final long hsuf) {
    return (hsuf << 18) | ((b & 0x3ffL) << 8) | (b >>> 10);
  }

  private static String segName(final long id) {
    return String.format("seg.%06d", id);
  }

  private static Path liveLogPath(final Path dir, final long id) {
    return dir.resolve(String.format("live.%06d.log", id));
  }

  private static void syncDir(final Path dir) throws IOException {
    final String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    if (os.contains("win")) return;
    try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
      ch.force(true);
    } catch (IOException e) {
      final String msg = e.getMessage();
      final String low = msg == null ? "" : msg.toLowerCase(Locale.ROOT);
      if (!low.contains("invalid argument") && !low.contains("not supported")) throw e;
    }
  }

  private static void deleteQuietly(final Path p) {
    try {
      Files.deleteIfExists(p);
    } catch (IOException ignored) {
      // Best-effort cleanup of temporary or obsolete index artifact.
    }
  }

  private static void closeQuietly(final AutoCloseable c) {
    if (c == null) return;
    try {
      c.close();
    } catch (Exception ignored) {
      // Best-effort cleanup on abort or shutdown.
    }
  }

  // --- Sharded 8-bit Binary Fuse Filter (MIPF0001) ---

  private static long fuseMix64(final long xIn) {
    long x = xIn;
    x ^= x >>> 30;
    x *= 0xbf58476d1ce4e5b9L;
    x ^= x >>> 27;
    x *= 0x94d049bb133111ebL;
    return x ^ (x >>> 31);
  }

  private static byte fuseFingerprint(final long h) {
    final long x = h ^ (h >>> 32);
    return (byte) (x ^ (x >>> 16) ^ (x >>> 8));
  }

  private static int fastrange32(final int x, final int n) {
    return (int) ((Integer.toUnsignedLong(x) * Integer.toUnsignedLong(n)) >>> 32);
  }

  private static int fuseSegLenFor(final int size) {
    if (size == 0) return 4;
    final double f = Math.log(size) / Math.log(3.33) + 2.25;
    final int p = Math.max(2, Math.min(18, (int) Math.floor(f)));
    return 1 << p;
  }

  private static double fuseSizeFactor(final int size) {
    if (size == 0) return 1.125;
    final double l = Math.max(1.0, Math.log(size));
    final double f = 0.875 + 0.25 * Math.log(1_000_000.0) / l;
    return Math.max(1.125, Math.min(2.0, f));
  }

  private static final class Fuse8Shard {
    final long seed;
    final int segLen;
    final int segLenMask;
    final int segCountLen;
    final byte[] fp;

    Fuse8Shard(final long seed, final int segLen, final int segCountLen, final byte[] fp) {
      this.seed = seed;
      this.segLen = segLen;
      this.segLenMask = Math.max(0, segLen - 1);
      this.segCountLen = segCountLen;
      this.fp = fp;
    }

    static Fuse8Shard empty() {
      return new Fuse8Shard(0L, 1, 0, new byte[0]);
    }

    boolean mayContain(final long h) {
      if (fp.length == 0) return false;
      final long mh = fuseMix64(h + seed);
      final int h0 = fastrange32((int) (mh >>> 32), segCountLen);
      final int h1 = (h0 + segLen) ^ ((int) (mh >>> 18) & segLenMask);
      final int h2 = (h0 + 2 * segLen) ^ ((int) mh & segLenMask);
      return (byte) (fp[h0] ^ fp[h1] ^ fp[h2]) == fuseFingerprint(mh);
    }

    static Fuse8Shard build(final long[] keys, final int size, final long baseSeed) {
      if (size == 0) return empty();
      int segLen = fuseSegLenFor(size);
      int cap = (int) Math.ceil(size * fuseSizeFactor(size));
      int segCount = Math.max(3, (cap + segLen - 1) / segLen);
      int arrLen = segCount * segLen;
      if (arrLen < size + 32) {
        segCount++;
        arrLen = segCount * segLen;
      }
      byte[] t2count = new byte[arrLen];
      long[] t2hash = new long[arrLen];
      int[] alone = new int[arrLen];
      final long[] reverseOrder = new long[size];
      final byte[] reverseH = new byte[size];

      for (long attempt = 0; ; attempt++) {
        if (attempt > 0 && (attempt % 16) == 0) {
          cap = (cap * 11) / 10 + segLen;
          if (segLen < 4) segLen = 4;
          segCount = Math.max(3, (cap + segLen - 1) / segLen);
          arrLen = segCount * segLen;
          t2count = new byte[arrLen];
          t2hash = new long[arrLen];
          alone = new int[arrLen];
        }
        final long seed = fuseMix64(baseSeed + attempt * DEFAULT_SEED);
        final int segLenMask = segLen - 1;
        final int segCountLen = (segCount - 2) * segLen;
        Arrays.fill(t2count, (byte) 0);
        Arrays.fill(t2hash, 0L);

        boolean overflow = false;
        for (int idx = 0; idx < size; idx++) {
          final long mh = fuseMix64(keys[idx] + seed);
          final int h0 = fastrange32((int) (mh >>> 32), segCountLen);
          final int h1 = (h0 + segLen) ^ ((int) (mh >>> 18) & segLenMask);
          final int h2 = (h0 + 2 * segLen) ^ ((int) mh & segLenMask);
          if ((t2count[h0] & 0xff) == 255
              || (t2count[h1] & 0xff) == 255
              || (t2count[h2] & 0xff) == 255) {
            overflow = true;
            break;
          }
          t2count[h0]++;
          t2hash[h0] ^= mh;
          t2count[h1]++;
          t2hash[h1] ^= mh;
          t2count[h2]++;
          t2hash[h2] ^= mh;
        }
        if (overflow) continue;

        int aloneLen = 0;
        for (int i = 0; i < arrLen; i++) {
          if (t2count[i] == 1) alone[aloneLen++] = i;
        }
        int stackSize = 0;
        while (aloneLen > 0) {
          final int i = alone[--aloneLen];
          if (t2count[i] != 1) continue;
          final long mh = t2hash[i];
          final int h0 = fastrange32((int) (mh >>> 32), segCountLen);
          final int h1 = (h0 + segLen) ^ ((int) (mh >>> 18) & segLenMask);
          final int h2 = (h0 + 2 * segLen) ^ ((int) mh & segLenMask);
          final byte found = (i == h0) ? (byte) 0 : (i == h1 ? (byte) 1 : (byte) 2);
          reverseOrder[stackSize] = mh;
          reverseH[stackSize] = found;
          stackSize++;
          if (--t2count[h0] == 1) alone[aloneLen++] = h0;
          t2hash[h0] ^= mh;
          if (--t2count[h1] == 1) alone[aloneLen++] = h1;
          t2hash[h1] ^= mh;
          if (--t2count[h2] == 1) alone[aloneLen++] = h2;
          t2hash[h2] ^= mh;
        }
        if (stackSize == size) {
          final byte[] fp = new byte[arrLen];
          for (int s = stackSize - 1; s >= 0; s--) {
            final long mh = reverseOrder[s];
            final byte found = reverseH[s];
            final int h0 = fastrange32((int) (mh >>> 32), segCountLen);
            final int h1 = (h0 + segLen) ^ ((int) (mh >>> 18) & segLenMask);
            final int h2 = (h0 + 2 * segLen) ^ ((int) mh & segLenMask);
            final byte f = fuseFingerprint(mh);
            if (found == 0) fp[h0] = (byte) (f ^ fp[h1] ^ fp[h2]);
            else if (found == 1) fp[h1] = (byte) (f ^ fp[h0] ^ fp[h2]);
            else fp[h2] = (byte) (f ^ fp[h0] ^ fp[h1]);
          }
          return new Fuse8Shard(seed, segLen, segCountLen, fp);
        }
      }
    }

    void writeTo(final CrcWriter w) throws IOException {
      final byte[] hdr = new byte[20];
      putI64(hdr, 0, seed);
      putI32(hdr, 8, segLen);
      putI32(hdr, 12, segCountLen);
      putI32(hdr, 16, fp.length);
      w.write(hdr, 0, 20);
      if (fp.length > 0) w.write(fp, 0, fp.length);
    }
  }

  private static final class ShardedFuse8 {
    final Fuse8Shard[] shards = new Fuse8Shard[NUM_SHARDS];

    boolean mayContainHash(final long h42) {
      return shards[(int) (h42 & 0xffL)].mayContain(h42);
    }

    static ShardedFuse8 parse(final byte[] data, final int bodyLen) throws IOException {
      if (bodyLen < 16 || !Arrays.equals(data, 0, 8, FUSE_MAGIC, 0, 8)) {
        throw new IOException("fuse8: bad magic");
      }
      if (getI32(data, 8) != NUM_SHARDS) throw new IOException("fuse8: bad shard count");
      final ShardedFuse8 sf = new ShardedFuse8();
      int pos = 16;
      for (int i = 0; i < NUM_SHARDS; i++) {
        if (pos + 20 > bodyLen) throw new IOException("fuse8: truncated shard header");
        final long seed = getI64(data, pos);
        final int segLen = getI32(data, pos + 8);
        final int segCountLen = getI32(data, pos + 12);
        final int fpLen = getI32(data, pos + 16);
        pos += 20;
        if (fpLen < 0 || pos + fpLen > bodyLen) throw new IOException("fuse8: truncated fp");
        final byte[] fp = Arrays.copyOfRange(data, pos, pos + fpLen);
        pos += fpLen;
        sf.shards[i] = new Fuse8Shard(seed, segLen, segCountLen, fp);
      }
      return sf;
    }
  }

  // --- Integrity Writers & Verifiers ---

  private static final class CrcWriter {
    private RandomAccessFile raf;
    private final BufferedOutputStream bos;
    private final CRC32C crc = new CRC32C();
    private final byte[] tmp4 = new byte[4];

    CrcWriter(final Path path, final int bufCap) throws IOException {
      this.raf = new RandomAccessFile(path.toFile(), "rw");
      this.raf.setLength(0);
      this.bos =
          new BufferedOutputStream(
              new OutputStream() {
                @Override
                public void write(final int b) throws IOException {
                  raf.write(b);
                }

                @Override
                public void write(final byte[] b, final int off, final int len) throws IOException {
                  raf.write(b, off, len);
                }
              },
              bufCap);
    }

    void write(final byte[] b, final int off, final int len) throws IOException {
      if (len <= 0) return;
      crc.update(b, off, len);
      bos.write(b, off, len);
    }

    void writeSegment(final MemorySegment seg, final long off, final long len) throws IOException {
      final byte[] chunk = new byte[(int) Math.min(256 * 1024L, len)];
      long pos = 0;
      while (pos < len) {
        final int n = (int) Math.min(chunk.length, len - pos);
        MemorySegment.copy(seg, BYTE_L, off + pos, chunk, 0, n);
        write(chunk, 0, n);
        pos += n;
      }
    }

    void writeI32(final int v) throws IOException {
      putI32(tmp4, 0, v);
      write(tmp4, 0, 4);
    }

    void closeAbort() {
      closeQuietly(raf);
      raf = null;
    }

    void finish() throws IOException {
      try {
        final byte[] foot = new byte[8];
        putI32(foot, 0, (int) crc.getValue());
        System.arraycopy(FOOTER_MAGIC, 0, foot, 4, 4);
        bos.write(foot);
        bos.flush();
        raf.getFD().sync();
        raf.close();
        raf = null;
      } catch (IOException e) {
        closeAbort();
        throw e;
      }
    }
  }

  private static final class DirWriter {
    private RandomAccessFile raf;
    private final BufferedOutputStream bos;
    final long txCumOff;
    final long tracedBitsOff;
    final long bucketsOff;
    final long slotsOff;
    long slotCount = 0;
    private final CRC32C slotsCrc = new CRC32C();
    private final byte[] tmp8 = new byte[8];

    DirWriter(final Path path, final int txCumLen, final int tracedBitsLen) throws IOException {
      this.txCumOff = HIST_HDR_LEN;
      this.tracedBitsOff = txCumOff + (long) txCumLen * 4L;
      this.bucketsOff = tracedBitsOff + tracedBitsLen;
      this.slotsOff = bucketsOff + (long) (NUM_BUCKETS + 1) * 8L;
      this.raf = new RandomAccessFile(path.toFile(), "rw");
      this.raf.setLength(0);
      this.raf.seek(slotsOff);
      this.bos =
          new BufferedOutputStream(
              new OutputStream() {
                @Override
                public void write(final int b) throws IOException {
                  raf.write(b);
                }

                @Override
                public void write(final byte[] b, final int off, final int len) throws IOException {
                  raf.write(b, off, len);
                }
              },
              1 << 20);
    }

    void pushSlot(final long slot) throws IOException {
      putI64(tmp8, 0, slot);
      slotsCrc.update(tmp8, 0, 8);
      bos.write(tmp8, 0, 8);
      slotCount++;
    }

    void closeAbort() {
      closeQuietly(raf);
      raf = null;
    }

    void finish(
        final long loBlock,
        final long hiBlock,
        final int flags,
        final byte[] hiHash,
        final int[] txCum,
        final byte[] tracedBits,
        final long[] buckets)
        throws IOException {
      try {
        bos.flush();
        final ByteArrayOutputStream prefix = new ByteArrayOutputStream((int) slotsOff);
        final byte[] hdr = new byte[HIST_HDR_LEN];
        System.arraycopy(HIST_MAGIC, 0, hdr, 0, 8);
        putI64(hdr, 8, loBlock);
        putI64(hdr, 16, hiBlock);
        putI32(hdr, 24, txCum[txCum.length - 1]);
        putI32(hdr, 28, flags);
        putI64(hdr, 32, slotCount);
        putI64(hdr, 40, txCumOff);
        putI64(hdr, 48, bucketsOff);
        putI64(hdr, 56, slotsOff);
        System.arraycopy(hiHash, 0, hdr, 64, 32);
        putI64(hdr, 96, tracedBitsOff);
        putI64(hdr, 104, tracedBits.length);
        prefix.write(hdr);
        final byte[] b4 = new byte[4];
        for (final int c : txCum) {
          putI32(b4, 0, c);
          prefix.write(b4);
        }
        prefix.write(tracedBits);
        final byte[] b8 = new byte[8];
        for (final long b : buckets) {
          putI64(b8, 0, b);
          prefix.write(b8);
        }
        final byte[] preBytes = prefix.toByteArray();
        final int totalCrc =
            crc32cCombine(crc32c(preBytes), (int) slotsCrc.getValue(), slotCount * 8L);
        raf.seek(0L);
        raf.write(preBytes);
        raf.seek(slotsOff + slotCount * 8L);
        final byte[] foot = new byte[8];
        putI32(foot, 0, totalCrc);
        System.arraycopy(FOOTER_MAGIC, 0, foot, 4, 4);
        raf.write(foot);
        raf.getFD().sync();
        raf.close();
        raf = null;
      } catch (IOException e) {
        closeAbort();
        throw e;
      }
    }
  }

  private static void verifyFooterCrc(final byte[] data, final String label) throws IOException {
    if (data.length < 8 || !Arrays.equals(data, data.length - 4, data.length, FOOTER_MAGIC, 0, 4)) {
      throw new IOException(label + ": missing HEND footer");
    }
    final int expect = getI32(data, data.length - 8);
    final int actual = crc32c(data, 0, data.length - 8);
    if (actual != expect) {
      throw new IOException(
          String.format(
              "%s: CRC32C mismatch (expected 0x%08x, got 0x%08x)", label, expect, actual));
    }
  }

  private static void verifyFileCrc(final Path path, final String label) throws IOException {
    final long sz = Files.size(path);
    if (sz < 8) throw new IOException(label + ": truncated file (<8 bytes)");
    final CRC32C crc = new CRC32C();
    final byte[] buf = new byte[256 * 1024];
    long rem = sz - 8;
    try (InputStream in = Files.newInputStream(path)) {
      while (rem > 0) {
        final int want = (int) Math.min(buf.length, rem);
        final int n = in.read(buf, 0, want);
        if (n < 0) throw new IOException(label + ": unexpected EOF");
        crc.update(buf, 0, n);
        rem -= n;
      }
      final byte[] foot = in.readNBytes(8);
      if (foot.length < 8 || !Arrays.equals(foot, 4, 8, FOOTER_MAGIC, 0, 4)) {
        throw new IOException(label + ": missing HEND footer");
      }
      final int expect = getI32(foot, 0);
      final int actual = (int) crc.getValue();
      if (actual != expect) {
        throw new IOException(
            String.format(
                "%s: CRC32C mismatch (expected 0x%08x, got 0x%08x)", label, expect, actual));
      }
    }
  }

  private static void verifySegmentFooterCrc(final MemorySegment seg, final String label)
      throws IOException {
    final long len = seg.byteSize();
    if (len < 8) throw new IOException(label + ": truncated segment");
    for (int i = 0; i < 4; i++) {
      if (seg.get(BYTE_L, len - 4 + i) != FOOTER_MAGIC[i]) {
        throw new IOException(label + ": missing HEND footer");
      }
    }
    final CRC32C crc = new CRC32C();
    final byte[] buf = new byte[256 * 1024];
    final long bodyEnd = len - 8;
    for (long pos = 0; pos < bodyEnd; ) {
      final int n = (int) Math.min(buf.length, bodyEnd - pos);
      MemorySegment.copy(seg, BYTE_L, pos, buf, 0, n);
      crc.update(buf, 0, n);
      pos += n;
    }
    final int expect = seg.get(LE_INT, bodyEnd);
    final int actual = (int) crc.getValue();
    if (actual != expect) {
      throw new IOException(
          String.format(
              "%s: CRC32C mismatch (expected 0x%08x, got 0x%08x)", label, expect, actual));
    }
  }

  // --- Varint & 3-Way Chunk Codec on 64-bit MemorySegment ---

  private static final class ByteBuf {
    byte[] a;
    int len;

    ByteBuf(final int cap) {
      this.a = new byte[cap];
    }

    void clear() {
      len = 0;
    }

    void ensure(final int add) {
      final int need = len + add;
      if (need > a.length) {
        a = Arrays.copyOf(a, Math.max(need, a.length * 2));
      }
    }

    void putByte(final byte v) {
      ensure(1);
      a[len++] = v;
    }

    void putI16(final int v) {
      ensure(2);
      a[len++] = (byte) v;
      a[len++] = (byte) (v >>> 8);
    }

    void putI32(final int v) {
      ensure(4);
      Mip16Index.putI32(a, len, v);
      len += 4;
    }

    void putI64(final long v) {
      ensure(8);
      Mip16Index.putI64(a, len, v);
      len += 8;
    }

    void putBytes(final byte[] src, final int off, final int n) {
      ensure(n);
      System.arraycopy(src, off, a, len, n);
      len += n;
    }

    void putSegment(final MemorySegment seg, final long off, final int n) {
      ensure(n);
      MemorySegment.copy(seg, BYTE_L, off, a, len, n);
      len += n;
    }

    void putVarint(final int vIn) {
      int v = vIn;
      ensure(5);
      while ((v & ~0x7f) != 0) {
        a[len++] = (byte) ((v & 0x7f) | 0x80);
        v >>>= 7;
      }
      a[len++] = (byte) v;
    }

    void putChunkHdr(final int count, final int firstTx, final int lastTx, final int endOff) {
      putI32(count);
      putI32(firstTx);
      putI32(lastTx);
      putI32(endOff);
    }
  }

  private static final class IntBuf {
    int[] a;
    int len;

    IntBuf(final int cap) {
      this.a = new int[cap];
    }

    void clear() {
      len = 0;
    }

    void add(final int v) {
      if (len == a.length) a = Arrays.copyOf(a, Math.max(16, a.length * 2));
      a[len++] = v;
    }
  }

  private static final class LongBuf {
    long[] a;
    int len;

    LongBuf(final int cap) {
      this.a = new long[cap];
    }

    void clear() {
      len = 0;
    }

    void add(final long v) {
      if (len == a.length) a = Arrays.copyOf(a, Math.max(16, a.length * 2));
      a[len++] = v;
    }
  }

  private static long getVarint(final MemorySegment seg, final long pos, final long end) {
    // Returns packed (nextPos << 32) | (val & 0xffffffffL) when relative offset fits in 32 bits?
    // Caller tracks pos via varintAdvance helper; keep clean direct decode instead.
    if (pos >= end) return 0L;
    final int b0 = seg.get(BYTE_L, pos) & 0xff;
    if (b0 < 0x80) return ((1L) << 32) | b0;
    if (pos + 1 >= end) return ((1L) << 32) | (b0 & 0x7f);
    final int b1 = seg.get(BYTE_L, pos + 1) & 0xff;
    if (b1 < 0x80) return ((2L) << 32) | ((b0 & 0x7f) | (b1 << 7));
    int v = 0;
    int shift = 0;
    long consumed = 0;
    while (pos + consumed < end && shift < 35) {
      final int b = seg.get(BYTE_L, pos + consumed) & 0xff;
      consumed++;
      v |= (b & 0x7f) << shift;
      if (b < 0x80) break;
      shift += 7;
    }
    return (consumed << 32) | Integer.toUnsignedLong(v);
  }

  private static int decodeDvArray(
      final int cnt, final MemorySegment seg, final long off, final long len, final int[] out) {
    long pos = off;
    final long end = off + len;
    int prev = 0;
    for (int i = 0; i < cnt; i++) {
      final long r = getVarint(seg, pos, end);
      pos += (r >>> 32);
      prev += (int) r;
      out[i] = prev;
    }
    return cnt;
  }

  private static void decodeDvChunk(
      final int cnt,
      final int firstTx,
      final MemorySegment seg,
      final long off,
      final long len,
      final int[] out) {
    if (cnt == 0) return;
    out[0] = firstTx;
    long pos = off;
    final long end = off + len;
    int prev = firstTx;
    for (int i = 1; i < cnt; i++) {
      final long r = getVarint(seg, pos, end);
      pos += (r >>> 32);
      prev += (int) r;
      out[i] = prev;
    }
  }

  private static long flatFirstLast(
      final int cnt, final MemorySegment seg, final long off, final long len) {
    if (cnt == 0) return 0L;
    long pos = off;
    final long end = off + len;
    final long r0 = getVarint(seg, pos, end);
    pos += (r0 >>> 32);
    final int first = (int) r0;
    int prev = first;
    for (int i = 1; i < cnt; i++) {
      final long r = getVarint(seg, pos, end);
      pos += (r >>> 32);
      prev += (int) r;
    }
    return (Integer.toUnsignedLong(first) << 32) | Integer.toUnsignedLong(prev);
  }

  private static int chCount(final MemorySegment arena, final long hdrsOff, final int ci) {
    return arena.get(LE_INT, hdrsOff + (long) ci * 16L);
  }

  private static int chFirst(final MemorySegment arena, final long hdrsOff, final int ci) {
    return arena.get(LE_INT, hdrsOff + (long) ci * 16L + 4L);
  }

  private static int chLast(final MemorySegment arena, final long hdrsOff, final int ci) {
    return arena.get(LE_INT, hdrsOff + (long) ci * 16L + 8L);
  }

  private static int chEndOff(final MemorySegment arena, final long hdrsOff, final int ci) {
    return arena.get(LE_INT, hdrsOff + (long) ci * 16L + 12L);
  }

  private static long chPayStart(final MemorySegment arena, final long hdrsOff, final int ci) {
    return ci == 0 ? 0L : Integer.toUnsignedLong(chEndOff(arena, hdrsOff, ci - 1));
  }

  private static int decodeChunkArray(
      final MemorySegment arena,
      final long hdrsOff,
      final long payOff,
      final int ci,
      final int[] out) {
    final int countW = chCount(arena, hdrsOff, ci);
    final int firstTx = chFirst(arena, hdrsOff, ci);
    final int lastTx = chLast(arena, hdrsOff, ci);
    final long pStart = chPayStart(arena, hdrsOff, ci);
    final long pEnd = Integer.toUnsignedLong(chEndOff(arena, hdrsOff, ci));
    final long pLen = pEnd - pStart;
    final long absOff = payOff + pStart;
    final int cnt = Math.min(countW & CHUNK_CNT_MASK, SUBBLOCK_LEN);
    if ((countW & CHUNK_BITMAP_BIT) != 0) {
      int n = 0;
      long bi = 0;
      while (bi + 8 <= pLen && n < SUBBLOCK_LEN) {
        long w = arena.get(LE_LONG, absOff + bi);
        final int bitBase = firstTx + (int) (bi * 8);
        while (w != 0L && n < SUBBLOCK_LEN) {
          out[n++] = bitBase + Long.numberOfTrailingZeros(w);
          w &= w - 1L;
        }
        bi += 8;
      }
      while (bi < pLen && n < SUBBLOCK_LEN) {
        int b = arena.get(BYTE_L, absOff + bi) & 0xff;
        final int bitBase = firstTx + (int) (bi * 8);
        while (b != 0 && n < SUBBLOCK_LEN) {
          out[n++] = bitBase + Integer.numberOfTrailingZeros(b);
          b &= b - 1;
        }
        bi++;
      }
      return n;
    }
    if ((countW & CHUNK_U16_BIT) != 0) {
      if (cnt == 0) return 0;
      out[0] = firstTx;
      final int inner = Math.min(Math.max(0, cnt - 2), (int) (pLen >>> 1));
      for (int i = 0; i < inner; i++) {
        out[1 + i] = firstTx + Short.toUnsignedInt(arena.get(LE_SHORT, absOff + ((long) i << 1)));
      }
      if (cnt >= 2) {
        out[1 + inner] = lastTx;
        return 2 + inner;
      }
      return 1;
    }
    decodeDvChunk(cnt, firstTx, arena, absOff, pLen, out);
    return cnt;
  }

  private static void encodeChunkInto(
      final int[] vals,
      final int from,
      final int to,
      final int basePayOff,
      final ByteBuf tmpHdrs,
      final ByteBuf tmpPay) {
    final int n = to - from;
    final int first = vals[from];
    final int last = vals[to - 1];
    final long span = Integer.toUnsignedLong(last - first);
    final int start = tmpPay.len;
    for (int j = from + 1; j < to; j++) {
      tmpPay.putVarint(vals[j] - vals[j - 1]);
    }
    final int dvBytes = tmpPay.len - start;
    int flags = 0;
    final int bmBytes = (int) ((span + 8L) >>> 3);
    if (n >= 16 && span < BITMAP_MAX_SPAN && bmBytes <= dvBytes) {
      tmpPay.len = start;
      tmpPay.ensure(bmBytes);
      Arrays.fill(tmpPay.a, start, start + bmBytes, (byte) 0);
      tmpPay.len = start + bmBytes;
      for (int j = from; j < to; j++) {
        final int r = vals[j] - first;
        tmpPay.a[start + (r >>> 3)] |= (byte) (1 << (r & 7));
      }
      flags = CHUNK_BITMAP_BIT;
    } else if (n >= 8 && span <= 0xffffL) {
      tmpPay.len = start;
      for (int j = from + 1; j < to - 1; j++) {
        tmpPay.putI16(vals[j] - first);
      }
      flags = CHUNK_U16_BIT;
    }
    tmpHdrs.putChunkHdr(n | flags, first, last, basePayOff + tmpPay.len);
  }

  // Returns unsigned u32 in low 32 bits, or -1L if not found.
  private static long u16SeekGE(
      final MemorySegment arena,
      final int firstTx,
      final int lastTx,
      final long payAbs,
      final int payLen,
      final int target) {
    if (Integer.compareUnsigned(target, firstTx) <= 0) return Integer.toUnsignedLong(firstTx);
    if (Integer.compareUnsigned(target, lastTx) > 0) return -1L;
    final int rel = target - firstTx;
    final int n = payLen >>> 1;
    int l = 0;
    int r = n;
    while (l < r) {
      final int m = l + ((r - l) >>> 1);
      final int v = Short.toUnsignedInt(arena.get(LE_SHORT, payAbs + ((long) m << 1)));
      if (v < rel) l = m + 1;
      else r = m;
    }
    if (l < n) {
      return Integer.toUnsignedLong(
          firstTx + Short.toUnsignedInt(arena.get(LE_SHORT, payAbs + ((long) l << 1))));
    }
    return Integer.toUnsignedLong(lastTx);
  }

  private static long u16SeekLE(
      final MemorySegment arena,
      final int firstTx,
      final int lastTx,
      final long payAbs,
      final int payLen,
      final int target) {
    if (Integer.compareUnsigned(target, lastTx) >= 0) return Integer.toUnsignedLong(lastTx);
    if (Integer.compareUnsigned(target, firstTx) < 0) return -1L;
    final int rel = target - firstTx;
    final int n = payLen >>> 1;
    int l = 0;
    int r = n;
    while (l < r) {
      final int m = l + ((r - l) >>> 1);
      final int v = Short.toUnsignedInt(arena.get(LE_SHORT, payAbs + ((long) m << 1)));
      if (v <= rel) l = m + 1;
      else r = m;
    }
    if (l > 0) {
      return Integer.toUnsignedLong(
          firstTx + Short.toUnsignedInt(arena.get(LE_SHORT, payAbs + ((long) (l - 1) << 1))));
    }
    return Integer.toUnsignedLong(firstTx);
  }

  private static long bitmapSeekGE(
      final MemorySegment arena,
      final int firstTx,
      final long payAbs,
      final int payLen,
      final int target) {
    final int rel = target - firstTx;
    int bi = rel >>> 3;
    if (bi >= payLen) return -1L;
    final int b0 = (arena.get(BYTE_L, payAbs + bi) & 0xff) >>> (rel & 7);
    if (b0 != 0) return Integer.toUnsignedLong(target + Integer.numberOfTrailingZeros(b0));
    bi++;
    while (bi + 8 <= payLen) {
      final long w = arena.get(LE_LONG, payAbs + bi);
      if (w != 0L) return Integer.toUnsignedLong(firstTx + bi * 8 + Long.numberOfTrailingZeros(w));
      bi += 8;
    }
    while (bi < payLen) {
      final int b = arena.get(BYTE_L, payAbs + bi) & 0xff;
      if (b != 0)
        return Integer.toUnsignedLong(firstTx + bi * 8 + Integer.numberOfTrailingZeros(b));
      bi++;
    }
    return -1L;
  }

  private static long bitmapSeekLE(
      final MemorySegment arena,
      final int firstTx,
      final long payAbs,
      final int payLen,
      final int target) {
    if (payLen == 0) return -1L;
    final int rel = target - firstTx;
    int bi = rel >>> 3;
    final int mask;
    if (bi >= payLen) {
      bi = payLen - 1;
      mask = 0xff;
    } else {
      mask = (1 << ((rel & 7) + 1)) - 1;
    }
    final int b0 = (arena.get(BYTE_L, payAbs + bi) & 0xff) & mask;
    if (b0 != 0) {
      return Integer.toUnsignedLong(firstTx + bi * 8 + (31 - Integer.numberOfLeadingZeros(b0)));
    }
    while (bi >= 8) {
      bi -= 8;
      final long w = arena.get(LE_LONG, payAbs + bi);
      if (w != 0L) {
        return Integer.toUnsignedLong(firstTx + bi * 8 + (63 - Long.numberOfLeadingZeros(w)));
      }
    }
    while (bi > 0) {
      bi--;
      final int b = arena.get(BYTE_L, payAbs + bi) & 0xff;
      if (b != 0) {
        return Integer.toUnsignedLong(firstTx + bi * 8 + (31 - Integer.numberOfLeadingZeros(b)));
      }
    }
    return -1L;
  }

  private static int findFirstChunkGE(
      final MemorySegment arena, final long hdrsOff, final int nChunks, final int target) {
    int l = 0;
    int r = nChunks;
    while (l < r) {
      final int m = l + ((r - l) >>> 1);
      if (Integer.compareUnsigned(chLast(arena, hdrsOff, m), target) < 0) l = m + 1;
      else r = m;
    }
    return l;
  }

  private static int findLastChunkLE(
      final MemorySegment arena, final long hdrsOff, final int nChunks, final int target) {
    int l = 0;
    int r = nChunks;
    while (l < r) {
      final int m = l + ((r - l) >>> 1);
      if (Integer.compareUnsigned(chFirst(arena, hdrsOff, m), target) <= 0) l = m + 1;
      else r = m;
    }
    return l == 0 ? -1 : l - 1;
  }

  // --- HistSlice & Lazy Zero-Decode HistIter ---

  private static final int SLICE_EMPTY = 0;
  private static final int SLICE_INLINE1 = 1;
  private static final int SLICE_INLINE2 = 2;
  private static final int SLICE_FLAT = 3;
  private static final int SLICE_CHUNKED = 4;

  private static final class HistSlice {
    final int kind;
    final MemorySegment arena;
    final int tx0;
    final int tx1;
    final int totalCount;
    final int lastTx;
    final int nChunks;
    final long hdrsOff;
    final long payOff;
    final long payLen;

    static final HistSlice EMPTY = new HistSlice(SLICE_EMPTY, null, 0, 0, 0, 0, 0, 0L, 0L, 0L);

    HistSlice(
        final int kind,
        final MemorySegment arena,
        final int tx0,
        final int tx1,
        final int totalCount,
        final int lastTx,
        final int nChunks,
        final long hdrsOff,
        final long payOff,
        final long payLen) {
      this.kind = kind;
      this.arena = arena;
      this.tx0 = tx0;
      this.tx1 = tx1;
      this.totalCount = totalCount;
      this.lastTx = lastTx;
      this.nChunks = nChunks;
      this.hdrsOff = hdrsOff;
      this.payOff = payOff;
      this.payLen = payLen;
    }

    static HistSlice decodeVal40(final MemorySegment arena, final long val40) {
      if ((val40 & ARENA_BIT) == 0L) {
        final int tx0 = (int) val40;
        final int d7 = (int) ((val40 >>> 32) & 0x7fL);
        if (d7 == 0) return new HistSlice(SLICE_INLINE1, arena, tx0, 0, 1, tx0, 0, 0L, 0L, 0L);
        return new HistSlice(SLICE_INLINE2, arena, tx0, tx0 + d7, 2, tx0 + d7, 0, 0L, 0L, 0L);
      }
      final long off = val40 & OFF39_MASK;
      final long aLen = arena.byteSize();
      if (off + 4L > aLen) return EMPTY;
      final int w0 = arena.get(LE_INT, off);
      if ((w0 & CHUNKED_BIT) == 0) {
        final int cnt = w0 & 0xffff;
        final int blen = w0 >>> 16;
        if (cnt == 0 || cnt > SUBBLOCK_LEN || off + 4L + blen > aLen) return EMPTY;
        return new HistSlice(SLICE_FLAT, arena, 0, 0, cnt, 0, 0, 0L, off + 4L, blen);
      }
      if (off + 12L > aLen) return EMPTY;
      final int lastTx = arena.get(LE_INT, off + 4L);
      final int nChunks = arena.get(LE_INT, off + 8L);
      final long hdrsStart = off + 12L;
      final long hdrsEnd = hdrsStart + Integer.toUnsignedLong(nChunks) * 16L;
      if (nChunks <= 0 || hdrsEnd > aLen) return EMPTY;
      final long payLen = Integer.toUnsignedLong(chEndOff(arena, hdrsStart, nChunks - 1));
      if (hdrsEnd + payLen > aLen) return EMPTY;
      return new HistSlice(
          SLICE_CHUNKED, arena, 0, 0, w0 & CNT_MASK, lastTx, nChunks, hdrsStart, hdrsEnd, payLen);
    }

    boolean isEmpty() {
      return kind == SLICE_EMPTY;
    }

    long boundsPacked() {
      // Packed (first << 32) | last; returns -1L if empty.
      return switch (kind) {
        case SLICE_INLINE1 -> (Integer.toUnsignedLong(tx0) << 32) | Integer.toUnsignedLong(tx0);
        case SLICE_INLINE2 -> (Integer.toUnsignedLong(tx0) << 32) | Integer.toUnsignedLong(tx1);
        case SLICE_FLAT -> totalCount == 0 ? -1L : flatFirstLast(totalCount, arena, payOff, payLen);
        case SLICE_CHUNKED ->
            nChunks == 0
                ? -1L
                : (Integer.toUnsignedLong(chFirst(arena, hdrsOff, 0)) << 32)
                    | Integer.toUnsignedLong(lastTx);
        default -> -1L;
      };
    }

    long estCountInRange(final int lo, final int hi) {
      if (Integer.compareUnsigned(lo, hi) > 0) return 0L;
      return switch (kind) {
        case SLICE_INLINE1 ->
            (Integer.compareUnsigned(tx0, lo) >= 0 && Integer.compareUnsigned(tx0, hi) <= 0)
                ? 1L
                : 0L;
        case SLICE_INLINE2 ->
            ((Integer.compareUnsigned(tx0, lo) >= 0 && Integer.compareUnsigned(tx0, hi) <= 0)
                    ? 1L
                    : 0L)
                + ((Integer.compareUnsigned(tx1, lo) >= 0 && Integer.compareUnsigned(tx1, hi) <= 0)
                    ? 1L
                    : 0L);
        case SLICE_FLAT -> {
          if (totalCount == 0) yield 0L;
          final long fl = flatFirstLast(totalCount, arena, payOff, payLen);
          final int a = (int) (fl >>> 32);
          final int b = (int) fl;
          yield (Integer.compareUnsigned(b, lo) < 0 || Integer.compareUnsigned(a, hi) > 0)
              ? 0L
              : Integer.toUnsignedLong(totalCount);
        }
        case SLICE_CHUNKED -> {
          if (nChunks == 0 || Integer.compareUnsigned(lastTx, lo) < 0) yield 0L;
          if (lo == 0 && Integer.compareUnsigned(hi, lastTx) >= 0) {
            yield Integer.toUnsignedLong(totalCount);
          }
          final int firstC =
              (lo == 0 || Integer.compareUnsigned(lo, chFirst(arena, hdrsOff, 0)) <= 0)
                  ? 0
                  : findFirstChunkGE(arena, hdrsOff, nChunks, lo);
          if (firstC >= nChunks) yield 0L;
          final int lastC =
              Integer.compareUnsigned(hi, lastTx) >= 0
                  ? nChunks - 1
                  : findLastChunkLE(arena, hdrsOff, nChunks, hi);
          yield (lastC < firstC) ? 0L : (long) (lastC - firstC + 1) * SUBBLOCK_LEN;
        }
        default -> 0L;
      };
    }
  }

  private interface SeekCursor {
    // Returns unsigned key (u32 or u64 with bit63=0), or -1L when exhausted.
    long curr();

    long advance();

    long seek(long target);

    default boolean hasBatchSpan() {
      return false;
    }

    default int batchLo() {
      return 0;
    }

    default int batchHi() {
      return 0;
    }

    default int batchCnt() {
      return 0;
    }

    default int batchId() {
      return -1;
    }

    default boolean prefetchSpan(final int loT, final int hiT, final int estProbes) {
      return true;
    }
  }

  private static final class HistIter implements SeekCursor {
    final int[] buf = new int[SUBBLOCK_LEN];
    int pos;
    int end;
    final boolean desc;
    final int lo;
    final int hi;
    final MemorySegment arena;
    final long hdrsOff;
    final long payOff;
    final int nChunks;
    int curChunk;
    int minChunk;
    int maxChunk;
    int curCount;
    int curFirst;
    int curLast;
    int curEndOff;
    boolean chunkLoaded = true;
    int lazyVal;
    boolean exhausted = true;

    HistIter(final HistSlice sl, final int lo, final int hi, final boolean desc) {
      this.desc = desc;
      this.lo = lo;
      this.hi = hi;
      this.arena = sl.arena;
      this.hdrsOff = sl.hdrsOff;
      this.payOff = sl.payOff;
      if (Integer.compareUnsigned(lo, hi) > 0 || sl.kind == SLICE_EMPTY) {
        this.nChunks = 0;
        return;
      }
      if (sl.kind == SLICE_CHUNKED) {
        if (sl.nChunks == 0 || Integer.compareUnsigned(sl.lastTx, lo) < 0) {
          this.nChunks = 0;
          return;
        }
        final int minC =
            (lo == 0 || Integer.compareUnsigned(chLast(arena, hdrsOff, 0), lo) >= 0)
                ? 0
                : findFirstChunkGE(arena, hdrsOff, sl.nChunks, lo);
        if (minC >= sl.nChunks) {
          this.nChunks = 0;
          return;
        }
        final int maxC =
            Integer.compareUnsigned(hi, sl.lastTx) >= 0
                ? sl.nChunks - 1
                : findLastChunkLE(arena, hdrsOff, sl.nChunks, hi);
        if (maxC < minC) {
          this.nChunks = 0;
          return;
        }
        this.nChunks = sl.nChunks;
        this.minChunk = minC;
        this.maxChunk = maxC;
        this.chunkLoaded = false;
        this.exhausted = false;
        pointChunk(desc ? maxC : minC);
        return;
      }
      this.nChunks = 0;
      final int n;
      if (sl.kind == SLICE_INLINE1) {
        buf[0] = sl.tx0;
        n = 1;
      } else if (sl.kind == SLICE_INLINE2) {
        buf[0] = sl.tx0;
        buf[1] = sl.tx1;
        n = 2;
      } else {
        if (sl.totalCount == 0) return;
        final int first = (int) getVarint(arena, sl.payOff, sl.payOff + sl.payLen);
        if (Integer.compareUnsigned(first, hi) > 0) return;
        n = decodeDvArray(sl.totalCount, arena, sl.payOff, sl.payLen, buf);
      }
      if (Integer.compareUnsigned(buf[n - 1], lo) < 0 || Integer.compareUnsigned(buf[0], hi) > 0)
        return;
      int s = 0;
      for (int l = 0, r = n; l < r; ) {
        final int m = l + ((r - l) >>> 1);
        if (Integer.compareUnsigned(buf[m], lo) < 0) l = m + 1;
        else r = m;
        s = l;
      }
      int e = 0;
      for (int l = 0, r = n; l < r; ) {
        final int m = l + ((r - l) >>> 1);
        if (Integer.compareUnsigned(buf[m], hi) <= 0) l = m + 1;
        else r = m;
        e = l;
      }
      if (s < e) {
        this.pos = s;
        this.end = e;
        this.exhausted = false;
      }
    }

    private void loadChunkHdr(final int ci) {
      curChunk = ci;
      curCount = chCount(arena, hdrsOff, ci);
      curFirst = chFirst(arena, hdrsOff, ci);
      curLast = chLast(arena, hdrsOff, ci);
      curEndOff = chEndOff(arena, hdrsOff, ci);
    }

    private void pointChunk(final int ci) {
      loadChunkHdr(ci);
      if (Integer.compareUnsigned(curFirst, lo) >= 0 && Integer.compareUnsigned(curLast, hi) <= 0) {
        chunkLoaded = false;
        lazyVal = desc ? curLast : curFirst;
      } else if (!loadCurrentChunk()) {
        advanceChunk();
      }
    }

    private boolean loadCurrentChunk() {
      final int cnt = decodeChunkArray(arena, hdrsOff, payOff, curChunk, buf);
      int s = 0;
      if (Integer.compareUnsigned(curFirst, lo) < 0) {
        int l = 0, r = cnt;
        while (l < r) {
          final int m = l + ((r - l) >>> 1);
          if (Integer.compareUnsigned(buf[m], lo) < 0) l = m + 1;
          else r = m;
        }
        s = l;
      }
      int e = cnt;
      if (Integer.compareUnsigned(curLast, hi) > 0) {
        int l = 0, r = cnt;
        while (l < r) {
          final int m = l + ((r - l) >>> 1);
          if (Integer.compareUnsigned(buf[m], hi) <= 0) l = m + 1;
          else r = m;
        }
        e = l;
      }
      pos = s;
      end = e;
      chunkLoaded = true;
      return s < e;
    }

    private void advanceChunk() {
      if (nChunks == 0) {
        exhausted = true;
        return;
      }
      while (true) {
        if (desc) {
          if (curChunk <= minChunk) {
            exhausted = true;
            return;
          }
          curChunk--;
        } else {
          if (curChunk >= maxChunk) {
            exhausted = true;
            return;
          }
          curChunk++;
        }
        loadChunkHdr(curChunk);
        if (Integer.compareUnsigned(curFirst, lo) >= 0
            && Integer.compareUnsigned(curLast, hi) <= 0) {
          chunkLoaded = false;
          lazyVal = desc ? curLast : curFirst;
          return;
        }
        if (loadCurrentChunk()) return;
      }
    }

    private long lazySeek(final int target, final boolean isGe) {
      final long pStart = chPayStart(arena, hdrsOff, curChunk);
      final int pLen = (int) (Integer.toUnsignedLong(curEndOff) - pStart);
      final long payAbs = payOff + pStart;
      if ((curCount & CHUNK_BITMAP_BIT) != 0) {
        return isGe
            ? bitmapSeekGE(arena, curFirst, payAbs, pLen, target)
            : bitmapSeekLE(arena, curFirst, payAbs, pLen, target);
      }
      return isGe
          ? u16SeekGE(arena, curFirst, curLast, payAbs, pLen, target)
          : u16SeekLE(arena, curFirst, curLast, payAbs, pLen, target);
    }

    @Override
    public long curr() {
      if (exhausted) return -1L;
      if (!chunkLoaded) return Integer.toUnsignedLong(lazyVal);
      if (pos >= end) return -1L;
      return Integer.toUnsignedLong(desc ? buf[end - 1] : buf[pos]);
    }

    @Override
    public long advance() {
      if (exhausted) return -1L;
      if (!chunkLoaded) {
        if ((curCount & CHUNK_LAZY_MASK) != 0) {
          long next = -1L;
          if (desc) {
            if (Integer.compareUnsigned(lazyVal, curFirst) > 0) next = lazySeek(lazyVal - 1, false);
          } else {
            if (Integer.compareUnsigned(lazyVal, curLast) < 0) next = lazySeek(lazyVal + 1, true);
          }
          if (next >= 0L
              && Integer.compareUnsigned((int) next, lo) >= 0
              && Integer.compareUnsigned((int) next, hi) <= 0) {
            lazyVal = (int) next;
            return next;
          }
          advanceChunk();
          return curr();
        }
        final int prev = lazyVal;
        if (!loadCurrentChunk()) {
          advanceChunk();
          return curr();
        }
        if (desc) {
          if (end > pos && buf[end - 1] == prev) end--;
        } else if (pos < end && buf[pos] == prev) {
          pos++;
        }
        if (pos >= end) advanceChunk();
        return curr();
      }
      if (desc) {
        if (end > pos) end--;
      } else if (pos < end) {
        pos++;
      }
      if (pos >= end) advanceChunk();
      return curr();
    }

    private int gallopChunkGE(final int loC, final int hiC, final int target) {
      if (loC >= hiC || Integer.compareUnsigned(chLast(arena, hdrsOff, loC), target) >= 0) {
        return loC;
      }
      int step = 1;
      int l = loC;
      while (l + step < hiC
          && Integer.compareUnsigned(chLast(arena, hdrsOff, l + step), target) < 0) {
        l += step;
        step <<= 1;
      }
      int r = Math.min(l + step + 1, hiC);
      l++;
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (Integer.compareUnsigned(chLast(arena, hdrsOff, m), target) < 0) l = m + 1;
        else r = m;
      }
      return l;
    }

    private int gallopChunkLE(final int loC, final int hiC, final int target) {
      if (loC >= hiC) return -1;
      int r = hiC - 1;
      if (Integer.compareUnsigned(chFirst(arena, hdrsOff, r), target) <= 0) return r;
      int step = 1;
      while (r > loC + step
          && Integer.compareUnsigned(chFirst(arena, hdrsOff, r - step), target) > 0) {
        r -= step;
        step <<= 1;
      }
      int l = Math.max(loC, r - step);
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (Integer.compareUnsigned(chFirst(arena, hdrsOff, m), target) > 0) r = m;
        else l = m + 1;
      }
      return l == loC ? -1 : l - 1;
    }

    @Override
    public long seek(final long targetL) {
      final long curL = curr();
      if (curL < 0L) return -1L;
      final int target = (int) targetL;
      if (!desc) {
        if (curL >= targetL) return curL;
        if (Integer.compareUnsigned(target, hi) > 0) {
          exhausted = true;
          return -1L;
        }
        if (!chunkLoaded) {
          if (Integer.compareUnsigned(target, curLast) > 0) {
            final int nc = gallopChunkGE(curChunk + 1, maxChunk + 1, target);
            if (nc > maxChunk) {
              exhausted = true;
              return -1L;
            }
            pointChunk(nc);
            if (exhausted) return -1L;
            final long c = curr();
            if (c >= targetL) return c;
          }
          if (!chunkLoaded && (curCount & CHUNK_LAZY_MASK) != 0) {
            final long v = lazySeek(target, true);
            if (v >= 0L && Integer.compareUnsigned((int) v, hi) <= 0) {
              lazyVal = (int) v;
              return v;
            }
            advanceChunk();
            return curr();
          }
          if (!chunkLoaded && !loadCurrentChunk()) {
            advanceChunk();
            return curr();
          }
        } else if (nChunks > 0 && Integer.compareUnsigned(target, buf[end - 1]) > 0) {
          final int nc = gallopChunkGE(curChunk + 1, maxChunk + 1, target);
          if (nc > maxChunk) {
            exhausted = true;
            return -1L;
          }
          pointChunk(nc);
          if (exhausted) return -1L;
          final long c = curr();
          if (c >= targetL) return c;
          if (!chunkLoaded && (curCount & CHUNK_LAZY_MASK) != 0) {
            final long v = lazySeek(target, true);
            if (v >= 0L && Integer.compareUnsigned((int) v, hi) <= 0) {
              lazyVal = (int) v;
              return v;
            }
            advanceChunk();
            return curr();
          }
          if (!chunkLoaded && !loadCurrentChunk()) {
            advanceChunk();
            return curr();
          }
        }
        int l = pos, r = end;
        while (l < r) {
          final int m = l + ((r - l) >>> 1);
          if (Integer.compareUnsigned(buf[m], target) < 0) l = m + 1;
          else r = m;
        }
        pos = l;
        if (pos >= end) advanceChunk();
        return curr();
      }
      // DESC
      if (curL <= targetL) return curL;
      if (Integer.compareUnsigned(target, lo) < 0) {
        exhausted = true;
        return -1L;
      }
      if (!chunkLoaded) {
        if (Integer.compareUnsigned(target, curFirst) < 0) {
          final int nc = gallopChunkLE(minChunk, curChunk, target);
          if (nc < 0) {
            exhausted = true;
            return -1L;
          }
          pointChunk(nc);
          if (exhausted) return -1L;
          final long c = curr();
          if (c <= targetL) return c;
        }
        if (!chunkLoaded && (curCount & CHUNK_LAZY_MASK) != 0) {
          final long v = lazySeek(target, false);
          if (v >= 0L && Integer.compareUnsigned((int) v, lo) >= 0) {
            lazyVal = (int) v;
            return v;
          }
          advanceChunk();
          return curr();
        }
        if (!chunkLoaded && !loadCurrentChunk()) {
          advanceChunk();
          return curr();
        }
      } else if (nChunks > 0 && Integer.compareUnsigned(target, buf[pos]) < 0) {
        final int nc = gallopChunkLE(minChunk, curChunk, target);
        if (nc < 0) {
          exhausted = true;
          return -1L;
        }
        pointChunk(nc);
        if (exhausted) return -1L;
        final long c = curr();
        if (c <= targetL) return c;
        if (!chunkLoaded && (curCount & CHUNK_LAZY_MASK) != 0) {
          final long v = lazySeek(target, false);
          if (v >= 0L && Integer.compareUnsigned((int) v, lo) >= 0) {
            lazyVal = (int) v;
            return v;
          }
          advanceChunk();
          return curr();
        }
        if (!chunkLoaded && !loadCurrentChunk()) {
          advanceChunk();
          return curr();
        }
      }
      int l = pos, r = end;
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (Integer.compareUnsigned(buf[m], target) <= 0) l = m + 1;
        else r = m;
      }
      if (l > pos) end = l;
      else {
        end = pos;
        advanceChunk();
      }
      return curr();
    }

    @Override
    public boolean hasBatchSpan() {
      return !exhausted && (!chunkLoaded || pos < end);
    }

    @Override
    public int batchLo() {
      return !chunkLoaded ? curFirst : buf[pos];
    }

    @Override
    public int batchHi() {
      return !chunkLoaded ? curLast : buf[end - 1];
    }

    @Override
    public int batchCnt() {
      return !chunkLoaded ? (curCount & CHUNK_CNT_MASK) : (end - pos);
    }

    @Override
    public int batchId() {
      return (!chunkLoaded || nChunks > 0) ? curChunk + 1 : 0;
    }

    @Override
    public boolean prefetchSpan(final int loT, final int hiT, final int estProbes) {
      if (nChunks < 8 || exhausted || Integer.compareUnsigned(loT, hiT) > 0 || estProbes < 8) {
        return false;
      }
      int cLo = minChunk;
      if (Integer.compareUnsigned(loT, chLast(arena, hdrsOff, minChunk)) > 0) {
        cLo =
            Math.max(minChunk, Math.min(maxChunk, findFirstChunkGE(arena, hdrsOff, nChunks, loT)));
      }
      int cHi = maxChunk;
      if (Integer.compareUnsigned(hiT, chFirst(arena, hdrsOff, maxChunk)) < 0) {
        final int lc = findLastChunkLE(arena, hdrsOff, nChunks, hiT);
        cHi = lc < 0 ? minChunk : Math.max(minChunk, Math.min(maxChunk, lc));
      }
      if (cHi < cLo + 4) return false;
      final long pStart = chPayStart(arena, hdrsOff, cLo);
      final long pEnd = Integer.toUnsignedLong(chEndOff(arena, hdrsOff, cHi));
      final long spanBytes = pEnd - pStart;
      if (spanBytes < 16384L || spanBytes > (8L << 20)) return false;
      if (estProbes < 16 && spanBytes > (long) estProbes * 16384L) return false;
      final long probe = desc ? pStart : Math.max(pStart, pEnd - 4096L);
      final long probeLen = Math.min(4096L, pEnd - probe);
      if (probeLen > 0 && arena.asSlice(payOff + probe, probeLen).isLoaded()) return true;
      final long hLen = (long) (cHi - cLo + 1) * 16L;
      if (hLen >= 8192L) arena.asSlice(hdrsOff + (long) cLo * 16L, hLen).load();
      if (desc && spanBytes > 262144L) {
        for (long e = pEnd; e > pStart; ) {
          final long st = Math.max(pStart, e - 262144L);
          arena.asSlice(payOff + st, e - st).load();
          e = st;
        }
      } else {
        arena.asSlice(payOff + pStart, spanBytes).load();
      }
      return false;
    }
  }

  private static final class OrCursor implements SeekCursor {
    final SeekCursor single;
    final SeekCursor[] iters;
    final boolean desc;
    long curVal;

    OrCursor(final List<SeekCursor> list, final boolean desc) {
      this.desc = desc;
      if (list.size() == 1) {
        this.single = list.get(0);
        this.iters = null;
        this.curVal = single.curr();
      } else {
        this.single = null;
        this.iters = list.toArray(new SeekCursor[0]);
        this.curVal = pickBest();
      }
    }

    private long pickBest() {
      long best = -1L;
      for (final SeekCursor it : iters) {
        final long v = it.curr();
        if (v >= 0L) {
          if (best < 0L || (desc ? v > best : v < best)) best = v;
        }
      }
      return best;
    }

    @Override
    public long curr() {
      return single != null ? single.curr() : curVal;
    }

    @Override
    public long advance() {
      if (single != null) return single.advance();
      if (curVal < 0L) return -1L;
      final long prev = curVal;
      for (final SeekCursor it : iters) {
        if (it.curr() == prev) it.advance();
      }
      curVal = pickBest();
      return curVal;
    }

    @Override
    public long seek(final long target) {
      if (single != null) return single.seek(target);
      if (curVal < 0L) return -1L;
      if ((!desc && curVal >= target) || (desc && curVal <= target)) return curVal;
      long best = -1L;
      for (final SeekCursor it : iters) {
        final long v = it.seek(target);
        if (v >= 0L) {
          if (best < 0L || (desc ? v > best : v < best)) best = v;
        }
      }
      curVal = best;
      return best;
    }

    @Override
    public boolean hasBatchSpan() {
      return single != null && single.hasBatchSpan();
    }

    @Override
    public int batchLo() {
      return single.batchLo();
    }

    @Override
    public int batchHi() {
      return single.batchHi();
    }

    @Override
    public int batchCnt() {
      return single.batchCnt();
    }

    @Override
    public int batchId() {
      return single.batchId();
    }

    @Override
    public boolean prefetchSpan(final int loT, final int hiT, final int estProbes) {
      if (single != null) return single.prefetchSpan(loT, hiT, estProbes);
      boolean hot = true;
      for (final SeekCursor it : iters) {
        if (!it.prefetchSpan(loT, hiT, estProbes)) hot = false;
      }
      return hot;
    }
  }

  private static final class AndCursor {
    final OrCursor[] clauses;
    int lastPrefetchChunk = -1;
    boolean prefetchHot;
    boolean done;

    AndCursor(final List<OrCursor> list, final boolean enablePrefetch) {
      if (list.isEmpty()) {
        this.clauses = new OrCursor[0];
        this.prefetchHot = true;
        this.done = true;
      } else {
        this.clauses = list.toArray(new OrCursor[0]);
        this.prefetchHot = !enablePrefetch || this.clauses.length < 2;
        maybePrefetch();
      }
    }

    private void maybePrefetch() {
      if (prefetchHot || clauses.length < 2) return;
      final OrCursor c0 = clauses[0];
      if (!c0.hasBatchSpan()) return;
      final int cid = c0.batchId();
      if (cid == lastPrefetchChunk) return;
      lastPrefetchChunk = cid;
      final int loT = c0.batchLo();
      final int hiT = c0.batchHi();
      final int cnt = c0.batchCnt();
      boolean allHot = true;
      for (int i = 1; i < clauses.length; i++) {
        if (!clauses[i].prefetchSpan(loT, hiT, cnt)) allHot = false;
      }
      if (allHot) prefetchHot = true;
    }

    long next() {
      if (done || clauses.length == 0) return -1L;
      if (clauses.length == 1) {
        final long v = clauses[0].curr();
        if (v < 0L) {
          done = true;
          return -1L;
        }
        if (clauses[0].advance() < 0L) done = true;
        return v;
      }
      maybePrefetch();
      long target = clauses[0].curr();
      if (target < 0L) {
        done = true;
        return -1L;
      }
      final int k = clauses.length;
      int i = 1;
      int matched = 1;
      while (true) {
        final long v = clauses[i].seek(target);
        if (v < 0L) {
          done = true;
          return -1L;
        }
        if (v == target) {
          matched++;
          if (matched == k) {
            if (clauses[0].advance() < 0L) done = true;
            return target;
          }
        } else {
          target = v;
          matched = 1;
          if (i == 0) maybePrefetch();
        }
        i++;
        if (i == k) i = 0;
      }
    }
  }

  // --- Public Value Types ---

  public record BlockRef(
      long number, byte[] hash, byte[] parentHash, byte[] miner, long timestamp) {}

  public record Posting(long h42, int txIdx) {}

  public record BlockTx(long blockNum, int txIndex) implements Comparable<BlockTx> {
    @Override
    public int compareTo(final BlockTx o) {
      final int c = Long.compare(blockNum, o.blockNum);
      return c != 0 ? c : Integer.compare(txIndex, o.txIndex);
    }
  }

  public static final class BlockEvent {
    public final long blockNum;
    public final byte[] blockHash;
    public final byte[] parentHash;
    public final byte[] miner;
    public final long timestamp;
    public final boolean traced;
    public final int txCount;
    public final List<Posting> postings;

    public BlockEvent(
        final long blockNum,
        final byte[] blockHash,
        final byte[] parentHash,
        final boolean traced,
        final int txCount,
        final List<Posting> postings) {
      this(blockNum, blockHash, parentHash, new byte[20], 0L, traced, txCount, postings);
    }

    public BlockEvent(
        final long blockNum,
        final byte[] blockHash,
        final byte[] parentHash,
        final byte[] miner,
        final long timestamp,
        final boolean traced,
        final int txCount,
        final List<Posting> postings) {
      this.blockNum = blockNum;
      this.blockHash = blockHash;
      this.parentHash = parentHash;
      this.miner = miner != null && miner.length == 20 ? miner : new byte[20];
      this.timestamp = timestamp;
      this.traced = traced;
      this.txCount = txCount;
      this.postings = postings;
    }
  }

  private static final class TipBlock {
    final BlockRef ref;
    final int txCount;
    final boolean hasTraces;
    final long[] postings; // sorted unique ((txIdx << 42) | (h42 & H42_MASK))

    TipBlock(
        final BlockRef ref, final int txCount, final boolean hasTraces, final long[] postings) {
      this.ref = ref;
      this.txCount = txCount;
      this.hasTraces = hasTraces;
      this.postings = postings;
    }

    private static void sortUnsigned(final long[] a) {
      for (int i = 0; i < a.length; i++) a[i] ^= Long.MIN_VALUE;
      Arrays.sort(a);
      for (int i = 0; i < a.length; i++) a[i] ^= Long.MIN_VALUE;
    }

    static TipBlock fromEvent(final BlockEvent ev) throws IOException {
      if (ev.txCount < 0 || ev.txCount > MAX_BLOCK_TXS) {
        throw new IOException("block " + ev.blockNum + " txCount out of 22-bit bounds");
      }
      final int n = ev.postings.size();
      final long[] raw = new long[n];
      for (int i = 0; i < n; i++) {
        final Posting p = ev.postings.get(i);
        if (p.txIdx() < 0 || p.txIdx() >= ev.txCount) {
          throw new IOException("posting txIdx out of bounds");
        }
        raw[i] = (Integer.toUnsignedLong(p.txIdx()) << 42) | (p.h42() & H42_MASK);
      }
      sortUnsigned(raw);
      int u = 0;
      for (int i = 0; i < n; i++) {
        if (i == 0 || raw[i] != raw[i - 1]) raw[u++] = raw[i];
      }
      final long[] dedup = (u == n) ? raw : Arrays.copyOf(raw, u);
      return new TipBlock(
          new BlockRef(
              ev.blockNum,
              Arrays.copyOf(ev.blockHash, 32),
              Arrays.copyOf(ev.parentHash, 32),
              Arrays.copyOf(ev.miner, 20),
              ev.timestamp),
          ev.txCount,
          ev.traced,
          dedup);
    }
  }

  // --- Immutable HIST0003 HistorySegment (64-bit MemorySegment mmap) ---

  private static final class HistorySegment implements AutoCloseable {
    final long id;
    final Path dirPath;
    final Path arenaPath;
    final Path fusePath;
    final Path blkPath;
    final long loBlock;
    final long hiBlock;
    final int flags;
    final byte[] hiHash;
    final int totalTxs;
    final boolean allTracedFlag;
    final Arena arena;
    final MemorySegment dirSeg;
    final MemorySegment arenaSeg;
    final MemorySegment blkSeg; // nullable
    final ShardedFuse8 fuse;
    final int[] txCum;
    final int[] buckets;
    final long tracedBitsOff;
    final long slotsOff;
    final long fuseSize;

    private HistorySegment(
        final long id,
        final Path dirPath,
        final Path arenaPath,
        final Path fusePath,
        final Path blkPath,
        final long loBlock,
        final long hiBlock,
        final int flags,
        final byte[] hiHash,
        final int totalTxs,
        final boolean allTracedFlag,
        final Arena arena,
        final MemorySegment dirSeg,
        final MemorySegment arenaSeg,
        final MemorySegment blkSeg,
        final ShardedFuse8 fuse,
        final int[] txCum,
        final int[] buckets,
        final long tracedBitsOff,
        final long slotsOff,
        final long fuseSize) {
      this.id = id;
      this.dirPath = dirPath;
      this.arenaPath = arenaPath;
      this.fusePath = fusePath;
      this.blkPath = blkPath;
      this.loBlock = loBlock;
      this.hiBlock = hiBlock;
      this.flags = flags;
      this.hiHash = hiHash;
      this.totalTxs = totalTxs;
      this.allTracedFlag = allTracedFlag;
      this.arena = arena;
      this.dirSeg = dirSeg;
      this.arenaSeg = arenaSeg;
      this.blkSeg = blkSeg;
      this.fuse = fuse;
      this.txCum = txCum;
      this.buckets = buckets;
      this.tracedBitsOff = tracedBitsOff;
      this.slotsOff = slotsOff;
      this.fuseSize = fuseSize;
    }

    private static MemorySegment mapRo(final Path p, final Arena arena) throws IOException {
      try (FileChannel ch = FileChannel.open(p, StandardOpenOption.READ)) {
        return ch.map(FileChannel.MapMode.READ_ONLY, 0L, ch.size(), arena);
      }
    }

    static HistorySegment open(
        final Path dir, final long id, final boolean requireBlk, final boolean verifyCrc)
        throws IOException {
      final String name = segName(id);
      final Path dirPath = dir.resolve(name + ".dir");
      final Path arenaPath = dir.resolve(name + ".arena");
      final Path fusePath = dir.resolve(name + ".fuse");
      final Path blkCandidate = dir.resolve(name + ".blk");
      if (verifyCrc) {
        verifyFileCrc(dirPath, name + ".dir");
        verifyFileCrc(arenaPath, name + ".arena");
      }
      final Arena arena = Arena.ofShared();
      try {
        final MemorySegment dirSeg = mapRo(dirPath, arena);
        final long dLen = dirSeg.byteSize();
        if (dLen < HIST_HDR_LEN + 8L) throw new IOException(name + ".dir: truncated");
        for (int i = 0; i < 8; i++) {
          if (dirSeg.get(BYTE_L, i) != HIST_MAGIC[i]) {
            throw new IOException(name + ".dir: bad HIST0003 magic");
          }
        }
        for (int i = 0; i < 4; i++) {
          if (dirSeg.get(BYTE_L, dLen - 4 + i) != FOOTER_MAGIC[i]) {
            throw new IOException(name + ".dir: missing HEND footer");
          }
        }
        final long loBlock = dirSeg.get(LE_LONG, 8L);
        final long hiBlock = dirSeg.get(LE_LONG, 16L);
        if (hiBlock < loBlock) throw new IOException(name + ".dir: bad block range");
        final int totalTxs = dirSeg.get(LE_INT, 24L);
        final int flags = dirSeg.get(LE_INT, 28L);
        if ((flags & ~HIST_KNOWN_FLAGS) != 0) {
          throw new IOException(name + ".dir: unknown HIST0003 flags " + flags);
        }
        final long totalKeys = dirSeg.get(LE_LONG, 32L);
        final long txCumOff = dirSeg.get(LE_LONG, 40L);
        final long bucketsOff = dirSeg.get(LE_LONG, 48L);
        final long slotsOff = dirSeg.get(LE_LONG, 56L);
        final byte[] hiHash = new byte[32];
        MemorySegment.copy(dirSeg, BYTE_L, 64L, hiHash, 0, 32);
        final long tracedBitsOff = dirSeg.get(LE_LONG, 96L);
        final long tracedBitsLen = dirSeg.get(LE_LONG, 104L);

        final long bodyEnd = dLen - 8L;
        final long nBlksL = hiBlock - loBlock + 1L;
        if (totalKeys < 0
            || totalKeys > Integer.MAX_VALUE
            || nBlksL <= 0
            || nBlksL > bodyEnd / 4L) {
          throw new IOException(name + ".dir: header bounds overflow");
        }
        final int nBlks = (int) nBlksL;
        if (txCumOff < HIST_HDR_LEN
            || txCumOff + (long) (nBlks + 1) * 4L > bodyEnd
            || tracedBitsLen < (nBlks + 7) / 8
            || tracedBitsOff + tracedBitsLen > bodyEnd
            || bucketsOff + (long) (NUM_BUCKETS + 1) * 8L > bodyEnd
            || slotsOff + totalKeys * 8L > bodyEnd) {
          throw new IOException(name + ".dir: truncated section bounds");
        }

        final MemorySegment arenaSeg = mapRo(arenaPath, arena);
        final long aLen = arenaSeg.byteSize();
        if (aLen < 8L) throw new IOException(name + ".arena: truncated");
        for (int i = 0; i < 4; i++) {
          if (arenaSeg.get(BYTE_L, aLen - 4 + i) != FOOTER_MAGIC[i]) {
            throw new IOException(name + ".arena: missing HEND footer");
          }
        }

        final byte[] fuseRaw = Files.readAllBytes(fusePath);
        verifyFooterCrc(fuseRaw, name + ".fuse");
        final ShardedFuse8 fuse = ShardedFuse8.parse(fuseRaw, fuseRaw.length - 8);

        MemorySegment blkSeg = null;
        Path blkPath = null;
        if (Files.exists(blkCandidate)) {
          if (verifyCrc) verifyFileCrc(blkCandidate, name + ".blk");
          final MemorySegment bm = mapRo(blkCandidate, arena);
          final long bLen = bm.byteSize();
          if (bLen < BLK_HDR_LEN + (long) nBlks * BREF_REC_LEN + 8L) {
            throw new IOException(name + ".blk: truncated");
          }
          for (int i = 0; i < 8; i++) {
            if (bm.get(BYTE_L, i) != BLK_MAGIC[i]) {
              throw new IOException(name + ".blk: bad MIPB0001 magic");
            }
          }
          for (int i = 0; i < 4; i++) {
            if (bm.get(BYTE_L, bLen - 4 + i) != FOOTER_MAGIC[i]) {
              throw new IOException(name + ".blk: missing HEND footer");
            }
          }
          if (bm.get(LE_LONG, 8L) != loBlock || bm.get(LE_LONG, 16L) != hiBlock) {
            throw new IOException(name + ".blk: bounds mismatch");
          }
          blkSeg = bm;
          blkPath = blkCandidate;
        } else if (requireBlk || (flags & HIST_FLAG_HAS_BLK) != 0) {
          throw new IOException(name + ".blk missing");
        }

        boolean allTraced = true;
        for (int i = 0; i < nBlks; i++) {
          if ((dirSeg.get(BYTE_L, tracedBitsOff + (i >>> 3)) & (1 << (i & 7))) == 0) {
            allTraced = false;
            break;
          }
        }
        final int[] txCum = new int[nBlks + 1];
        int prevTx = 0;
        for (int i = 0; i <= nBlks; i++) {
          final int v = dirSeg.get(LE_INT, txCumOff + (long) i * 4L);
          if ((i == 0 && v != 0) || (i > 0 && Integer.compareUnsigned(v, prevTx) < 0)) {
            throw new IOException(name + ".dir: non-monotonic tx_cum");
          }
          prevTx = v;
          txCum[i] = v;
        }
        if (prevTx != totalTxs) throw new IOException(name + ".dir: tx_cum tail mismatch");

        final int[] buckets = new int[NUM_BUCKETS + 1];
        long prevB = 0;
        for (int i = 0; i <= NUM_BUCKETS; i++) {
          final long v = dirSeg.get(LE_LONG, bucketsOff + (long) i * 8L);
          if ((i == 0 && v != 0) || v > totalKeys || (i > 0 && v < prevB)) {
            throw new IOException(name + ".dir: corrupt bucket offsets");
          }
          prevB = v;
          buckets[i] = (int) v;
        }
        if (prevB != totalKeys) throw new IOException(name + ".dir: buckets tail mismatch");

        return new HistorySegment(
            id,
            dirPath,
            arenaPath,
            fusePath,
            blkPath,
            loBlock,
            hiBlock,
            flags,
            hiHash,
            totalTxs,
            allTraced,
            arena,
            dirSeg,
            arenaSeg,
            blkSeg,
            fuse,
            txCum,
            buckets,
            tracedBitsOff,
            slotsOff,
            fuseRaw.length);
      } catch (IOException | RuntimeException e) {
        arena.close();
        throw e;
      }
    }

    @Override
    public void close() {
      if (arena.scope().isAlive()) arena.close();
    }

    int numBlocks() {
      return (int) (hiBlock - loBlock) + 1;
    }

    long totalBytes() {
      return dirSeg.byteSize()
          + arenaSeg.byteSize()
          + fuseSize
          + (blkSeg != null ? blkSeg.byteSize() : 0L);
    }

    void verifyIntegrity() throws IOException {
      verifyFileCrc(dirPath, dirPath.toString());
      verifyFileCrc(arenaPath, arenaPath.toString());
      verifyFooterCrc(Files.readAllBytes(fusePath), fusePath.toString());
      if (blkPath != null) verifyFileCrc(blkPath, blkPath.toString());
    }

    boolean isBlockTraced(final long blk) {
      if (blk < loBlock || blk > hiBlock) return false;
      if (allTracedFlag) return true;
      final int i = (int) (blk - loBlock);
      return (dirSeg.get(BYTE_L, tracedBitsOff + (i >>> 3)) & (1 << (i & 7))) != 0;
    }

    boolean allTracedIn(final long lo, final long hi) {
      final long a = Math.max(lo, loBlock);
      final long b = Math.min(hi, hiBlock);
      if (a > b || allTracedFlag) return true;
      int i = (int) (a - loBlock);
      final int end = (int) (b - loBlock) + 1;
      while (i < end && (i & 7) != 0) {
        if ((dirSeg.get(BYTE_L, tracedBitsOff + (i >>> 3)) & (1 << (i & 7))) == 0) return false;
        i++;
      }
      if (i >= end) return true;
      int byteI = i >>> 3;
      final int fullBytes = end >>> 3;
      while (byteI + 8 <= fullBytes) {
        if (dirSeg.get(LE_LONG, tracedBitsOff + byteI) != -1L) return false;
        byteI += 8;
      }
      while (byteI < fullBytes) {
        if (dirSeg.get(BYTE_L, tracedBitsOff + byteI) != (byte) 0xff) return false;
        byteI++;
      }
      for (i = byteI << 3; i < end; i++) {
        if ((dirSeg.get(BYTE_L, tracedBitsOff + (i >>> 3)) & (1 << (i & 7))) == 0) return false;
      }
      return true;
    }

    BlockRef blockRefAt(final long blk) {
      if (blk < loBlock || blk > hiBlock || blkSeg == null) return null;
      final long off = BLK_HDR_LEN + (blk - loBlock) * BREF_REC_LEN;
      final byte[] h = new byte[32];
      final byte[] ph = new byte[32];
      final byte[] m = new byte[20];
      MemorySegment.copy(blkSeg, BYTE_L, off, h, 0, 32);
      MemorySegment.copy(blkSeg, BYTE_L, off + 32L, ph, 0, 32);
      MemorySegment.copy(blkSeg, BYTE_L, off + 64L, m, 0, 20);
      final long ts = blkSeg.get(LE_LONG, off + 84L);
      return new BlockRef(blk, h, ph, m, ts);
    }

    long readSlot(final int idx) {
      return dirSeg.get(LE_LONG, slotsOff + (long) idx * 8L);
    }

    HistSlice lookupHash(final long h42) {
      final long h = h42 & H42_MASK;
      if (!fuse.mayContainHash(h)) return HistSlice.EMPTY;
      final int b = bucketOf(h);
      final long wantSuf = h >>> 18;
      int l = buckets[b];
      int r = buckets[b + 1];
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        final long sl = readSlot(m);
        final long suf = sl >>> 40;
        if (suf < wantSuf) l = m + 1;
        else if (suf > wantSuf) r = m;
        else return HistSlice.decodeVal40(arenaSeg, sl & VAL40_MASK);
      }
      return HistSlice.EMPTY;
    }

    static final class BlockBatchState {
      final List<BlockTx> out;
      final int maxBlocks;
      int seenBlocks;
      boolean hasLast;
      long lastBlock;
      boolean stopped;

      BlockBatchState(final List<BlockTx> out, final int maxBlocks) {
        this.out = out;
        this.maxBlocks = maxBlocks;
      }

      boolean push(final BlockTx bt) {
        if (hasLast) {
          if (bt.blockNum() != lastBlock) {
            if (maxBlocks > 0 && seenBlocks >= maxBlocks) {
              stopped = true;
              return false;
            }
            lastBlock = bt.blockNum();
            seenBlocks++;
          }
        } else {
          hasLast = true;
          lastBlock = bt.blockNum();
          seenBlocks = 1;
        }
        out.add(bt);
        return true;
      }
    }

    void queryClauseTxsBatch(
        final List<long[]> clauses,
        final long loBlk,
        final long hiBlk,
        final boolean desc,
        final BlockBatchState batch) {
      final long aBlk = Math.max(loBlk, loBlock);
      final long bBlk = Math.min(hiBlk, hiBlock);
      if (aBlk > bBlk || clauses.isEmpty() || batch.stopped) return;
      final int loTx = txCum[(int) (aBlk - loBlock)];
      final int hiExcl = txCum[(int) (bBlk - loBlock) + 1];
      if (Integer.compareUnsigned(hiExcl, loTx) <= 0) return;
      final int hiTx = hiExcl - 1;

      final List<List<HistSlice>> raw = new ArrayList<>(clauses.size());
      for (final long[] cl : clauses) {
        final List<HistSlice> scl = new ArrayList<>(cl.length);
        for (final long h : cl) {
          final HistSlice sl = lookupHash(h);
          if (!sl.isEmpty()) scl.add(sl);
        }
        if (scl.isEmpty()) return;
        raw.add(scl);
      }

      final int nBlks = numBlocks();
      int curBlk = -1;
      int blkLo = 0;
      int blkHi = 0;
      final boolean singleKey = raw.size() == 1 && raw.get(0).size() == 1;
      final HistIter direct = singleKey ? new HistIter(raw.get(0).get(0), loTx, hiTx, desc) : null;
      final AndCursor cursor;
      if (singleKey) {
        cursor = null;
      } else if (raw.size() == 1) {
        final List<SeekCursor> its = new ArrayList<>(raw.get(0).size());
        for (final HistSlice sl : raw.get(0)) {
          final HistIter it = new HistIter(sl, loTx, hiTx, desc);
          if (it.curr() >= 0L) its.add(it);
        }
        if (its.isEmpty()) return;
        cursor = new AndCursor(List.of(new OrCursor(its, desc)), false);
      } else {
        int lo = loTx;
        int hi = hiTx;
        final List<List<HistSlice>> nonempty = new ArrayList<>(raw.size());
        for (final List<HistSlice> cl : raw) {
          int clLo = -1; // unsigned MAX
          int clHi = 0;
          final List<HistSlice> kept = new ArrayList<>(cl.size());
          for (final HistSlice sl : cl) {
            final long bp = sl.boundsPacked();
            if (bp == -1L) continue;
            final int a = (int) (bp >>> 32);
            final int b = (int) bp;
            if (Integer.compareUnsigned(b, lo) >= 0 && Integer.compareUnsigned(a, hi) <= 0) {
              if (Integer.compareUnsigned(a, clLo) < 0) clLo = a;
              if (Integer.compareUnsigned(b, clHi) > 0) clHi = b;
              kept.add(sl);
            }
          }
          if (kept.isEmpty()) return;
          if (Integer.compareUnsigned(clLo, lo) > 0) lo = clLo;
          if (Integer.compareUnsigned(clHi, hi) < 0) hi = clHi;
          if (Integer.compareUnsigned(lo, hi) > 0) return;
          nonempty.add(kept);
        }
        record Scored(long est, List<HistSlice> sls) {}
        final List<Scored> scored = new ArrayList<>(nonempty.size());
        for (final List<HistSlice> cl : nonempty) {
          long est = 0;
          final List<HistSlice> kept = new ArrayList<>(cl.size());
          for (final HistSlice sl : cl) {
            final long bp = sl.boundsPacked();
            if (bp == -1L) continue;
            final int a = (int) (bp >>> 32);
            final int b = (int) bp;
            if (Integer.compareUnsigned(b, lo) >= 0 && Integer.compareUnsigned(a, hi) <= 0) {
              est += sl.estCountInRange(lo, hi);
              kept.add(sl);
            }
          }
          if (kept.isEmpty() || est == 0L) return;
          scored.add(new Scored(est, kept));
        }
        scored.sort(Comparator.comparingLong(Scored::est));
        final List<OrCursor> ors = new ArrayList<>(scored.size());
        for (final Scored sc : scored) {
          final List<SeekCursor> its = new ArrayList<>(sc.sls().size());
          for (final HistSlice sl : sc.sls()) {
            final HistIter it = new HistIter(sl, lo, hi, desc);
            if (it.curr() >= 0L) its.add(it);
          }
          if (its.isEmpty()) return;
          ors.add(new OrCursor(its, desc));
        }
        cursor = new AndCursor(ors, true);
      }

      long txLong = singleKey ? direct.curr() : cursor.next();
      while (txLong >= 0L) {
        final int tx = (int) txLong;
        if (curBlk >= 0) {
          if (Integer.compareUnsigned(tx, blkLo) >= 0 && Integer.compareUnsigned(tx, blkHi) < 0) {
            if (!batch.push(new BlockTx(loBlock + curBlk, tx - blkLo))) return;
            txLong = singleKey ? direct.advance() : cursor.next();
            continue;
          }
          if (!desc) {
            final int nxt = curBlk + 1;
            if (nxt < nBlks
                && Integer.compareUnsigned(tx, blkHi) >= 0
                && Integer.compareUnsigned(tx, txCum[nxt + 1]) < 0) {
              curBlk = nxt;
              blkLo = blkHi;
              blkHi = txCum[nxt + 1];
              if (!batch.push(new BlockTx(loBlock + nxt, tx - blkLo))) return;
              txLong = singleKey ? direct.advance() : cursor.next();
              continue;
            }
          } else if (curBlk > 0) {
            final int prv = curBlk - 1;
            if (Integer.compareUnsigned(tx, blkLo) < 0
                && Integer.compareUnsigned(tx, txCum[prv]) >= 0) {
              curBlk = prv;
              blkHi = blkLo;
              blkLo = txCum[prv];
              if (!batch.push(new BlockTx(loBlock + prv, tx - blkLo))) return;
              txLong = singleKey ? direct.advance() : cursor.next();
              continue;
            }
          }
        }
        int l = 0;
        int r = nBlks;
        if (curBlk >= 0) {
          if (!desc && Integer.compareUnsigned(tx, blkHi) >= 0) l = curBlk + 1;
          else if (desc && Integer.compareUnsigned(tx, blkLo) < 0) r = curBlk;
        }
        while (l < r) {
          final int mid = l + ((r - l) >>> 1);
          if (Integer.compareUnsigned(txCum[mid + 1], tx) <= 0) l = mid + 1;
          else r = mid;
        }
        if (l < nBlks) {
          curBlk = l;
          blkLo = txCum[l];
          blkHi = txCum[l + 1];
          if (!batch.push(new BlockTx(loBlock + l, tx - blkLo))) return;
        }
        txLong = singleKey ? direct.advance() : cursor.next();
      }
    }

    static void removeFiles(final Path dir, final long id) {
      final String name = segName(id);
      for (final String ext :
          new String[] {
            ".dir", ".arena", ".fuse", ".blk", ".dir.tmp", ".arena.tmp", ".fuse.tmp", ".blk.tmp"
          }) {
        deleteQuietly(dir.resolve(name + ext));
      }
    }
  }

  // --- Shared SegWriters for Build & Zero-Decompression Streaming Merge ---

  private static final class SegWriters {
    final Path dir;
    final long id;
    final CrcWriter aw;
    final DirWriter dw;
    final CrcWriter fw;
    final CrcWriter bw; // nullable
    final long[] buckets = new long[NUM_BUCKETS + 1];
    long arenaOff = 0L;
    final IntBuf tmpVals = new IntBuf(256);
    final ByteBuf tmpHdrs = new ByteBuf(1024);
    final ByteBuf tmpPay = new ByteBuf(4096);

    SegWriters(
        final Path dir,
        final long id,
        final long lo,
        final long hi,
        final int txCumLen,
        final int tracedBitsLen,
        final boolean writeBlk)
        throws IOException {
      Files.createDirectories(dir);
      this.dir = dir;
      this.id = id;
      final String name = segName(id);
      CrcWriter aw0 = null;
      DirWriter dw0 = null;
      CrcWriter fw0 = null;
      CrcWriter bw0 = null;
      try {
        aw0 = new CrcWriter(dir.resolve(name + ".arena.tmp"), 1 << 20);
        dw0 = new DirWriter(dir.resolve(name + ".dir.tmp"), txCumLen, tracedBitsLen);
        fw0 = new CrcWriter(dir.resolve(name + ".fuse.tmp"), 256 * 1024);
        final byte[] fhdr = new byte[16];
        System.arraycopy(FUSE_MAGIC, 0, fhdr, 0, 8);
        putI32(fhdr, 8, NUM_SHARDS);
        fw0.write(fhdr, 0, 16);
        if (writeBlk) {
          bw0 = new CrcWriter(dir.resolve(name + ".blk.tmp"), 256 * 1024);
          final byte[] bhdr = new byte[BLK_HDR_LEN];
          System.arraycopy(BLK_MAGIC, 0, bhdr, 0, 8);
          putI64(bhdr, 8, lo);
          putI64(bhdr, 16, hi);
          putI64(bhdr, 24, id);
          bw0.write(bhdr, 0, BLK_HDR_LEN);
        }
      } catch (IOException e) {
        if (aw0 != null) aw0.closeAbort();
        if (dw0 != null) dw0.closeAbort();
        if (fw0 != null) fw0.closeAbort();
        if (bw0 != null) bw0.closeAbort();
        HistorySegment.removeFiles(dir, id);
        throw e;
      }
      this.aw = aw0;
      this.dw = dw0;
      this.fw = fw0;
      this.bw = bw0;
    }

    void abort() {
      aw.closeAbort();
      dw.closeAbort();
      fw.closeAbort();
      if (bw != null) bw.closeAbort();
      HistorySegment.removeFiles(dir, id);
    }

    private long checkArenaOff() throws IOException {
      if (arenaOff > OFF39_MASK) throw new IOException("HIST0003: arena offset exceeds 39-bit cap");
      return arenaOff;
    }

    private void pushArenaSlot(final long h42, final long off) throws IOException {
      dw.pushSlot(((h42 >>> 18) << 40) | ARENA_BIT | (off & OFF39_MASK));
    }

    private void writeArenaFlat(final long h42, final int cnt, final byte[] pay, final int payLen)
        throws IOException {
      final long off = checkArenaOff();
      aw.writeI32((payLen << 16) | cnt);
      aw.write(pay, 0, payLen);
      arenaOff += 4L + payLen;
      pushArenaSlot(h42, off);
    }

    private void writeArenaFlatSeg(
        final long h42, final int cnt, final MemorySegment seg, final long payOff, final int payLen)
        throws IOException {
      final long off = checkArenaOff();
      aw.writeI32((payLen << 16) | cnt);
      aw.writeSegment(seg, payOff, payLen);
      arenaOff += 4L + payLen;
      pushArenaSlot(h42, off);
    }

    private void writeArenaChunked(
        final long h42,
        final int totalCount,
        final int lastTx,
        final int nChunks,
        final byte[] hdrs,
        final int hdrsLen,
        final MemorySegment prefixSeg,
        final long prefixOff,
        final long prefixLen,
        final byte[] tail,
        final int tailLen)
        throws IOException {
      final long off = checkArenaOff();
      aw.writeI32(totalCount | CHUNKED_BIT);
      aw.writeI32(lastTx);
      aw.writeI32(nChunks);
      aw.write(hdrs, 0, hdrsLen);
      if (prefixLen > 0) aw.writeSegment(prefixSeg, prefixOff, prefixLen);
      if (tailLen > 0) aw.write(tail, 0, tailLen);
      arenaOff += 12L + hdrsLen + prefixLen + tailLen;
      pushArenaSlot(h42, off);
    }

    void writeEntry(final long h42, final int[] vals, final int n) throws IOException {
      if (n == 0) return;
      final long hsuf = h42 >>> 18;
      if (n == 1) {
        dw.pushSlot((hsuf << 40) | Integer.toUnsignedLong(vals[0]));
        return;
      }
      if (n == 2) {
        final long d = Integer.toUnsignedLong(vals[1] - vals[0]);
        if (d > 0 && d <= 127) {
          dw.pushSlot((hsuf << 40) | (d << 32) | Integer.toUnsignedLong(vals[0]));
          return;
        }
      }
      if (n <= SUBBLOCK_LEN) {
        tmpPay.clear();
        tmpPay.putVarint(vals[0]);
        for (int j = 1; j < n; j++) tmpPay.putVarint(vals[j] - vals[j - 1]);
        writeArenaFlat(h42, n, tmpPay.a, tmpPay.len);
        return;
      }
      tmpHdrs.clear();
      tmpPay.clear();
      int nChunks = 0;
      for (int pos = 0; pos < n; pos += SUBBLOCK_LEN) {
        encodeChunkInto(vals, pos, Math.min(pos + SUBBLOCK_LEN, n), 0, tmpHdrs, tmpPay);
        nChunks++;
      }
      writeArenaChunked(
          h42, n, vals[n - 1], nChunks, tmpHdrs.a, tmpHdrs.len, null, 0L, 0L, tmpPay.a, tmpPay.len);
    }

    private static int shiftTx(final int v, final int base) throws IOException {
      final long s = Integer.toUnsignedLong(v) + Integer.toUnsignedLong(base);
      if (s > 0xffffffffL) throw new IOException("HIST0003: shifted txNum overflow");
      return (int) s;
    }

    void copySliceShifted(final long h42, final HistSlice sl, final int baseTx) throws IOException {
      final long hsuf = h42 >>> 18;
      switch (sl.kind) {
        case SLICE_EMPTY -> {}
        case SLICE_INLINE1 ->
            dw.pushSlot((hsuf << 40) | Integer.toUnsignedLong(shiftTx(sl.tx0, baseTx)));
        case SLICE_INLINE2 -> {
          final long d = Integer.toUnsignedLong(sl.tx1 - sl.tx0);
          dw.pushSlot((hsuf << 40) | (d << 32) | Integer.toUnsignedLong(shiftTx(sl.tx0, baseTx)));
        }
        case SLICE_FLAT -> {
          if (baseTx == 0) {
            writeArenaFlatSeg(h42, sl.totalCount, sl.arena, sl.payOff, (int) sl.payLen);
            return;
          }
          final long r0 = getVarint(sl.arena, sl.payOff, sl.payOff + sl.payLen);
          final int first = (int) r0;
          final long consumed = r0 >>> 32;
          tmpPay.clear();
          tmpPay.putVarint(shiftTx(first, baseTx));
          final int rest = (int) (sl.payLen - consumed);
          if (rest > 0) tmpPay.putSegment(sl.arena, sl.payOff + consumed, rest);
          writeArenaFlat(h42, sl.totalCount, tmpPay.a, tmpPay.len);
        }
        case SLICE_CHUNKED -> {
          if (baseTx == 0) {
            final int hBytes = sl.nChunks * 16;
            tmpHdrs.clear();
            tmpHdrs.putSegment(sl.arena, sl.hdrsOff, hBytes);
            writeArenaChunked(
                h42,
                sl.totalCount,
                sl.lastTx,
                sl.nChunks,
                tmpHdrs.a,
                hBytes,
                sl.arena,
                sl.payOff,
                sl.payLen,
                null,
                0);
            return;
          }
          tmpHdrs.clear();
          for (int ci = 0; ci < sl.nChunks; ci++) {
            tmpHdrs.putChunkHdr(
                chCount(sl.arena, sl.hdrsOff, ci),
                shiftTx(chFirst(sl.arena, sl.hdrsOff, ci), baseTx),
                shiftTx(chLast(sl.arena, sl.hdrsOff, ci), baseTx),
                chEndOff(sl.arena, sl.hdrsOff, ci));
          }
          writeArenaChunked(
              h42,
              sl.totalCount,
              shiftTx(sl.lastTx, baseTx),
              sl.nChunks,
              tmpHdrs.a,
              tmpHdrs.len,
              sl.arena,
              sl.payOff,
              sl.payLen,
              null,
              0);
        }
      }
    }

    void appendSliceZeroCopy(
        final long h42, final HistSlice old, final int[] addVals, final int addLen)
        throws IOException {
      if (addLen == 0) {
        copySliceShifted(h42, old, 0);
        return;
      }
      switch (old.kind) {
        case SLICE_EMPTY -> writeEntry(h42, addVals, addLen);
        case SLICE_INLINE1, SLICE_INLINE2 -> {
          tmpVals.clear();
          tmpVals.add(old.tx0);
          if (old.kind == SLICE_INLINE2) tmpVals.add(old.tx1);
          for (int i = 0; i < addLen; i++) tmpVals.add(addVals[i]);
          writeEntry(h42, tmpVals.a, tmpVals.len);
        }
        case SLICE_FLAT -> {
          final int tot = old.totalCount + addLen;
          if (tot <= SUBBLOCK_LEN) {
            int prev = (int) flatFirstLast(old.totalCount, old.arena, old.payOff, old.payLen);
            tmpPay.clear();
            tmpPay.putSegment(old.arena, old.payOff, (int) old.payLen);
            for (int i = 0; i < addLen; i++) {
              final int t = addVals[i];
              if (Integer.compareUnsigned(t, prev) < 0) {
                throw new IOException("HIST0003: non-monotonic flat postings during merge");
              }
              tmpPay.putVarint(t - prev);
              prev = t;
            }
            writeArenaFlat(h42, tot, tmpPay.a, tmpPay.len);
          } else {
            final int[] flatArr = new int[SUBBLOCK_LEN];
            decodeDvArray(old.totalCount, old.arena, old.payOff, old.payLen, flatArr);
            tmpVals.clear();
            for (int i = 0; i < old.totalCount; i++) tmpVals.add(flatArr[i]);
            for (int i = 0; i < addLen; i++) tmpVals.add(addVals[i]);
            writeEntry(h42, tmpVals.a, tmpVals.len);
          }
        }
        case SLICE_CHUNKED -> {
          if (old.nChunks == 0) throw new IOException("HIST0003: zero-chunk entry during merge");
          final int lastIdx = old.nChunks - 1;
          final int lastCnt = chCount(old.arena, old.hdrsOff, lastIdx) & CHUNK_CNT_MASK;
          final int fullChunks;
          final int[] tailArr;
          final int tailLen;
          if (lastCnt == SUBBLOCK_LEN) {
            fullChunks = old.nChunks;
            tailArr = addVals;
            tailLen = addLen;
          } else {
            final int[] arr = new int[SUBBLOCK_LEN];
            final int nDec = decodeChunkArray(old.arena, old.hdrsOff, old.payOff, lastIdx, arr);
            tmpVals.clear();
            for (int i = 0; i < nDec; i++) tmpVals.add(arr[i]);
            for (int i = 0; i < addLen; i++) tmpVals.add(addVals[i]);
            fullChunks = lastIdx;
            tailArr = tmpVals.a;
            tailLen = tmpVals.len;
          }
          final int prefixPayEnd =
              fullChunks > 0 ? chEndOff(old.arena, old.hdrsOff, fullChunks - 1) : 0;
          tmpHdrs.clear();
          if (fullChunks > 0) tmpHdrs.putSegment(old.arena, old.hdrsOff, fullChunks * 16);
          tmpPay.clear();
          int nNew = 0;
          for (int pos = 0; pos < tailLen; pos += SUBBLOCK_LEN) {
            encodeChunkInto(
                tailArr, pos, Math.min(pos + SUBBLOCK_LEN, tailLen), prefixPayEnd, tmpHdrs, tmpPay);
            nNew++;
          }
          final long totL = Integer.toUnsignedLong(old.totalCount) + addLen;
          if (totL > 0x7fffffffL) throw new IOException("HIST0003: count overflow");
          writeArenaChunked(
              h42,
              (int) totL,
              addVals[addLen - 1],
              fullChunks + nNew,
              tmpHdrs.a,
              tmpHdrs.len,
              old.arena,
              old.payOff,
              Integer.toUnsignedLong(prefixPayEnd),
              tmpPay.a,
              tmpPay.len);
        }
      }
    }

    HistorySegment commit(
        final long loBlock,
        final long hiBlock,
        final int flags,
        final byte[] hiHash,
        final int[] txCum,
        final byte[] tracedBits)
        throws IOException {
      buckets[NUM_BUCKETS] = dw.slotCount;
      try {
        checkFailPoint("seg.write");
        aw.finish();
        dw.finish(loBlock, hiBlock, flags, hiHash, txCum, tracedBits, buckets);
        fw.finish();
        final boolean hasBlk = bw != null;
        if (hasBlk) bw.finish();
        final String name = segName(id);
        final String[] exts =
            hasBlk
                ? new String[] {".arena", ".fuse", ".dir", ".blk"}
                : new String[] {".arena", ".fuse", ".dir"};
        for (final String ext : exts) {
          Files.move(
              dir.resolve(name + ext + ".tmp"),
              dir.resolve(name + ext),
              StandardCopyOption.REPLACE_EXISTING,
              StandardCopyOption.ATOMIC_MOVE);
        }
        syncDir(dir);
        return HistorySegment.open(dir, id, hasBlk, false);
      } catch (IOException e) {
        abort();
        throw e;
      }
    }
  }

  private static void decodeSliceShiftedInto(
      final HistSlice sl, final int baseTx, final IntBuf out) {
    switch (sl.kind) {
      case SLICE_INLINE1 -> out.add(sl.tx0 + baseTx);
      case SLICE_INLINE2 -> {
        out.add(sl.tx0 + baseTx);
        out.add(sl.tx1 + baseTx);
      }
      case SLICE_FLAT -> {
        final int[] tmp = new int[SUBBLOCK_LEN];
        decodeDvArray(sl.totalCount, sl.arena, sl.payOff, sl.payLen, tmp);
        for (int i = 0; i < sl.totalCount; i++) out.add(tmp[i] + baseTx);
      }
      case SLICE_CHUNKED -> {
        final int[] tmp = new int[SUBBLOCK_LEN];
        for (int ci = 0; ci < sl.nChunks; ci++) {
          final int cnt = decodeChunkArray(sl.arena, sl.hdrsOff, sl.payOff, ci, tmp);
          for (int i = 0; i < cnt; i++) out.add(tmp[i] + baseTx);
        }
      }
    }
  }

  private static HistorySegment buildSegmentFromBlocks(
      final Path dir, final long id, final List<TipBlock> blocks, final boolean writeBlk)
      throws IOException {
    final int flags = writeBlk ? HIST_FLAG_HAS_BLK : 0;
    return buildSegmentFromBlocksWithFlags(
        dir,
        id,
        blocks,
        writeBlk,
        flags,
        blocks.isEmpty() ? new byte[32] : blocks.get(blocks.size() - 1).ref.hash());
  }

  static void buildCdnSnapshotForTest(
      final Path dir, final long id, final List<BlockEvent> events, final int extraFlags)
      throws IOException {
    final List<TipBlock> blocks = new ArrayList<>(events.size());
    for (final BlockEvent ev : events) {
      final long[] posts = new long[ev.postings.size()];
      for (int i = 0; i < ev.postings.size(); i++) {
        final Posting p = ev.postings.get(i);
        posts[i] = (((long) p.txIdx) << 42) | (p.h42 & H42_MASK);
      }
      TipBlock.sortUnsigned(posts);
      final BlockRef br =
          new BlockRef(ev.blockNum, ev.blockHash, ev.parentHash, ev.miner, ev.timestamp);
      blocks.add(new TipBlock(br, ev.txCount, ev.traced, posts));
    }
    try (HistorySegment ignored =
        buildSegmentFromBlocksWithFlags(dir, id, blocks, false, extraFlags, new byte[32])) {
      Files.write(dir.resolve("MANIFEST"), new Manifest(id + 1L, 0L, new long[] {id}).encode());
    }
  }

  private static HistorySegment buildSegmentFromBlocksWithFlags(
      final Path dir,
      final long id,
      final List<TipBlock> blocks,
      final boolean writeBlk,
      final int extraFlags,
      final byte[] hiHash)
      throws IOException {
    if (blocks.isEmpty()) throw new IOException("cannot build empty segment");
    final int n = blocks.size();
    final long lo = blocks.get(0).ref.number();
    final long hi = blocks.get(n - 1).ref.number();
    if (hi - lo + 1L != n) throw new IOException("non-contiguous blocks in segment build");
    final int[] txCum = new int[n + 1];
    final byte[] tracedBits = new byte[(n + 7) / 8];
    long totalTxs = 0;

    // Group postings by outer shard (h42 & 0xff) -> packed ((h42 >> 8) << 32) | tx? h42 is 42 bits
    // -> store pair arrays.
    final LongBuf[] shardH = new LongBuf[NUM_SHARDS];
    final IntBuf[] shardTx = new IntBuf[NUM_SHARDS];
    for (int i = 0; i < NUM_SHARDS; i++) {
      shardH[i] = new LongBuf(16);
      shardTx[i] = new IntBuf(16);
    }
    for (int i = 0; i < n; i++) {
      final TipBlock blk = blocks.get(i);
      final int base = (int) totalTxs;
      totalTxs += blk.txCount;
      if (totalTxs > 0xffffffffL) throw new IOException("segment total_txs exceeds uint32");
      txCum[i + 1] = (int) totalTxs;
      if (blk.hasTraces) tracedBits[i >>> 3] |= (byte) (1 << (i & 7));
      for (final long p : blk.postings) {
        final long h42 = p & H42_MASK;
        final int tx = base + (int) (p >>> 42);
        final int outer = (int) (h42 & 0xffL);
        shardH[outer].add(h42);
        shardTx[outer].add(tx);
      }
    }

    final int flags =
        writeBlk ? (extraFlags | HIST_FLAG_HAS_BLK) : (extraFlags & ~HIST_FLAG_HAS_BLK);
    final SegWriters w = new SegWriters(dir, id, lo, hi, txCum.length, tracedBits.length, writeBlk);
    try {
      if (writeBlk) {
        final byte[] rec = new byte[BREF_REC_LEN];
        for (final TipBlock blk : blocks) {
          System.arraycopy(blk.ref.hash(), 0, rec, 0, 32);
          System.arraycopy(blk.ref.parentHash(), 0, rec, 32, 32);
          System.arraycopy(blk.ref.miner(), 0, rec, 64, 20);
          putI64(rec, 84, blk.ref.timestamp());
          w.bw.write(rec, 0, BREF_REC_LEN);
        }
      }

      // Per outer shard: sort by (inner_bucket, h42, tx) and write Fuse8 + directory slots.
      final LongBuf shardKeys = new LongBuf(256);
      final IntBuf vals = new IntBuf(256);
      for (int outer = 0; outer < NUM_SHARDS; outer++) {
        final int cnt = shardH[outer].len;
        final long[] hs = shardH[outer].a;
        final int[] txs = shardTx[outer].a;
        shardH[outer] = null;
        shardTx[outer] = null;

        // Sort by ((inner << 24) | hsuf) then unsigned tx — pack indices and sort.
        final Integer[] order = new Integer[cnt];
        for (int i = 0; i < cnt; i++) order[i] = i;
        Arrays.sort(
            order,
            (a, b) -> {
              final long ha = hs[a];
              final long hb = hs[b];
              final int ia = (int) ((ha >>> 8) & 0x3ffL);
              final int ib = (int) ((hb >>> 8) & 0x3ffL);
              if (ia != ib) return Integer.compare(ia, ib);
              if (ha != hb) return Long.compare(ha, hb);
              return Integer.compareUnsigned(txs[a], txs[b]);
            });

        shardKeys.clear();
        int curInner = 0;
        for (int pos = 0; pos < cnt; ) {
          final long h42 = hs[order[pos]];
          final int ib = (int) ((h42 >>> 8) & 0x3ffL);
          while (curInner <= ib) {
            w.buckets[(outer << 10) | curInner] = w.dw.slotCount;
            curInner++;
          }
          shardKeys.add(h42);
          vals.clear();
          int prevTx = 0;
          boolean hasPrev = false;
          while (pos < cnt && hs[order[pos]] == h42) {
            final int tx = txs[order[pos]];
            if (!hasPrev || tx != prevTx) {
              vals.add(tx);
              prevTx = tx;
              hasPrev = true;
            }
            pos++;
          }
          w.writeEntry(h42, vals.a, vals.len);
        }
        while (curInner < INNER_BUCKETS) {
          w.buckets[(outer << 10) | curInner] = w.dw.slotCount;
          curInner++;
        }
        Fuse8Shard.build(shardKeys.a, shardKeys.len, (long) outer + 1L).writeTo(w.fw);
      }
      return w.commit(lo, hi, flags, hiHash, txCum, tracedBits);
    } catch (IOException | RuntimeException e) {
      w.abort();
      throw e;
    }
  }

  private static HistorySegment mergeSegments(
      final Path dir, final long id, final List<HistorySegment> segs) throws IOException {
    if (segs.isEmpty()) throw new IOException("cannot merge empty segment list");
    final int k = segs.size();
    final long lo = segs.get(0).loBlock;
    final long hi = segs.get(k - 1).hiBlock;
    final int segFlags = segs.get(0).flags;
    for (int j = 1; j < k; j++) {
      if (segs.get(j).flags != segFlags)
        throw new IOException("merge: mismatched capability flags");
    }
    final byte[] hiHash = segs.get(k - 1).hiHash;
    final int nBlks = (int) (hi - lo) + 1;
    boolean writeBlk = true;
    for (final HistorySegment s : segs) {
      if (s.blkSeg == null) {
        writeBlk = false;
        break;
      }
    }
    final int outFlags =
        writeBlk ? (segFlags | HIST_FLAG_HAS_BLK) : (segFlags & ~HIST_FLAG_HAS_BLK);
    final int[] txCum = new int[nBlks + 1];
    final byte[] tracedBits = new byte[(nBlks + 7) / 8];
    final int[] segBases = new int[k];
    long txBase = 0L;
    int blkOff = 0;
    long expectLo = lo;
    for (int j = 0; j < k; j++) {
      final HistorySegment s = segs.get(j);
      if (s.loBlock != expectLo) throw new IOException("merge: non-contiguous segment");
      segBases[j] = (int) txBase;
      final int sn = s.numBlocks();
      for (int i = 0; i < sn; i++) {
        if (s.isBlockTraced(s.loBlock + i)) {
          final int gi = blkOff + i;
          tracedBits[gi >>> 3] |= (byte) (1 << (gi & 7));
        }
        final long c = txBase + Integer.toUnsignedLong(s.txCum[i + 1]);
        if (c > 0xffffffffL) throw new IOException("merge: total_txs exceeds uint32");
        txCum[blkOff + i + 1] = (int) c;
      }
      txBase += Integer.toUnsignedLong(s.totalTxs);
      blkOff += sn;
      expectLo = s.hiBlock + 1L;
    }

    // Verify all input CRCs before publishing merged segment so corrupt inputs never propagate.
    for (final HistorySegment s : segs) {
      verifySegmentFooterCrc(s.dirSeg, segName(s.id) + ".dir");
      verifySegmentFooterCrc(s.arenaSeg, segName(s.id) + ".arena");
      if (writeBlk) verifySegmentFooterCrc(s.blkSeg, segName(s.id) + ".blk");
    }

    final SegWriters w = new SegWriters(dir, id, lo, hi, txCum.length, tracedBits.length, writeBlk);
    try {
      if (writeBlk) {
        for (final HistorySegment s : segs) {
          w.bw.writeSegment(s.blkSeg, BLK_HDR_LEN, (long) s.numBlocks() * BREF_REC_LEN);
        }
      }
      final int[] curPos = new int[k];
      final int[] curEnd = new int[k];
      final int[] hits = new int[k];
      final IntBuf tmpAdd = new IntBuf(256);
      final LongBuf shardKeys = new LongBuf(256);

      for (int outer = 0; outer < NUM_SHARDS; outer++) {
        shardKeys.clear();
        for (int inner = 0; inner < INNER_BUCKETS; inner++) {
          final int b = (outer << 10) | inner;
          w.buckets[b] = w.dw.slotCount;
          for (int j = 0; j < k; j++) {
            curPos[j] = segs.get(j).buckets[b];
            curEnd[j] = segs.get(j).buckets[b + 1];
          }
          while (true) {
            long minSuf = Long.MAX_VALUE;
            int nHits = 0;
            for (int j = 0; j < k; j++) {
              if (curPos[j] < curEnd[j]) {
                final long suf = segs.get(j).readSlot(curPos[j]) >>> 40;
                if (suf < minSuf) {
                  minSuf = suf;
                  hits[0] = j;
                  nHits = 1;
                } else if (suf == minSuf) {
                  hits[nHits++] = j;
                }
              }
            }
            if (nHits == 0) break;
            final long h42 = h42Of(b, minSuf);
            shardKeys.add(h42);
            if (nHits == 1) {
              final int j = hits[0];
              final long val40 = segs.get(j).readSlot(curPos[j]++) & VAL40_MASK;
              w.copySliceShifted(
                  h42, HistSlice.decodeVal40(segs.get(j).arenaSeg, val40), segBases[j]);
            } else {
              final boolean hasZC = hits[0] == 0;
              HistSlice sl0 = null;
              int startIdx = 0;
              if (hasZC) {
                final long val40 = segs.get(0).readSlot(curPos[0]++) & VAL40_MASK;
                sl0 = HistSlice.decodeVal40(segs.get(0).arenaSeg, val40);
                startIdx = 1;
              }
              tmpAdd.clear();
              for (int hiIdx = startIdx; hiIdx < nHits; hiIdx++) {
                final int j = hits[hiIdx];
                final long val40 = segs.get(j).readSlot(curPos[j]++) & VAL40_MASK;
                decodeSliceShiftedInto(
                    HistSlice.decodeVal40(segs.get(j).arenaSeg, val40), segBases[j], tmpAdd);
              }
              if (hasZC) w.appendSliceZeroCopy(h42, sl0, tmpAdd.a, tmpAdd.len);
              else w.writeEntry(h42, tmpAdd.a, tmpAdd.len);
            }
          }
        }
        Fuse8Shard.build(shardKeys.a, shardKeys.len, (long) outer + 1L).writeTo(w.fw);
      }
      return w.commit(lo, hi, outFlags, hiHash, txCum, tracedBits);
    } catch (IOException | RuntimeException e) {
      w.abort();
      throw e;
    }
  }

  // --- Append-Only LVWL0003 Live Log + Pure-RAM LiveRam ---

  private static void encodeLiveRecord(final TipBlock blk, final ByteBuf out) throws IOException {
    if (blk.txCount < 0 || blk.txCount > MAX_BLOCK_TXS) {
      throw new IOException("txCount out of 22-bit bounds");
    }
    final int recStart = out.len;
    out.ensure(WAL_BLOCK_HDR_LEN + blk.postings.length * 8 + 4);
    out.putByte(WAL_TAG_BLOCK);
    out.putByte(blk.hasTraces ? WAL_FLAG_TRACED : (byte) 0);
    out.putI16(0);
    out.putI64(blk.ref.number());
    out.putI32(blk.txCount);
    out.putI32(blk.postings.length);
    out.putBytes(blk.ref.hash(), 0, 32);
    out.putBytes(blk.ref.parentHash(), 0, 32);
    out.putBytes(blk.ref.miner(), 0, 20);
    out.putI64(blk.ref.timestamp());
    for (final long p : blk.postings) out.putI64(p);
    out.putI32(crc32c(out.a, recStart, out.len - recStart));
  }

  private static final class LiveSliceIter implements SeekCursor {
    final long[] arr;
    int pos;
    int end;
    final boolean desc;

    private LiveSliceIter(final long[] arr, final int pos, final int end, final boolean desc) {
      this.arr = arr;
      this.pos = pos;
      this.end = end;
      this.desc = desc;
    }

    static LiveSliceIter create(
        final LongBuf lb, final long loKey, final long hiKey, final boolean desc) {
      final int n = lb.len;
      if (n == 0 || lb.a[n - 1] < loKey || lb.a[0] > hiKey) return null;
      int l = 0, r = n;
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (lb.a[m] < loKey) l = m + 1;
        else r = m;
      }
      final int pos = l;
      l = pos;
      r = n;
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (lb.a[m] <= hiKey) l = m + 1;
        else r = m;
      }
      final int end = l;
      return pos < end ? new LiveSliceIter(lb.a, pos, end, desc) : null;
    }

    @Override
    public long curr() {
      if (pos >= end) return -1L;
      return desc ? arr[end - 1] : arr[pos];
    }

    @Override
    public long advance() {
      if (pos >= end) return -1L;
      if (desc) end--;
      else pos++;
      return curr();
    }

    @Override
    public long seek(final long target) {
      final long c = curr();
      if (c < 0L) return -1L;
      if (!desc) {
        if (c >= target) return c;
        int l = pos + 1, r = end;
        while (l < r) {
          final int m = l + ((r - l) >>> 1);
          if (arr[m] < target) l = m + 1;
          else r = m;
        }
        pos = l;
      } else {
        if (c <= target) return c;
        int l = pos, r = end;
        while (l < r) {
          final int m = l + ((r - l) >>> 1);
          if (arr[m] <= target) l = m + 1;
          else r = m;
        }
        end = l;
      }
      return curr();
    }
  }

  private static final class LiveRam {
    final List<TipBlock> blocks = new ArrayList<>();
    final Map<Long, LongBuf> inv = new HashMap<>();
    final LongBuf untraced = new LongBuf(16);

    boolean isEmpty() {
      return blocks.isEmpty();
    }

    int size() {
      return blocks.size();
    }

    long loBlock() {
      return blocks.get(0).ref.number();
    }

    long hiBlock() {
      return blocks.get(blocks.size() - 1).ref.number();
    }

    TipBlock getBlock(final long num) {
      if (blocks.isEmpty()) return null;
      final long lo = loBlock();
      if (num < lo) return null;
      final int idx = (int) (num - lo);
      return idx < blocks.size() ? blocks.get(idx) : null;
    }

    void pushRam(final TipBlock blk) {
      final long bnum = blk.ref.number();
      for (final long p : blk.postings) {
        final long txIdx = p >>> 42;
        final long h42 = p & H42_MASK;
        final long entry = (bnum << TX_IDX_BITS) | (txIdx & TX_IDX_MASK);
        LongBuf v = inv.get(h42);
        if (v == null) {
          v = new LongBuf(4);
          inv.put(h42, v);
        }
        if (v.len == 0 || v.a[v.len - 1] != entry) v.add(entry);
      }
      if (!blk.hasTraces) untraced.add(bnum);
      blocks.add(blk);
    }

    boolean allTracedIn(final long lo, final long hi) {
      if (untraced.len == 0 || lo > hi) return true;
      int l = 0, r = untraced.len;
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (untraced.a[m] < lo) l = m + 1;
        else r = m;
      }
      return l >= untraced.len || untraced.a[l] > hi;
    }

    void rollbackRam(final long keepBlock) {
      while (!blocks.isEmpty()) {
        final TipBlock back = blocks.get(blocks.size() - 1);
        if (back.ref.number() <= keepBlock) break;
        blocks.remove(blocks.size() - 1);
        if (!back.hasTraces
            && untraced.len > 0
            && untraced.a[untraced.len - 1] == back.ref.number()) {
          untraced.len--;
        }
        final long bnum = back.ref.number();
        for (final long p : back.postings) {
          final long h42 = p & H42_MASK;
          final LongBuf v = inv.get(h42);
          if (v == null) continue;
          while (v.len > 0 && (v.a[v.len - 1] >>> TX_IDX_BITS) >= bnum) v.len--;
          if (v.len == 0) inv.remove(h42);
        }
      }
    }

    void popFrontN(final int n) {
      if (n >= blocks.size()) {
        clear();
        return;
      }
      final long cutBlk = blocks.get(n).ref.number();
      for (int i = 0; i < n; i++) {
        for (final long p : blocks.get(i).postings) {
          final long h42 = p & H42_MASK;
          final LongBuf v = inv.get(h42);
          if (v == null) continue;
          int l = 0, r = v.len;
          while (l < r) {
            final int m = l + ((r - l) >>> 1);
            if ((v.a[m] >>> TX_IDX_BITS) < cutBlk) l = m + 1;
            else r = m;
          }
          if (l >= v.len) inv.remove(h42);
          else if (l > 0) {
            System.arraycopy(v.a, l, v.a, 0, v.len - l);
            v.len -= l;
          }
        }
      }
      blocks.subList(0, n).clear();
      int ul = 0, ur = untraced.len;
      while (ul < ur) {
        final int m = ul + ((ur - ul) >>> 1);
        if (untraced.a[m] < cutBlk) ul = m + 1;
        else ur = m;
      }
      if (ul > 0) {
        System.arraycopy(untraced.a, ul, untraced.a, 0, untraced.len - ul);
        untraced.len -= ul;
      }
    }

    void clear() {
      blocks.clear();
      inv.clear();
      untraced.clear();
    }

    void queryClauseTxsBatch(
        final List<long[]> clauses,
        final long loBlk,
        final long hiBlk,
        final boolean desc,
        final HistorySegment.BlockBatchState batch) {
      if (clauses.isEmpty() || loBlk > hiBlk || inv.isEmpty() || batch.stopped) return;
      final long loKey = loBlk << TX_IDX_BITS;
      final long hiKey = (hiBlk << TX_IDX_BITS) | TX_IDX_MASK;
      record Scored(int est, OrCursor oc) {}
      final List<Scored> scored = new ArrayList<>(clauses.size());
      for (final long[] cl : clauses) {
        final List<SeekCursor> its = new ArrayList<>(cl.length);
        int est = 0;
        for (final long h : cl) {
          final LongBuf v = inv.get(h & H42_MASK);
          if (v != null) {
            final LiveSliceIter it = LiveSliceIter.create(v, loKey, hiKey, desc);
            if (it != null) {
              est += it.end - it.pos;
              its.add(it);
            }
          }
        }
        if (its.isEmpty()) return;
        scored.add(new Scored(est, new OrCursor(its, desc)));
      }
      if (scored.size() > 1) scored.sort(Comparator.comparingInt(Scored::est));
      final List<OrCursor> ors = new ArrayList<>(scored.size());
      for (final Scored sc : scored) ors.add(sc.oc());
      final AndCursor cur = new AndCursor(ors, false);
      while (true) {
        final long v = cur.next();
        if (v < 0L) return;
        if (!batch.push(new BlockTx(v >>> TX_IDX_BITS, (int) (v & TX_IDX_MASK)))) return;
      }
    }
  }

  private record ReplayResult(LiveRam ram, RandomAccessFile file, long validLen, boolean torn) {}

  private static ReplayResult openAndReplayLiveLog(
      final Path path, final long expectFirst, final byte[] prevHashIn, final boolean writable)
      throws IOException {
    byte[] prevHash = prevHashIn;
    final byte[] raw = Files.readAllBytes(path);
    if (raw.length < WAL_HEADER_LEN || !Arrays.equals(raw, 0, 8, WAL_MAGIC, 0, 8)) {
      throw new IOException(path + ": bad LVWL0003 header");
    }
    final long fileFirst = getI64(raw, 8);
    if (fileFirst != expectFirst) {
      throw new IOException(path + ": live log first_block " + fileFirst + " != " + expectFirst);
    }
    final LiveRam ram = new LiveRam();
    int pos = WAL_HEADER_LEN;
    long expectBlk = expectFirst;
    while (pos + WAL_BLOCK_HDR_LEN + 4 <= raw.length && raw[pos] == WAL_TAG_BLOCK) {
      final byte flags = raw[pos + 1];
      final long bnum = getI64(raw, pos + 4);
      final int txCount = getI32(raw, pos + 12);
      if (txCount < 0 || txCount > MAX_BLOCK_TXS) break;
      final int nPost = getI32(raw, pos + 16);
      if (nPost < 0) break;
      final long recLenL = WAL_BLOCK_HDR_LEN + (long) nPost * 8L + 4L;
      if (recLenL > raw.length - pos) break;
      final int recLen = (int) recLenL;
      if (crc32c(raw, pos, recLen - 4) != getI32(raw, pos + recLen - 4)) break;
      final byte[] hash = Arrays.copyOfRange(raw, pos + 20, pos + 52);
      final byte[] parentHash = Arrays.copyOfRange(raw, pos + 52, pos + 84);
      final byte[] miner = Arrays.copyOfRange(raw, pos + 84, pos + 104);
      final long timestamp = getI64(raw, pos + 104);
      if (bnum != expectBlk || (prevHash != null && !Arrays.equals(parentHash, prevHash))) {
        throw new IOException(path + ": chain mismatch at block " + bnum);
      }
      final int pOff = pos + WAL_BLOCK_HDR_LEN;
      long[] posts = new long[nPost];
      boolean sorted = true;
      for (int i = 0; i < nPost; i++) {
        final long v = getI64(raw, pOff + i * 8);
        if (i > 0 && Long.compareUnsigned(v, posts[i - 1]) <= 0) sorted = false;
        posts[i] = v;
      }
      if (!sorted) {
        TipBlock.sortUnsigned(posts);
        int u = 0;
        for (int i = 0; i < nPost; i++) {
          if (i == 0 || posts[i] != posts[i - 1]) posts[u++] = posts[i];
        }
        if (u != nPost) posts = Arrays.copyOf(posts, u);
      }
      pos += recLen;
      prevHash = hash;
      expectBlk++;
      ram.pushRam(
          new TipBlock(
              new BlockRef(bnum, hash, parentHash, miner, timestamp),
              txCount,
              (flags & WAL_FLAG_TRACED) != 0,
              posts));
    }
    final boolean torn = pos < raw.length;
    RandomAccessFile raf = null;
    if (writable) {
      raf = new RandomAccessFile(path.toFile(), "rw");
      raf.seek(pos);
    }
    return new ReplayResult(ram, raf, pos, torn);
  }

  private record WrittenLive(RandomAccessFile file, long len) {}

  private static WrittenLive writeNewLiveLog(
      final Path dir,
      final long id,
      final long firstBlock,
      final List<TipBlock> blocks,
      final String failpoint)
      throws IOException {
    checkFailPoint(failpoint);
    final Path path = liveLogPath(dir, id);
    RandomAccessFile raf = null;
    try {
      raf = new RandomAccessFile(path.toFile(), "rw");
      raf.setLength(0);
      final ByteBuf buf = new ByteBuf(64 * 1024);
      buf.putBytes(WAL_MAGIC, 0, 8);
      buf.putI64(firstBlock);
      for (final TipBlock blk : blocks) encodeLiveRecord(blk, buf);
      raf.write(buf.a, 0, buf.len);
      raf.getFD().sync();
      syncDir(dir);
      return new WrittenLive(raf, buf.len);
    } catch (IOException | RuntimeException e) {
      closeQuietly(raf);
      deleteQuietly(path);
      throw e;
    }
  }

  // --- HMAN0002 Manifest, GC & Compaction Policy ---

  private record Manifest(long nextGen, long liveGen, long[] segGens) {
    static Manifest empty() {
      return new Manifest(1L, 0L, new long[0]);
    }

    byte[] encode() {
      final byte[] buf = new byte[MANIFEST_HDR_LEN + segGens.length * 8 + MANIFEST_FOOTER_LEN];
      System.arraycopy(MANIFEST_MAGIC, 0, buf, 0, 8);
      putI64(buf, 8, nextGen);
      putI64(buf, 16, liveGen);
      putI32(buf, 24, segGens.length);
      putI32(buf, 28, 0);
      for (int i = 0; i < segGens.length; i++) putI64(buf, MANIFEST_HDR_LEN + i * 8, segGens[i]);
      final int bodyEnd = buf.length - MANIFEST_FOOTER_LEN;
      putI32(buf, bodyEnd, crc32c(buf, 0, bodyEnd));
      System.arraycopy(FOOTER_MAGIC, 0, buf, bodyEnd + 4, 4);
      return buf;
    }

    static Manifest parse(final byte[] raw) throws IOException {
      if (raw.length < MANIFEST_HDR_LEN + MANIFEST_FOOTER_LEN
          || !Arrays.equals(raw, 0, 8, MANIFEST_MAGIC, 0, 8)) {
        throw new IOException("MANIFEST: bad HMAN0002 magic");
      }
      verifyFooterCrc(raw, "MANIFEST");
      final long nextGen = getI64(raw, 8);
      final long liveGen = getI64(raw, 16);
      final int segCount = getI32(raw, 24);
      final int reserved = getI32(raw, 28);
      if (reserved != 0
          || segCount < 0
          || segCount > MAX_MANIFEST_SEGMENTS
          || raw.length != MANIFEST_HDR_LEN + segCount * 8 + MANIFEST_FOOTER_LEN) {
        throw new IOException("MANIFEST: corrupt length");
      }
      if (nextGen <= 0 || (liveGen > 0 && liveGen >= nextGen)) {
        throw new IOException("MANIFEST: invalid generation counters");
      }
      final Set<Long> seen = new HashSet<>(segCount + 1);
      if (liveGen > 0) seen.add(liveGen);
      final long[] gens = new long[segCount];
      for (int i = 0; i < segCount; i++) {
        final long g = getI64(raw, MANIFEST_HDR_LEN + i * 8);
        if (g <= 0 || g >= nextGen || !seen.add(g)) {
          throw new IOException("MANIFEST: invalid or duplicate segment id " + g);
        }
        gens[i] = g;
      }
      return new Manifest(nextGen, liveGen, gens);
    }

    static Manifest load(final Path dir) throws IOException {
      final Path p = dir.resolve("MANIFEST");
      if (!Files.exists(p)) return null;
      return parse(Files.readAllBytes(p));
    }

    enum CommitKind {
      DURABLE,
      RENAMED_DIR_DIRTY,
      FAILED_BEFORE_RENAME
    }

    record CommitResult(CommitKind kind, IOException err) {}

    CommitResult saveAtomic(final Path dir) {
      final Path tmp = dir.resolve("MANIFEST.tmp");
      final Path dst = dir.resolve("MANIFEST");
      final byte[] data = encode();
      try {
        checkFailPoint("manifest.write");
        try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
          raf.setLength(0);
          raf.write(data);
          raf.getFD().sync();
        }
      } catch (IOException e) {
        deleteQuietly(tmp);
        return new CommitResult(CommitKind.FAILED_BEFORE_RENAME, e);
      }
      try {
        checkFailPoint("manifest.rename");
        Files.move(tmp, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      } catch (IOException e) {
        deleteQuietly(tmp);
        return new CommitResult(CommitKind.FAILED_BEFORE_RENAME, e);
      }
      try {
        checkFailPoint("manifest.syncdir");
        syncDir(dir);
        return new CommitResult(CommitKind.DURABLE, null);
      } catch (IOException e) {
        return new CommitResult(CommitKind.RENAMED_DIR_DIRTY, e);
      }
    }
  }

  private record GenRef(boolean isLive, long id) {}

  private static void removeGen(final Path dir, final GenRef ref) {
    if (ref.isLive()) {
      deleteQuietly(liveLogPath(dir, ref.id()));
    } else {
      HistorySegment.removeFiles(dir, ref.id());
    }
  }

  private static void gcOrphans(final Path dir, final long liveGen, final long[] segGens) {
    final Set<Long> keepSegs = new HashSet<>(segGens.length);
    for (final long g : segGens) keepSegs.add(g);
    try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
      for (final Path p : ds) {
        if (Files.isDirectory(p)) continue;
        final String name = p.getFileName().toString();
        if (name.equals("MANIFEST.tmp")) {
          Files.deleteIfExists(p);
          continue;
        }
        if (name.startsWith("seg.")) {
          final String rest = name.substring(4);
          final int dot = rest.indexOf('.');
          if (dot <= 0) continue;
          final long id;
          try {
            id = Long.parseLong(rest.substring(0, dot));
          } catch (NumberFormatException ignored) {
            continue;
          }
          final String ext = rest.substring(dot + 1);
          final boolean recognized =
              ext.equals("dir")
                  || ext.equals("arena")
                  || ext.equals("fuse")
                  || ext.equals("blk")
                  || ext.equals("dir.tmp")
                  || ext.equals("arena.tmp")
                  || ext.equals("fuse.tmp")
                  || ext.equals("blk.tmp");
          if (!recognized) continue;
          if (!keepSegs.contains(id) || ext.endsWith(".tmp")) Files.deleteIfExists(p);
        } else if (name.startsWith("live.") && name.endsWith(".log")) {
          final String num = name.substring(5, name.length() - 4);
          final long id;
          try {
            id = Long.parseLong(num);
          } catch (NumberFormatException ignored) {
            continue;
          }
          if (liveGen == 0L || id != liveGen) Files.deleteIfExists(p);
        }
      }
    } catch (IOException ignored) {
      // Best-effort orphan cleanup.
    }
  }

  private static int sizeBand(final long bytes, final long maxSegBytes) {
    if (bytes >= maxSegBytes) return 255;
    final long m = Math.max(1L, bytes >>> 20);
    final int log2 = 63 - Long.numberOfLeadingZeros(m);
    return Math.max(0, log2 - 2) >>> 1;
  }

  private record CompactPick(int idxStart, List<HistorySegment> group) {}

  private static CompactPick pickCompactGroup(
      final List<HistorySegment> segs,
      final long maxSegBytes,
      final long maxSegTxs,
      final int rawFanin) {
    final int fanin = Math.max(2, rawFanin);
    for (int i = 0; i + 1 < segs.size(); i++) {
      if (segs.get(i).flags != segs.get(i + 1).flags) continue;
      final int flags = segs.get(i).flags;
      final long a = segs.get(i).totalBytes();
      final long b = segs.get(i + 1).totalBytes();
      if (a * 2L < b && b < maxSegBytes) {
        int l = i;
        long sumB = a + b;
        long sumT =
            Integer.toUnsignedLong(segs.get(i).totalTxs)
                + Integer.toUnsignedLong(segs.get(i + 1).totalTxs);
        if (sumB > maxSegBytes || sumT > maxSegTxs) continue;
        while (l > 0 && (i + 2 - l) < fanin) {
          if (segs.get(l - 1).flags != flags) break;
          final long pb = segs.get(l - 1).totalBytes();
          final long pt = Integer.toUnsignedLong(segs.get(l - 1).totalTxs);
          if (pb * 2L < b && sumB + pb <= maxSegBytes && sumT + pt <= maxSegTxs) {
            l--;
            sumB += pb;
            sumT += pt;
          } else break;
        }
        return new CompactPick(l, new ArrayList<>(segs.subList(l, i + 2)));
      }
    }
    if (segs.size() < fanin) return null;
    for (int i = 0; i + fanin <= segs.size(); i++) {
      final int band = sizeBand(segs.get(i).totalBytes(), maxSegBytes);
      final int flags = segs.get(i).flags;
      if (band == 255) continue;
      boolean same = true;
      for (int j = i; j < i + fanin; j++) {
        if (segs.get(j).flags != flags || sizeBand(segs.get(j).totalBytes(), maxSegBytes) != band) {
          same = false;
          break;
        }
      }
      if (!same) continue;
      for (int k = fanin; k >= 2; k--) {
        long sumB = 0;
        long sumT = 0;
        for (int j = i; j < i + k; j++) {
          sumB += segs.get(j).totalBytes();
          sumT += Integer.toUnsignedLong(segs.get(j).totalTxs);
        }
        if (sumB <= maxSegBytes && sumT <= maxSegTxs) {
          return new CompactPick(i, new ArrayList<>(segs.subList(i, i + k)));
        }
      }
    }
    return null;
  }

  // --- Engine ---

  private static final class DirLock implements AutoCloseable {
    private static final boolean IS_WINDOWS =
        System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    private static final boolean IS_MAC =
        System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("mac");
    private static final int O_RDWR = 2;
    private static final int O_CREAT = IS_MAC ? 0x0200 : 0x0040;
    private static final int LOCK_EX = 2;
    private static final int LOCK_NB = 4;
    private static final int LOCK_UN = 8;

    private static final MethodHandle POSIX_OPEN;
    private static final MethodHandle POSIX_FLOCK;
    private static final MethodHandle POSIX_CLOSE;

    static {
      if (!IS_WINDOWS) {
        final Linker linker = Linker.nativeLinker();
        final SymbolLookup std = linker.defaultLookup();
        POSIX_OPEN =
            linker.downcallHandle(
                std.find("open").orElseThrow(),
                FunctionDescriptor.of(
                    ValueLayout.JAVA_INT,
                    ValueLayout.ADDRESS,
                    ValueLayout.JAVA_INT,
                    ValueLayout.JAVA_INT),
                Linker.Option.firstVariadicArg(2));
        POSIX_FLOCK =
            linker.downcallHandle(
                std.find("flock").orElseThrow(),
                FunctionDescriptor.of(
                    ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
        POSIX_CLOSE =
            linker.downcallHandle(
                std.find("close").orElseThrow(),
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
      } else {
        POSIX_OPEN = null;
        POSIX_FLOCK = null;
        POSIX_CLOSE = null;
      }
    }

    private int fd = -1;
    private FileChannel winCh;
    private FileLock winLock;

    private DirLock(final int fd, final FileChannel winCh, final FileLock winLock) {
      this.fd = fd;
      this.winCh = winCh;
      this.winLock = winLock;
    }

    static DirLock tryAcquire(final Path lockPath) throws IOException {
      if (!IS_WINDOWS) {
        try (Arena arena = Arena.ofConfined()) {
          final MemorySegment cPath = arena.allocateFrom(lockPath.toString());
          final int fd = (int) POSIX_OPEN.invokeExact(cPath, O_CREAT | O_RDWR, 0666);
          if (fd < 0) {
            throw new IOException("failed to open index lock: " + lockPath);
          }
          final int rc = (int) POSIX_FLOCK.invokeExact(fd, LOCK_EX | LOCK_NB);
          if (rc != 0) {
            final int ignored = (int) POSIX_CLOSE.invokeExact(fd);
            throw new IOException("index lock busy: " + lockPath);
          }
          return new DirLock(fd, null, null);
        } catch (IOException e) {
          throw e;
        } catch (Throwable t) {
          throw new IOException("failed to acquire flock on " + lockPath, t);
        }
      }
      final FileChannel ch =
          FileChannel.open(
              lockPath,
              StandardOpenOption.CREATE,
              StandardOpenOption.READ,
              StandardOpenOption.WRITE);
      try {
        final FileLock fl = ch.tryLock();
        if (fl == null) {
          ch.close();
          throw new IOException("index lock busy: " + lockPath);
        }
        return new DirLock(-1, ch, fl);
      } catch (OverlappingFileLockException e) {
        closeQuietly(ch);
        throw new IOException("index lock busy: " + lockPath, e);
      } catch (IOException | RuntimeException e) {
        closeQuietly(ch);
        throw e;
      }
    }

    @Override
    public void close() throws IOException {
      if (fd >= 0) {
        final int cur = fd;
        fd = -1;
        try {
          final int u = (int) POSIX_FLOCK.invokeExact(cur, LOCK_UN);
          final int c = (int) POSIX_CLOSE.invokeExact(cur);
          if (u < 0 || c < 0) {
            throw new IOException("failed to release flock");
          }
        } catch (IOException e) {
          throw e;
        } catch (Throwable t) {
          throw new IOException("failed to release flock", t);
        }
      }
      if (winLock != null) {
        winLock.release();
        winLock = null;
      }
      if (winCh != null) {
        winCh.close();
        winCh = null;
      }
    }
  }

  public static final class Engine implements AutoCloseable {
    public static final int DEFAULT_SEAL_BLOCKS = 128;
    public static final int DEFAULT_UNFINALIZED_WINDOW = 64;
    public static final long DEFAULT_MAX_SEG_BYTES = 16L << 30;
    public static final long DEFAULT_MAX_SEG_TXS = 0xffffffffL;
    public static final int DEFAULT_COMPACT_FANIN = 4;

    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    private final Path dir;
    private long startBlock;
    private final int sealBlocks;
    private final int unfinalizedWindow;
    private final long maxSegBytes;
    private final long maxSegTxs;
    private final int compactFanin;
    private final boolean writeBlk;

    private long nextGen;
    private long liveGen;
    private Anchor anchor;
    private final List<HistorySegment> segs;
    private final LiveRam live;
    private RandomAccessFile liveFile;
    private long liveLen;
    private boolean liveTailTorn;
    private boolean manifestDirDirty;
    private final List<GenRef> pendingGcGens = new ArrayList<>();
    private DirLock dirLock;

    private Engine(
        final Path dir,
        final long startBlock,
        final int sealBlocks,
        final int unfinalizedWindow,
        final long maxSegBytes,
        final long maxSegTxs,
        final int compactFanin,
        final boolean writeBlk,
        final long nextGen,
        final long liveGen,
        final Anchor anchor,
        final List<HistorySegment> segs,
        final LiveRam live,
        final RandomAccessFile liveFile,
        final long liveLen,
        final boolean liveTailTorn,
        final DirLock dirLock) {
      this.dir = dir;
      this.startBlock = startBlock;
      this.sealBlocks = sealBlocks;
      this.unfinalizedWindow = unfinalizedWindow;
      this.maxSegBytes = maxSegBytes;
      this.maxSegTxs = maxSegTxs;
      this.compactFanin = compactFanin;
      this.writeBlk = writeBlk;
      this.nextGen = nextGen;
      this.liveGen = liveGen;
      this.anchor = anchor;
      this.segs = segs;
      this.live = live;
      this.liveFile = liveFile;
      this.liveLen = liveLen;
      this.liveTailTorn = liveTailTorn;
      this.dirLock = dirLock;
    }

    public static Engine open(final Path dir, final long startBlock) throws IOException {
      return open(
          dir,
          startBlock,
          DEFAULT_SEAL_BLOCKS,
          DEFAULT_UNFINALIZED_WINDOW,
          DEFAULT_MAX_SEG_BYTES,
          DEFAULT_MAX_SEG_TXS,
          DEFAULT_COMPACT_FANIN,
          true);
    }

    public static Engine open(
        final Path dir,
        final long startBlock,
        final int sealBlocks,
        final int unfinalizedWindow,
        final long maxSegBytes,
        final long maxSegTxs,
        final int compactFanin,
        final boolean writeBlk)
        throws IOException {
      return openWithMode(
          dir,
          startBlock,
          sealBlocks,
          unfinalizedWindow,
          maxSegBytes,
          maxSegTxs,
          compactFanin,
          writeBlk,
          true);
    }

    public static Engine openReadOnly(final Path dir) throws IOException {
      IOException last = null;
      for (int attempt = 0; attempt < 3; attempt++) {
        try {
          return openWithMode(
              dir,
              0L,
              DEFAULT_SEAL_BLOCKS,
              DEFAULT_UNFINALIZED_WINDOW,
              DEFAULT_MAX_SEG_BYTES,
              DEFAULT_MAX_SEG_TXS,
              DEFAULT_COMPACT_FANIN,
              true,
              false);
        } catch (IOException e) {
          last = e;
          try {
            Thread.sleep(5);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw e;
          }
        }
      }
      throw last;
    }

    private static long detectExistingStart(final Path dir, final long defaultStart)
        throws IOException {
      final Manifest m = Manifest.load(dir);
      if (m == null) return defaultStart;
      if (m.segGens().length > 0) {
        try (HistorySegment s = HistorySegment.open(dir, m.segGens()[0], false, false)) {
          return s.loBlock;
        }
      }
      if (m.liveGen() > 0) {
        final byte[] raw = Files.readAllBytes(liveLogPath(dir, m.liveGen()));
        if (raw.length >= WAL_HEADER_LEN && Arrays.equals(raw, 0, 8, WAL_MAGIC, 0, 8)) {
          return getI64(raw, 8);
        }
      }
      return defaultStart;
    }

    private static Engine openWithMode(
        final Path dir,
        final long startBlock,
        final int sealBlocks,
        final int unfinalizedWindow,
        final long maxSegBytes,
        final long maxSegTxs,
        final int compactFanin,
        final boolean writeBlk,
        final boolean writable)
        throws IOException {
      DirLock dirLock = null;
      final List<HistorySegment> segs = new ArrayList<>();
      RandomAccessFile liveFile = null;
      try {
        if (writable) {
          Files.createDirectories(dir);
          dirLock = DirLock.tryAcquire(dir.resolve(".lock"));
        }
        final long actualStart = detectExistingStart(dir, startBlock);
        final Anchor savedAnchor = readAnchor(dir);
        Manifest m = Manifest.load(dir);
        if (m == null) m = Manifest.empty();

        long expectLo = actualStart;
        byte[] prevHash =
            actualStart == 0L
                ? new byte[32]
                : (savedAnchor != null && savedAnchor.block() == actualStart - 1L
                    ? savedAnchor.hash()
                    : null);
        boolean seenHashed = false;
        long boundary = -1L;
        for (final long g : m.segGens()) {
          final HistorySegment seg = HistorySegment.open(dir, g, false, true);
          final boolean zeroHash = isZero32(seg.hiHash);
          if (zeroHash) {
            boundary = seg.hiBlock;
            if (seenHashed) {
              seg.close();
              throw new IOException("MANIFEST has hashless segment after hashed segment");
            }
          } else seenHashed = true;
          if (seg.loBlock != expectLo) {
            seg.close();
            throw new IOException(
                "MANIFEST gap/overlap: expected " + expectLo + " got " + seg.loBlock);
          }
          if (prevHash != null) {
            final BlockRef fr = seg.blockRefAt(seg.loBlock);
            if (fr != null && !Arrays.equals(fr.parentHash(), prevHash)) {
              seg.close();
              throw new IOException("MANIFEST chain mismatch at block " + seg.loBlock);
            }
          }
          prevHash =
              zeroHash
                  ? (savedAnchor != null && savedAnchor.block() == seg.hiBlock
                      ? savedAnchor.hash()
                      : null)
                  : seg.hiHash;
          expectLo = seg.hiBlock + 1L;
          segs.add(seg);
        }
        if (boundary >= 0L && savedAnchor != null && savedAnchor.block() != boundary) {
          throw new IOException("Anchor does not match the snapshot boundary");
        }

        final LiveRam live;
        final long liveLen;
        final boolean torn;
        if (m.liveGen() > 0) {
          final ReplayResult rr =
              openAndReplayLiveLog(liveLogPath(dir, m.liveGen()), expectLo, prevHash, writable);
          live = rr.ram();
          liveFile = rr.file();
          liveLen = rr.validLen();
          torn = rr.torn();
        } else {
          live = new LiveRam();
          liveLen = 0L;
          torn = false;
        }
        if (writable) {
          syncDir(dir);
          gcOrphans(dir, m.liveGen(), m.segGens());
        }
        return new Engine(
            dir,
            actualStart,
            sealBlocks,
            unfinalizedWindow,
            maxSegBytes,
            maxSegTxs,
            Math.max(2, compactFanin),
            writeBlk,
            m.nextGen(),
            m.liveGen(),
            savedAnchor,
            segs,
            live,
            liveFile,
            liveLen,
            torn,
            dirLock);
      } catch (IOException | RuntimeException e) {
        closeQuietly(liveFile);
        for (final HistorySegment s : segs) s.close();
        closeQuietly(dirLock);
        throw e;
      }
    }

    private static boolean isZero32(final byte[] h) {
      for (final byte b : h) if (b != 0) return false;
      return true;
    }

    @Override
    public void close() throws IOException {
      rw.writeLock().lock();
      try {
        if (liveFile != null) {
          liveFile.close();
          liveFile = null;
        }
        for (final HistorySegment s : segs) s.close();
        segs.clear();
        if (dirLock != null) {
          dirLock.close();
          dirLock = null;
        }
      } finally {
        rw.writeLock().unlock();
      }
    }

    public void markClean() throws IOException {
      // No-op: every LVWL0003 block is CRC32C-framed and fsynced; MANIFEST is atomic.
    }

    public boolean isRecovered() {
      rw.readLock().lock();
      try {
        return liveTailTorn;
      } finally {
        rw.readLock().unlock();
      }
    }

    public int segmentCount() {
      rw.readLock().lock();
      try {
        return segs.size();
      } finally {
        rw.readLock().unlock();
      }
    }

    public long liveBaseBlock() {
      rw.readLock().lock();
      try {
        return segNextLoLocked();
      } finally {
        rw.readLock().unlock();
      }
    }

    public long[] indexedRange() {
      rw.readLock().lock();
      try {
        final long hi = syncedHiLocked();
        return hi < 0L ? null : new long[] {startBlock, hi};
      } finally {
        rw.readLock().unlock();
      }
    }

    public void setStartBlockIfEmpty(final long start) {
      rw.writeLock().lock();
      try {
        if (segs.isEmpty() && live.isEmpty() && start > startBlock) {
          startBlock = start;
        }
      } finally {
        rw.writeLock().unlock();
      }
    }

    public void verifyIntegrity() throws IOException {
      rw.readLock().lock();
      try {
        final Manifest m = Manifest.load(dir);
        if (m != null && (m.liveGen() != liveGen || m.segGens().length != segs.size())) {
          throw new IOException("MANIFEST diverged from open Engine");
        }
        for (final HistorySegment s : segs) s.verifyIntegrity();
        if (liveGen > 0) {
          final byte[] raw = Files.readAllBytes(liveLogPath(dir, liveGen));
          if (raw.length < WAL_HEADER_LEN || !Arrays.equals(raw, 0, 8, WAL_MAGIC, 0, 8)) {
            throw new IOException("corrupt LVWL0003 header");
          }
        }
      } finally {
        rw.readLock().unlock();
      }
    }

    private void requireWritableLocked() throws IOException {
      if (dirLock == null) throw new IOException("cannot mutate read-only Engine");
    }

    private long segNextLoLocked() {
      return segs.isEmpty() ? startBlock : segs.get(segs.size() - 1).hiBlock + 1L;
    }

    private long syncedHiLocked() {
      if (!live.isEmpty()) return live.hiBlock();
      return segs.isEmpty() ? -1L : segs.get(segs.size() - 1).hiBlock;
    }

    private long nextBlockLocked() {
      final long hi = syncedHiLocked();
      return hi < 0L ? startBlock : hi + 1L;
    }

    private long[] segIdsLocked() {
      final long[] ids = new long[segs.size()];
      for (int i = 0; i < segs.size(); i++) ids[i] = segs.get(i).id;
      return ids;
    }

    private long hashlessBoundaryLocked() {
      for (int i = segs.size() - 1; i >= 0; i--) {
        if (isZero32(segs.get(i).hiHash)) return segs.get(i).hiBlock;
      }
      return -1L;
    }

    private byte[] hashlessAnchorHashLocked(final long boundary) {
      final long nextBlk = boundary + 1L;
      final TipBlock lb = live.getBlock(nextBlk);
      if (lb != null) return lb.ref.parentHash();
      int l = 0, r = segs.size();
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (segs.get(m).hiBlock < nextBlk) l = m + 1;
        else r = m;
      }
      if (l < segs.size() && segs.get(l).loBlock <= nextBlk) {
        final BlockRef ref = segs.get(l).blockRefAt(nextBlk);
        if (ref != null) return ref.parentHash();
      }
      if (anchor != null && anchor.block() == boundary) return anchor.hash();
      return null;
    }

    private void healAnchorLocked(final long hb) throws IOException {
      if (hb < 0L) return;
      final byte[] ah = hashlessAnchorHashLocked(hb);
      if (ah != null
          && (anchor == null || anchor.block() != hb || !Arrays.equals(anchor.hash(), ah))) {
        saveAnchor(dir, hb, ah);
        anchor = new Anchor(hb, ah.clone());
      }
    }

    private byte[] expectedParentHashLocked(final long nextBlk) {
      if (nextBlk == 0L) return new byte[32];
      final long prev = nextBlk - 1L;
      final TipBlock lb = live.getBlock(prev);
      if (lb != null) return lb.ref.hash();
      for (int i = segs.size() - 1; i >= 0; i--) {
        final HistorySegment s = segs.get(i);
        if (prev >= s.loBlock && prev <= s.hiBlock) {
          if (prev == s.hiBlock && !isZero32(s.hiHash)) return s.hiHash;
          final BlockRef r = s.blockRefAt(prev);
          if (r != null) return r.hash();
        }
      }
      if (anchor != null && anchor.block() == prev) return anchor.hash();
      return null;
    }

    private byte[] storedHashAtLocked(final long blk) {
      final TipBlock lb = live.getBlock(blk);
      if (lb != null) return lb.ref.hash();
      int l = 0, r = segs.size();
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (segs.get(m).hiBlock < blk) l = m + 1;
        else r = m;
      }
      if (l >= segs.size() || blk < segs.get(l).loBlock) return null;
      final HistorySegment s = segs.get(l);
      if (blk == s.hiBlock && !isZero32(s.hiHash)) return s.hiHash;
      final BlockRef ref = s.blockRefAt(blk);
      return ref != null ? ref.hash() : null;
    }

    private void flushDirtyDirLocked() throws IOException {
      if (!manifestDirDirty) return;
      checkFailPoint("manifest.syncdir");
      syncDir(dir);
      manifestDirDirty = false;
      for (final GenRef g : pendingGcGens) removeGen(dir, g);
      pendingGcGens.clear();
    }

    private void setLiveStateLocked(
        final long ng, final long lg, final RandomAccessFile f, final long len) {
      if (liveFile != null && liveFile != f) closeQuietly(liveFile);
      this.nextGen = ng;
      this.liveGen = lg;
      this.liveFile = f;
      this.liveLen = len;
      this.liveTailTorn = false;
    }

    private void publishManifestLocked(
        final long ng,
        final long newLg,
        final long[] segGens,
        final List<GenRef> obsolete,
        final Runnable onApply,
        final Runnable onAbort)
        throws IOException {
      final Manifest.CommitResult res = new Manifest(ng, newLg, segGens).saveAtomic(dir);
      switch (res.kind()) {
        case DURABLE -> {
          onApply.run();
          for (final GenRef g : obsolete) removeGen(dir, g);
        }
        case RENAMED_DIR_DIRTY -> {
          onApply.run();
          manifestDirDirty = true;
          pendingGcGens.addAll(obsolete);
          throw res.err();
        }
        case FAILED_BEFORE_RENAME -> {
          onAbort.run();
          throw res.err();
        }
      }
    }

    private void healTornLiveLocked() throws IOException {
      if (!liveTailTorn || liveGen == 0L) {
        liveTailTorn = false;
        return;
      }
      final long oldLg = liveGen;
      final long newLg = nextGen;
      final long ng = newLg + 1L;
      final WrittenLive wl =
          writeNewLiveLog(dir, newLg, segNextLoLocked(), live.blocks, "live.heal.write");
      publishManifestLocked(
          ng,
          newLg,
          segIdsLocked(),
          List.of(new GenRef(true, oldLg)),
          () -> setLiveStateLocked(ng, newLg, wl.file(), wl.len()),
          () -> {
            closeQuietly(wl.file());
            removeGen(dir, new GenRef(true, newLg));
          });
    }

    public void pushBlock(final BlockEvent ev) throws IOException {
      final TipBlock tb = TipBlock.fromEvent(ev);
      rw.writeLock().lock();
      try {
        requireWritableLocked();
        flushDirtyDirLocked();
        healTornLiveLocked();
        final long expect = nextBlockLocked();
        if (tb.ref.number() != expect) {
          throw new IOException("expected block " + expect + ", got " + tb.ref.number());
        }
        final byte[] expParent = expectedParentHashLocked(tb.ref.number());
        if (expParent != null && !Arrays.equals(tb.ref.parentHash(), expParent)) {
          throw new IOException("parent hash mismatch at block " + tb.ref.number());
        }
        if (liveGen == 0L) {
          final long newLg = nextGen;
          final long ng = newLg + 1L;
          final WrittenLive wl =
              writeNewLiveLog(dir, newLg, segNextLoLocked(), List.of(tb), "live.write");
          publishManifestLocked(
              ng,
              newLg,
              segIdsLocked(),
              List.of(),
              () -> {
                setLiveStateLocked(ng, newLg, wl.file(), wl.len());
                live.pushRam(tb);
              },
              () -> {
                closeQuietly(wl.file());
                removeGen(dir, new GenRef(true, newLg));
              });
        } else {
          final ByteBuf rec = new ByteBuf(WAL_BLOCK_HDR_LEN + tb.postings.length * 8 + 4);
          encodeLiveRecord(tb, rec);
          final long oldLen = liveLen;
          final long newLen = oldLen + rec.len;
          try {
            checkFailPoint("live.write");
            liveFile.seek(oldLen);
            liveFile.write(rec.a, 0, rec.len);
            checkFailPoint("live.sync");
            liveFile.getFD().sync();
          } catch (IOException e) {
            liveTailTorn = true;
            throw e;
          }
          liveLen = newLen;
          live.pushRam(tb);
        }
        if (sealBlocks > 0 && live.size() >= sealBlocks + unfinalizedWindow) {
          sealPrefixLocked(live.size() - unfinalizedWindow);
          compactLocked();
        }
      } finally {
        rw.writeLock().unlock();
      }
    }

    public void flushSealed() throws IOException {
      rw.writeLock().lock();
      try {
        requireWritableLocked();
        flushDirtyDirLocked();
        if (!live.isEmpty()) sealPrefixLocked(live.size());
        compactLocked();
      } finally {
        rw.writeLock().unlock();
      }
    }

    private void sealPrefixLocked(final int totalN) throws IOException {
      if (totalN <= 0 || totalN > live.size()) return;
      long ng = nextGen;
      final List<HistorySegment> built = new ArrayList<>();
      final Runnable cleanupBuilt =
          () -> {
            for (final HistorySegment s : built) {
              s.close();
              HistorySegment.removeFiles(dir, s.id);
            }
          };
      try {
        int pos = 0;
        while (pos < totalN) {
          int end = pos;
          long txSum = 0;
          while (end < totalN) {
            final long tc = live.blocks.get(end).txCount;
            if (end > pos && txSum + tc > maxSegTxs) break;
            txSum += tc;
            end++;
          }
          final long segId = ng++;
          built.add(buildSegmentFromBlocks(dir, segId, live.blocks.subList(pos, end), writeBlk));
          pos = end;
        }
      } catch (IOException | RuntimeException e) {
        cleanupBuilt.run();
        throw e;
      }
      final long oldLg = liveGen;
      long newLg = 0L;
      WrittenLive wl = null;
      if (live.size() > totalN) {
        newLg = ng++;
        try {
          wl =
              writeNewLiveLog(
                  dir,
                  newLg,
                  built.get(built.size() - 1).hiBlock + 1L,
                  live.blocks.subList(totalN, live.size()),
                  "live.seal.write");
        } catch (IOException | RuntimeException e) {
          cleanupBuilt.run();
          throw e;
        }
      }
      final long[] nextSegGens = new long[segs.size() + built.size()];
      for (int i = 0; i < segs.size(); i++) nextSegGens[i] = segs.get(i).id;
      for (int i = 0; i < built.size(); i++) nextSegGens[segs.size() + i] = built.get(i).id;
      final List<GenRef> obs = oldLg > 0 ? List.of(new GenRef(true, oldLg)) : List.of();
      final long finalNg = ng;
      final long finalNewLg = newLg;
      final WrittenLive finalWl = wl;
      publishManifestLocked(
          finalNg,
          finalNewLg,
          nextSegGens,
          obs,
          () -> {
            setLiveStateLocked(
                finalNg,
                finalNewLg,
                finalWl != null ? finalWl.file() : null,
                finalWl != null ? finalWl.len() : 0L);
            segs.addAll(built);
            live.popFrontN(totalN);
          },
          () -> {
            if (finalWl != null) closeQuietly(finalWl.file());
            if (finalNewLg > 0) removeGen(dir, new GenRef(true, finalNewLg));
            cleanupBuilt.run();
          });
    }

    private void compactLocked() throws IOException {
      while (true) {
        final CompactPick pick = pickCompactGroup(segs, maxSegBytes, maxSegTxs, compactFanin);
        if (pick == null) return;
        final long mergedId = nextGen;
        final long ng = mergedId + 1L;
        final HistorySegment merged = mergeSegments(dir, mergedId, pick.group());
        final int idx = pick.idxStart();
        final int count = pick.group().size();
        final long[] nextSegGens = new long[segs.size() - count + 1];
        for (int i = 0; i < idx; i++) nextSegGens[i] = segs.get(i).id;
        nextSegGens[idx] = mergedId;
        for (int i = idx + count; i < segs.size(); i++) {
          nextSegGens[i - count + 1] = segs.get(i).id;
        }
        final List<GenRef> obs = new ArrayList<>(count);
        for (final HistorySegment s : pick.group()) obs.add(new GenRef(false, s.id));
        publishManifestLocked(
            ng,
            liveGen,
            nextSegGens,
            obs,
            () -> {
              this.nextGen = ng;
              segs.subList(idx, idx + count).clear();
              segs.add(idx, merged);
              for (final HistorySegment s : pick.group()) s.close();
            },
            () -> {
              merged.close();
              HistorySegment.removeFiles(dir, mergedId);
            });
      }
    }

    public void rollbackTo(final long keepBlock) throws IOException {
      rw.writeLock().lock();
      try {
        requireWritableLocked();
        flushDirtyDirLocked();
        rollbackToLocked(keepBlock, keepBlock >= startBlock);
        if (anchor != null && hashlessBoundaryLocked() != anchor.block()) {
          anchor = null;
          clearAnchor(dir);
        }
      } finally {
        rw.writeLock().unlock();
      }
    }

    private void rollbackToLocked(final long keepBlk, final boolean hasKeep) throws IOException {
      final boolean shallow =
          hasKeep
              ? (segs.isEmpty()
                  ? keepBlk >= startBlock
                  : keepBlk >= segs.get(segs.size() - 1).hiBlock)
              : segs.isEmpty();
      final long oldLg = liveGen;
      if (shallow) {
        if (live.isEmpty() || (hasKeep && live.hiBlock() <= keepBlk)) return;
        int keepCount = 0;
        if (hasKeep) {
          while (keepCount < live.size() && live.blocks.get(keepCount).ref.number() <= keepBlk) {
            keepCount++;
          }
        }
        long ng = nextGen;
        long newLg = 0L;
        WrittenLive wl = null;
        if (keepCount > 0) {
          newLg = ng++;
          wl =
              writeNewLiveLog(
                  dir,
                  newLg,
                  segNextLoLocked(),
                  live.blocks.subList(0, keepCount),
                  "live.rollback.write");
        }
        final List<GenRef> obs = oldLg > 0 ? List.of(new GenRef(true, oldLg)) : List.of();
        final long finalNg = ng;
        final long finalNewLg = newLg;
        final WrittenLive finalWl = wl;
        publishManifestLocked(
            finalNg,
            finalNewLg,
            segIdsLocked(),
            obs,
            () -> {
              setLiveStateLocked(
                  finalNg,
                  finalNewLg,
                  finalWl != null ? finalWl.file() : null,
                  finalWl != null ? finalWl.len() : 0L);
              if (hasKeep) live.rollbackRam(keepBlk);
              else live.clear();
            },
            () -> {
              if (finalWl != null) closeQuietly(finalWl.file());
              if (finalNewLg > 0) removeGen(dir, new GenRef(true, finalNewLg));
            });
        return;
      }
      int keepSegs = 0;
      if (hasKeep) {
        while (keepSegs < segs.size() && segs.get(keepSegs).hiBlock <= keepBlk) keepSegs++;
      }
      final long[] nextSegGens = new long[keepSegs];
      for (int i = 0; i < keepSegs; i++) nextSegGens[i] = segs.get(i).id;
      final List<GenRef> obs = new ArrayList<>(segs.size() - keepSegs + 1);
      final List<HistorySegment> dropped = new ArrayList<>(segs.subList(keepSegs, segs.size()));
      for (final HistorySegment s : dropped) obs.add(new GenRef(false, s.id));
      if (oldLg > 0) obs.add(new GenRef(true, oldLg));
      final long ng = nextGen;
      final int finalKeepSegs = keepSegs;
      publishManifestLocked(
          ng,
          0L,
          nextSegGens,
          obs,
          () -> {
            live.clear();
            setLiveStateLocked(ng, 0L, null, 0L);
            segs.subList(finalKeepSegs, segs.size()).clear();
            for (final HistorySegment s : dropped) s.close();
          },
          () -> {});
    }

    public long reconcile(final long headNum, final LongFunction<byte[]> getHash)
        throws IOException {
      rw.writeLock().lock();
      try {
        requireWritableLocked();
        flushDirtyDirLocked();
        final long hi = syncedHiLocked();
        if (hi < 0L) return startBlock;
        final long hb = hashlessBoundaryLocked();
        // A syncing node cannot establish a fork below the imported snapshot yet.
        if (hb >= 0L && headNum < hb) return nextBlockLocked();
        if (headNum < startBlock) {
          rollbackToLocked(0L, false);
          anchor = null;
          clearAnchor(dir);
          return startBlock;
        }
        final long checkHi = Math.min(hi, headNum);
        if (!live.isEmpty() && checkHi >= live.loBlock()) {
          final long liveLo = live.loBlock();
          for (long b = checkHi; b >= liveLo; b--) {
            final byte[] canon = getHash.apply(b);
            if (canon == null) throw new IOException("canonical hash unavailable at block " + b);
            if (Arrays.equals(canon, live.getBlock(b).ref.hash())) {
              if (b < hi) rollbackToLocked(b, true);
              healAnchorLocked(hb);
              return b + 1L;
            }
          }
        }
        for (int i = segs.size() - 1; i >= 0; i--) {
          final HistorySegment seg = segs.get(i);
          if (seg.loBlock > checkHi) continue;
          final long top = Math.min(checkHi, seg.hiBlock);
          if (isZero32(seg.hiHash)) {
            if (hb == seg.hiBlock && checkHi >= seg.hiBlock) {
              final long b = seg.hiBlock;
              final byte[] canon = getHash.apply(b);
              if (canon == null) throw new IOException("canonical hash unavailable at block " + b);
              final byte[] exp = hashlessAnchorHashLocked(b);
              if (exp != null) {
                if (Arrays.equals(canon, exp)) {
                  if (anchor == null || anchor.block() != b || !Arrays.equals(anchor.hash(), exp)) {
                    saveAnchor(dir, b, exp);
                    anchor = new Anchor(b, exp.clone());
                  }
                  if (b < hi) rollbackToLocked(b, true);
                  return b + 1L;
                }
              } else {
                saveAnchor(dir, b, canon);
                anchor = new Anchor(b, canon.clone());
                return b + 1L;
              }
            }
            break;
          }
          if (top == seg.hiBlock) {
            final byte[] canon = getHash.apply(top);
            if (canon == null) throw new IOException("canonical hash unavailable at block " + top);
            if (Arrays.equals(canon, seg.hiHash)) {
              if (top < hi) rollbackToLocked(top, true);
              healAnchorLocked(hb);
              return top + 1L;
            }
          } else {
            final BlockRef ref = seg.blockRefAt(top);
            if (ref != null) {
              final byte[] canon = getHash.apply(top);
              if (canon == null)
                throw new IOException("canonical hash unavailable at block " + top);
              if (Arrays.equals(canon, ref.hash())) {
                final boolean hasKeep = seg.loBlock > startBlock;
                rollbackToLocked(hasKeep ? seg.loBlock - 1L : 0L, hasKeep);
                healAnchorLocked(hashlessBoundaryLocked());
                return nextBlockLocked();
              }
            }
          }
        }
        rollbackToLocked(0L, false);
        anchor = null;
        clearAnchor(dir);
        return startBlock;
      } finally {
        rw.writeLock().unlock();
      }
    }

    public boolean coversRange(
        final long lo,
        final long hi,
        final boolean needTraces,
        final LongFunction<byte[]> getHash) {
      rw.readLock().lock();
      try {
        return coversRangeLocked(lo, hi, needTraces, getHash);
      } finally {
        rw.readLock().unlock();
      }
    }

    public record CandidateBatch(List<BlockTx> items, long lastBlock, boolean hasMore) {}

    private boolean coversRangeLocked(
        final long loIn,
        final long hi,
        final boolean needTraces,
        final LongFunction<byte[]> getHash) {
      long lo = loIn;
      if (lo > hi) return true;
      if (lo == 0L) {
        if (getHash.apply(0L) == null) return false;
        if (hi == 0L) return true;
        if (startBlock == 1L) lo = 1L;
      }
      final long idxHi = syncedHiLocked();
      if (idxHi < 0L || lo < startBlock || hi > idxHi) return false;
      final long hb = hashlessBoundaryLocked();
      if (hb >= 0L) {
        final byte[] ah = hashlessAnchorHashLocked(hb);
        if (ah == null) return false;
        final byte[] canonHb = getHash.apply(hb);
        if (canonHb == null || !Arrays.equals(canonHb, ah)) return false;
      }
      if (!checkHashLocked(idxHi, hb, getHash)) return false;
      if (hi != idxHi && !checkHashLocked(hi, hb, getHash)) return false;
      if (lo != hi && lo != idxHi && !checkHashLocked(lo, hb, getHash)) return false;
      int l = 0, r = segs.size();
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (segs.get(m).hiBlock < lo) l = m + 1;
        else r = m;
      }
      for (int i = l; i < segs.size(); i++) {
        final HistorySegment seg = segs.get(i);
        if (seg.loBlock > hi) break;
        if (needTraces && !seg.allTracedIn(lo, hi)) return false;
        if (seg.hiBlock != idxHi && seg.hiBlock != hi && seg.hiBlock != lo) {
          if (!checkHashLocked(seg.hiBlock, hb, getHash)) return false;
        }
      }
      if (needTraces && !live.isEmpty()) {
        final long a = Math.max(lo, live.loBlock());
        final long b = Math.min(hi, live.hiBlock());
        if (a <= b && !live.allTracedIn(a, b)) return false;
      }
      return true;
    }

    private boolean checkHashLocked(
        final long blk, final long hb, final LongFunction<byte[]> getHash) {
      if (hb >= 0L && blk <= hb) return true;
      final byte[] stored = storedHashAtLocked(blk);
      if (stored == null) return false;
      final byte[] canon = getHash.apply(blk);
      return canon != null && Arrays.equals(canon, stored);
    }

    public List<BlockTx> queryCandidatesChecked(
        final List<long[]> clauses,
        final long fromBlock,
        final long toBlock,
        final boolean desc,
        final boolean needTraces,
        final LongFunction<byte[]> getHash) {
      final CandidateBatch b =
          queryCandidatesBatchChecked(clauses, fromBlock, toBlock, desc, needTraces, 0, getHash);
      return b == null ? null : b.items();
    }

    public CandidateBatch queryCandidatesBatchChecked(
        final List<long[]> clauses,
        final long fromBlock,
        final long toBlock,
        final boolean desc,
        final boolean needTraces,
        final int maxBlocks,
        final LongFunction<byte[]> getHash) {
      if (clauses == null || clauses.isEmpty()) return null;
      return queryCandidatesBatchPlanChecked(
          (flags, allTraced) -> clauses, fromBlock, toBlock, desc, needTraces, maxBlocks, getHash);
    }

    public CandidateBatch queryCandidatesBatchPlanChecked(
        final ClausePlan plan,
        final long fromBlock,
        final long toBlock,
        final boolean desc,
        final boolean needTraces,
        final int maxBlocks,
        final LongFunction<byte[]> getHash) {
      if (plan == null) return null;
      rw.readLock().lock();
      try {
        if (!coversRangeLocked(fromBlock, toBlock, needTraces, getHash)) return null;
        final HistorySegment.BlockBatchState batch =
            queryCandidatesBatchPlanLocked(plan, fromBlock, toBlock, desc, maxBlocks);
        if (batch == null) return null;
        return new CandidateBatch(batch.out, batch.lastBlock, batch.stopped);
      } finally {
        rw.readLock().unlock();
      }
    }

    public List<BlockTx> queryCandidates(
        final List<long[]> clauses, final long fromBlock, final long toBlock, final boolean desc) {
      rw.readLock().lock();
      try {
        final HistorySegment.BlockBatchState batch =
            queryCandidatesBatchPlanLocked((fl, tr) -> clauses, fromBlock, toBlock, desc, 0);
        return batch == null ? List.of() : batch.out;
      } finally {
        rw.readLock().unlock();
      }
    }

    private HistorySegment.BlockBatchState queryCandidatesBatchPlanLocked(
        final ClausePlan plan,
        final long fromBlockIn,
        final long toBlock,
        final boolean desc,
        final int maxBlocks) {
      final HistorySegment.BlockBatchState batch =
          new HistorySegment.BlockBatchState(new ArrayList<>(), maxBlocks);
      long fromBlock = fromBlockIn;
      if (fromBlock == 0L && startBlock == 1L) fromBlock = 1L;
      if (fromBlock > toBlock) {
        final List<long[]> check = plan.plan(0, true);
        return (check == null || check.isEmpty()) ? null : batch;
      }
      int l = 0, r = segs.size();
      while (l < r) {
        final int m = l + ((r - l) >>> 1);
        if (segs.get(m).hiBlock < fromBlock) l = m + 1;
        else r = m;
      }
      final List<HistorySegment> hitSegs = new ArrayList<>();
      final List<List<long[]>> segClauses = new ArrayList<>();
      for (int i = l; i < segs.size(); i++) {
        final HistorySegment seg = segs.get(i);
        if (seg.loBlock > toBlock) break;
        final List<long[]> cl = plan.plan(seg.flags, seg.allTracedIn(fromBlock, toBlock));
        if (cl == null || cl.isEmpty()) return null;
        hitSegs.add(seg);
        segClauses.add(cl);
      }
      List<long[]> liveClauses = null;
      long liveA = 0L, liveB = -1L;
      if (!live.isEmpty()) {
        liveA = Math.max(fromBlock, live.loBlock());
        liveB = Math.min(toBlock, live.hiBlock());
        if (liveA <= liveB) {
          liveClauses = plan.plan(0, live.allTracedIn(liveA, liveB));
          if (liveClauses == null || liveClauses.isEmpty()) return null;
        }
      }
      if (hitSegs.isEmpty() && liveClauses == null) {
        final List<long[]> check = plan.plan(0, true);
        return (check == null || check.isEmpty()) ? null : batch;
      }
      if (desc) {
        if (liveClauses != null) live.queryClauseTxsBatch(liveClauses, liveA, liveB, true, batch);
        for (int i = hitSegs.size() - 1; i >= 0 && !batch.stopped; i--) {
          hitSegs.get(i).queryClauseTxsBatch(segClauses.get(i), fromBlock, toBlock, true, batch);
        }
      } else {
        for (int i = 0; i < hitSegs.size() && !batch.stopped; i++) {
          hitSegs.get(i).queryClauseTxsBatch(segClauses.get(i), fromBlock, toBlock, false, batch);
        }
        if (!batch.stopped && liveClauses != null) {
          live.queryClauseTxsBatch(liveClauses, liveA, liveB, false, batch);
        }
      }
      return batch;
    }
  }
}
