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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Mip16IndexTest {

  private static byte[] testHash(final long b, final byte branch) {
    final byte[] h = new byte[32];
    h[0] = branch;
    ByteBuffer.wrap(h, 1, 8).order(ByteOrder.LITTLE_ENDIAN).putLong(b);
    h[31] = (byte) 0xaa;
    return h;
  }

  private static Mip16Index.BlockEvent testEvent(
      final long b,
      final byte branch,
      final byte[] parent,
      final boolean traced,
      final int txCount,
      final List<Mip16Index.Posting> posts) {
    final byte[] miner = new byte[20];
    miner[0] = 0x11;
    return new Mip16Index.BlockEvent(
        b, testHash(b, branch), parent, miner, 1_700_000_000L + b * 12L, traced, txCount, posts);
  }

  @Test
  void crc32cCombineMatchesFullChecksum() {
    final byte[] a = "hello-hist0003-prefix-".repeat(97).getBytes(StandardCharsets.UTF_8);
    final byte[] b = "world-slots-suffix-123".repeat(131).getBytes(StandardCharsets.UTF_8);
    final byte[] all = new byte[a.length + b.length];
    System.arraycopy(a, 0, all, 0, a.length);
    System.arraycopy(b, 0, all, a.length, b.length);
    assertEquals(
        Mip16Index.crc32c(all),
        Mip16Index.crc32cCombine(Mip16Index.crc32c(a), Mip16Index.crc32c(b), b.length));
  }

  @Test
  void threeWayChunksZeroCopyMergeAndQueries(@TempDir final Path dir) throws Exception {
    final byte[] a1 = new byte[20];
    a1[0] = 1;
    final byte[] a2 = new byte[20];
    a2[0] = 2;
    final byte[] a3 = new byte[20];
    a3[0] = 3;
    final byte[] a4 = new byte[20];
    a4[0] = 4;
    final byte[] a5 = new byte[20];
    a5[0] = 5;
    final long kInline1 = Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, a1);
    final long kInline2 = Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, a2);
    final long kFlat = Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, a3);
    final long kDense = Mip16Index.hashTagAddr(Mip16Index.TAG_LOG_ADDR, a4);
    final long kMed = Mip16Index.hashTagAddr(Mip16Index.TAG_LOG_ADDR, a5);

    final Map<Long, byte[]> hashes = new HashMap<>();
    final List<Mip16Index.BlockTx> want = new ArrayList<>();
    byte[] prev = new byte[32];

    try (Mip16Index.Engine eng =
        Mip16Index.Engine.open(
            dir,
            1L,
            32,
            8,
            Mip16Index.Engine.DEFAULT_MAX_SEG_BYTES,
            Mip16Index.Engine.DEFAULT_MAX_SEG_TXS,
            4,
            true)) {
      for (long b = 1; b <= 200; b++) {
        final List<Mip16Index.Posting> posts = new ArrayList<>();
        for (int ti = 0; ti < 10; ti++) {
          final long g = (b - 1) * 10 + ti;
          posts.add(new Mip16Index.Posting(kDense, ti));
          if (g % 25 == 0) {
            posts.add(new Mip16Index.Posting(kMed, ti));
            want.add(new Mip16Index.BlockTx(b, ti));
          }
        }
        if (b == 5) posts.add(new Mip16Index.Posting(kInline1, 3));
        if (b == 7) {
          posts.add(new Mip16Index.Posting(kInline2, 1));
          posts.add(new Mip16Index.Posting(kInline2, 4));
        }
        if (b >= 10 && b < 20) posts.add(new Mip16Index.Posting(kFlat, 2));
        final var ev = testEvent(b, (byte) 1, prev, b != 150, 10, posts);
        prev = ev.blockHash;
        hashes.put(b, ev.blockHash);
        eng.pushBlock(ev);
      }
      eng.verifyIntegrity();
      assertTrue(eng.segmentCount() <= 3, "expected 4-way merge, got " + eng.segmentCount());

      assertThrows(IOException.class, () -> Mip16Index.Engine.open(dir, 1L));
      try (Mip16Index.Engine ro = Mip16Index.Engine.openReadOnly(dir)) {
        assertFalse(eng.coversRange(1, 200, true, hashes::get));
        assertTrue(eng.coversRange(1, 149, true, hashes::get));
        assertTrue(eng.coversRange(151, 200, true, hashes::get));

        final List<long[]> clauses = List.of(new long[] {kDense}, new long[] {kMed});
        final var asc = eng.queryCandidatesChecked(clauses, 1, 200, false, false, hashes::get);
        assertEquals(want, asc);
        final var wantDesc = new ArrayList<>(want);
        Collections.reverse(wantDesc);
        assertEquals(wantDesc, ro.queryCandidates(clauses, 1, 200, true));
        assertEquals(
            List.of(new Mip16Index.BlockTx(5, 3)),
            ro.queryCandidates(List.of(new long[] {kInline1}), 1, 200, false));
        assertEquals(
            List.of(new Mip16Index.BlockTx(7, 4), new Mip16Index.BlockTx(7, 1)),
            ro.queryCandidates(List.of(new long[] {kInline2}), 1, 200, true));
        assertEquals(10, ro.queryCandidates(List.of(new long[] {kFlat}), 1, 200, false).size());
        assertEquals(
            List.of(
                new Mip16Index.BlockTx(5, 3),
                new Mip16Index.BlockTx(7, 1),
                new Mip16Index.BlockTx(7, 4)),
            ro.queryCandidates(List.of(new long[] {kInline1, kInline2}), 1, 200, false));
      }
    }
  }

  @Test
  void failpointsTornWalReorgsAndGcSafety(@TempDir final Path dir) throws Exception {
    final Path unrelated = dir.resolve("keep-me.txt");
    Files.writeString(unrelated, "do not touch");
    final byte[] addr = new byte[20];
    addr[0] = 0x42;
    final long k = Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, addr);
    final Map<Long, byte[]> hashes = new HashMap<>();
    byte[] prev = new byte[32];

    try (Mip16Index.Engine eng =
        Mip16Index.Engine.open(
            dir, 1L, 8, 4, Mip16Index.Engine.DEFAULT_MAX_SEG_BYTES, 15L, 4, true)) {
      for (long b = 1; b <= 10; b++) {
        final var ev = testEvent(b, (byte) 1, prev, true, 5, List.of(new Mip16Index.Posting(k, 1)));
        prev = ev.blockHash;
        hashes.put(b, ev.blockHash);
        eng.pushBlock(ev);
      }

      // 1. live.sync failure -> torn tail heals on next push via rotation
      Mip16Index.failPointHook =
          op -> {
            if ("live.sync".equals(op)) {
              Mip16Index.failPointHook = null;
              throw new IOException("injected live.sync");
            }
          };
      final var ev11 =
          testEvent(11, (byte) 1, prev, true, 5, List.of(new Mip16Index.Posting(k, 0)));
      assertThrows(IOException.class, () -> eng.pushBlock(ev11));
      eng.pushBlock(ev11);
      prev = ev11.blockHash;
      hashes.put(11L, ev11.blockHash);

      // 2. manifest.syncdir failure -> preserves old live log until next op succeeds
      Mip16Index.failPointHook =
          op -> {
            if ("manifest.syncdir".equals(op)) {
              Mip16Index.failPointHook = null;
              throw new IOException("injected manifest.syncdir");
            }
          };
      assertThrows(IOException.class, eng::flushSealed);
      final var ev12 =
          testEvent(12, (byte) 1, prev, true, 5, List.of(new Mip16Index.Posting(k, 1)));
      eng.pushBlock(ev12);
      hashes.put(12L, ev12.blockHash);

      // 3. Unavailable hash during reconcile does NOT delete index
      assertThrows(IOException.class, () -> eng.reconcile(12L, n -> null));
      assertEquals(12L, eng.indexedRange()[1]);

      // 4. Reorg at block 11
      hashes.put(11L, testHash(11L, (byte) 2));
      hashes.remove(12L);
      final long next = eng.reconcile(11L, hashes::get);
      assertTrue(next <= 11L);
      eng.verifyIntegrity();
    } finally {
      Mip16Index.failPointHook = null;
    }

    // Append torn garbage to any active live log & reopen cleanly
    try (var ds = Files.newDirectoryStream(dir, "live.*.log")) {
      for (final Path lp : ds) {
        Files.write(
            lp, new byte[] {1, 1, 0, 0, (byte) 0xde, (byte) 0xad}, StandardOpenOption.APPEND);
      }
    }
    try (Mip16Index.Engine eng2 = Mip16Index.Engine.open(dir, 1L)) {
      assertNotNull(eng2.indexedRange());
      eng2.verifyIntegrity();
    }
    assertEquals("do not touch", Files.readString(unrelated));
  }

  @Test
  void genesisCoverageAndBatchStreaming(@TempDir final Path dir) throws Exception {
    final byte[] a = new byte[20];
    a[0] = 0x42;
    final long k = Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, a);
    final Map<Long, byte[]> hashes = new HashMap<>();
    hashes.put(0L, testHash(0L, (byte) 1));
    byte[] prev = hashes.get(0L);
    try (Mip16Index.Engine eng =
        Mip16Index.Engine.open(
            dir,
            1L,
            8,
            4,
            Mip16Index.Engine.DEFAULT_MAX_SEG_BYTES,
            Mip16Index.Engine.DEFAULT_MAX_SEG_TXS,
            4,
            true)) {
      for (long b = 1; b <= 30; b++) {
        final List<Mip16Index.Posting> posts =
            (b % 2 == 0)
                ? List.of(new Mip16Index.Posting(k, 0), new Mip16Index.Posting(k, 2))
                : List.of();
        final var ev = testEvent(b, (byte) 1, prev, true, 3, posts);
        prev = ev.blockHash;
        hashes.put(b, ev.blockHash);
        eng.pushBlock(ev);
      }
      final List<long[]> clauses = List.of(new long[] {k});
      final var c0 = eng.queryCandidatesChecked(clauses, 0L, 0L, false, false, hashes::get);
      assertNotNull(c0);
      assertEquals(0, c0.size());
      final var fullAsc = eng.queryCandidatesChecked(clauses, 0L, 30L, false, true, hashes::get);
      final var fullDesc = eng.queryCandidatesChecked(clauses, 0L, 30L, true, true, hashes::get);
      assertNotNull(fullAsc);
      assertNotNull(fullDesc);
      assertEquals(30, fullAsc.size());
      assertEquals(30, fullDesc.size());

      for (final int maxBlocks : new int[] {1, 2, 5, 15, 32}) {
        for (final boolean desc : new boolean[] {false, true}) {
          final var want = desc ? fullDesc : fullAsc;
          final List<Mip16Index.BlockTx> got = new ArrayList<>();
          long curLo = 0L;
          long curHi = 30L;
          int batches = 0;
          while (true) {
            batches++;
            final var batch =
                eng.queryCandidatesBatchChecked(
                    clauses, curLo, curHi, desc, true, maxBlocks, hashes::get);
            assertNotNull(batch);
            got.addAll(batch.items());
            if (!batch.hasMore()) break;
            if (desc) curHi = batch.lastBlock() - 1L;
            else curLo = batch.lastBlock() + 1L;
          }
          assertEquals(want, got);
          if (maxBlocks == 1) assertEquals(15, batches);
          if (maxBlocks == 15) assertEquals(1, batches);
        }
      }
    }
  }

  @Test
  void invalidAnchorPreventsOpen(@TempDir final Path dir) throws Exception {
    final Path path = dir.resolve("anchor.json");
    Mip16Index.saveAnchor(dir, 4L, testHash(4L, (byte) 1));
    final String raw = Files.readString(path);
    for (final int end : new int[] {raw.length() / 2, raw.length() - 1}) {
      Files.writeString(path, raw.substring(0, end));
      assertThrows(IOException.class, () -> Mip16Index.Engine.open(dir, 1L));
      assertThrows(IOException.class, () -> Mip16Index.Engine.openReadOnly(dir));
    }
  }

  @Test
  void cdnSnapshotAnchorAndMixedLiveQuery(@TempDir final Path dir) throws Exception {
    final byte[] addrA = new byte[20];
    final byte[] addrB = new byte[20];
    final byte[] t0 = new byte[32];
    final byte[] t1 = new byte[32];
    java.util.Arrays.fill(addrA, (byte) 0xa1);
    java.util.Arrays.fill(addrB, (byte) 0xb2);
    java.util.Arrays.fill(t0, (byte) 0x11);
    java.util.Arrays.fill(t1, (byte) 0x22);

    // Build hashless CDN segment 0..=4 with HIST_FLAG_UNTYPED_TOPICS | HIST_FLAG_NO_TX (no .blk).
    final List<Mip16Index.BlockEvent> cdnEvents = new ArrayList<>();
    for (long b = 0; b <= 4; b++) {
      final List<Mip16Index.Posting> posts =
          b == 2
              ? List.of(
                  new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_LOG_ADDR, addrA), 1),
                  new Mip16Index.Posting(Mip16Index.hashTagTopicAny(t0), 1),
                  new Mip16Index.Posting(Mip16Index.hashTagTopicAny(t1), 1),
                  new Mip16Index.Posting(
                      Mip16Index.hashTagAddr(Mip16Index.TAG_TRACE_FROM, addrB), 1))
              : List.of();
      cdnEvents.add(
          new Mip16Index.BlockEvent(
              b, new byte[32], new byte[32], new byte[20], 0L, true, b == 0 ? 0 : 2, posts));
    }
    Mip16Index.buildCdnSnapshotForTest(
        dir, 1L, cdnEvents, Mip16Index.HIST_FLAG_UNTYPED_TOPICS | Mip16Index.HIST_FLAG_NO_TX);
    Mip16Index.saveAnchor(dir, 3L, testHash(3L, (byte) 1));
    assertThrows(IOException.class, () -> Mip16Index.Engine.open(dir, 0L));
    Files.delete(dir.resolve("anchor.json"));
    try (Mip16Index.Engine waiting = Mip16Index.Engine.open(dir, 0L)) {
      assertEquals(5L, waiting.reconcile(3L, n -> null));
    }

    final Map<Long, byte[]> hashes = new HashMap<>();
    for (long b = 0; b <= 8; b++) hashes.put(b, testHash(b, (byte) 1));

    try (Mip16Index.Engine eng =
        Mip16Index.Engine.open(
            dir,
            0L,
            2,
            1,
            Mip16Index.Engine.DEFAULT_MAX_SEG_BYTES,
            Mip16Index.Engine.DEFAULT_MAX_SEG_TXS,
            4,
            true)) {
      assertArrayEquals(new long[] {0L, 4L}, eng.indexedRange());
      assertFalse(eng.coversRange(0L, 4L, false, hashes::get));
      assertEquals(5L, eng.reconcile(8L, hashes::get));
      assertNotNull(Mip16Index.readAnchor(dir));
      assertEquals(4L, Mip16Index.readAnchor(dir).block());
      assertArrayEquals(hashes.get(4L), Mip16Index.readAnchor(dir).hash());
      assertTrue(eng.coversRange(0L, 4L, true, hashes::get));

      for (long b = 5; b <= 8; b++) {
        final List<Mip16Index.Posting> posts = new ArrayList<>();
        if (b == 6 || b == 8) {
          final int ti = b == 6 ? 0 : 1;
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_LOG_ADDR, addrA), ti));
          posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddrT0(addrA, t0), ti));
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagT0Ti(Mip16Index.TAG_LOG_T0_T1, t0, t1), ti));
          posts.add(new Mip16Index.Posting(Mip16Index.hashTagTopic(0, t0), ti));
          posts.add(new Mip16Index.Posting(Mip16Index.hashTagTopic(1, t1), ti));
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, addrB), ti));
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TRACE_FROM, addrB), ti));
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_ETH_OUT, addrB), ti));
        }
        eng.pushBlock(testEvent(b, (byte) 1, hashes.get(b - 1L), true, 2, posts));
      }
      assertTrue(eng.segmentCount() >= 2);

      final List<Mip16Index.BlockTx> want =
          List.of(
              new Mip16Index.BlockTx(2L, 1),
              new Mip16Index.BlockTx(6L, 0),
              new Mip16Index.BlockTx(8L, 1));
      final List<Mip16Index.BlockTx> wantDesc = List.of(want.get(2), want.get(1), want.get(0));
      final List<List<byte[]>> topics = List.of(List.of(t0), List.of(t1));

      for (final boolean desc : new boolean[] {false, true}) {
        final var exp = desc ? wantDesc : want;
        final var logs =
            eng.queryCandidatesBatchPlanChecked(
                (fl, tr) -> Mip16Index.buildLogClauses(fl, List.of(addrA), topics),
                0L,
                8L,
                desc,
                false,
                64,
                hashes::get);
        assertNotNull(logs);
        assertEquals(exp, logs.items());
        final var txs =
            eng.queryCandidatesBatchPlanChecked(
                (fl, tr) -> Mip16Index.buildTxClauses(fl, tr, List.of(addrB), null, null),
                0L,
                8L,
                desc,
                false,
                64,
                hashes::get);
        assertNotNull(txs);
        assertEquals(exp, txs.items());
        final var xfers =
            eng.queryCandidatesBatchPlanChecked(
                (fl, tr) -> Mip16Index.buildFrameClauses(fl, true, List.of(addrB), null, null),
                0L,
                8L,
                desc,
                true,
                64,
                hashes::get);
        assertNotNull(xfers);
        assertEquals(exp, xfers.items());
      }

      // Boundary reorg preserves CDN snapshot.
      hashes.put(5L, testHash(5L, (byte) 2));
      assertEquals(5L, eng.reconcile(5L, hashes::get));
      assertArrayEquals(new long[] {0L, 4L}, eng.indexedRange());

      // Fork below anchor rejects reads and resets on reconcile.
      hashes.put(4L, testHash(4L, (byte) 9));
      assertFalse(eng.coversRange(0L, 4L, false, hashes::get));
      assertEquals(0L, eng.reconcile(5L, hashes::get));
      assertNull(eng.indexedRange());
      assertNull(Mip16Index.readAnchor(dir));
    }
  }

  private static byte[] parseHexBytes(final String s) {
    final byte[] out = new byte[s.length() / 2];
    for (int i = 0; i < out.length; i++) {
      out[i] = (byte) Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16);
    }
    return out;
  }

  @Test
  void crossOpenEnvFixture() throws Exception {
    final String env = System.getenv("MIP16_CROSS_DIR");
    if (env == null || env.isEmpty()) return;
    final Path dir = Path.of(env);
    try (Mip16Index.Engine eng = Mip16Index.Engine.openReadOnly(dir)) {
      eng.verifyIntegrity();
      final long[] rng = eng.indexedRange();
      assertNotNull(rng);
      assertTrue(rng[1] >= rng[0]);
      final Path qPath = dir.resolve("queries.txt");
      final Path bPath = dir.resolve("blocks.txt");
      if (Files.exists(qPath) && Files.exists(bPath)) {
        final Map<Long, byte[]> hashes = new HashMap<>();
        for (final String line : Files.readAllLines(bPath)) {
          if (line.isBlank()) continue;
          final String[] p = line.trim().split("\\s+", -1);
          hashes.put(Long.parseLong(p[0]), parseHexBytes(p[1]));
        }
        int checked = 0;
        for (final String line : Files.readAllLines(qPath)) {
          if (line.isBlank() || line.startsWith("#")) continue;
          final String[] p = line.trim().split("\\s+", -1);
          final String kind = p[0];
          final long lo = Long.parseLong(p[1]);
          final long hi = Long.parseLong(p[2]);
          final boolean desc = "1".equals(p[3]);
          final String arg = p[4];
          final List<Mip16Index.BlockTx> want = new ArrayList<>();
          if (!"-".equals(p[5])) {
            for (final String pair : p[5].split(",", -1)) {
              final String[] bt = pair.split(":", -1);
              want.add(new Mip16Index.BlockTx(Long.parseLong(bt[0]), Integer.parseInt(bt[1])));
            }
          }
          final Mip16Index.Engine.CandidateBatch batch;
          if ("log".equals(kind)) {
            final String[] parts = arg.split(":", -1);
            final byte[] addr = parseHexBytes(parts[0]);
            final List<List<byte[]>> topics =
                List.of(List.of(parseHexBytes(parts[1])), List.of(parseHexBytes(parts[2])));
            batch =
                eng.queryCandidatesBatchPlanChecked(
                    (fl, tr) -> Mip16Index.buildLogClauses(fl, List.of(addr), topics),
                    lo,
                    hi,
                    desc,
                    false,
                    64,
                    hashes::get);
          } else if ("tx".equals(kind)) {
            final byte[] from = parseHexBytes(arg);
            batch =
                eng.queryCandidatesBatchPlanChecked(
                    (fl, tr) -> Mip16Index.buildTxClauses(fl, tr, List.of(from), null, null),
                    lo,
                    hi,
                    desc,
                    false,
                    64,
                    hashes::get);
          } else {
            final byte[] from = parseHexBytes(arg);
            batch =
                eng.queryCandidatesBatchPlanChecked(
                    (fl, tr) -> Mip16Index.buildFrameClauses(fl, true, List.of(from), null, null),
                    lo,
                    hi,
                    desc,
                    true,
                    64,
                    hashes::get);
          }
          assertNotNull(batch, "query rejected: " + line);
          assertEquals(want, batch.items(), "query mismatch: " + line);
          checked++;
        }
        assertTrue(checked > 0);
      }
    }
  }

  @Test
  void setStartBlockIfEmpty(@TempDir final Path dir) throws Exception {
    try (Mip16Index.Engine eng = Mip16Index.Engine.open(dir, 1L)) {
      assertNull(eng.indexedRange());
      eng.setStartBlockIfEmpty(50L);
      assertEquals(50L, eng.reconcile(60L, n -> null));
      eng.setStartBlockIfEmpty(10L);
      assertEquals(50L, eng.reconcile(60L, n -> null));
      eng.pushBlock(testEvent(50L, (byte) 1, testHash(49L, (byte) 1), true, 0, List.of()));
      eng.setStartBlockIfEmpty(100L);
      assertArrayEquals(new long[] {50L, 50L}, eng.indexedRange());
    }
  }
}
