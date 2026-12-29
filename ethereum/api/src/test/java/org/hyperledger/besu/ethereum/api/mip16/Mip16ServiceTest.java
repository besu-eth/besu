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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.BlockResultFactory;
import org.hyperledger.besu.ethereum.api.query.BlockWithMetadata;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.api.query.TransactionReceiptWithMetadata;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Mip16ServiceTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static Hash mkHash(final long n, final byte tag) {
    final byte[] b = new byte[32];
    b[0] = tag;
    b[31] = (byte) n;
    return Hash.wrap(Bytes32.wrap(b));
  }

  private static BlockHeader realHeader(final long n, final Hash parent) {
    return new BlockHeaderTestFixture()
        .number(n)
        .parentHash(parent)
        .stateRoot(mkHash(n, (byte) 0x77))
        .coinbase(Address.fromHexString("0x0000000000000000000000000000000000000011"))
        .timestamp(1_700_000_000L + n * 12L)
        .buildHeader();
  }

  private static Block mockBlock(
      final BlockHeader hdr, final Hash hash, final List<Transaction> txs) {
    final BlockBody body = mock(BlockBody.class);
    lenient().when(body.getTransactions()).thenReturn(txs);
    final Block blk = mock(Block.class);
    lenient().when(blk.getHeader()).thenReturn(hdr);
    lenient().when(blk.getBody()).thenReturn(body);
    lenient().when(blk.getHash()).thenReturn(hash);
    return blk;
  }

  @Test
  void skipNonemptyBlockWithPrunedReceiptBatch(@TempDir final Path dir) throws Exception {
    final Blockchain blockchain = mock(Blockchain.class);
    final ProtocolSchedule schedule = mock(ProtocolSchedule.class);
    final BlockchainQueries queries =
        new BlockchainQueries(schedule, blockchain, mock(WorldStateArchive.class), null);
    when(blockchain.getChainHeadBlockNumber()).thenReturn(2L);
    when(blockchain.getEarliestBlockNumber()).thenReturn(Optional.of(1L));
    Hash parent = Hash.ZERO;
    for (long n = 1; n <= 2; n++) {
      final BlockHeader header = realHeader(n, parent);
      final Hash hash = header.getHash();
      final Block block =
          mockBlock(header, hash, n == 1 ? List.of(mock(Transaction.class)) : List.of());
      when(blockchain.getBlockByNumber(n)).thenReturn(Optional.of(block));
      when(blockchain.getBlockByHash(hash)).thenReturn(Optional.of(block));
      when(blockchain.getBlockHashByNumber(n)).thenReturn(Optional.of(hash));
      when(blockchain.getTxReceipts(hash))
          .thenReturn(n == 1 ? Optional.empty() : Optional.of(List.of()));
      parent = hash;
    }
    final Mip16Service svc =
        new Mip16Service(queries, schedule, new BlockResultFactory(), dir.toString(), false);
    try {
      svc.syncToHead();
      svc.syncToHead();
      assertArrayEquals(new long[] {2L, 2L}, svc.engineForTest().indexedRange());
    } finally {
      svc.engineForTest().close();
    }
  }

  @Test
  void indexEmptyBlockWithOrWithoutStoredReceipts(@TempDir final Path dir) throws Exception {
    final Blockchain blockchain = mock(Blockchain.class);
    final ProtocolSchedule schedule = mock(ProtocolSchedule.class);
    final BlockchainQueries queries =
        new BlockchainQueries(schedule, blockchain, mock(WorldStateArchive.class), null);
    final BlockHeader header = realHeader(1, Hash.ZERO);
    final Hash hash = header.getHash();
    final Block block = mockBlock(header, hash, List.of());
    when(blockchain.getChainHeadBlockNumber()).thenReturn(1L);
    when(blockchain.getEarliestBlockNumber()).thenReturn(Optional.of(1L));
    when(blockchain.getBlockByNumber(1L)).thenReturn(Optional.of(block));
    when(blockchain.getBlockByHash(hash)).thenReturn(Optional.of(block));
    when(blockchain.getBlockHashByNumber(1L)).thenReturn(Optional.of(hash));
    for (boolean stored : new boolean[] {true, false}) {
      when(blockchain.getTxReceipts(hash))
          .thenReturn(stored ? Optional.of(List.of()) : Optional.empty());
      final Mip16Service svc =
          new Mip16Service(
              queries,
              schedule,
              new BlockResultFactory(),
              dir.resolve("empty-" + stored).toString(),
              false);
      try {
        svc.syncToHead();
        svc.syncToHead();
        assertArrayEquals(new long[] {1L, 1L}, svc.engineForTest().indexedRange());
      } finally {
        svc.engineForTest().close();
      }
    }
  }

  @Test
  void rpcFaultMatrixPrunedStartupEarliestCanonicalRecheckAndAvailability(@TempDir final Path dir)
      throws Exception {
    final BlockchainQueries queries = mock(BlockchainQueries.class);
    final Blockchain blockchain = mock(Blockchain.class);
    final WorldStateArchive worldState = mock(WorldStateArchive.class);
    final ProtocolSchedule schedule = mock(ProtocolSchedule.class);
    final BlockResultFactory factory = new BlockResultFactory();

    when(queries.getBlockchain()).thenReturn(blockchain);
    when(queries.getWorldStateArchive()).thenReturn(worldState);
    when(queries.headBlockNumber()).thenReturn(5L);
    when(blockchain.getEarliestBlockNumber()).thenReturn(Optional.of(3L));

    final Map<Long, BlockHeader> headers = new HashMap<>();
    final Map<Long, Block> blocks = new HashMap<>();
    final Map<Hash, List<TransactionReceiptWithMetadata>> receiptsByHash = new HashMap<>();
    final Map<Hash, List<TransactionReceipt>> rawReceiptsByHash = new HashMap<>();
    final AtomicBoolean omitReceiptsAt3 = new AtomicBoolean(false);
    final AtomicBoolean omitReceiptsAt4 = new AtomicBoolean(false);
    final AtomicBoolean transientRead = new AtomicBoolean(true);
    final AtomicBoolean worldStateAvailable = new AtomicBoolean(true);
    final AtomicBoolean reorgBlock5 = new AtomicBoolean(false);

    final Address sender = Address.fromHexString("0x00000000000000000000000000000000000000aa");
    final Address toAddr = Address.fromHexString("0x00000000000000000000000000000000000000bb");

    Hash prev = Hash.ZERO;
    for (long n = 0; n <= 5; n++) {
      final BlockHeader hdr = realHeader(n, prev);
      final Hash h = hdr.getHash();
      headers.put(n, hdr);
      if (n == 0 || n >= 3) {
        final List<Transaction> txs;
        if (n >= 3) {
          final Transaction tx = mock(Transaction.class);
          lenient().when(tx.getSender()).thenReturn(sender);
          lenient().when(tx.getTo()).thenReturn(Optional.of(toAddr));
          lenient().when(tx.getPayload()).thenReturn(Bytes.fromHexString("0xa9059cbb"));
          lenient().when(tx.getValue()).thenReturn(Wei.of(100));
          txs = List.of(tx);
          final TransactionReceipt rawRc = mock(TransactionReceipt.class);
          lenient().when(rawRc.getStatus()).thenReturn(1);
          lenient().when(rawRc.getLogsList()).thenReturn(List.of());
          final TransactionReceiptWithMetadata rcMeta = mock(TransactionReceiptWithMetadata.class);
          lenient().when(rcMeta.getReceipt()).thenReturn(rawRc);
          receiptsByHash.put(h, List.of(rcMeta));
          rawReceiptsByHash.put(h, List.of(rawRc));
        } else {
          txs = List.of();
        }
        blocks.put(n, mockBlock(hdr, h, txs));
      }
      prev = h;
    }

    when(blockchain.getBlockHeader(anyLong()))
        .thenAnswer(inv -> Optional.ofNullable(headers.get((Long) inv.getArgument(0))));
    when(blockchain.getBlockByNumber(anyLong()))
        .thenAnswer(inv -> Optional.ofNullable(blocks.get((Long) inv.getArgument(0))));
    when(queries.getBlockHashByNumber(anyLong()))
        .thenAnswer(
            inv -> {
              final long n = inv.getArgument(0);
              if (n == 5L && reorgBlock5.get()) return Optional.of(mkHash(5L, (byte) 9));
              final BlockHeader hdr = headers.get(n);
              return hdr != null ? Optional.of(hdr.getHash()) : Optional.empty();
            });
    when(blockchain.getTxReceipts(any()))
        .thenAnswer(
            inv -> {
              final Hash bh = inv.getArgument(0);
              if (bh.equals(headers.get(3L).getHash()) && transientRead.getAndSet(false)) {
                throw new IllegalStateException("temporary receipt read failure");
              }
              if (omitReceiptsAt3.get() && bh.equals(headers.get(3L).getHash())) {
                return Optional.empty();
              }
              if (omitReceiptsAt4.get() && bh.equals(headers.get(4L).getHash())) {
                return Optional.empty();
              }
              return Optional.ofNullable(rawReceiptsByHash.get(bh));
            });
    when(queries.transactionReceiptsByBlockHash(any(), any()))
        .thenAnswer(
            inv -> {
              final Hash bh = inv.getArgument(0);
              if (omitReceiptsAt3.get() && bh.equals(headers.get(3L).getHash())) {
                return Optional.empty();
              }
              if (omitReceiptsAt4.get() && bh.equals(headers.get(4L).getHash())) {
                return Optional.empty();
              }
              return Optional.ofNullable(receiptsByHash.get(bh));
            });
    when(worldState.isWorldStateAvailable(any(), any()))
        .thenAnswer(inv -> worldStateAvailable.get());
    when(queries.blockByNumberWithTxHashes(anyLong()))
        .thenAnswer(
            inv -> {
              final long n = inv.getArgument(0);
              final BlockHeader hdr = headers.get(n);
              if (hdr == null) return Optional.empty();
              return Optional.of(
                  new BlockWithMetadata<>(hdr, List.of(), List.of(), Difficulty.of(n * 100L), 0));
            });

    final Mip16Service svc = new Mip16Service(queries, schedule, factory, dir.toString(), false);
    try {
      // 1. Pruned fresh startup + canonical-hash re-check on reorg mid-sync:
      //    Blocks 1..=2 are missing, block 5 reorgs during sync -> advances startBlock to 3 and
      //    indexes 3..=4 without committing orphaned block 5!
      reorgBlock5.set(true);
      svc.syncToHead();
      svc.syncToHead();
      assertArrayEquals(new long[] {3L, 4L}, svc.engineForTest().indexedRange());

      // Once canonical hash at 5 stabilizes, syncToHead completes 3..=5.
      reorgBlock5.set(false);
      svc.syncToHead();
      assertArrayEquals(new long[] {3L, 5L}, svc.engineForTest().indexedRange());

      // 2. Omitted bound == explicit "earliest" on pruned node (both resolve fromBlock = 0x3).
      final ObjectNode blkOmitted =
          svc.queryBlocks(MAPPER.readTree("{\"fields\":{\"blocks\":[\"number\"]}}"));
      final ObjectNode blkEarliest =
          svc.queryBlocks(
              MAPPER.readTree(
                  "{\"fromBlock\":\"earliest\",\"toBlock\":\"latest\",\"fields\":{\"blocks\":[\"number\"]}}"));
      assertEquals("0x3", blkOmitted.get("fromBlock").get("number").asText());
      assertEquals(blkOmitted, blkEarliest);

      // 3. 0-hit indexed queries over pruned prefix 0x1..0x5 MUST fail with -32001.
      final String miss = "0x000000000000000000000000000000000000dead";
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTransactions(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x1\",\"toBlock\":\"0x5\",\"filter\":{\"to\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryLogs(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x1\",\"toBlock\":\"0x5\",\"filter\":{\"address\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTraces(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x1\",\"toBlock\":\"0x5\",\"filter\":{\"from\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTransfers(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x1\",\"toBlock\":\"0x5\",\"filter\":{\"from\":\""
                                  + miss
                                  + "\"}}")))
              .code);

      // 4. Missing receipts on block 3 while index covers 3..=5:
      //    queryLogs & full queryTransactions MUST throw -32001; hash-only queryTransactions
      // succeeds.
      omitReceiptsAt3.set(true);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryLogs(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"address\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTransactions(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"to\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      final ObjectNode okHashOnly =
          svc.queryTransactions(
              MAPPER.readTree(
                  "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"to\":\""
                      + miss
                      + "\"},\"fields\":{\"transactions\":[\"hash\"]}}"));
      assertTrue(okHashOnly.get("data").get("transactions").isEmpty());
      omitReceiptsAt3.set(false);

      // 5. Pruned WorldStateArchive while index covers 3..=5: 0-hit traces & transfers throw
      // -32001.
      worldStateAvailable.set(false);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTraces(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"from\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryTransfers(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"from\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      worldStateAvailable.set(true);

      // 6. Interior missing receipts (block 4 missing while endpoints 3 & 5 intact) -> -32001.
      omitReceiptsAt4.set(true);
      assertEquals(
          -32001,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryLogs(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"filter\":{\"address\":\""
                                  + miss
                                  + "\"}}")))
              .code);
      omitReceiptsAt4.set(false);

      // 7. totalDifficulty is populated from BlockWithMetadata when requested.
      final ObjectNode blkTd =
          svc.queryBlocks(
              MAPPER.readTree(
                  "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x3\",\"fields\":{\"blocks\":[\"number\",\"totalDifficulty\"]}}"));
      assertEquals("0x12c", blkTd.get("data").get("blocks").get(0).get("totalDifficulty").asText());

      // 8. Request cancellation: abort before first block -> -32005; abort after first block ->
      //    block-aligned partial page.
      assertEquals(
          -32005,
          assertThrows(
                  Mip16Service.Mip16Exception.class,
                  () ->
                      svc.queryBlocks(
                          MAPPER.readTree(
                              "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"fields\":{\"blocks\":[\"number\"]}}"),
                          () -> false))
              .code);
      final var aliveCalls = new java.util.concurrent.atomic.AtomicInteger(0);
      final ObjectNode partialBlk =
          svc.queryBlocks(
              MAPPER.readTree(
                  "{\"fromBlock\":\"0x3\",\"toBlock\":\"0x5\",\"fields\":{\"blocks\":[\"number\"]}}"),
              () -> aliveCalls.incrementAndGet() <= 1);
      assertEquals(1, partialBlk.get("data").get("blocks").size());
      assertEquals("0x3", partialBlk.get("cursorBlock").get("number").asText());

      // 9. getEarliestBlockNumber() == 1 on an unpruned node normalizes omitted/earliest to 0x0.
      when(blockchain.getEarliestBlockNumber()).thenReturn(Optional.of(1L));
      final ObjectNode blkGenesis =
          svc.queryBlocks(
              MAPPER.readTree("{\"toBlock\":\"0x0\",\"fields\":{\"blocks\":[\"number\"]}}"));
      assertEquals("0x0", blkGenesis.get("fromBlock").get("number").asText());
      when(blockchain.getEarliestBlockNumber()).thenReturn(Optional.of(3L));
    } finally {
      svc.engineForTest().close();
    }
  }
}
