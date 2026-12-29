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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ExecuteTransactionStep;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.TraceBlock;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.Tracer;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.TransactionTrace;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.BlockResultFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.TransactionReceiptRootResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.TransactionReceiptStatusResult;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.flat.Action;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.flat.FlatTrace;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.flat.FlatTraceGenerator;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.tracing.flat.Result;
import org.hyperledger.besu.ethereum.api.query.BlockWithMetadata;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.api.query.TransactionReceiptWithMetadata;
import org.hyperledger.besu.ethereum.api.query.TransactionWithMetadata;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionReceiptType;
import org.hyperledger.besu.ethereum.vm.DebugOperationTracer;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder;
import org.hyperledger.besu.evm.tracing.OpCodeTracerConfigBuilder.OpCodeTracerConfig;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.WeakHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MIP-16 (eth_queryBlocks, eth_queryTransactions, eth_queryLogs, eth_queryTraces,
 * eth_queryTransfers) implementation for Besu backed by the standalone HIST0003/LVWL0003 index.
 */
public final class Mip16Service {
  private static final Logger LOG = LoggerFactory.getLogger(Mip16Service.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final HexFormat HEX = HexFormat.of();
  private static final int DEFAULT_MAX_OBJECTS = 10_000;
  private static final long PAGE_SCAN_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(10);
  private static final long TRACE_SCAN_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(30);
  private static final int MAX_SCAN_BLOCKS_PER_PAGE = 50_000;
  private static final Map<BlockchainQueries, Mip16Service> BY_NODE =
      Collections.synchronizedMap(new WeakHashMap<>());

  private final BlockchainQueries queries;
  private final ProtocolSchedule protocolSchedule;
  private final BlockResultFactory blockResultFactory;
  private final Mip16Index.Engine engine;
  private final ScheduledExecutorService scheduler;
  private final Thread shutdownHook;
  private final Object syncLock = new Object();
  private volatile boolean closing = false;

  /**
   * Returns the shared {@link Mip16Service} instance for the given node queries, creating one if
   * needed.
   *
   * @param queries blockchain queries
   * @param protocolSchedule protocol schedule
   * @param blockResultFactory block result factory
   * @return shared service instance
   */
  public static Mip16Service shared(
      final BlockchainQueries queries,
      final ProtocolSchedule protocolSchedule,
      final BlockResultFactory blockResultFactory) {
    final String dirEnv = System.getenv("BESU_MIP16_DIR");
    synchronized (BY_NODE) {
      Mip16Service svc = BY_NODE.get(queries);
      if (svc == null) {
        svc = new Mip16Service(queries, protocolSchedule, blockResultFactory, dirEnv);
        BY_NODE.put(queries, svc);
      }
      return svc;
    }
  }

  /**
   * Creates a new {@link Mip16Service} using {@code BESU_MIP16_DIR} if configured.
   *
   * @param queries blockchain queries
   * @param protocolSchedule protocol schedule
   * @param blockResultFactory block result factory
   */
  public Mip16Service(
      final BlockchainQueries queries,
      final ProtocolSchedule protocolSchedule,
      final BlockResultFactory blockResultFactory) {
    this(queries, protocolSchedule, blockResultFactory, System.getenv("BESU_MIP16_DIR"));
  }

  private Mip16Service(
      final BlockchainQueries queries,
      final ProtocolSchedule protocolSchedule,
      final BlockResultFactory blockResultFactory,
      final String dirEnv) {
    this(queries, protocolSchedule, blockResultFactory, dirEnv, true);
  }

  Mip16Service(
      final BlockchainQueries queries,
      final ProtocolSchedule protocolSchedule,
      final BlockResultFactory blockResultFactory,
      final String dirEnv,
      final boolean startScheduler) {
    this.queries = queries;
    this.protocolSchedule = protocolSchedule;
    this.blockResultFactory = blockResultFactory;

    Mip16Index.Engine eng = null;
    if (dirEnv != null && !dirEnv.isEmpty()) {
      try {
        eng = Mip16Index.Engine.open(Path.of(dirEnv), 1L);
      } catch (IOException e) {
        LOG.warn("Failed to open MIP-16 index at {}: {}", dirEnv, e.getMessage());
      }
    }
    this.engine = eng;
    if (this.engine != null && startScheduler) {
      final ScheduledExecutorService sched =
          Executors.newSingleThreadScheduledExecutor(
              r -> {
                final Thread t = new Thread(r, "mip16-indexer");
                t.setDaemon(true);
                return t;
              });
      this.scheduler = sched;
      sched.scheduleWithFixedDelay(this::syncToHead, 0, 500, TimeUnit.MILLISECONDS);
      final Thread hook = new Thread(this::shutdownEngine, "mip16-shutdown");
      this.shutdownHook = hook;
      Runtime.getRuntime().addShutdownHook(hook);
    } else {
      this.scheduler = null;
      this.shutdownHook = null;
    }
  }

  private void shutdownEngine() {
    closing = true;
    if (scheduler != null) {
      scheduler.shutdownNow();
    }
    synchronized (syncLock) {
      if (engine != null) {
        try {
          engine.markClean();
        } catch (IOException e) {
          LOG.warn("MIP-16 shutdown markClean failed: {}", e.getMessage());
        }
        try {
          engine.close();
        } catch (IOException e) {
          LOG.warn("MIP-16 shutdown close failed: {}", e.getMessage());
        }
      }
    }
  }

  /** Closes the underlying MIP-16 index engine and stops background indexing. */
  public void close() {
    BY_NODE.remove(queries);
    if (shutdownHook != null) {
      try {
        Runtime.getRuntime().removeShutdownHook(shutdownHook);
      } catch (IllegalStateException ignored) {
        // JVM shutdown already in progress.
      }
    }
    shutdownEngine();
  }

  /** Exception carrying a JSON-RPC error code for MIP-16 query failures. */
  public static final class Mip16Exception extends RuntimeException {
    /** JSON-RPC error code. */
    public final int code;

    /**
     * Creates a new MIP-16 exception.
     *
     * @param code JSON-RPC error code
     * @param message error description
     */
    public Mip16Exception(final int code, final String message) {
      super(message);
      this.code = code;
    }
  }

  private static Mip16Exception inv(final String msg) {
    return new Mip16Exception(-32602, msg);
  }

  private static Mip16Exception unavail(final String msg) {
    return new Mip16Exception(-32001, msg);
  }

  private static Mip16Exception limitExceeded(final String msg) {
    return new Mip16Exception(-32005, msg);
  }

  private static boolean budgetExhausted(
      final BooleanSupplier isAlive, final long deadlineNanos, final int scanned) {
    return !isAlive.getAsBoolean()
        || scanned >= MAX_SCAN_BLOCKS_PER_PAGE
        || System.nanoTime() >= deadlineNanos;
  }

  Mip16Index.Engine engineForTest() {
    return engine;
  }

  void syncToHead() {
    synchronized (syncLock) {
      if (engine == null) return;
      try {
        final long headNum = queries.headBlockNumber();
        final long[] prevRng = engine.indexedRange();
        long nextNum;
        try {
          nextNum =
              engine.reconcile(
                  headNum,
                  n ->
                      queries
                          .getBlockHashByNumber(n)
                          .map(h -> h.getBytes().toArrayUnsafe())
                          .orElse(null));
        } catch (IOException e) {
          LOG.warn("MIP-16 reconcile failed: {}", e.getMessage());
          return;
        }
        boolean dirty = !Arrays.equals(prevRng, engine.indexedRange());
        if (headNum > 0 && nextNum <= headNum) {
          if (engine.indexedRange() == null) {
            long start = nextNum;
            final Optional<Long> earliest = queries.getBlockchain().getEarliestBlockNumber();
            if (earliest.isPresent() && earliest.get() > start) {
              start = earliest.get();
            }
            if (start <= headNum
                && !isBlockReady(start, headNum)
                && isBlockReady(headNum, headNum)) {
              long lo = start + 1;
              long hi = headNum;
              while (lo < hi) {
                final long mid = lo + (hi - lo) / 2;
                if (isBlockReady(mid, headNum)) hi = mid;
                else lo = mid + 1;
              }
              start = lo;
            }
            if (start != nextNum) {
              engine.setStartBlockIfEmpty(start);
              nextNum = start;
            }
          }
          for (long n = nextNum; n <= headNum; n++) {
            if (closing || Thread.currentThread().isInterrupted()) {
              break;
            }
            final Optional<Block> optBlk = queries.getBlockchain().getBlockByNumber(n);
            if (optBlk.isEmpty()) break;
            final Block blk = optBlk.get();
            final int txCount = blk.getBody().getTransactions().size();
            final List<TransactionReceiptWithMetadata> rcs;
            if (txCount == 0) {
              rcs = List.of();
            } else {
              final Optional<List<TransactionReceiptWithMetadata>> optRcs;
              try {
                optRcs = queries.transactionReceiptsByBlockHash(blk.getHash(), protocolSchedule);
              } catch (RuntimeException e) {
                LOG.warn(
                    "MIP-16 receipt lookup failed for block {}, deferring: {}", n, e.getMessage());
                break;
              }
              if (optRcs.isEmpty() || optRcs.get().size() != txCount) {
                LOG.warn("MIP-16 incomplete receipts for block {}, deferring", n);
                break;
              }
              rcs = optRcs.get();
            }
            List<FlatTrace> traces = List.of();
            boolean tracedOk = txCount == 0;
            if (txCount > 0) {
              try {
                final Optional<List<FlatTrace>> optTr = traceBlockFlat(blk);
                if (optTr.isPresent() && !optTr.get().isEmpty()) {
                  traces = optTr.get();
                  tracedOk = true;
                }
              } catch (RuntimeException e) {
                LOG.debug("MIP-16 trace lookup failed for block {}: {}", n, e.getMessage());
              }
            }
            final Optional<Hash> curCanon = queries.getBlockHashByNumber(n);
            if (curCanon.isEmpty() || !curCanon.get().equals(blk.getHash())) {
              break;
            }
            try {
              engine.pushBlock(extractPostings(blk, tracedOk, rcs, traces));
              dirty = true;
            } catch (IOException e) {
              LOG.warn("MIP-16 pushBlock {} failed: {}", n, e.getMessage());
              break;
            }
          }
        }
        if (dirty) {
          try {
            engine.markClean();
          } catch (IOException e) {
            LOG.warn("MIP-16 markClean failed: {}", e.getMessage());
          }
        }
      } catch (RuntimeException e) {
        LOG.warn("MIP-16 background sync error: {}", e.getMessage(), e);
      }
    }
  }

  private boolean isBlockReady(final long from, final long head) {
    // A run of empty blocks can precede pruned receipts.
    for (long bn = from; ; bn++) {
      final Optional<Block> optBlk = queries.getBlockchain().getBlockByNumber(bn);
      if (optBlk.isEmpty()) return false;
      final Block blk = optBlk.get();
      final int txCount = blk.getBody().getTransactions().size();
      if (txCount != 0) {
        // Probe Blockchain.getTxReceipts directly so absent receipts return Optional.empty()
        // (unlike BlockchainQueries.transactionReceiptsByBlockHash which throws
        // NoSuchElementException),
        // while operational DB RuntimeExceptions still propagate to abort syncToHead cleanly.
        return queries
            .getBlockchain()
            .getTxReceipts(blk.getHash())
            .filter(receipts -> receipts.size() == txCount)
            .isPresent();
      }
      if (bn == head) return true;
    }
  }

  private Optional<List<FlatTrace>> traceBlockFlat(final Block block) {
    final BlockHeader header = block.getHeader();
    return Tracer.processTracing(
        queries,
        Optional.of(header),
        traceableState -> {
          final ProtocolSpec spec = protocolSchedule.getByBlockHeader(header);
          final var preExec = spec.getPreExecutionProcessor();
          final var blockHashLookup =
              preExec.createBlockHashLookup(queries.getBlockchain(), header);
          final org.hyperledger.besu.datatypes.Wei blobGasPrice =
              spec.getFeeMarket()
                  .blobGasPricePerGas(
                      queries
                          .getBlockchain()
                          .getBlockHeader(header.getParentHash())
                          .map(
                              parent ->
                                  org.hyperledger.besu.ethereum.mainnet.feemarket
                                      .ExcessBlobGasCalculator.calculateExcessBlobGasForParent(
                                      spec, parent))
                          .orElse(org.hyperledger.besu.datatypes.BlobGas.ZERO));
          preExec.process(
              new org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext(
                  header,
                  traceableState,
                  spec,
                  blockHashLookup,
                  org.hyperledger.besu.evm.tracing.OperationTracer.NO_TRACING,
                  Optional.empty(),
                  spec.getMiningBeneficiaryCalculator().calculateBeneficiary(header),
                  blobGasPrice),
              Optional.empty());
          final TraceBlock.ChainUpdater updater = new TraceBlock.ChainUpdater(traceableState);
          final DebugOperationTracer opTracer =
              new DebugOperationTracer(
                  OpCodeTracerConfigBuilder.createFrom(OpCodeTracerConfig.DEFAULT)
                      .traceStorage(false)
                      .traceMemory(false)
                      .traceStack(true)
                      .build(),
                  false);
          final ExecuteTransactionStep execStep =
              new ExecuteTransactionStep(
                  updater,
                  spec.getTransactionProcessor(),
                  queries.getBlockchain(),
                  opTracer,
                  spec,
                  block);
          final List<FlatTrace> out = new ArrayList<>();
          for (final Transaction tx : block.getBody().getTransactions()) {
            final TransactionTrace executed =
                execStep.apply(new TransactionTrace(tx, Optional.of(block)));
            FlatTraceGenerator.generateFromTransactionTraceAndBlock(
                    protocolSchedule, executed, block, true)
                .map(FlatTrace.class::cast)
                .forEachOrdered(out::add);
          }
          return Optional.of(out);
        });
  }

  private static byte[] hexToBytes(final String hex) {
    if (hex == null) return null;
    final String s = hex.startsWith("0x") || hex.startsWith("0X") ? hex.substring(2) : hex;
    return HEX.parseHex(s);
  }

  private static Mip16Index.BlockEvent extractPostings(
      final Block blk,
      final boolean traced,
      final List<TransactionReceiptWithMetadata> rcs,
      final List<FlatTrace> traces) {
    final List<Transaction> txs = blk.getBody().getTransactions();
    final List<Mip16Index.Posting> posts = new ArrayList<>();
    for (int i = 0; i < txs.size(); i++) {
      final Transaction tx = txs.get(i);
      final byte[] fromB = tx.getSender().getBytes().toArrayUnsafe();
      posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_FROM, fromB), i));
      final TransactionReceiptWithMetadata rc = (i < rcs.size()) ? rcs.get(i) : null;
      byte[] toB = null;
      if (tx.getTo().isPresent()) {
        toB = tx.getTo().get().getBytes().toArrayUnsafe();
        posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_TO, toB), i));
        final byte[] payload = tx.getPayload().toArrayUnsafe();
        if (payload.length >= 4) {
          final byte[] sel = Arrays.copyOf(payload, 4);
          posts.add(
              new Mip16Index.Posting(
                  Mip16Index.hashTagAddrSel(Mip16Index.TAG_TX_TO_SEL, toB, sel), i));
        }
      } else {
        final Address created = Address.contractAddress(tx.getSender(), tx.getNonce());
        toB = created.getBytes().toArrayUnsafe();
        posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_TO, toB), i));
      }
      final boolean okStatus = rc == null || rc.getReceipt().getStatus() == 1;
      if (tx.getValue().getAsBigInteger().signum() > 0 && okStatus) {
        posts.add(
            new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_ETH_OUT, fromB), i));
        if (toB != null) {
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TX_ETH_IN, toB), i));
        }
      }
      if (rc != null) {
        for (final var lg : rc.getReceipt().getLogsList()) {
          final byte[] la = lg.getLogger().getBytes().toArrayUnsafe();
          posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_LOG_ADDR, la), i));
          final var topics = lg.getTopics();
          for (int tp = 0; tp < Math.min(4, topics.size()); tp++) {
            posts.add(
                new Mip16Index.Posting(
                    Mip16Index.hashTagTopic(tp, topics.get(tp).getBytes().toArrayUnsafe()), i));
          }
          if (!topics.isEmpty()) {
            final byte[] t0 = topics.get(0).getBytes().toArrayUnsafe();
            posts.add(new Mip16Index.Posting(Mip16Index.hashTagAddrT0(la, t0), i));
            if (topics.size() >= 2) {
              posts.add(
                  new Mip16Index.Posting(
                      Mip16Index.hashTagT0Ti(
                          Mip16Index.TAG_LOG_T0_T1, t0, topics.get(1).getBytes().toArrayUnsafe()),
                      i));
            }
            if (topics.size() >= 3) {
              posts.add(
                  new Mip16Index.Posting(
                      Mip16Index.hashTagT0Ti(
                          Mip16Index.TAG_LOG_T0_T2, t0, topics.get(2).getBytes().toArrayUnsafe()),
                      i));
            }
          }
        }
      }
    }

    for (final FlatTrace tr : traces) {
      if (tr.getTransactionPosition() == null || tr.getAction() == null) continue;
      final int ti = tr.getTransactionPosition();
      final Action a = tr.getAction();
      final Result res = tr.getResult() != null ? tr.getResult().get() : null;
      final String type = tr.getType() != null ? tr.getType().toLowerCase(Locale.ROOT) : "";
      String fromHex = null;
      String toHex = null;
      String valHex = null;
      String inputHex = null;
      boolean isDelegate = false;
      switch (type) {
        case "call" -> {
          fromHex = a.getFrom();
          toHex = a.getTo();
          valHex = a.getValue();
          inputHex = a.getInput();
          final String ct = a.getCallType() != null ? a.getCallType().toLowerCase(Locale.ROOT) : "";
          isDelegate = ct.equals("delegatecall") || ct.equals("callcode");
        }
        case "create" -> {
          fromHex = a.getFrom();
          valHex = a.getValue();
          inputHex = a.getInit();
          if (res != null) toHex = res.getAddress();
        }
        case "suicide" -> {
          fromHex = a.getAddress();
          toHex = a.getRefundAddress();
          valHex = a.getBalance();
        }
        default -> {
          continue;
        }
      }
      if (fromHex != null) {
        final byte[] fb = hexToBytes(fromHex);
        if (fb.length == 20) {
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TRACE_FROM, fb), ti));
        }
      }
      if (toHex != null) {
        final byte[] tb = hexToBytes(toHex);
        if (tb.length == 20) {
          posts.add(
              new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_TRACE_TO, tb), ti));
          if (inputHex != null) {
            final byte[] inp = hexToBytes(inputHex);
            if (inp.length >= 4) {
              posts.add(
                  new Mip16Index.Posting(
                      Mip16Index.hashTagAddrSel(
                          Mip16Index.TAG_TRACE_TO_SEL, tb, Arrays.copyOf(inp, 4)),
                      ti));
            }
          }
        }
      }
      if (valHex != null && !isDelegate && parseHexBigInt(valHex).signum() > 0) {
        if (fromHex != null) {
          final byte[] fb = hexToBytes(fromHex);
          if (fb.length == 20) {
            posts.add(
                new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_ETH_OUT, fb), ti));
            if (tr.getTraceAddress() != null && !tr.getTraceAddress().isEmpty()) {
              posts.add(
                  new Mip16Index.Posting(
                      Mip16Index.hashTagAddr(Mip16Index.TAG_INT_ETH_OUT, fb), ti));
            }
          }
        }
        if (toHex != null) {
          final byte[] tb = hexToBytes(toHex);
          if (tb.length == 20) {
            posts.add(
                new Mip16Index.Posting(Mip16Index.hashTagAddr(Mip16Index.TAG_ETH_IN, tb), ti));
            if (tr.getTraceAddress() != null && !tr.getTraceAddress().isEmpty()) {
              posts.add(
                  new Mip16Index.Posting(
                      Mip16Index.hashTagAddr(Mip16Index.TAG_INT_ETH_IN, tb), ti));
            }
          }
        }
      }
    }
    return new Mip16Index.BlockEvent(
        blk.getHeader().getNumber(),
        blk.getHash().getBytes().toArrayUnsafe(),
        blk.getHeader().getParentHash().getBytes().toArrayUnsafe(),
        blk.getHeader().getCoinbase().getBytes().toArrayUnsafe(),
        blk.getHeader().getTimestamp(),
        traced,
        txs.size(),
        posts);
  }

  private static final int CANDIDATE_BATCH_BLOCKS = 64;

  private Mip16Index.Engine.CandidateBatch queryCandidatesBatchPlanChecked(
      final Mip16Index.ClausePlan plan,
      final long lo,
      final long hi,
      final boolean desc,
      final boolean needTraces,
      final int maxBlocks) {
    if (engine == null || plan == null) return null;
    return engine.queryCandidatesBatchPlanChecked(
        plan,
        lo,
        hi,
        desc,
        needTraces,
        maxBlocks,
        n -> queries.getBlockHashByNumber(n).map(h -> h.getBytes().toArrayUnsafe()).orElse(null));
  }

  private static List<byte[]> hexListToBytes(final List<String> list) {
    if (list == null) return null;
    final List<byte[]> out = new ArrayList<>(list.size());
    for (final String s : list) out.add(hexToBytes(s));
    return out;
  }

  // --- Normative MIP-16 Parsing & Validation ---

  private record QueryKind(String primary, Set<String> relations, Set<String> filters) {}

  private static final QueryKind KIND_BLOCKS = new QueryKind("blocks", Set.of(), Set.of("miner"));
  private static final QueryKind KIND_TRANSACTIONS =
      new QueryKind("transactions", Set.of("blocks"), Set.of("from", "to", "selector"));
  private static final QueryKind KIND_LOGS =
      new QueryKind("logs", Set.of("blocks", "transactions"), Set.of("address", "topics"));
  private static final QueryKind KIND_TRACES =
      new QueryKind(
          "traces",
          Set.of("blocks", "transactions"),
          Set.of("from", "to", "selector", "includeReverted"));
  private static final QueryKind KIND_TRANSFERS =
      new QueryKind(
          "transfers", Set.of("blocks", "transactions"), Set.of("from", "to", "includeReverted"));

  private static final Map<String, Set<String>> ALLOWED_FIELDS =
      Map.of(
          "blocks",
          Set.of(
              "number",
              "hash",
              "parentHash",
              "nonce",
              "sha3Uncles",
              "logsBloom",
              "transactionsRoot",
              "stateRoot",
              "receiptsRoot",
              "miner",
              "difficulty",
              "totalDifficulty",
              "extraData",
              "size",
              "gasLimit",
              "gasUsed",
              "timestamp",
              "mixHash",
              "baseFeePerGas",
              "withdrawalsRoot",
              "blobGasUsed",
              "excessBlobGas",
              "parentBeaconBlockRoot",
              "requestsHash"),
          "transactions",
          Set.of(
              "hash",
              "blockHash",
              "blockNumber",
              "blockTimestamp",
              "transactionIndex",
              "from",
              "to",
              "value",
              "gas",
              "gasPrice",
              "maxFeePerGas",
              "maxPriorityFeePerGas",
              "maxFeePerBlobGas",
              "input",
              "nonce",
              "type",
              "accessList",
              "chainId",
              "blobVersionedHashes",
              "authorizationList",
              "v",
              "r",
              "s",
              "yParity",
              "status",
              "root",
              "cumulativeGasUsed",
              "gasUsed",
              "effectiveGasPrice",
              "contractAddress",
              "logsBloom",
              "blobGasUsed",
              "blobGasPrice"),
          "logs",
          Set.of(
              "address",
              "topics",
              "data",
              "blockNumber",
              "blockHash",
              "blockTimestamp",
              "transactionHash",
              "transactionIndex",
              "logIndex",
              "removed"),
          "traces",
          Set.of(
              "type",
              "from",
              "to",
              "value",
              "gas",
              "gasUsed",
              "input",
              "output",
              "error",
              "reverted",
              "blockHash",
              "blockNumber",
              "transactionHash",
              "transactionIndex",
              "traceAddress"),
          "transfers",
          Set.of(
              "type",
              "from",
              "to",
              "value",
              "gas",
              "gasUsed",
              "input",
              "output",
              "error",
              "reverted",
              "blockHash",
              "blockNumber",
              "transactionHash",
              "transactionIndex",
              "traceAddress"));

  private record ParsedReq(
      String fromRaw,
      String toRaw,
      boolean desc,
      int limit,
      Map<String, JsonNode> filter,
      Map<String, Set<String>> fields) {}

  private static long decodeHexU64(final String s) {
    if (s == null || !s.startsWith("0x")) throw inv("invalid hex quantity: " + s);
    final String h = s.substring(2);
    if (h.isEmpty()
        || (h.length() > 1 && h.charAt(0) == '0')
        || !h.chars().allMatch(HexFormat::isHexDigit)) {
      throw inv("invalid hex quantity: " + s);
    }
    try {
      return Long.parseUnsignedLong(h, 16);
    } catch (NumberFormatException e) {
      throw inv("invalid hex quantity: " + s);
    }
  }

  private static BigInteger parseHexBigInt(final String s) {
    if (s == null) return BigInteger.ZERO;
    final String h = s.startsWith("0x") || s.startsWith("0X") ? s.substring(2) : s;
    if (h.isEmpty()) return BigInteger.ZERO;
    return new BigInteger(h, 16);
  }

  private static ParsedReq parseRequest(final JsonNode root, final QueryKind k) {
    if (root == null || !root.isObject()) throw inv("request must be an object");
    String fromRaw = null;
    String toRaw = null;
    boolean desc = false;
    int limit = DEFAULT_MAX_OBJECTS;
    final Map<String, JsonNode> filter = new HashMap<>();
    Map<String, Set<String>> fields = new HashMap<>();
    fields.put(k.primary, null);

    final var it = root.fields();
    while (it.hasNext()) {
      final var e = it.next();
      final String key = e.getKey();
      final JsonNode v = e.getValue();
      switch (key) {
        case "fromBlock" -> {
          if (!v.isTextual()) throw inv("invalid fromBlock");
          fromRaw = v.asText();
          if (!isTag(fromRaw)) decodeHexU64(fromRaw);
        }
        case "toBlock" -> {
          if (!v.isTextual()) throw inv("invalid toBlock");
          toRaw = v.asText();
          if (!isTag(toRaw)) decodeHexU64(toRaw);
        }
        case "target" -> {
          if (!v.isTextual()) throw inv("invalid target");
          final long t = decodeHexU64(v.asText());
          if (t == 0) throw inv("target must be > 0");
          limit = Long.compareUnsigned(t, DEFAULT_MAX_OBJECTS) < 0 ? (int) t : DEFAULT_MAX_OBJECTS;
        }
        case "order" -> {
          if (!v.isTextual() || (!v.asText().equals("asc") && !v.asText().equals("desc"))) {
            throw inv("order must be asc or desc");
          }
          desc = v.asText().equals("desc");
        }
        case "filter" -> {
          if (!v.isObject()) throw inv("filter must be an object");
          final var fit = v.fields();
          while (fit.hasNext()) {
            final var fe = fit.next();
            final String fn = fe.getKey();
            final JsonNode fv = fe.getValue();
            if (!k.filters.contains(fn)) throw inv("unknown filter " + fn);
            if (!fn.equals("topics") && !nonEmptyFilterVal(fv)) {
              throw inv("filter " + fn + " must be non-null/non-empty");
            }
            filter.put(fn, fv);
          }
        }
        case "fields" -> {
          if (!v.isObject() || !v.has(k.primary)) throw inv("fields must select " + k.primary);
          fields = new HashMap<>();
          final var sit = v.fields();
          while (sit.hasNext()) {
            final var se = sit.next();
            final String typ = se.getKey();
            final JsonNode sv = se.getValue();
            if (!typ.equals(k.primary) && !k.relations.contains(typ)) {
              throw inv("unsupported relation " + typ);
            }
            if (sv.isTextual() && sv.asText().equals("all")) {
              fields.put(typ, null);
            } else if (sv.isArray() && sv.size() > 0) {
              final Set<String> set = new HashSet<>();
              final Set<String> allowed = ALLOWED_FIELDS.get(typ);
              for (final JsonNode item : sv) {
                if (!item.isTextual() || !allowed.contains(item.asText())) {
                  throw inv("unsupported " + typ + " field " + item);
                }
                set.add(item.asText());
              }
              fields.put(typ, set);
            } else {
              throw inv("fields." + typ + " must be \"all\" or a non-empty array");
            }
          }
        }
        default -> throw inv("unknown request key " + key);
      }
    }
    return new ParsedReq(fromRaw, toRaw, desc, limit, filter, fields);
  }

  private static boolean isTag(final String s) {
    return s.equals("earliest") || s.equals("latest") || s.equals("safe") || s.equals("finalized");
  }

  private static boolean nonEmptyFilterVal(final JsonNode v) {
    if (v == null || v.isNull()) return false;
    if (v.isArray()) {
      if (v.isEmpty()) return false;
      for (final JsonNode item : v) {
        if (item == null || item.isNull()) return false;
      }
    }
    return true;
  }

  private static List<String> parseAddresses(final JsonNode v) {
    final List<String> out = new ArrayList<>();
    if (v.isTextual()) {
      out.add(normHex(v.asText(), 42, "address"));
    } else if (v.isArray() && !v.isEmpty()) {
      for (final JsonNode item : v) {
        if (!item.isTextual()) throw inv("invalid address");
        out.add(normHex(item.asText(), 42, "address"));
      }
    } else {
      throw inv("invalid address filter");
    }
    return out;
  }

  private static String normHex(final String s, final int length, final String kind) {
    if (s.length() != length
        || !s.startsWith("0x")
        || !s.chars().skip(2).allMatch(HexFormat::isHexDigit)) {
      throw inv("invalid " + kind + " " + s);
    }
    return s.toLowerCase(Locale.ROOT);
  }

  private static List<String> parseSelectors(final JsonNode v) {
    final List<String> out = new ArrayList<>();
    if (v.isTextual()) {
      out.add(normHex(v.asText(), 10, "selector"));
    } else if (v.isArray() && !v.isEmpty()) {
      for (final JsonNode item : v) {
        if (!item.isTextual()) throw inv("invalid selector");
        out.add(normHex(item.asText(), 10, "selector"));
      }
    } else {
      throw inv("invalid selector filter");
    }
    return out;
  }

  private static List<List<String>> parseTopics(final JsonNode v) {
    if (v == null || !v.isArray() || v.isEmpty() || v.size() > 4) {
      throw inv("topics must be an array of 1..4 entries");
    }
    final List<List<String>> out = new ArrayList<>(v.size());
    for (final JsonNode entry : v) {
      if (entry.isNull()) {
        out.add(null);
      } else if (entry.isTextual()) {
        out.add(List.of(normHex(entry.asText(), 66, "topic")));
      } else if (entry.isArray() && !entry.isEmpty()) {
        final List<String> hs = new ArrayList<>(entry.size());
        for (final JsonNode item : entry) {
          if (!item.isTextual()) throw inv("topics array must contain only hashes");
          hs.add(normHex(item.asText(), 66, "topic"));
        }
        out.add(hs);
      } else {
        throw inv("invalid topics entry");
      }
    }
    return out;
  }

  private record BlockRef(long number, Hash hash, Hash parentHash) {
    ObjectNode toJson() {
      final ObjectNode o = MAPPER.createObjectNode();
      o.put("number", "0x" + Long.toHexString(number));
      o.put("hash", hash.toHexString());
      o.put("parentHash", parentHash.toHexString());
      return o;
    }
  }

  private BlockRef loadBlockRef(final long n) {
    final BlockHeader h =
        queries
            .getBlockchain()
            .getBlockHeader(n)
            .orElseThrow(() -> unavail("header " + n + " unavailable"));
    return new BlockRef(n, h.getHash(), h.getParentHash());
  }

  private static void recordBlockHash(final Map<Long, Hash> touched, final long bn, final Hash h) {
    final Hash prev = touched.putIfAbsent(bn, h);
    if (prev != null && !prev.equals(h)) {
      throw unavail("query range changed during execution");
    }
  }

  private void verifyCanonical(
      final BlockRef fromRef,
      final BlockRef toRef,
      final BlockRef curRef,
      final Map<Long, Hash> touched) {
    final var check =
        new java.util.function.BiConsumer<Long, Hash>() {
          @Override
          public void accept(final Long bn, final Hash want) {
            final Optional<Hash> cur = queries.getBlockHashByNumber(bn);
            if (cur.isEmpty() || !cur.get().equals(want)) {
              throw unavail("query range changed during execution");
            }
          }
        };
    check.accept(fromRef.number, fromRef.hash);
    if (toRef.number != fromRef.number) {
      check.accept(toRef.number, toRef.hash);
    } else if (!toRef.hash.equals(fromRef.hash)) {
      throw unavail("query range changed during execution");
    }
    if (curRef.number != fromRef.number && curRef.number != toRef.number) {
      check.accept(curRef.number, curRef.hash);
    }
    for (final Map.Entry<Long, Hash> e : touched.entrySet()) {
      check.accept(e.getKey(), e.getValue());
    }
  }

  private BlockRef[] resolveRange(final ParsedReq req) {
    final long head = queries.headBlockNumber();
    long earliest = queries.getBlockchain().getEarliestBlockNumber().orElse(0L);
    if (earliest == 1L && queries.getBlockchain().getBlockHeader(0L).isPresent()) {
      earliest = 0L;
    }
    final long defFrom = req.desc ? head : earliest;
    final long defTo = req.desc ? earliest : head;
    final BlockRef fromRef = resolveBoundRef(req.fromRaw, defFrom, earliest, head);
    final BlockRef toRef = resolveBoundRef(req.toRaw, defTo, earliest, head);
    if ((!req.desc && fromRef.number > toRef.number)
        || (req.desc && fromRef.number < toRef.number)) {
      throw inv("inverted block range " + fromRef.number + ".." + toRef.number);
    }
    return new BlockRef[] {fromRef, toRef};
  }

  private BlockRef resolveBoundRef(
      final String raw, final long def, final long earliest, final long head) {
    if (raw == null) return loadBlockRef(def);
    return switch (raw) {
      case "earliest" -> loadBlockRef(earliest);
      case "latest" -> loadBlockRef(head);
      case "safe" -> {
        final BlockHeader h =
            queries.safeBlockHeader().orElseThrow(() -> unavail("safe unavailable"));
        yield new BlockRef(h.getNumber(), h.getHash(), h.getParentHash());
      }
      case "finalized" -> {
        final BlockHeader h =
            queries.finalizedBlockHeader().orElseThrow(() -> unavail("finalized unavailable"));
        yield new BlockRef(h.getNumber(), h.getHash(), h.getParentHash());
      }
      default -> {
        final long n = decodeHexU64(raw);
        if (Long.compareUnsigned(n, head) > 0) {
          throw unavail("block " + raw + " exceeds head " + head);
        }
        yield loadBlockRef(n);
      }
    };
  }

  private void checkHistoryRange(
      final long lo,
      final long hi,
      final boolean needBody,
      final boolean needReceipts,
      final boolean needState,
      final BooleanSupplier isAlive,
      final long deadlineNanos) {
    if (hi == 0L || (!needBody && !needReceipts && !needState)) return;
    final long probeLo = Math.max(lo, 1L);
    final long earliest = queries.getBlockchain().getEarliestBlockNumber().orElse(0L);
    if (earliest > 1L && probeLo < earliest) {
      throw unavail("history before block " + earliest + " unavailable");
    }
    probeBlockAvailable(probeLo, needReceipts, needState);
    if (hi > probeLo) {
      probeBlockAvailable(hi, needReceipts, needState);
    }
    int checked = 0;
    for (long bn = probeLo + 1L; bn < hi; bn++) {
      if ((checked & 0xff) == 0
          && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
        throw limitExceeded("query range availability check exceeded budget");
      }
      probeBlockAvailable(bn, needReceipts, needState);
      checked++;
    }
  }

  private void probeBlockAvailable(
      final long bn, final boolean needReceipts, final boolean needState) {
    final Block blk =
        queries
            .getBlockchain()
            .getBlockByNumber(bn)
            .orElseThrow(() -> unavail("block " + bn + " unavailable"));
    if (needReceipts) {
      requireReceipts(bn, blk.getHash(), blk.getBody().getTransactions().size());
    }
    if (needState) {
      final BlockHeader parent =
          queries
              .getBlockchain()
              .getBlockHeader(bn - 1L)
              .orElseThrow(() -> unavail("parent block " + (bn - 1L) + " unavailable"));
      if (!queries
          .getWorldStateArchive()
          .isWorldStateAvailable(parent.getStateRoot(), parent.getHash())) {
        throw unavail("historical state unavailable for block " + bn);
      }
    }
  }

  private static ObjectNode project(final ObjectNode src, final Set<String> sel) {
    if (sel == null) return src;
    final ObjectNode out = MAPPER.createObjectNode();
    final var it = src.fields();
    while (it.hasNext()) {
      final var e = it.next();
      if (sel.contains(e.getKey())) out.set(e.getKey(), e.getValue());
    }
    return out;
  }

  private ObjectNode marshalBlock(
      final long n, final Set<String> sel, final Map<Long, Hash> touched) {
    final BlockWithMetadata<Hash, Hash> bwm =
        queries
            .blockByNumberWithTxHashes(n)
            .orElseThrow(() -> unavail("block " + n + " unavailable"));
    recordBlockHash(touched, n, bwm.getHeader().getHash());
    final ObjectNode obj = MAPPER.valueToTree(blockResultFactory.transactionHash(bwm));
    if (bwm.getTotalDifficulty() != null && !obj.has("totalDifficulty")) {
      obj.put("totalDifficulty", Quantity.create(bwm.getTotalDifficulty()));
    }
    obj.remove("transactions");
    obj.remove("uncles");
    obj.remove("withdrawals");
    return project(obj, sel);
  }

  private ObjectNode marshalMergedTx(
      final ObjectNode txNode, final TransactionReceiptWithMetadata rc, final Set<String> sel) {
    final ObjectNode obj = txNode.deepCopy();
    if (rc != null) {
      final Object rcRes =
          rc.getReceipt().getTransactionReceiptType() == TransactionReceiptType.ROOT
              ? new TransactionReceiptRootResult(rc)
              : new TransactionReceiptStatusResult(rc);
      final ObjectNode rm = (ObjectNode) MAPPER.valueToTree(rcRes);
      rm.remove("logs");
      rm.remove("transactionHash");
      final var it = rm.fields();
      while (it.hasNext()) {
        final var e = it.next();
        if (!obj.has(e.getKey())) obj.set(e.getKey(), e.getValue());
      }
    }
    if (sel != null && sel.contains("status") && !obj.has("status")) {
      throw unavail("pre-Byzantium receipt status unavailable");
    }
    return project(obj, sel);
  }

  private static final Set<String> TX_RECEIPT_FIELDS =
      Set.of(
          "status",
          "root",
          "cumulativeGasUsed",
          "gasUsed",
          "effectiveGasPrice",
          "contractAddress",
          "logsBloom",
          "blobGasUsed",
          "blobGasPrice");

  private static boolean needsReceiptFields(final ParsedReq req) {
    if (!req.fields.containsKey("transactions")) return false;
    final Set<String> sel = req.fields.get("transactions");
    if (sel == null) return true;
    for (final String f : sel) {
      if (TX_RECEIPT_FIELDS.contains(f)) return true;
    }
    return false;
  }

  private List<TransactionReceiptWithMetadata> requireReceipts(
      final long bn, final Hash bh, final int expectedTxCount) {
    if (expectedTxCount == 0) return List.of();
    final Optional<List<TransactionReceiptWithMetadata>> optRcs;
    try {
      optRcs = queries.transactionReceiptsByBlockHash(bh, protocolSchedule);
    } catch (RuntimeException e) {
      throw unavail("receipts for block " + bn + " unavailable: " + e.getMessage());
    }
    if (optRcs.isEmpty() || optRcs.get().size() != expectedTxCount) {
      throw unavail("receipts for block " + bn + " unavailable");
    }
    return optRcs.get();
  }

  private ObjectNode finishResponse(
      final String primary,
      final List<ObjectNode> items,
      final ParsedReq req,
      final BlockRef fromRef,
      final BlockRef toRef,
      final long cursor,
      final NavigableSet<Long> refBlocks,
      final NavigableSet<Mip16Index.BlockTx> refTxs,
      final Map<Long, Hash> touched) {
    final ObjectNode data = MAPPER.createObjectNode();
    final ArrayNode primArr = MAPPER.createArrayNode();
    for (final ObjectNode item : items) primArr.add(item);
    data.set(primary, primArr);

    if (!primary.equals("blocks") && req.fields.containsKey("blocks")) {
      final Set<String> bSel = req.fields.get("blocks");
      final ArrayNode bArr = MAPPER.createArrayNode();
      final Iterable<Long> it = req.desc ? refBlocks.descendingSet() : refBlocks;
      for (final long bn : it) bArr.add(marshalBlock(bn, bSel, touched));
      data.set("blocks", bArr);
    }

    if (!primary.equals("transactions") && req.fields.containsKey("transactions")) {
      final Set<String> tSel = req.fields.get("transactions");
      final boolean needRc = needsReceiptFields(req);
      final ArrayNode tArr = MAPPER.createArrayNode();
      final Iterable<Mip16Index.BlockTx> it = req.desc ? refTxs.descendingSet() : refTxs;
      long cachedBn = -1L;
      ArrayNode cachedTxs = null;
      List<TransactionReceiptWithMetadata> cachedRcs = null;
      for (final Mip16Index.BlockTx bt : it) {
        if (bt.blockNum() != cachedBn) {
          final BlockWithMetadata<TransactionWithMetadata, Hash> bwm =
              queries
                  .blockByNumber(bt.blockNum())
                  .orElseThrow(() -> unavail("block " + bt.blockNum() + " unavailable"));
          recordBlockHash(touched, bt.blockNum(), bwm.getHeader().getHash());
          final ObjectNode bObj =
              (ObjectNode) MAPPER.valueToTree(blockResultFactory.transactionComplete(bwm));
          cachedTxs = (ArrayNode) bObj.get("transactions");
          cachedRcs =
              needRc
                  ? requireReceipts(
                      bt.blockNum(),
                      bwm.getHeader().getHash(),
                      cachedTxs != null ? cachedTxs.size() : 0)
                  : List.of();
          cachedBn = bt.blockNum();
        }
        final int ti = bt.txIndex();
        if (cachedTxs == null || ti >= cachedTxs.size()) {
          throw unavail("query range changed during execution");
        }
        final TransactionReceiptWithMetadata rc =
            (cachedRcs != null && ti < cachedRcs.size()) ? cachedRcs.get(ti) : null;
        tArr.add(marshalMergedTx((ObjectNode) cachedTxs.get(ti), rc, tSel));
      }
      data.set("transactions", tArr);
    }

    final BlockRef curRef;
    if (cursor == fromRef.number) {
      curRef = fromRef;
    } else if (cursor == toRef.number) {
      curRef = toRef;
    } else {
      curRef = loadBlockRef(cursor);
    }
    recordBlockHash(touched, cursor, curRef.hash);
    verifyCanonical(fromRef, toRef, curRef, touched);

    final ObjectNode resp = MAPPER.createObjectNode();
    resp.set("data", data);
    resp.set("fromBlock", fromRef.toJson());
    resp.set("toBlock", toRef.toJson());
    resp.set("cursorBlock", curRef.toJson());
    return resp;
  }

  // --- 5 Public MIP-16 Query Handlers ---

  /**
   * Executes an {@code eth_queryBlocks} request.
   *
   * @param raw JSON request payload
   * @return JSON query response
   */
  public ObjectNode queryBlocks(final JsonNode raw) {
    return queryBlocks(raw, () -> true);
  }

  /**
   * Executes an {@code eth_queryBlocks} request with request cancellation awareness.
   *
   * @param raw JSON request payload
   * @param isAlive request liveness check
   * @return JSON query response
   */
  public ObjectNode queryBlocks(final JsonNode raw, final BooleanSupplier isAlive) {
    final ParsedReq req = parseRequest(raw, KIND_BLOCKS);
    final List<String> miners =
        req.filter.containsKey("miner") ? parseAddresses(req.filter.get("miner")) : null;
    final BlockRef[] rng = resolveRange(req);
    final BlockRef fromRef = rng[0], toRef = rng[1];
    final long from = fromRef.number, to = toRef.number;
    final long lo = req.desc ? to : from;
    final long hi = req.desc ? from : to;
    final long deadlineNanos = System.nanoTime() + PAGE_SCAN_BUDGET_NANOS;
    final Map<Long, Hash> touched = new HashMap<>();
    final Set<String> sel = req.fields.get("blocks");
    if (sel == null || sel.contains("size")) {
      checkHistoryRange(lo, hi, true, false, false, isAlive, deadlineNanos);
    }
    final List<ObjectNode> items = new ArrayList<>();
    long cursor = to;
    int scanned = 0;
    for (long cur = from; ; cur += req.desc ? -1 : 1) {
      if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
        throw limitExceeded("query exceeded budget before completing first block");
      }
      final long bn = cur;
      final BlockHeader hdr =
          queries
              .getBlockchain()
              .getBlockHeader(bn)
              .orElseThrow(() -> unavail("header " + bn + " unavailable"));
      if (miners == null
          || miners.contains(hdr.getCoinbase().toHexString().toLowerCase(Locale.ROOT))) {
        items.add(marshalBlock(bn, sel, touched));
      }
      scanned++;
      cursor = bn;
      if (items.size() >= req.limit
          || bn == to
          || budgetExhausted(isAlive, deadlineNanos, scanned)) {
        break;
      }
    }
    return finishResponse(
        "blocks", items, req, fromRef, toRef, cursor, new TreeSet<>(), new TreeSet<>(), touched);
  }

  /**
   * Executes an {@code eth_queryTransactions} request.
   *
   * @param raw JSON request payload
   * @return JSON query response
   */
  public ObjectNode queryTransactions(final JsonNode raw) {
    return queryTransactions(raw, () -> true);
  }

  /**
   * Executes an {@code eth_queryTransactions} request with request cancellation awareness.
   *
   * @param raw JSON request payload
   * @param isAlive request liveness check
   * @return JSON query response
   */
  public ObjectNode queryTransactions(final JsonNode raw, final BooleanSupplier isAlive) {
    final ParsedReq req = parseRequest(raw, KIND_TRANSACTIONS);
    final List<String> froms =
        req.filter.containsKey("from") ? parseAddresses(req.filter.get("from")) : null;
    final List<String> tos =
        req.filter.containsKey("to") ? parseAddresses(req.filter.get("to")) : null;
    final List<String> sels =
        req.filter.containsKey("selector") ? parseSelectors(req.filter.get("selector")) : null;
    final BlockRef[] rng = resolveRange(req);
    final BlockRef fromRef = rng[0], toRef = rng[1];
    final long from = fromRef.number, to = toRef.number;
    final Map<Long, Hash> touched = new HashMap<>();
    final long lo = req.desc ? to : from;
    final long hi = req.desc ? from : to;
    final long deadlineNanos = System.nanoTime() + PAGE_SCAN_BUDGET_NANOS;
    final Set<String> sel = req.fields.get("transactions");
    final boolean needRc = needsReceiptFields(req);
    checkHistoryRange(lo, hi, true, needRc, false, isAlive, deadlineNanos);

    final List<byte[]> fromB = hexListToBytes(froms);
    final List<byte[]> toB = hexListToBytes(tos);
    final List<byte[]> selB = hexListToBytes(sels);
    final Mip16Index.ClausePlan plan =
        (flags, allTraced) -> Mip16Index.buildTxClauses(flags, allTraced, fromB, toB, selB);

    final List<ObjectNode> items = new ArrayList<>();
    final TreeSet<Long> refBlocks = new TreeSet<>();
    long cursor = to;
    int scanned = 0;

    Mip16Index.Engine.CandidateBatch batch =
        queryCandidatesBatchPlanChecked(plan, lo, hi, req.desc, false, CANDIDATE_BATCH_BLOCKS);
    if (batch != null) {
      long curLo = lo;
      long curHi = hi;
      while (true) {
        final List<Mip16Index.BlockTx> cands = batch.items();
        boolean stopped = false;
        for (int i = 0; i < cands.size(); ) {
          if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
            throw limitExceeded("query exceeded budget before completing first block");
          }
          final long bn = cands.get(i).blockNum();
          int j = i;
          while (j < cands.size() && cands.get(j).blockNum() == bn) j++;
          final BlockWithMetadata<TransactionWithMetadata, Hash> bwm =
              queries.blockByNumber(bn).orElseThrow(() -> unavail("block " + bn + " unavailable"));
          final ArrayNode txs =
              (ArrayNode)
                  ((ObjectNode) MAPPER.valueToTree(blockResultFactory.transactionComplete(bwm)))
                      .get("transactions");
          final List<TransactionReceiptWithMetadata> rcs =
              needRc ? requireReceipts(bn, bwm.getHeader().getHash(), txs.size()) : List.of();
          boolean blockMatched = false;
          for (int k = i; k < j; k++) {
            final int ti = cands.get(k).txIndex();
            if (ti >= txs.size()) {
              throw unavail("query range changed during execution");
            }
            final ObjectNode txObj = (ObjectNode) txs.get(ti);
            final TransactionReceiptWithMetadata rc = ti < rcs.size() ? rcs.get(ti) : null;
            if (matchesTx(txObj, froms, tos, sels)) {
              items.add(marshalMergedTx(txObj, rc, sel));
              refBlocks.add(bn);
              blockMatched = true;
            }
          }
          if (blockMatched) {
            recordBlockHash(touched, bn, bwm.getHeader().getHash());
          }
          scanned++;
          cursor = bn;
          if (items.size() >= req.limit || budgetExhausted(isAlive, deadlineNanos, scanned)) {
            stopped = true;
            break;
          }
          i = j;
        }
        if (stopped) break;
        if (!batch.hasMore()) {
          cursor = to;
          break;
        }
        if (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos) {
          cursor = batch.lastBlock();
          break;
        }
        if (req.desc) curHi = batch.lastBlock() - 1L;
        else curLo = batch.lastBlock() + 1L;
        batch =
            queryCandidatesBatchPlanChecked(
                plan, curLo, curHi, req.desc, false, CANDIDATE_BATCH_BLOCKS);
        if (batch == null) {
          throw unavail("query range changed during execution");
        }
      }
    } else {
      for (long cur = from; ; cur += req.desc ? -1 : 1) {
        if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
          throw limitExceeded("query exceeded budget before completing first block");
        }
        final long bn = cur;
        final BlockWithMetadata<TransactionWithMetadata, Hash> bwm =
            queries.blockByNumber(bn).orElseThrow(() -> unavail("block " + bn + " unavailable"));
        if (!bwm.getTransactions().isEmpty()) {
          final ArrayNode txs =
              (ArrayNode)
                  ((ObjectNode) MAPPER.valueToTree(blockResultFactory.transactionComplete(bwm)))
                      .get("transactions");
          final List<TransactionReceiptWithMetadata> rcs =
              needRc ? requireReceipts(bn, bwm.getHeader().getHash(), txs.size()) : List.of();
          final int n = txs.size();
          boolean blockMatched = false;
          for (int k = 0; k < n; k++) {
            final int ti = req.desc ? (n - 1 - k) : k;
            final ObjectNode txObj = (ObjectNode) txs.get(ti);
            final TransactionReceiptWithMetadata rc = ti < rcs.size() ? rcs.get(ti) : null;
            if (matchesTx(txObj, froms, tos, sels)) {
              items.add(marshalMergedTx(txObj, rc, sel));
              refBlocks.add(cur);
              blockMatched = true;
            }
          }
          if (blockMatched) {
            recordBlockHash(touched, bn, bwm.getHeader().getHash());
          }
        }
        scanned++;
        cursor = cur;
        if (items.size() >= req.limit
            || cur == to
            || budgetExhausted(isAlive, deadlineNanos, scanned)) {
          break;
        }
      }
    }
    return finishResponse(
        "transactions", items, req, fromRef, toRef, cursor, refBlocks, new TreeSet<>(), touched);
  }

  private static boolean matchesTx(
      final ObjectNode txObj,
      final List<String> froms,
      final List<String> tos,
      final List<String> sels) {
    if (froms != null) {
      final String f = txObj.path("from").asText("").toLowerCase(Locale.ROOT);
      if (!froms.contains(f)) return false;
    }
    if (tos != null) {
      final String t =
          txObj.path("to").isTextual() ? txObj.get("to").asText().toLowerCase(Locale.ROOT) : null;
      if (t == null || !tos.contains(t)) return false;
    }
    if (sels != null) {
      final String inp = txObj.path("input").asText("").toLowerCase(Locale.ROOT);
      if (inp.length() < 10 || !sels.contains(inp.substring(0, 10))) return false;
    }
    return true;
  }

  /**
   * Executes an {@code eth_queryLogs} request.
   *
   * @param raw JSON request payload
   * @return JSON query response
   */
  public ObjectNode queryLogs(final JsonNode raw) {
    return queryLogs(raw, () -> true);
  }

  /**
   * Executes an {@code eth_queryLogs} request with request cancellation awareness.
   *
   * @param raw JSON request payload
   * @param isAlive request liveness check
   * @return JSON query response
   */
  public ObjectNode queryLogs(final JsonNode raw, final BooleanSupplier isAlive) {
    final ParsedReq req = parseRequest(raw, KIND_LOGS);
    final List<String> addrs =
        req.filter.containsKey("address") ? parseAddresses(req.filter.get("address")) : null;
    final List<List<String>> topics =
        req.filter.containsKey("topics") ? parseTopics(req.filter.get("topics")) : List.of();
    final BlockRef[] rng = resolveRange(req);
    final BlockRef fromRef = rng[0], toRef = rng[1];
    final long from = fromRef.number, to = toRef.number;
    final Map<Long, Hash> touched = new HashMap<>();
    final long lo = req.desc ? to : from;
    final long hi = req.desc ? from : to;
    final long deadlineNanos = System.nanoTime() + PAGE_SCAN_BUDGET_NANOS;
    final Set<String> sel = req.fields.get("logs");
    checkHistoryRange(lo, hi, true, true, false, isAlive, deadlineNanos);

    final List<byte[]> addrB = hexListToBytes(addrs);
    final List<List<byte[]>> topicB = new ArrayList<>(topics.size());
    for (final List<String> ts : topics) topicB.add(hexListToBytes(ts));
    final Mip16Index.ClausePlan plan =
        (flags, allTraced) -> Mip16Index.buildLogClauses(flags, addrB, topicB);

    final List<ObjectNode> items = new ArrayList<>();
    final TreeSet<Long> refBlocks = new TreeSet<>();
    final TreeSet<Mip16Index.BlockTx> refTxs = new TreeSet<>();
    long cursor = to;
    int scanned = 0;

    Mip16Index.Engine.CandidateBatch batch =
        queryCandidatesBatchPlanChecked(plan, lo, hi, req.desc, false, CANDIDATE_BATCH_BLOCKS);
    if (batch != null) {
      long curLo = lo;
      long curHi = hi;
      while (true) {
        final List<Mip16Index.BlockTx> cands = batch.items();
        boolean stopped = false;
        for (int i = 0; i < cands.size(); ) {
          if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
            throw limitExceeded("query exceeded budget before completing first block");
          }
          final long bn = cands.get(i).blockNum();
          final Set<Integer> sub = new HashSet<>();
          while (i < cands.size() && cands.get(i).blockNum() == bn) {
            sub.add(cands.get(i).txIndex());
            i++;
          }
          scanBlockLogs(bn, sub, addrs, topics, req.desc, sel, items, refBlocks, refTxs, touched);
          scanned++;
          cursor = bn;
          if (items.size() >= req.limit || budgetExhausted(isAlive, deadlineNanos, scanned)) {
            stopped = true;
            break;
          }
        }
        if (stopped) break;
        if (!batch.hasMore()) {
          cursor = to;
          break;
        }
        if (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos) {
          cursor = batch.lastBlock();
          break;
        }
        if (req.desc) curHi = batch.lastBlock() - 1L;
        else curLo = batch.lastBlock() + 1L;
        batch =
            queryCandidatesBatchPlanChecked(
                plan, curLo, curHi, req.desc, false, CANDIDATE_BATCH_BLOCKS);
        if (batch == null) {
          throw unavail("query range changed during execution");
        }
      }
    } else {
      for (long cur = from; ; cur += req.desc ? -1 : 1) {
        if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
          throw limitExceeded("query exceeded budget before completing first block");
        }
        scanBlockLogs(cur, null, addrs, topics, req.desc, sel, items, refBlocks, refTxs, touched);
        scanned++;
        cursor = cur;
        if (items.size() >= req.limit
            || cur == to
            || budgetExhausted(isAlive, deadlineNanos, scanned)) {
          break;
        }
      }
    }
    return finishResponse("logs", items, req, fromRef, toRef, cursor, refBlocks, refTxs, touched);
  }

  private void scanBlockLogs(
      final long bn,
      final Set<Integer> txSub,
      final List<String> addrs,
      final List<List<String>> topics,
      final boolean desc,
      final Set<String> sel,
      final List<ObjectNode> items,
      final Set<Long> refBlocks,
      final Set<Mip16Index.BlockTx> refTxs,
      final Map<Long, Hash> touched) {
    final Block blk =
        queries
            .getBlockchain()
            .getBlockByNumber(bn)
            .orElseThrow(() -> unavail("block " + bn + " unavailable"));
    final Hash bh = blk.getHash();
    recordBlockHash(touched, bn, bh);
    final int txCount = blk.getBody().getTransactions().size();
    if (txCount == 0) {
      if (txSub != null && !txSub.isEmpty()) {
        throw unavail("query range changed during execution");
      }
      return;
    }
    final List<TransactionReceiptWithMetadata> rcs = requireReceipts(bn, bh, txCount);
    if (txSub != null) {
      for (final int ti : txSub) {
        if (ti < 0 || ti >= rcs.size()) {
          throw unavail("query range changed during execution");
        }
      }
    }
    final List<ObjectNode> blkOut = new ArrayList<>();
    final List<Integer> blkTis = new ArrayList<>();
    int logIdx = 0;
    for (int ti = 0; ti < rcs.size(); ti++) {
      final TransactionReceiptWithMetadata rc = rcs.get(ti);
      final boolean txOk = txSub == null || txSub.contains(ti);
      for (final var lg : rc.getReceipt().getLogsList()) {
        if (txOk && matchesLog(lg, addrs, topics)) {
          final ObjectNode o = MAPPER.createObjectNode();
          o.put("address", lg.getLogger().toHexString());
          final ArrayNode ta = MAPPER.createArrayNode();
          for (final var t : lg.getTopics()) ta.add(t.toHexString());
          o.set("topics", ta);
          o.put("data", lg.getData().toHexString());
          o.put("blockNumber", "0x" + Long.toHexString(bn));
          o.put("blockTimestamp", "0x" + Long.toHexString(blk.getHeader().getTimestamp()));
          o.put("transactionHash", rc.getTransactionHash().toHexString());
          o.put("transactionIndex", "0x" + Integer.toHexString(ti));
          o.put("blockHash", bh.toHexString());
          o.put("logIndex", "0x" + Integer.toHexString(logIdx));
          o.put("removed", false);
          blkOut.add(project(o, sel));
          blkTis.add(ti);
        }
        logIdx++;
      }
    }
    if (desc) {
      Collections.reverse(blkOut);
      Collections.reverse(blkTis);
    }
    for (int i = 0; i < blkOut.size(); i++) {
      items.add(blkOut.get(i));
      refBlocks.add(bn);
      refTxs.add(new Mip16Index.BlockTx(bn, blkTis.get(i)));
    }
  }

  private static boolean matchesLog(
      final org.hyperledger.besu.datatypes.Log lg,
      final List<String> addrs,
      final List<List<String>> topics) {
    if (addrs != null && !addrs.contains(lg.getLogger().toHexString().toLowerCase(Locale.ROOT))) {
      return false;
    }
    final var lts = lg.getTopics();
    if (lts.size() < topics.size()) {
      return false;
    }
    for (int pos = 0; pos < topics.size(); pos++) {
      final List<String> want = topics.get(pos);
      if (want == null) continue;
      if (!want.contains(lts.get(pos).toHexString().toLowerCase(Locale.ROOT))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Executes an {@code eth_queryTraces} request.
   *
   * @param raw JSON request payload
   * @return JSON query response
   */
  public ObjectNode queryTraces(final JsonNode raw) {
    return queryTraces(raw, () -> true);
  }

  /**
   * Executes an {@code eth_queryTraces} request with request cancellation awareness.
   *
   * @param raw JSON request payload
   * @param isAlive request liveness check
   * @return JSON query response
   */
  public ObjectNode queryTraces(final JsonNode raw, final BooleanSupplier isAlive) {
    return queryFrames(raw, KIND_TRACES, false, isAlive);
  }

  /**
   * Executes an {@code eth_queryTransfers} request.
   *
   * @param raw JSON request payload
   * @return JSON query response
   */
  public ObjectNode queryTransfers(final JsonNode raw) {
    return queryTransfers(raw, () -> true);
  }

  /**
   * Executes an {@code eth_queryTransfers} request with request cancellation awareness.
   *
   * @param raw JSON request payload
   * @param isAlive request liveness check
   * @return JSON query response
   */
  public ObjectNode queryTransfers(final JsonNode raw, final BooleanSupplier isAlive) {
    return queryFrames(raw, KIND_TRANSFERS, true, isAlive);
  }

  private ObjectNode queryFrames(
      final JsonNode raw,
      final QueryKind k,
      final boolean transfersOnly,
      final BooleanSupplier isAlive) {
    final ParsedReq req = parseRequest(raw, k);
    final List<String> froms =
        req.filter.containsKey("from") ? parseAddresses(req.filter.get("from")) : null;
    final List<String> tos =
        req.filter.containsKey("to") ? parseAddresses(req.filter.get("to")) : null;
    final List<String> sels =
        req.filter.containsKey("selector") ? parseSelectors(req.filter.get("selector")) : null;
    boolean includeReverted = false;
    if (req.filter.containsKey("includeReverted")) {
      final JsonNode rv = req.filter.get("includeReverted");
      if (!rv.isBoolean()) throw inv("includeReverted must be boolean");
      includeReverted = rv.asBoolean();
    }
    final BlockRef[] rng = resolveRange(req);
    final BlockRef fromRef = rng[0], toRef = rng[1];
    final long from = fromRef.number, to = toRef.number;
    final Map<Long, Hash> touched = new HashMap<>();
    final long lo = req.desc ? to : from;
    final long hi = req.desc ? from : to;
    final long deadlineNanos = System.nanoTime() + TRACE_SCAN_BUDGET_NANOS;
    final Set<String> sel = req.fields.get(k.primary);
    checkHistoryRange(lo, hi, true, needsReceiptFields(req), true, isAlive, deadlineNanos);

    final List<byte[]> fromB = hexListToBytes(froms);
    final List<byte[]> toB = hexListToBytes(tos);
    final List<byte[]> selB = hexListToBytes(sels);
    final Mip16Index.ClausePlan plan =
        (flags, allTraced) -> Mip16Index.buildFrameClauses(flags, transfersOnly, fromB, toB, selB);

    final List<ObjectNode> items = new ArrayList<>();
    final TreeSet<Long> refBlocks = new TreeSet<>();
    final TreeSet<Mip16Index.BlockTx> refTxs = new TreeSet<>();
    long cursor = to;
    int scanned = 0;

    Mip16Index.Engine.CandidateBatch batch =
        queryCandidatesBatchPlanChecked(plan, lo, hi, req.desc, true, CANDIDATE_BATCH_BLOCKS);
    if (batch != null) {
      long curLo = lo;
      long curHi = hi;
      while (true) {
        final List<Mip16Index.BlockTx> cands = batch.items();
        boolean stopped = false;
        for (int i = 0; i < cands.size(); ) {
          if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
            throw limitExceeded("trace query exceeded budget before completing first block");
          }
          final long bn = cands.get(i).blockNum();
          final Set<Integer> sub = new HashSet<>();
          while (i < cands.size() && cands.get(i).blockNum() == bn) {
            sub.add(cands.get(i).txIndex());
            i++;
          }
          scanBlockFrames(
              bn,
              sub,
              transfersOnly,
              includeReverted,
              froms,
              tos,
              sels,
              req.desc,
              sel,
              items,
              refBlocks,
              refTxs,
              touched);
          scanned++;
          cursor = bn;
          if (items.size() >= req.limit || budgetExhausted(isAlive, deadlineNanos, scanned)) {
            stopped = true;
            break;
          }
        }
        if (stopped) break;
        if (!batch.hasMore()) {
          cursor = to;
          break;
        }
        if (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos) {
          cursor = batch.lastBlock();
          break;
        }
        if (req.desc) curHi = batch.lastBlock() - 1L;
        else curLo = batch.lastBlock() + 1L;
        batch =
            queryCandidatesBatchPlanChecked(
                plan, curLo, curHi, req.desc, true, CANDIDATE_BATCH_BLOCKS);
        if (batch == null) {
          throw unavail("query range changed during execution");
        }
      }
    } else {
      for (long cur = from; ; cur += req.desc ? -1 : 1) {
        if (scanned == 0 && (!isAlive.getAsBoolean() || System.nanoTime() >= deadlineNanos)) {
          throw limitExceeded("trace query exceeded budget before completing first block");
        }
        scanBlockFrames(
            cur,
            null,
            transfersOnly,
            includeReverted,
            froms,
            tos,
            sels,
            req.desc,
            sel,
            items,
            refBlocks,
            refTxs,
            touched);
        scanned++;
        cursor = cur;
        if (items.size() >= req.limit
            || cur == to
            || budgetExhausted(isAlive, deadlineNanos, scanned)) {
          break;
        }
      }
    }
    return finishResponse(
        k.primary, items, req, fromRef, toRef, cursor, refBlocks, refTxs, touched);
  }

  private void scanBlockFrames(
      final long bn,
      final Set<Integer> txSub,
      final boolean transfersOnly,
      final boolean includeReverted,
      final List<String> froms,
      final List<String> tos,
      final List<String> sels,
      final boolean desc,
      final Set<String> sel,
      final List<ObjectNode> items,
      final Set<Long> refBlocks,
      final Set<Mip16Index.BlockTx> refTxs,
      final Map<Long, Hash> touched) {
    if (bn == 0) return;
    final Block blk =
        queries
            .getBlockchain()
            .getBlockByNumber(bn)
            .orElseThrow(() -> unavail("block " + bn + " unavailable"));
    recordBlockHash(touched, bn, blk.getHash());
    if (blk.getBody().getTransactions().isEmpty()) return;
    final List<FlatTrace> traces =
        traceBlockFlat(blk)
            .orElseThrow(() -> unavail("historical state unavailable for block " + bn));

    final List<ObjectNode> blkOut = new ArrayList<>();
    final List<Integer> blkTis = new ArrayList<>();
    int curTx = -1;
    int revDepth = -1;
    for (final FlatTrace tr : traces) {
      if (tr.getTransactionPosition() == null || tr.getAction() == null) continue;
      final int ti = tr.getTransactionPosition();
      final List<Integer> ta = tr.getTraceAddress() != null ? tr.getTraceAddress() : List.of();
      if (ti != curTx) {
        curTx = ti;
        revDepth = -1;
      }
      if (revDepth >= 0 && ta.size() <= revDepth) revDepth = -1;
      final String errStr = tr.getError();
      final boolean hasErr = errStr != null && !errStr.isEmpty();
      final boolean reverted = revDepth >= 0 || hasErr;
      if (revDepth < 0 && hasErr) revDepth = ta.size();
      if (reverted && !includeReverted) continue;
      if (txSub != null && !txSub.contains(ti)) continue;

      final Action a = tr.getAction();
      final Result res = tr.getResult() != null ? tr.getResult().get() : null;
      final Result rawRes = tr.getRawResult();
      final String rawType = tr.getType() != null ? tr.getType().toLowerCase(Locale.ROOT) : "";
      final String typ;
      final String fromHex;
      String toHex;
      final String valHex;
      final String gasHex;
      final String inputHex;
      switch (rawType) {
        case "call" -> {
          typ = a.getCallType() != null ? a.getCallType().toUpperCase(Locale.ROOT) : "CALL";
          fromHex = a.getFrom();
          toHex = a.getTo();
          valHex = a.getValue() != null ? a.getValue() : "0x0";
          gasHex = a.getGas() != null ? a.getGas() : "0x0";
          inputHex = a.getInput() != null ? a.getInput() : "0x";
        }
        case "create" -> {
          typ =
              a.getCreationMethod() != null && !a.getCreationMethod().isEmpty()
                  ? a.getCreationMethod().toUpperCase(Locale.ROOT)
                  : "CREATE";
          fromHex = a.getFrom();
          toHex = (res != null) ? res.getAddress() : null;
          valHex = a.getValue() != null ? a.getValue() : "0x0";
          gasHex = a.getGas() != null ? a.getGas() : "0x0";
          inputHex = a.getInit() != null ? a.getInit() : "0x";
        }
        case "suicide" -> {
          typ = "SELFDESTRUCT";
          fromHex = a.getAddress();
          toHex = a.getRefundAddress();
          valHex = a.getBalance() != null ? a.getBalance() : "0x0";
          gasHex = "0x0";
          inputHex = "0x";
        }
        default -> {
          continue;
        }
      }
      final String gasUsedHex;
      if (hasErr && !rawType.equals("suicide") && !"Reverted".equals(errStr)) {
        gasUsedHex = gasHex;
      } else {
        gasUsedHex = (rawRes != null && rawRes.getGasUsed() != null) ? rawRes.getGasUsed() : "0x0";
      }
      final String outputHex;
      if (res != null && rawType.equals("create") && res.getCode() != null) {
        outputHex = res.getCode();
      } else if (res != null && res.getOutput() != null) {
        outputHex = res.getOutput();
      } else if (tr.getRevertReason() != null) {
        outputHex = tr.getRevertReason();
      } else {
        outputHex = "0x";
      }

      if (transfersOnly) {
        if (parseHexBigInt(valHex).signum() <= 0) continue;
        if (typ.equals("DELEGATECALL") || typ.equals("CALLCODE")) continue;
      }
      if (froms != null && (fromHex == null || !froms.contains(fromHex.toLowerCase(Locale.ROOT)))) {
        continue;
      }
      if (tos != null && (toHex == null || !tos.contains(toHex.toLowerCase(Locale.ROOT)))) {
        continue;
      }
      if (sels != null) {
        final String il = inputHex.toLowerCase(Locale.ROOT);
        if (il.length() < 10 || !sels.contains(il.substring(0, 10))) continue;
      }

      final ObjectNode o = MAPPER.createObjectNode();
      o.put("type", typ);
      o.put("from", fromHex != null ? fromHex.toLowerCase(Locale.ROOT) : null);
      if (toHex != null) o.put("to", toHex.toLowerCase(Locale.ROOT));
      else o.putNull("to");
      o.put("value", "0x" + parseHexBigInt(valHex).toString(16));
      o.put("gas", "0x" + parseHexBigInt(gasHex).toString(16));
      o.put("gasUsed", "0x" + parseHexBigInt(gasUsedHex).toString(16));
      o.put("input", inputHex.toLowerCase(Locale.ROOT));
      o.put("output", outputHex.toLowerCase(Locale.ROOT));
      if (hasErr) o.put("error", errStr);
      else o.putNull("error");
      o.put("reverted", reverted);
      o.put("blockHash", blk.getHash().toHexString());
      o.put("blockNumber", "0x" + Long.toHexString(bn));
      o.put("transactionHash", tr.getTransactionHash());
      o.put("transactionIndex", "0x" + Integer.toHexString(ti));
      final ArrayNode taArr = MAPPER.createArrayNode();
      for (final int p : ta) taArr.add(p);
      o.set("traceAddress", taArr);

      blkOut.add(project(o, sel));
      blkTis.add(ti);
    }
    if (desc) {
      Collections.reverse(blkOut);
      Collections.reverse(blkTis);
    }
    for (int i = 0; i < blkOut.size(); i++) {
      items.add(blkOut.get(i));
      refBlocks.add(bn);
      refTxs.add(new Mip16Index.BlockTx(bn, blkTis.get(i)));
    }
  }
}
