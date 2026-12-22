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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.hyperledger.besu.ethereum.mainnet.feemarket.ExcessBlobGasCalculator.calculateExcessBlobGasForParent;

import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.Tracer;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.TransactionTrace;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.DebugTraceTransactionResult;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.debug.TraceOptions;
import org.hyperledger.besu.ethereum.debug.TracerType;
import org.hyperledger.besu.ethereum.mainnet.ImmutableTransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.vm.StreamingDebugOperationTracer;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

public class DebugTraceBlockStreamer {

  // Sized to stay below Netty's default high watermark (64 KB). This ensures each
  // flush does not overshoot the backpressure threshold in JsonResponseStreamer, allowing
  // the drain/resume cycle to regulate direct-memory usage smoothly.
  private static final int BUF_SIZE = 32 * 1024;

  private static final byte[] TX_OPEN = "{\"txHash\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_RESULT_STRUCT_OPEN =
      "\",\"result\":{\"structLogs\":[".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_GAS_PREFIX = "],\"gas\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_FAILED_TRUE_RV =
      ",\"failed\":true,\"returnValue\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_FAILED_FALSE_RV =
      ",\"failed\":false,\"returnValue\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_REGULAR_GAS_USED =
      "\",\"regularGasUsed\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_STATE_GAS_USED =
      ",\"stateGasUsed\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_GAS_REFUND = ",\"gasRefund\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_CLOSE = "\"}}".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] TX_CLOSE_AFTER_NUMBER = "}}".getBytes(StandardCharsets.US_ASCII);

  private static final byte[] SL_PC = "{\"pc\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_OP = ",\"op\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_GAS = "\",\"gas\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_GAS_COST = ",\"gasCost\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_STATE_GAS_COST =
      ",\"stateGasCost\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_STATE_GAS_RESERVOIR =
      ",\"stateGasReservoir\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_DEPTH = ",\"depth\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_REFUND = ",\"refund\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_STACK = ",\"stack\":[".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_MEMORY = ",\"memory\":[".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_RETURN_DATA =
      ",\"returnData\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_STORAGE = ",\"storage\":{".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_REASON = ",\"reason\":\"".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] SL_ERROR = ",\"error\":\"".getBytes(StandardCharsets.US_ASCII);

  private static final byte COMMA = ',';
  private static final byte QUOTE = '"';
  private static final byte COLON = ':';
  private static final byte OBJ_CLOSE = '}';
  private static final byte ARR_CLOSE = ']';

  private final Block block;

  /**
   * Caller-supplied options with the server step ceiling already applied. Every tracer built here —
   * streaming and accumulating alike — is constructed from this, so no request path can exceed the
   * configured ceiling.
   */
  private final TraceOptions traceOptions;

  private final ProtocolSchedule protocolSchedule;
  private final BlockchainQueries blockchainQueries;

  private final byte[] numBuf = new byte[20];
  private final byte[] writeBuf = new byte[BUF_SIZE];
  private final HashMap<String, byte[]> opcodeCache = new HashMap<>(256);

  private OutputStream rawOut;
  private int writePos;
  private boolean firstStructLog;
  private boolean firstTx;
  private int logIndexOffset;

  public DebugTraceBlockStreamer(
      final Block block,
      final TraceOptions traceOptions,
      final ProtocolSchedule protocolSchedule,
      final BlockchainQueries blockchainQueries) {
    this(block, traceOptions, protocolSchedule, blockchainQueries, 0L);
  }

  public DebugTraceBlockStreamer(
      final Block block,
      final TraceOptions traceOptions,
      final ProtocolSchedule protocolSchedule,
      final BlockchainQueries blockchainQueries,
      final long serverStepLimit) {
    this.block = block;
    this.traceOptions = TraceStepLimit.clamp(traceOptions, serverStepLimit);
    this.protocolSchedule = protocolSchedule;
    this.blockchainQueries = blockchainQueries;
  }

  // ── unsynchronized buffer management ──────────────────────────────

  private void flushBuf() throws IOException {
    if (writePos > 0) {
      rawOut.write(writeBuf, 0, writePos);
      writePos = 0;
    }
  }

  private void writeByte(final int b) throws IOException {
    if (writePos >= BUF_SIZE) flushBuf();
    writeBuf[writePos++] = (byte) b;
  }

  private void writeBytes(final byte[] src) throws IOException {
    writeBytes(src, 0, src.length);
  }

  private void writeBytes(final byte[] src, final int off, final int len) throws IOException {
    if (len >= BUF_SIZE) {
      flushBuf();
      rawOut.write(src, off, len);
      return;
    }
    if (writePos + len > BUF_SIZE) flushBuf();
    System.arraycopy(src, off, writeBuf, writePos, len);
    writePos += len;
  }

  // ── public API ────────────────────────────────────────────────────

  public Optional<RpcErrorType> streamTo(
      final OutputStream out, final ObjectMapper mapper, final BooleanSupplier isAlive)
      throws IOException {
    return streamTo(out, mapper, isAlive, () -> {});
  }

  /**
   * Streams the trace. {@code beforeFirstByte} runs only once the parent world state is open, and
   * before any trace byte is flushed. {@link
   * org.hyperledger.besu.ethereum.api.jsonrpc.JsonResponseStreamer} commits the HTTP response on
   * the first write, so the caller uses that hook to emit the JSON-RPC prefix. When the parent
   * state cannot be loaded this returns the error and writes nothing. The genesis block has nothing
   * to trace and is written as {@code []}.
   */
  Optional<RpcErrorType> streamTo(
      final OutputStream out,
      final ObjectMapper mapper,
      final BooleanSupplier isAlive,
      final BeforeFirstByte beforeFirstByte)
      throws IOException {
    this.rawOut = out;
    this.writePos = 0;
    this.firstTx = true;
    this.logIndexOffset = 0;

    try {
      if (block.getHeader().getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER) {
        beforeFirstByte.run();
        writeByte('[');
        writeByte(']');
        flushBuf();
        return Optional.empty();
      }

      final boolean[] started = {false};
      final Optional<Boolean> traced =
          Tracer.processTracing(
              blockchainQueries,
              Optional.of(block.getHeader()),
              traceableState -> {
                try {
                  beforeFirstByte.run();
                  started[0] = true;
                  writeByte('[');
                } catch (final IOException e) {
                  throw new UncheckedIOException(e);
                }
                return traceLoadedBlock(traceableState, mapper, isAlive);
              });

      if (traced.isEmpty() && !started[0]) {
        return Optional.of(parentStateError());
      }

      writeByte(']');
      flushBuf();
      return Optional.empty();
    } finally {
      this.rawOut = null;
    }
  }

  private Optional<Boolean> traceLoadedBlock(
      final Tracer.TraceableState traceableState,
      final ObjectMapper mapper,
      final BooleanSupplier isAlive) {
    final ProtocolSpec protocolSpec = protocolSchedule.getByBlockHeader(block.getHeader());
    final MainnetTransactionProcessor transactionProcessor = protocolSpec.getTransactionProcessor();
    final TraceBlock.ChainUpdater chainUpdater = new TraceBlock.ChainUpdater(traceableState);

    final BlockHeader header = block.getHeader();
    final Optional<BlockHeader> maybeParentHeader =
        blockchainQueries.getBlockchain().getBlockHeader(header.getParentHash());
    final Wei blobGasPrice =
        protocolSpec
            .getFeeMarket()
            .blobGasPricePerGas(
                maybeParentHeader
                    .map(parent -> calculateExcessBlobGasForParent(protocolSpec, parent))
                    .orElse(BlobGas.ZERO));
    final BlockHashLookup blockHashLookup =
        protocolSpec
            .getPreExecutionProcessor()
            .createBlockHashLookup(blockchainQueries.getBlockchain(), header);

    final boolean isOpcodeTracer = traceOptions.tracerType() == TracerType.OPCODE_TRACER;

    final List<Transaction> transactions = block.getBody().getTransactions();
    for (int i = 0; i < transactions.size(); i++) {
      if (!isAlive.getAsBoolean()) break;
      final Transaction transaction = transactions.get(i);
      if (isOpcodeTracer) {
        streamOpcodeTransaction(
            transaction,
            chainUpdater,
            transactionProcessor,
            protocolSpec,
            header,
            blobGasPrice,
            blockHashLookup);
      } else {
        try {
          final byte[] json =
              mapper.writeValueAsBytes(
                  buildTransactionResult(
                      transaction,
                      i,
                      chainUpdater,
                      transactionProcessor,
                      protocolSpec,
                      header,
                      blobGasPrice,
                      blockHashLookup));
          if (!firstTx) writeByte(COMMA);
          firstTx = false;
          writeBytes(json);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }

    return Optional.of(Boolean.TRUE);
  }

  public List<Object> accumulateAll(final BooleanSupplier isAlive) {
    if (block.getHeader().getNumber() == BlockHeader.GENESIS_BLOCK_NUMBER) {
      return List.of();
    }
    final List<Object> results = new ArrayList<>();
    this.logIndexOffset = 0;
    // getAndMapWorldState returns empty both when the parent state is missing and when the tracer
    // throws. The flag keeps a trace that started from being reported as pruned history.
    final boolean[] started = {false};
    final Optional<Boolean> traced =
        Tracer.processTracing(
            blockchainQueries,
            Optional.of(block.getHeader()),
            traceableState -> {
              started[0] = true;
              final ProtocolSpec protocolSpec =
                  protocolSchedule.getByBlockHeader(block.getHeader());
              final MainnetTransactionProcessor transactionProcessor =
                  protocolSpec.getTransactionProcessor();
              final TraceBlock.ChainUpdater chainUpdater =
                  new TraceBlock.ChainUpdater(traceableState);

              final BlockHeader header = block.getHeader();
              final Optional<BlockHeader> maybeParentHeader =
                  blockchainQueries.getBlockchain().getBlockHeader(header.getParentHash());
              final Wei blobGasPrice =
                  protocolSpec
                      .getFeeMarket()
                      .blobGasPricePerGas(
                          maybeParentHeader
                              .map(parent -> calculateExcessBlobGasForParent(protocolSpec, parent))
                              .orElse(BlobGas.ZERO));
              final BlockHashLookup blockHashLookup =
                  protocolSpec
                      .getPreExecutionProcessor()
                      .createBlockHashLookup(blockchainQueries.getBlockchain(), header);

              final List<Transaction> transactions = block.getBody().getTransactions();
              for (int i = 0; i < transactions.size(); i++) {
                if (!isAlive.getAsBoolean()) break;
                final Transaction transaction = transactions.get(i);
                results.add(
                    buildTransactionResult(
                        transaction,
                        i,
                        chainUpdater,
                        transactionProcessor,
                        protocolSpec,
                        header,
                        blobGasPrice,
                        blockHashLookup));
              }

              return Optional.of(Boolean.TRUE);
            });
    if (traced.isEmpty()) {
      throw new UnavailableParentStateException(
          started[0] ? RpcErrorType.INTERNAL_ERROR : parentStateError());
    }
    return results;
  }

  private RpcErrorType parentStateError() {
    return WorldStateUnavailable.error(
        blockchainQueries.getBlockchain(), blockchainQueries.getWorldStateArchive());
  }

  @FunctionalInterface
  interface BeforeFirstByte {
    void run() throws IOException;
  }

  // ── streaming opcode transaction ──────────────────────────────────

  private void streamOpcodeTransaction(
      final Transaction transaction,
      final TraceBlock.ChainUpdater chainUpdater,
      final MainnetTransactionProcessor transactionProcessor,
      final ProtocolSpec protocolSpec,
      final BlockHeader header,
      final Wei blobGasPrice,
      final BlockHashLookup blockHashLookup) {

    final StreamingDebugOperationTracer tracer =
        new StreamingDebugOperationTracer(
            traceOptions.opCodeTracerConfig(), true, this::writeStructLog);

    try {
      if (!firstTx) writeByte(COMMA);
      firstTx = false;

      writeBytes(TX_OPEN);
      writeAscii(transaction.getHash().toHexString());
      writeBytes(TX_RESULT_STRUCT_OPEN);

      firstStructLog = true;

      final TransactionProcessingResult result =
          transactionProcessor.processTransaction(
              chainUpdater.getNextUpdater(),
              header,
              transaction,
              header.getCoinbase(),
              tracer,
              blockHashLookup,
              ImmutableTransactionValidationParams.builder().build(),
              blobGasPrice,
              Optional.empty());

      writeBytes(TX_GAS_PREFIX);
      writeLong(transaction.getGasLimit() - result.getGasRemaining());
      writeBytes(result.isSuccessful() ? TX_FAILED_FALSE_RV : TX_FAILED_TRUE_RV);
      writeAscii(result.getOutput().toHexString());
      if (protocolSpec.getGasCalculator().stateGasCostCalculator().isActive()) {
        writeBytes(TX_REGULAR_GAS_USED);
        writeLong(result.getExecutionGasUsedForBlock());
        writeBytes(TX_STATE_GAS_USED);
        writeLong(result.getStateGasUsed());
        writeBytes(TX_GAS_REFUND);
        writeLong(result.getGasRefund());
        writeBytes(TX_CLOSE_AFTER_NUMBER);
      } else {
        writeBytes(TX_CLOSE);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ── non-streaming fallback (flat tracer, etc.) ────────────────────

  private DebugTraceTransactionResult buildTransactionResult(
      final Transaction transaction,
      final int transactionIndex,
      final TraceBlock.ChainUpdater chainUpdater,
      final MainnetTransactionProcessor transactionProcessor,
      final ProtocolSpec protocolSpec,
      final BlockHeader header,
      final Wei blobGasPrice,
      final BlockHashLookup blockHashLookup) {
    final DebugTraceTransactionStep step =
        DebugTraceTransactionStep.of(traceOptions, protocolSpec, logIndexOffset);

    final TransactionProcessingResult result =
        transactionProcessor.processTransaction(
            chainUpdater.getNextUpdater(),
            header,
            transaction,
            header.getCoinbase(),
            step.getOperationTracer(),
            blockHashLookup,
            ImmutableTransactionValidationParams.builder().build(),
            blobGasPrice,
            Optional.empty());
    logIndexOffset += result.getLogs().size();

    final TransactionTrace transactionTrace =
        new TransactionTrace(
            transaction,
            result,
            step.getOperationTracer().getTraceFrames(),
            Optional.of(block),
            transactionIndex);

    return step.buildResult(transactionTrace);
  }

  // ── struct log writer (hot path) ──────────────────────────────────

  private void writeStructLog(
      final int pc,
      final String opcode,
      final long gasRemaining,
      final long gasCost,
      final long stateGasCost,
      final long stateGasReservoir,
      final int depth,
      final Bytes[] stack,
      final Bytes memory,
      final long refund,
      final Bytes returnData,
      final Map<UInt256, UInt256> storage,
      final ExceptionalHaltReason haltReason,
      final Bytes revertReason) {
    try {
      if (!firstStructLog) writeByte(COMMA);
      firstStructLog = false;

      writeBytes(SL_PC);
      writeInt(pc);

      writeBytes(SL_OP);
      writeBytes(opcodeToBytes(opcode));

      writeBytes(SL_GAS);
      writeLong(gasRemaining);

      writeBytes(SL_GAS_COST);
      writeLong(gasCost);

      if (stateGasCost != 0) {
        writeBytes(SL_STATE_GAS_COST);
        writeLong(stateGasCost);
      }

      if (stateGasReservoir != 0) {
        writeBytes(SL_STATE_GAS_RESERVOIR);
        writeLong(stateGasReservoir);
      }

      writeBytes(SL_DEPTH);
      writeInt(depth + 1);

      if (refund > 0) {
        writeBytes(SL_REFUND);
        writeLong(refund);
      }

      if (stack != null) {
        writeBytes(SL_STACK);
        for (int s = 0; s < stack.length; s++) {
          if (s > 0) writeByte(COMMA);
          writeByte(QUOTE);
          writeHex(stack[s].toArrayUnsafe(), true);
          writeByte(QUOTE);
        }
        writeByte(ARR_CLOSE);
      }

      if (memory != null) {
        writeBytes(SL_MEMORY);
        final int wordCount = memory.size() / 32;
        for (int i = 0; i < wordCount; i++) {
          if (i > 0) writeByte(COMMA);
          writeByte(QUOTE);
          writeHex(memory.slice(i * 32, 32).toArrayUnsafe(), false);
          writeByte(QUOTE);
        }
        writeByte(ARR_CLOSE);
      }

      if (traceOptions.opCodeTracerConfig().traceReturnData()) {
        if (returnData != null && !returnData.isEmpty()) {
          writeBytes(SL_RETURN_DATA);
          writeHex(returnData.toArrayUnsafe(), false);
          writeByte(QUOTE);
        }
      }

      if (storage != null) {
        writeBytes(SL_STORAGE);
        boolean firstEntry = true;
        for (final Map.Entry<UInt256, UInt256> entry : storage.entrySet()) {
          if (!firstEntry) writeByte(COMMA);
          firstEntry = false;
          writeByte(QUOTE);
          writeHex(entry.getKey().toArrayUnsafe(), false);
          writeByte(QUOTE);
          writeByte(COLON);
          writeByte(QUOTE);
          writeHex(entry.getValue().toArrayUnsafe(), false);
          writeByte(QUOTE);
        }
        writeByte(OBJ_CLOSE);
      }

      if (revertReason != null) {
        writeBytes(SL_REASON);
        writeHex(revertReason.toArrayUnsafe(), true);
        writeByte(QUOTE);
      }

      if (haltReason != null) {
        writeBytes(SL_ERROR);
        writeBytes(haltReason.name().getBytes(StandardCharsets.US_ASCII));
        writeByte(QUOTE);
      }

      writeByte(OBJ_CLOSE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ── primitives ────────────────────────────────────────────────────

  /**
   * Encodes {@code bytes} as {@code 0x}-prefixed hex directly into {@link #writeBuf}, flushing
   * first if needed to guarantee room. For values whose hex exceeds the buffer size, writes in
   * chunks.
   */
  private void writeHex(final byte[] bytes, final boolean stripLeading) throws IOException {
    // encodeTo always writes the "0x" prefix (2 bytes) plus at least one hex digit,
    // even when the input is empty (producing "0x0" = 3 bytes).
    final int maxLen = Math.max(3, 2 + bytes.length * 2);
    if (maxLen <= BUF_SIZE) {
      if (writePos + maxLen > BUF_SIZE) flushBuf();
      writePos = HexWriter.encodeTo(bytes, bytes.length, writeBuf, writePos, stripLeading);
    } else {
      // Value too large for writeBuf — write prefix + hex in chunks via rawOut
      flushBuf();
      rawOut.write('0');
      rawOut.write('x');
      for (final byte b : bytes) {
        rawOut.write(HexWriter.HEX_PAIR[(b & 0xFF) << 1]);
        rawOut.write(HexWriter.HEX_PAIR[((b & 0xFF) << 1) + 1]);
      }
    }
  }

  private byte[] opcodeToBytes(final String opcode) {
    return opcodeCache.computeIfAbsent(opcode, s -> s.getBytes(StandardCharsets.US_ASCII));
  }

  private void writeLong(final long value) throws IOException {
    if (value >= 0 && value <= 9) {
      writeByte('0' + (int) value);
      return;
    }
    long remaining = value;
    boolean neg = false;
    if (remaining < 0) {
      neg = true;
      remaining = -remaining;
    }
    int pos = numBuf.length;
    while (remaining > 0) {
      numBuf[--pos] = (byte) ('0' + (int) (remaining % 10));
      remaining /= 10;
    }
    if (neg) {
      numBuf[--pos] = '-';
    }
    writeBytes(numBuf, pos, numBuf.length - pos);
  }

  private void writeInt(final int value) throws IOException {
    writeLong(value);
  }

  private void writeAscii(final String s) throws IOException {
    writeBytes(s.getBytes(StandardCharsets.US_ASCII));
  }
}
