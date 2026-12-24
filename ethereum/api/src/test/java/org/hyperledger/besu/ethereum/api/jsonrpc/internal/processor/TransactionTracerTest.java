/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ImmutableTransactionTraceParams;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.blockhash.PreExecutionProcessor;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.vm.DebugOperationTracer;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.tracing.StreamingOperationTracer;
import org.hyperledger.besu.evm.tracing.TraceFrame;
import org.hyperledger.besu.evm.worldstate.StackedUpdater;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class TransactionTracerTest {

  @TempDir private Path traceDir;

  @Mock private ProtocolSchedule protocolSchedule;
  @Mock private ProtocolContext protocolContext;
  @Mock private Blockchain blockchain;

  @Mock private BlockHeader blockHeader;

  @Mock private BlockBody blockBody;

  @Mock private BlockHeader previousBlockHeader;

  @Mock private Transaction transaction;

  @Mock private Transaction otherTransaction;

  @Mock private DebugOperationTracer tracer;

  @Mock private ProtocolSpec protocolSpec;
  @Mock private GasCalculator gasCalculator;
  @Mock private GasLimitCalculator gasLimitCalculator;
  @Mock private PreExecutionProcessor preExecutionProcessor;

  @Mock private Tracer.TraceableState mutableWorldState;

  @Mock private MainnetTransactionProcessor transactionProcessor;

  private TransactionTracer transactionTracer;
  private final BadBlockManager badBlockManager = new BadBlockManager();

  private final Hash transactionHash =
      Hash.fromHexString("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
  private final Hash otherTransactionHash =
      Hash.fromHexString("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
  private final Hash blockHash =
      Hash.fromHexString("cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc");

  private final Hash previousBlockHash =
      Hash.fromHexString("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");

  private final Hash invalidBlockHash =
      Hash.fromHexString("1111111111111111111111111111111111111111111111111111111111111111");

  @BeforeEach
  public void setUp() throws Exception {
    transactionTracer =
        new TransactionTracer(new BlockReplay(protocolSchedule, protocolContext, blockchain));
    when(transaction.getHash()).thenReturn(transactionHash);
    when(otherTransaction.getHash()).thenReturn(otherTransactionHash);
    when(blockHeader.getNumber()).thenReturn(12L);
    when(blockHeader.getHash()).thenReturn(blockHash);
    when(blockHeader.getParentHash()).thenReturn(previousBlockHash);
    when(protocolSchedule.getByBlockHeader(blockHeader)).thenReturn(protocolSpec);
    when(protocolSpec.getTransactionProcessor()).thenReturn(transactionProcessor);
    when(protocolSpec.getMiningBeneficiaryCalculator()).thenReturn(BlockHeader::getCoinbase);
    when(protocolSpec.getFeeMarket()).thenReturn(FeeMarket.london(0L));
    when(blockchain.getChainHeadHeader()).thenReturn(blockHeader);
    when(protocolSpec.getGasCalculator()).thenReturn(gasCalculator);
    when(protocolSpec.getGasLimitCalculator()).thenReturn(gasLimitCalculator);
    when(protocolSpec.getPreExecutionProcessor()).thenReturn(preExecutionProcessor);
    when(protocolContext.getBadBlockManager()).thenReturn(badBlockManager);
  }

  @Test
  public void traceTransactionShouldReturnNoneWhenBlockHeaderNotFound() {
    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(
            mutableWorldState, invalidBlockHash, transactionHash, tracer);
    assertThat(transactionTrace).isEmpty();
  }

  @Test
  public void traceTransactionShouldReturnTraceFramesFromExecutionTracer() {
    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));
    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    final List<TraceFrame> traceFrames = Collections.singletonList(mock(TraceFrame.class));
    when(tracer.getTraceFrames()).thenReturn(traceFrames);
    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);

    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(mutableWorldState, blockHash, transactionHash, tracer);

    assertThat(transactionTrace.map(TransactionTrace::getTraceFrames)).contains(traceFrames);
  }

  @Test
  public void
      traceTransactionShouldReturnTraceFramesFromExecutionTracerAfterExecutingOtherTransactions() {
    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    when(blockBody.getTransactions()).thenReturn(Arrays.asList(otherTransaction, transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    final List<TraceFrame> traceFrames = Collections.singletonList(mock(TraceFrame.class));
    when(tracer.getTraceFrames()).thenReturn(traceFrames);
    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    when(updater.updater()).thenReturn(mock(WorldUpdater.class));

    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(mutableWorldState, blockHash, transactionHash, tracer);

    assertThat(transactionTrace.map(TransactionTrace::getTraceFrames)).contains(traceFrames);
  }

  @Test
  public void traceTransactionShouldReturnResultFromProcessTransaction() {
    final TransactionProcessingResult result = mock(TransactionProcessingResult.class);

    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    when(transactionProcessor.processTransaction(
            eq(updater),
            eq(blockHeader),
            eq(transaction),
            eq(null),
            eq(tracer),
            any(),
            any(),
            eq(Wei.ZERO)))
        .thenReturn(result);

    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(mutableWorldState, blockHash, transactionHash, tracer);

    assertThat(transactionTrace.map(TransactionTrace::getResult)).contains(result);
  }

  @Test
  public void traceTransactionShouldReturnEmptyResultWhenTransactionNotInCurrentBlock() {

    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(otherTransaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    when(updater.updater()).thenReturn(mock(WorldUpdater.class));

    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(mutableWorldState, blockHash, transactionHash, tracer);

    assertThat(transactionTrace).isEmpty();
  }

  @Test
  public void traceTransactionShouldReturnEmptyResultWhenBlockIsNotAvailable() {

    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.empty());

    final Optional<TransactionTrace> transactionTrace =
        transactionTracer.traceTransaction(mutableWorldState, blockHash, transactionHash, tracer);

    assertThat(transactionTrace).isEmpty();
  }

  @Test
  public void traceTransactionToFileShouldReturnEmptyListWhenNoTransaction() {

    final List<Transaction> transactions = new ArrayList<>();

    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    when(blockBody.getTransactions()).thenReturn(transactions);
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    final List<String> transactionTraces =
        transactionTracer.traceTransactionToFile(
            mutableWorldState,
            blockHash,
            Optional.of(ImmutableTransactionTraceParams.builder().build()),
            traceDir);

    assertThat(transactionTraces).isEmpty();
  }

  @Test
  public void traceTransactionToFileShouldReturnResultFromProcessTransaction() throws IOException {

    List<Transaction> transactions = Collections.singletonList(transaction);
    when(blockBody.getTransactions()).thenReturn(transactions);
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));

    final TransactionProcessingResult result = mock(TransactionProcessingResult.class);
    when(result.getOutput()).thenReturn(Bytes.of(0x01, 0x02));

    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    final WorldUpdater stackedUpdater = mock(StackedUpdater.class);
    when(updater.updater()).thenReturn(stackedUpdater);
    when(transactionProcessor.processTransaction(
            eq(stackedUpdater),
            eq(blockHeader),
            eq(transaction),
            eq(null),
            any(StreamingOperationTracer.class),
            any(),
            any(),
            eq(Wei.ZERO)))
        .thenReturn(result);

    final List<String> transactionTraces =
        transactionTracer.traceTransactionToFile(
            mutableWorldState,
            blockHash,
            Optional.of(ImmutableTransactionTraceParams.builder().build()),
            traceDir);

    assertThat(transactionTraces.size()).isEqualTo(1);
    assertThat(Files.readString(Path.of(transactionTraces.get(0))))
        .contains("{\"output\":\"0102\",\"gasUsed\":\"0x0\"");
  }

  @Test
  public void traceTransactionToFileShouldOmitReturnDataWhenNotEnabled() throws IOException {
    assertThat(traceToFileWithReturnData(ImmutableTransactionTraceParams.builder().build()))
        .contains("\"returnData\":\"0xabcd\"");
    assertThat(
            traceToFileWithReturnData(
                ImmutableTransactionTraceParams.builder().enableReturnDataNullable(true).build()))
        .contains("\"returnData\":\"0xabcd\"");
    assertThat(
            traceToFileWithReturnData(
                ImmutableTransactionTraceParams.builder().enableReturnDataNullable(false).build()))
        .doesNotContain("returnData");
  }

  private String traceToFileWithReturnData(final ImmutableTransactionTraceParams params)
      throws IOException {
    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    final WorldUpdater stackedUpdater = mock(StackedUpdater.class);
    when(updater.updater()).thenReturn(stackedUpdater);

    final TransactionProcessingResult result = mock(TransactionProcessingResult.class);
    when(result.getOutput()).thenReturn(Bytes.of(0x01, 0x02));
    when(transactionProcessor.processTransaction(
            eq(stackedUpdater),
            eq(blockHeader),
            eq(transaction),
            eq(null),
            any(StreamingOperationTracer.class),
            any(),
            any(),
            eq(Wei.ZERO)))
        .thenAnswer(
            invocation -> {
              final StreamingOperationTracer streamingTracer = invocation.getArgument(4);
              final Operation operation = mock(Operation.class);
              when(operation.getName()).thenReturn("STOP");
              final MessageFrame frame = mock(MessageFrame.class);
              when(frame.getCurrentOperation()).thenReturn(operation);
              when(frame.getReturnData()).thenReturn(Bytes.fromHexString("0xabcd"));
              streamingTracer.tracePreExecution(frame);
              streamingTracer.tracePostExecution(frame, new Operation.OperationResult(0, null));
              return result;
            });

    final List<String> transactionTraces =
        transactionTracer.traceTransactionToFile(
            mutableWorldState, blockHash, Optional.of(params), traceDir);
    return Files.readString(Path.of(transactionTraces.get(0)));
  }

  private void mockSingleTransactionBlockForFileTracing() {
    when(blockBody.getTransactions()).thenReturn(Collections.singletonList(transaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    final TransactionProcessingResult result = mock(TransactionProcessingResult.class);
    when(result.getOutput()).thenReturn(Bytes.of(0x01, 0x02));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    final WorldUpdater stackedUpdater = mock(StackedUpdater.class);
    when(updater.updater()).thenReturn(stackedUpdater);
    when(transactionProcessor.processTransaction(
            eq(stackedUpdater),
            eq(blockHeader),
            eq(transaction),
            eq(null),
            any(StreamingOperationTracer.class),
            any(),
            any(),
            eq(Wei.ZERO)))
        .thenReturn(result);
  }

  private List<String> traceToFile(final long maxDirSize) {
    return transactionTracer.traceTransactionToFile(
        mutableWorldState,
        blockHash,
        Optional.of(ImmutableTransactionTraceParams.builder().build()),
        traceDir,
        maxDirSize);
  }

  @Test
  public void traceTransactionToFileShouldReuseFileNameWhenTracingSameBlockAgain()
      throws IOException {
    mockSingleTransactionBlockForFileTracing();

    final List<String> first = traceToFile(0L);
    final long traceSize = Files.size(Path.of(first.get(0)));
    // the file being overwritten must not count against the limit
    final List<String> second = traceToFile(traceSize);

    assertThat(second).isEqualTo(first);
    try (var files = Files.list(traceDir)) {
      assertThat(files.count()).isEqualTo(1);
    }
  }

  @Test
  public void traceTransactionToFileShouldFailAndDeletePartialFileWhenLimitExceeded()
      throws IOException {
    mockSingleTransactionBlockForFileTracing();

    assertThatThrownBy(() -> traceToFile(10L))
        .isInstanceOf(TraceFilesDirSizeLimitExceededException.class);
    try (var files = Files.list(traceDir)) {
      assertThat(files.count()).isZero();
    }
  }

  @Test
  public void traceTransactionToFileShouldFailWhenExistingTracesAlreadyFillTheDirectory()
      throws IOException {
    mockSingleTransactionBlockForFileTracing();
    final Path oldTrace = traceDir.resolve("old_trace");
    Files.write(oldTrace, new byte[100]);

    assertThatThrownBy(() -> traceToFile(100L))
        .isInstanceOf(TraceFilesDirSizeLimitExceededException.class);
    try (var files = Files.list(traceDir)) {
      assertThat(files.toList()).containsExactly(oldTrace);
    }
  }

  @Test
  public void traceTransactionToFileShouldSucceedWhenUnderTheLimit() {
    mockSingleTransactionBlockForFileTracing();

    assertThat(traceToFile(1024 * 1024L)).hasSize(1);
  }

  @Test
  public void traceTransactionToFileShouldDeleteAllCallFilesWhenLimitExceededMidBlock()
      throws IOException {
    mockTwoTransactionBlockForFileTracing();
    final List<String> paths = traceToFile(0L);
    assertThat(paths).hasSize(2);
    final long oneFileSize = Files.size(Path.of(paths.get(0)));
    for (final String path : paths) {
      Files.deleteIfExists(Path.of(path));
    }

    assertThatThrownBy(() -> traceToFile(oneFileSize))
        .isInstanceOf(TraceFilesDirSizeLimitExceededException.class);
    try (var files = Files.list(traceDir)) {
      assertThat(files.count()).isZero();
    }
  }

  @Test
  public void traceTransactionToFileShouldReportWriteFailureNotLimitOnReadOnlyDirectory()
      throws IOException {
    assumePosix();
    mockSingleTransactionBlockForFileTracing();
    final Set<PosixFilePermission> readOnly = PosixFilePermissions.fromString("r-xr-xr-x");
    final Set<PosixFilePermission> readWrite = PosixFilePermissions.fromString("rwxr-xr-x");
    Files.setPosixFilePermissions(traceDir, readOnly);
    try {
      assertThatThrownBy(() -> traceToFile(0L))
          .isInstanceOf(TraceFileWriteException.class)
          .isNotInstanceOf(TraceFilesDirSizeLimitExceededException.class);
    } finally {
      Files.setPosixFilePermissions(traceDir, readWrite);
    }
  }

  private void mockTwoTransactionBlockForFileTracing() {
    when(blockBody.getTransactions()).thenReturn(Arrays.asList(transaction, otherTransaction));
    when(blockchain.getBlockBody(blockHash)).thenReturn(Optional.of(blockBody));
    when(blockchain.getBlockHeader(blockHash)).thenReturn(Optional.of(blockHeader));
    when(blockchain.getBlockHeader(previousBlockHash)).thenReturn(Optional.of(previousBlockHeader));

    final TransactionProcessingResult result = mock(TransactionProcessingResult.class);
    when(result.getOutput()).thenReturn(Bytes.of(0x01, 0x02));

    final WorldUpdater updater = mock(WorldUpdater.class);
    when(mutableWorldState.updater()).thenReturn(updater);
    final WorldUpdater stackedUpdater = mock(StackedUpdater.class);
    when(updater.updater()).thenReturn(stackedUpdater);
    when(transactionProcessor.processTransaction(
            eq(stackedUpdater),
            eq(blockHeader),
            any(Transaction.class),
            eq(null),
            any(StreamingOperationTracer.class),
            any(),
            any(),
            eq(Wei.ZERO)))
        .thenReturn(result);
  }

  private static void assumePosix() {
    try {
      Files.getPosixFilePermissions(Path.of("."));
    } catch (final IOException | UnsupportedOperationException e) {
      org.junit.jupiter.api.Assumptions.abort("POSIX file permissions not supported");
    }
  }
}
