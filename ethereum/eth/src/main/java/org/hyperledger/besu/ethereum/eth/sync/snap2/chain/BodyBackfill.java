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
package org.hyperledger.besu.ethereum.eth.sync.snap2.chain;

import static com.google.common.base.Preconditions.checkArgument;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.block;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.compact;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.duration;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.eta;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.mibPerSecond;
import static org.hyperledger.besu.ethereum.eth.sync.snap2.ProgressFormat.percent;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncBlockWithReceipts;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.SyncTransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncBlockBodiesFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.sync.StorageExceptionManager;
import org.hyperledger.besu.ethereum.eth.sync.snap2.chain.BlockRanges.Gap;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.PeerTaskRequest;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.RequestSender;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SyncRequest.Priority;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.rlp.SimpleNoCopyRlpEncoder;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.metrics.LabelledSuppliedMetric;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Downloads the bodies and receipts below a stored block, highest first, and records the lowest
 * block stored with every one above it. The sync runs it on the window below its pivot; after the
 * sync it runs in the background, paused while the node is behind the chain head.
 */
public final class BodyBackfill {

  private static final Logger LOG = LoggerFactory.getLogger(BodyBackfill.class);
  private static final Duration LOG_INTERVAL = Duration.ofMinutes(1);
  private static final Duration POLL_INTERVAL = Duration.ofSeconds(1);
  private static final Duration RETRY_DELAY = Duration.ofSeconds(5);
  // each record flushes the blocks stored before it to disk
  private static final long RECORD_BYTES = 256L * 1024 * 1024;
  private static final long HOLD_BACK_POLL_MILLIS = 10;
  // storage that is behind with its writes holds a worker back this long at most
  private static final long MAX_HOLD_BACK_MILLIS = 30_000;
  // the progress line counts a hold-back in the interval each step of it falls in
  private static final long HOLD_BACK_STEP_MILLIS = 1_000;
  // peers cap a body or receipt response around 2 MiB
  private static final double RESPONSE_BYTES = 2 * 1024 * 1024;
  private static final int MIN_RANGE_BLOCKS = 8;
  private static final int MAX_RANGE_BLOCKS = 128;
  private static final double INITIAL_BODY_BYTES = 64 * 1024;

  /** What the back-fill is doing. */
  private enum State {
    RUNNING,
    PAUSED,
    DONE,
    STOPPED;

    private String label() {
      return name().toLowerCase(Locale.ROOT);
    }
  }

  /**
   * Tuning of the back-fill.
   *
   * @param label what the settings are for, in the logs
   * @param parallelism ranges downloaded at once, with one request in flight each
   * @param recordBytes bytes stored between two records of the lowest block
   * @param pollInterval how long a paused back-fill, or one waiting for its last ranges, waits
   * @param retryDelay how long a range whose download failed waits before it is asked again
   * @param maxRangeBlocks most blocks per request, at least eight
   * @param indexTransactions whether the transactions of the stored blocks are indexed
   * @param background whether it runs after the sync, logging its progress and with metrics
   */
  public record Settings(
      String label,
      int parallelism,
      long recordBytes,
      Duration pollInterval,
      Duration retryDelay,
      int maxRangeBlocks,
      boolean indexTransactions,
      boolean background) {

    /** Returns the settings of the back-fill that runs once the node follows the chain head. */
    public static Settings forBackground(final boolean indexTransactions) {
      return of("back-fill", 8, indexTransactions, true);
    }

    /** Returns the settings of the window the sync downloads before it sets the chain head. */
    public static Settings forWindow(final boolean indexTransactions) {
      return of("window", 4, indexTransactions, false);
    }

    private static Settings of(
        final String label,
        final int parallelism,
        final boolean indexTransactions,
        final boolean background) {
      return new Settings(
          label,
          parallelism,
          RECORD_BYTES,
          POLL_INTERVAL,
          RETRY_DELAY,
          MAX_RANGE_BLOCKS,
          indexTransactions,
          background);
    }
  }

  private final MutableBlockchain blockchain;
  private final ProtocolSchedule protocolSchedule;
  // the SNAP2 scheduler rather than the PeerTaskExecutor, for the reasons RequestScheduler gives
  private final RequestSender sender;
  private final BooleanSupplier inSync;
  // the lowest block whose body is needed, given the chain head
  private final LongUnaryOperator lowestNeeded;
  private final Settings settings;
  private final WriteRetry.Pause pause;
  private final SyncTransactionReceiptEncoder receiptEncoder =
      new SyncTransactionReceiptEncoder(new SimpleNoCopyRlpEncoder());
  private final CompletableFuture<Void> done = new CompletableFuture<>();
  private final AtomicLong blocksStored = new AtomicLong();
  private final AtomicLong bytesStored = new AtomicLong();
  // summed over the workers
  private final AtomicLong heldBackMillis = new AtomicLong();
  private final AtomicLong lastLogNanos = new AtomicLong();
  // the lowest block at the start, which the share done counts from
  private final long initialLowest;
  private final Object averages = new Object();
  // a worker records outside the lock, as the flush before the record waits for the disk; one
  // record at a time, and a stop waits for the one under way
  private final ReentrantLock recordLock = new ReentrantLock();

  // guarded by this
  private final BackfillRanges ranges;
  private long bytesSinceRecord;
  // guarded by recordLock: the lowest block stored with every block above it, as last recorded
  private long recordedLowest;
  // ranges.lowest(), for the metrics and the checks that take no lock
  private volatile long currentLowest;
  // guarded by averages: the sizes of the downloaded blocks, the receipts' 0 until known
  private double averageBodyBytes = INITIAL_BODY_BYTES;
  private double averageReceiptBytes;

  // set under the lock
  private volatile ExecutorService workers;
  private volatile boolean ended;
  private volatile State state = State.PAUSED;

  private volatile Instant started = Instant.now();
  private volatile long loggedBytes;
  private volatile long loggedHeldBackMillis;

  /**
   * Creates the back-fill.
   *
   * @param sender the SNAP2 scheduler, which must run until the back-fill ends
   * @param inSync whether the node follows the chain head, the back-fill pausing otherwise
   * @param lowest the block the download starts below: the lowest whose body and receipts are
   *     stored, or the one above a window
   * @param lowestNeeded the lowest block whose body is needed for a chain head, above the floor of
   *     the sync and, on a pruned chain, {@link
   *     org.hyperledger.besu.ethereum.chain.ChainDataPruner#lowestToBackfill}
   */
  public BodyBackfill(
      final MutableBlockchain blockchain,
      final ProtocolSchedule protocolSchedule,
      final RequestSender sender,
      final BooleanSupplier inSync,
      final long lowest,
      final LongUnaryOperator lowestNeeded,
      final Settings settings,
      final MetricsSystem metricsSystem) {
    this(
        blockchain,
        protocolSchedule,
        sender,
        inSync,
        lowest,
        lowestNeeded,
        settings,
        metricsSystem,
        Thread::sleep);
  }

  /**
   * Creates the back-fill that waits with {@code pause} between two tries of its last record and
   * while the storage is behind with its writes.
   */
  @VisibleForTesting
  BodyBackfill(
      final MutableBlockchain blockchain,
      final ProtocolSchedule protocolSchedule,
      final RequestSender sender,
      final BooleanSupplier inSync,
      final long lowest,
      final LongUnaryOperator lowestNeeded,
      final Settings settings,
      final MetricsSystem metricsSystem,
      final WriteRetry.Pause pause) {
    checkArgument(settings.parallelism() > 0, "parallelism must be positive");
    checkArgument(
        settings.maxRangeBlocks() >= MIN_RANGE_BLOCKS,
        "maxRangeBlocks must be at least %s",
        MIN_RANGE_BLOCKS);
    this.blockchain = blockchain;
    this.protocolSchedule = protocolSchedule;
    this.sender = sender;
    this.inSync = inSync;
    this.ranges = new BackfillRanges(lowest);
    this.initialLowest = lowest;
    this.recordedLowest = lowest;
    this.currentLowest = lowest;
    this.lowestNeeded = lowestNeeded;
    this.settings = settings;
    this.pause = pause;
    // the window shows in the progress of the sync
    if (settings.background()) {
      registerMetrics(metricsSystem);
    }
  }

  /**
   * Starts downloading below the lowest stored block, unless every needed body is stored.
   *
   * @param workers runs one range at a time on each of its threads, shut down once the back-fill
   *     ends
   */
  public void start(final ExecutorService workers) {
    // under the lock, so that a stop comes first or finds the workers started
    synchronized (this) {
      this.workers = workers;
      if (ended) {
        workers.shutdown();
        return;
      }
      if (!reachedFloor()) {
        launch(workers);
        return;
      }
    }
    LOG.info(
        "SNAP2 {}: every block from {} has its body and receipts",
        settings.label(),
        block(lowestStored()));
    finish();
  }

  private void launch(final ExecutorService workers) {
    final long lowest = lowestStored();
    final long floor = floor();
    started = Instant.now();
    LOG.info(
        "SNAP2 {} started | {} blocks, {} down to {}",
        settings.label(),
        compact(lowest - floor),
        block(lowest - 1),
        block(floor));
    lastLogNanos.set(System.nanoTime());
    for (int i = 0; i < settings.parallelism(); i++) {
      workers.execute(this::run);
    }
  }

  /**
   * Stops the back-fill, recording what it stored once a record under way is done; nothing is
   * written afterwards. The workers are interrupted, not awaited: the caller awaits them before it
   * closes the storage they read.
   */
  public void stop() {
    end(cancellation());
    final ExecutorService running = workers;
    // interrupts the workers that wait on a request or a delay
    if (running != null) {
      running.shutdownNow();
    }
  }

  /**
   * Completes once every needed body is stored and recorded; fails once stopped or interrupted, on
   * a missing header, or when what was stored cannot be recorded.
   */
  public CompletableFuture<Void> done() {
    return done;
  }

  /** Returns whether the back-fill ended, which it records before {@link #done} completes. */
  boolean hasEnded() {
    return ended;
  }

  /**
   * Returns the lowest block whose body and receipts are stored, with those of every block above.
   */
  public long lowestStored() {
    return currentLowest;
  }

  /** Returns the number of blocks whose body and receipts are still to store. */
  public long blocksRemaining() {
    return Math.max(0, lowestStored() - floor());
  }

  /** Returns the number of blocks whose body and receipts were stored. */
  public long blocksStored() {
    return blocksStored.get();
  }

  private void run() {
    try {
      while (!ended) {
        try {
          step();
        } catch (final RuntimeException e) {
          LOG.debug("Body back-fill step failed, retrying: {}", e.getMessage());
          Thread.sleep(settings.retryDelay().toMillis());
        }
      }
    } catch (final MissingHeaderException e) {
      // the sync stores every header above its floor, asking again would not bring it
      LOG.warn("SNAP2 {} stopped: {}", settings.label(), e.getMessage());
      end(e);
    } catch (final InterruptedException e) {
      // by a stop, or by the owner of the workers
      end(new CancellationException("body download interrupted"));
      Thread.currentThread().interrupt();
    }
  }

  private void step() throws InterruptedException, MissingHeaderException {
    if (settings.background()) {
      maybeLog();
    }
    if (!inSync.getAsBoolean()) {
      pause();
      Thread.sleep(settings.pollInterval().toMillis());
      return;
    }
    if (reachedFloor()) {
      finish();
      return;
    }
    final Optional<Gap> claimed = claimRange();
    if (claimed.isEmpty()) {
      // the last ranges are in flight, or the back-fill ended
      Thread.sleep(settings.pollInterval().toMillis());
      return;
    }
    final Gap range = claimed.get();
    try {
      final List<SyncBlockWithReceipts> blocks = receipts(bodies(headers(range)));
      updateAverages(blocks);
      if (storeInTurn(range, blocks)) {
        recordStored();
      }
    } catch (final RuntimeException e) {
      if (e instanceof StorageException storage
          && !StorageExceptionManager.canRetryOnError(storage)) {
        // the storage failed rather than a peer: asking again would fail the same way
        LOG.warn("SNAP2 {} stopped: {}", settings.label(), e.getMessage(), e);
        end(e);
      } else if (!ended) {
        LOG.debug(
            "Blocks {} to {} failed, asked again later: {}",
            range.from(),
            range.to(),
            e.getMessage());
        // still claimed while it waits, so that no other worker asks it meanwhile
        Thread.sleep(settings.retryDelay().toMillis());
      }
    } finally {
      release(range);
    }
  }

  // The import comes first. A node behind the chain head needs the disk to catch up, and RocksDB
  // stops every write to the database, the commit of an imported block included, once it falls too
  // far behind with the writes of the blocks. A worker stores once neither is the case; the window
  // stores at once, as nothing is imported yet. Returns whether the lowest block is due to be
  // recorded.
  private boolean storeInTurn(final Gap range, final List<SyncBlockWithReceipts> blocks)
      throws InterruptedException {
    if (!settings.background()) {
      return store(range, blocks);
    }

    boolean turnCame = false;
    boolean recordDue = false;
    while (!turnCame) {
      final boolean heldBackLongest = awaitTurnToStore();
      // checked again under the lock of the stores: the workers queued behind a batch that left
      // the storage behind hold back as well
      synchronized (this) {
        turnCame = ended || heldBackLongest || !blockchain.isBlockStorageBehindOnWrites();
        if (turnCame) {
          recordDue = store(range, blocks);
        }
      }
    }

    return recordDue;
  }

  // returns whether the last hold-back lasted as long as one can
  private boolean awaitTurnToStore() throws InterruptedException {
    boolean heldBackLongest = holdBackWhileStorageBehind();

    // the node may have fallen behind the head while the blocks downloaded or the worker held back
    while (!ended && !inSync.getAsBoolean()) {
      pause();
      Thread.sleep(settings.pollInterval().toMillis());
      heldBackLongest = holdBackWhileStorageBehind();
    }

    return heldBackLongest;
  }

  // nothing stored while the storage is behind, then nothing as long again, so that the back-fill
  // is never what stops an import and leaves the disk to the storage while it catches up; returns
  // whether it gave up waiting for the storage
  private boolean holdBackWhileStorageBehind() throws InterruptedException {
    long waited = 0;
    while (!ended && waited < MAX_HOLD_BACK_MILLIS && blockchain.isBlockStorageBehindOnWrites()) {
      holdBack(HOLD_BACK_POLL_MILLIS);
      waited += HOLD_BACK_POLL_MILLIS;
    }

    for (long left = waited; !ended && left > 0; left -= HOLD_BACK_STEP_MILLIS) {
      holdBack(Math.min(left, HOLD_BACK_STEP_MILLIS));
    }

    return waited >= MAX_HOLD_BACK_MILLIS;
  }

  private void holdBack(final long millis) throws InterruptedException {
    pause.sleep(millis);
    heldBackMillis.addAndGet(millis);
  }

  private long floor() {
    return lowestNeeded.applyAsLong(blockchain.getChainHeadBlockNumber());
  }

  // the lowest block only moves down over stored blocks
  private boolean reachedFloor() {
    return blocksRemaining() == 0;
  }

  private synchronized void pause() {
    if (!ended) {
      state = State.PAUSED;
    }
  }

  // the highest run of blocks below the lowest stored one that no other worker has claimed
  private synchronized Optional<Gap> claimRange() {
    if (ended) {
      return Optional.empty();
    }
    final Optional<Gap> range = ranges.claim(floor(), rangeBlocks());
    range.ifPresent(gap -> state = State.RUNNING);
    return range;
  }

  private synchronized void release(final Gap range) {
    ranges.release(range);
  }

  // the sizes of the downloaded blocks, which size the next requests
  private void updateAverages(final List<SyncBlockWithReceipts> blocks) {
    final double bodies = (double) bodyBytes(blocks) / blocks.size();
    final double receipts = (double) receiptBytes(blocks) / blocks.size();
    synchronized (averages) {
      averageBodyBytes = 0.8 * averageBodyBytes + 0.2 * bodies;
      averageReceiptBytes = 0.8 * averageReceiptBytes + 0.2 * receipts;
    }
  }

  private static long bodyBytes(final List<SyncBlockWithReceipts> blocks) {
    return blocks.stream().mapToLong(block -> block.getBlock().getBody().getRlp().size()).sum();
  }

  private static long receiptBytes(final List<SyncBlockWithReceipts> blocks) {
    return blocks.stream()
        .flatMap(block -> block.getReceipts().stream())
        .mapToLong(receipt -> receipt.getRlpBytes().size())
        .sum();
  }

  // blocks whose bodies fill about one response, so many when they are small
  private int rangeBlocks() {
    synchronized (averages) {
      return (int)
          Math.clamp(
              RESPONSE_BYTES / averageBodyBytes, MIN_RANGE_BLOCKS, settings.maxRangeBlocks());
    }
  }

  // blocks whose receipts fill about one response
  private int receiptBlocks() {
    synchronized (averages) {
      // all of them while their size is unknown
      if (averageReceiptBytes == 0) {
        return settings.maxRangeBlocks();
      }
      return (int) Math.clamp(RESPONSE_BYTES / averageReceiptBytes, 1, settings.maxRangeBlocks());
    }
  }

  // drops a range a reorg replaced, and the blocks a pruner would remove; returns whether the
  // lowest block is due to be recorded
  private synchronized boolean store(final Gap range, final List<SyncBlockWithReceipts> blocks) {
    if (ended) {
      return false;
    }
    final long floor = floor();
    final List<SyncBlockWithReceipts> kept =
        blocks.stream().filter(block -> block.getNumber() >= floor).toList();
    if (kept.isEmpty() || !canonical(kept)) {
      return false;
    }
    blockchain.unsafeStoreSyncBodiesAndReceipts(kept, settings.indexTransactions());
    ranges.store(kept.getFirst().getNumber(), range.to());
    currentLowest = ranges.lowest();
    final long bytes = bodyBytes(kept) + receiptBytes(kept);
    blocksStored.addAndGet(kept.size());
    bytesStored.addAndGet(bytes);
    bytesSinceRecord += bytes;
    return bytesSinceRecord >= settings.recordBytes();
  }

  // the other workers go on storing meanwhile, and leave the record to the one under way
  private void recordStored() {
    if (!recordLock.tryLock()) {
      return;
    }

    try {
      if (!ended) {
        recordLowest();
      }
    } finally {
      recordLock.unlock();
    }
  }

  // records the lowest block stored with every block above it, once it moved; under recordLock
  private void recordLowest() {
    final long stored;
    final long bytes;
    synchronized (this) {
      stored = ranges.lowest();
      bytes = bytesSinceRecord;
    }

    if (stored >= recordedLowest) {
      return;
    }

    blockchain.unsafeSetBodiesFrom(stored);
    recordedLowest = stored;
    synchronized (this) {
      bytesSinceRecord -= bytes;
    }
  }

  // every needed body is stored
  private void finish() {
    end(null);
  }

  // ends the back-fill once, recording what it stored; done fails with the error unless null
  private void end(final Exception error) {
    final ExecutorService running;
    Exception failure = error;
    // after the record under way, so that a stop finds what was stored recorded
    recordLock.lock();
    try {
      synchronized (this) {
        if (ended) {
          return;
        }
        ended = true;
        running = workers;
      }
      try {
        WriteRetry.run(this::recordLowest, pause);
      } catch (final RuntimeException e) {
        LOG.warn("SNAP2 {} could not record the blocks it stored", settings.label(), e);
        // a back-fill that could not record what it stored did not complete
        if (failure == null) {
          failure = e;
        }
      }
      // no worker changes the state once the back-fill ended
      state = failure == null ? State.DONE : State.STOPPED;
    } finally {
      recordLock.unlock();
    }
    if (running != null) {
      running.shutdown();
    }
    if (failure != null) {
      done.completeExceptionally(failure);
      return;
    }
    if (blocksStored.get() > 0) {
      LOG.info(
          "SNAP2 {} complete in {} | {} blocks, down to {}",
          settings.label(),
          duration(Duration.between(started, Instant.now())),
          compact(blocksStored.get()),
          block(lowestStored()));
    }
    done.complete(null);
  }

  // the headers of the range, which the sync stores above its floor
  private List<BlockHeader> headers(final Gap range) throws MissingHeaderException {
    final List<BlockHeader> headers = new ArrayList<>((int) (range.to() - range.from() + 1));
    for (long number = range.from(); number <= range.to(); number++) {
      final Optional<BlockHeader> header = blockchain.getBlockHeader(number);
      if (header.isEmpty()) {
        throw new MissingHeaderException(number);
      }
      headers.add(header.get());
    }
    return headers;
  }

  // the bodies of the headers, asked again for those a peer left out
  private List<SyncBlock> bodies(final List<BlockHeader> headers) throws InterruptedException {
    final List<SyncBlock> blocks = new ArrayList<>(headers.size());
    while (blocks.size() < headers.size()) {
      final List<BlockHeader> remaining =
          List.copyOf(headers.subList(blocks.size(), headers.size()));
      blocks.addAll(
          send(
              "bodies",
              remaining.getLast().getNumber(),
              () -> new GetSyncBlockBodiesFromPeerTask(remaining, protocolSchedule)));
    }
    return blocks;
  }

  private List<SyncBlockWithReceipts> receipts(final List<SyncBlock> blocks)
      throws InterruptedException {
    final Map<Hash, List<SyncTransactionReceipt>> receipts = new HashMap<>();
    final List<SyncBlock> needed = new ArrayList<>();
    for (final SyncBlock block : blocks) {
      if (block.getHeader().getReceiptsRoot().equals(Hash.EMPTY_TRIE_HASH)) {
        receipts.put(block.getHash(), List.of());
      } else {
        needed.add(block);
      }
    }
    // about one response per group, a block cut by the peer completed with the next request
    for (final List<SyncBlock> group : Lists.partition(needed, receiptBlocks())) {
      List<SyncBlock> remaining = group;
      List<SyncTransactionReceipt> partial = List.of();
      Optional<EthPeer> partialPeer = Optional.empty();
      int continuations = 0;
      // the peers that failed to complete the first block, which its restart leaves out while
      // another peer serves it: the scheduler would otherwise favor the peer that cut it
      final Set<EthPeer> failedFirstBlock = new HashSet<>();
      while (!remaining.isEmpty()) {
        // a block the peer that cut it left, or keeps cut, is asked for again from its first
        // receipt; holding it is blamed on that peer
        if (partialPeer.isPresent()) {
          final boolean atLimit =
              continuations
                  >= GetSyncReceiptsFromPeerTask.maxContinuations(remaining.getFirst().getHeader());
          if (atLimit) {
            partialPeer
                .get()
                .recordUselessResponse(GetSyncReceiptsFromPeerTask.class.getSimpleName());
            failedFirstBlock.add(partialPeer.get());
          }
          if (atLimit || partialPeer.get().isDisconnected()) {
            partial = List.of();
            partialPeer = Optional.empty();
            continuations = 0;
          }
        }
        final GetSyncReceiptsFromPeerTask.Request request =
            new GetSyncReceiptsFromPeerTask.Request(List.copyOf(remaining), partial, partialPeer);
        final RequestSender.Response<GetSyncReceiptsFromPeerTask.Response> answer;
        try {
          // the rest of a cut block is asked once, of the peer that cut it
          answer =
              ask(
                  "receipts",
                  remaining.getLast().getHeader().getNumber(),
                  () -> new GetSyncReceiptsFromPeerTask(request, protocolSchedule, receiptEncoder),
                  partialPeer,
                  failedFirstBlock);
        } catch (final CompletionException e) {
          if (partialPeer.isEmpty()) {
            throw e;
          }
          // that peer failed to complete it: the block is asked for again from its first receipt
          failedFirstBlock.add(partialPeer.get());
          partial = List.of();
          partialPeer = Optional.empty();
          continue;
        }
        final GetSyncReceiptsFromPeerTask.Response response = answer.value();
        // the task refuses an answer that completes no block and adds no receipt
        response
            .completeReceiptsByBlock()
            .forEach((block, blockReceipts) -> receipts.put(block.getHash(), blockReceipts));
        if (response.completeCount() > 0) {
          failedFirstBlock.clear();
        }
        // a peer completes the first blocks asked
        continuations =
            partialPeer.isPresent() && response.completeCount() == 0 ? continuations + 1 : 0;
        remaining = remaining.subList(response.completeCount(), remaining.size());
        partial = response.lastBlockPartialReceipts();
        partialPeer = partial.isEmpty() ? Optional.empty() : Optional.of(answer.peer());
      }
    }
    return blocks.stream()
        .map(block -> new SyncBlockWithReceipts(block, receipts.get(block.getHash())))
        .toList();
  }

  // the answer of the scheduler, which retries the request on other peers
  private <T> T send(final String name, final long highestBlock, final Supplier<PeerTask<T>> task)
      throws InterruptedException {
    return ask(name, highestBlock, task, Optional.empty(), Set.of()).value();
  }

  // the answer and the peer that gave it, asked of that peer alone without retry when given one,
  // and otherwise of the other peers than excluded while one serves it
  private <T> RequestSender.Response<T> ask(
      final String name,
      final long highestBlock,
      final Supplier<PeerTask<T>> task,
      final Optional<EthPeer> only,
      final Set<EthPeer> excluded)
      throws InterruptedException {
    if (ended) {
      throw cancellation();
    }
    final PeerTaskRequest<T> request =
        new PeerTaskRequest<>(task, Priority.BODIES, name, highestBlock);
    final CompletableFuture<RequestSender.Response<T>> answer =
        only.isPresent()
            ? sender.submitTo(request, only.get())
            : sender.submitWithRetries(request, excluded);
    try {
      return answer.get();
    } catch (final InterruptedException e) {
      // nobody waits for it anymore, so the scheduler stops retrying it
      answer.cancel(false);
      throw e;
    } catch (final ExecutionException e) {
      throw new CompletionException(e.getCause());
    }
  }

  private static CancellationException cancellation() {
    return new CancellationException("body download stopped");
  }

  // linked end to end and still on the canonical chain
  private boolean canonical(final List<SyncBlockWithReceipts> blocks) {
    for (int i = 1; i < blocks.size(); i++) {
      if (!blocks.get(i).getHeader().getParentHash().equals(blocks.get(i - 1).getHash())) {
        return false;
      }
    }
    return canonical(blocks.getFirst().getHeader()) && canonical(blocks.getLast().getHeader());
  }

  private boolean canonical(final BlockHeader header) {
    return blockchain
        .getBlockHashByNumber(header.getNumber())
        .map(header.getHash()::equals)
        .orElse(false);
  }

  private void maybeLog() {
    final long now = System.nanoTime();
    final long last = lastLogNanos.get();
    if (now - last < LOG_INTERVAL.toNanos()) {
      return;
    }
    // one worker logs each interval
    if (!lastLogNanos.compareAndSet(last, now)) {
      return;
    }
    final double seconds = (now - last) / 1e9;
    final long bytes = bytesStored.get();
    final long lowest = lowestStored();
    final long floor = floor();
    final long downloaded = initialLowest - lowest;
    final String doing = state == State.PAUSED ? "paused, node behind the head" : state.label();
    final StringBuilder line =
        new StringBuilder("SNAP2 bodies ").append(percent(downloaded, initialLowest - floor));
    eta(downloaded, lowest - floor, Duration.between(started, Instant.now()))
        .ifPresent(left -> line.append(" | ETA ").append(left));
    line.append(" | ")
        .append(settings.label())
        .append(' ')
        .append(mibPerSecond((bytes - loggedBytes) / seconds));
    final long heldBack = heldBackMillis.get();
    if (heldBack > loggedHeldBackMillis) {
      // the share of the workers' time
      line.append(", held back for the disk ")
          .append(
              percent(
                  heldBack - loggedHeldBackMillis,
                  (long) (seconds * 1000 * settings.parallelism())));
    }
    line.append(" | ").append(doing);
    LOG.info("{}", line);
    loggedBytes = bytes;
    loggedHeldBackMillis = heldBack;
  }

  private void registerMetrics(final MetricsSystem metricsSystem) {
    final BesuMetricCategory category = BesuMetricCategory.SYNCHRONIZER;
    metricsSystem.createLongGauge(
        category,
        "snap2_backfill_lowest_block",
        "Lowest block whose body and receipts the SNAP2 back-fill stored, with every block above it",
        this::lowestStored);
    metricsSystem.createLongGauge(
        category,
        "snap2_backfill_blocks_remaining",
        "Blocks whose body and receipts the SNAP2 back-fill still has to store",
        this::blocksRemaining);
    metricsSystem.createCounter(
        category,
        "snap2_backfill_bytes_total",
        "Bytes of bodies and receipts the SNAP2 back-fill stored",
        bytesStored::get);
    final LabelledSuppliedMetric states =
        metricsSystem.createLabelledSuppliedGauge(
            category,
            "snap2_backfill_state",
            "State of the SNAP2 back-fill, 1 for the current one",
            "state");
    for (final State value : State.values()) {
      states.labels(() -> state == value ? 1 : 0, value.label());
    }
  }

  /** A header the sync should have stored above its floor, which no retry brings back. */
  private static final class MissingHeaderException extends Exception {
    private MissingHeaderException(final long number) {
      super("no header stored for block " + number + ", its body cannot be back-filled");
    }
  }
}
