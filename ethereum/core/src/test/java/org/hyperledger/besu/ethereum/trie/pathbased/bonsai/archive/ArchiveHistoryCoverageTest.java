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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE_ARCHIVE;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.services.kvstore.SegmentedInMemoryKeyValueStorage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ArchiveHistoryCoverageTest {

  private static final Duration SHORT = Duration.ofMillis(50);
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final AtomicBoolean failCommits = new AtomicBoolean();
  private final SegmentedInMemoryKeyValueStorage db = failingOnDemand();
  // opened at head 4, as most tests need
  private final ArchiveHistoryCoverage coverage = open(4);

  @Test
  void coverageStartsAfterTheHeadItWasOpenedAt() {
    assertEarliestState(coverage, 4);
    assertEarliestState(reopen(4), 4);
  }

  @Test
  void aFailedWriteHoldsReadsBelowItUntilItIsWritten() {
    write(5);
    fail(6);
    write(7);

    assertEarliestState(coverage, 6);
    assertThat(coverage.pendingBlocks()).containsExactly(entry(hash(6), 6L));

    write(6);

    assertEarliestState(coverage, 4);
    assertThat(coverage.pendingBlocks()).isEmpty();
  }

  @Test
  void anUnrecoverableBlockRaisesTheFloorAboveItForGood() {
    write(5);
    fail(6);
    write(7);

    coverage.markUnrecoverable(hash(6));
    assertEarliestState(coverage, 6);

    // a lower unrecoverable fork block after it never moves the floor down
    final Hash fork = Hash.hash(Bytes.of(3, 1));
    assertThat(coverage.startWrite(3, fork)).isTrue();
    coverage.finishWrite(fork, false);
    coverage.markUnrecoverable(fork);

    assertEarliestState(reopen(7), 6);
  }

  @Test
  void aBlockBeingWrittenIsNotMarkedUnrecoverable() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();

    coverage.markUnrecoverable(hash(5));
    coverage.finishWrite(hash(5), true);

    assertEarliestState(coverage, 4);
  }

  @ParameterizedTest
  @ValueSource(strings = {"failed", "in progress", "cut off by close", "started after close"})
  void aBlockNotWrittenIsPendingAgainAfterARestart(final String how) throws Exception {
    write(5);
    switch (how) {
      case "failed" -> fail(6);
      case "in progress" -> assertThat(coverage.startWrite(6, hash(6))).isTrue();
      case "cut off by close" -> {
        assertThat(coverage.startWrite(6, hash(6))).isTrue();
        final CompletableFuture<Void> closing = CompletableFuture.runAsync(coverage::close);
        // the write gives up as the node stops
        coverage.finishWrite(hash(6), false);
        closing.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
      }
      default -> {
        coverage.close();
        assertThat(coverage.startWrite(6, hash(6))).isFalse();
      }
    }

    final ArchiveHistoryCoverage restarted = open(6);

    assertThat(restarted.pendingBlocks()).containsExactly(entry(hash(6), 6L));
    assertEarliestState(restarted, 6);
    write(restarted, 6);
    assertEarliestState(restarted, 4);
  }

  @Test
  void blocksTheChainSkippedAreNotCovered() {
    write(5);

    // snap sync moves the head to block 9 without running blocks 6 to 9
    write(10);

    assertEarliestState(coverage, 9);
    assertEarliestState(reopen(10), 9);
  }

  @Test
  void losingEarlierHistoryIsAWarning() {
    write(5);

    assertThat(warnings(() -> open(7)))
        .containsExactly("Values has no block 7, past reads below it fail");
    // snap sync moves the head past blocks 6 to 9
    assertThat(warnings(() -> write(10)))
        .containsExactly("Values has no block 9, past reads below it fail");

    fail(11);
    assertThat(warnings(() -> coverage.markUnrecoverable(hash(11))))
        .singleElement(STRING)
        .endsWith("past reads below block 11 now fail");
  }

  @Test
  void droppedBlocksAreNotCoveredWhenTheyAreWrittenAgain() {
    write(5);
    fail(6);

    assertThat(warnings(coverage::dropSeen))
        .containsExactly("Values is dropped, past reads below block 6 fail");
    // a resync runs block 6 again, but not block 5
    write(6);
    write(7);

    assertEarliestState(coverage, 6);
    assertEarliestState(reopen(7), 6);
  }

  @Test
  void startingWithoutEarlierHistoryIsNotAWarning() {
    assertThat(warnings(() -> open(7))).isEmpty();
    // a first snap sync
    assertThat(warnings(coverage::dropSeen)).isEmpty();
    assertThat(warnings(() -> write(10))).isEmpty();
  }

  @Test
  void blocksImportedWithoutThisHistoryAreNotCovered() {
    write(5);

    // such as by an older Besu, which doesn't write it
    assertEarliestState(reopen(7), 7);
  }

  @Test
  void closeWaitsForAWriteInProgress() throws Exception {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();

    final CompletableFuture<Void> closing = CompletableFuture.runAsync(coverage::close);
    assertThatThrownBy(() -> closing.get(SHORT.toMillis(), TimeUnit.MILLISECONDS))
        .isInstanceOf(TimeoutException.class);

    coverage.finishWrite(hash(5), true);
    closing.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
  }

  @Test
  void closeGivesUpOnAWriteThatNeverFinishes() {
    final ArchiveHistoryCoverage history =
        new ArchiveHistoryCoverage(db, "values", "Values", 4, SHORT);
    // like a commit that hits a full disk and exits the JVM from its own thread
    assertThat(history.startWrite(5, hash(5))).isTrue();

    assertTimeoutPreemptively(TIMEOUT, history::close);
  }

  @Test
  void closeStoresNothing() {
    write(5);
    clearInvocations(db);

    coverage.close();

    // a commit on a full disk would hang the shutdown hook
    verify(db, never()).startBatchTransaction();
  }

  @Test
  void aStalledStoreHoldsUpNeitherReadsNorClose() throws Exception {
    final ArchiveHistoryCoverage history =
        new ArchiveHistoryCoverage(db, "values", "Values", 4, SHORT);
    final CountDownLatch committing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final SegmentedKeyValueStorageTransaction stalled =
        mock(SegmentedKeyValueStorageTransaction.class);
    doAnswer(
            inv -> {
              committing.countDown();
              release.await();
              return null;
            })
        .when(stalled)
        .commit();
    doReturn(stalled).when(db).startBatchTransaction();
    final CompletableFuture<Boolean> starting =
        CompletableFuture.supplyAsync(() -> history.startWrite(5, hash(5)));
    try {
      assertThat(committing.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();

      assertTimeoutPreemptively(
          TIMEOUT,
          () -> {
            assertThat(history.hasStateAt(4)).isTrue();
            assertThat(history.awaitWritesAfter(4, 5, SHORT)).isFalse();
            history.close();
          });
    } finally {
      release.countDown();
    }
    assertThat(starting.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void writesThatFinishOutOfOrderAreNotAGap() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();
    assertThat(coverage.startWrite(6, hash(6))).isTrue();
    coverage.finishWrite(hash(6), true);
    coverage.finishWrite(hash(5), true);

    assertEarliestState(coverage, 4);
  }

  @Test
  void aFailedStoreIsRepairedByTheNextOneAndLosesNoHistory() {
    failCommits.set(true);
    assertThat(coverage.startWrite(5, hash(5))).isTrue();
    failCommits.set(false);
    coverage.finishWrite(hash(5), true);

    assertEarliestState(coverage, 4);
    // the next store holds the block that couldn't be stored
    failCommits.set(true);
    fail(6);
    failCommits.set(false);
    write(7);
    assertThat(open(7).pendingBlocks()).containsOnlyKeys(hash(6), hash(7));
  }

  @Test
  void aStoredCoverageOfAnInvalidLengthIsIgnored() {
    put("values-1", Bytes.of(1, 2, 3));

    assertEarliestState(open(9), 9);
  }

  @Test
  void aPrefixWhoseKeyLooksLikeAHistoryRowIsRejected() {
    // the key is the prefix, "-" and the format
    for (final int rowLength : List.of(44, 76)) {
      final String prefix = "x".repeat(rowLength - "-1".length());
      assertThatThrownBy(() -> new ArchiveHistoryCoverage(db, prefix, "Rows", 4))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void aBlockSavedAgainWhileBeingWrittenIsWrittenOnce() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();

    assertThat(coverage.startWrite(5, hash(5))).isFalse();
    coverage.finishWrite(hash(5), true);
    assertEarliestState(coverage, 4);
  }

  @Test
  void aBlockFinishedSinceTheLastStoreIsWrittenAgainAfterARestart() {
    write(5);
    write(6);

    coverage.close();
    assertThat(open(6).pendingBlocks()).containsExactly(entry(hash(6), 6L));
  }

  @Test
  void aReadAtTheHeadNeedsNoHistory() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();

    assertThat(coverage.awaitWritesAfter(5, 5, SHORT)).isTrue();
  }

  @Test
  void aReadIsRefusedWhenHistoryNeverSawTheHead() {
    // the head moved to block 5 without its history being written
    assertThat(coverage.awaitWritesAfter(4, 5, SHORT)).isFalse();

    write(5);
    assertThat(coverage.awaitWritesAfter(4, 5, SHORT)).isTrue();
  }

  @Test
  void aReadBelowWhereHistoryStartsIsRefused() {
    write(5);

    assertThat(coverage.awaitWritesAfter(3, 5, SHORT)).isFalse();
  }

  @Test
  void aReadWaitsForAWriteInProgress() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();
    assertThat(coverage.awaitWritesAfter(4, 5, SHORT)).isFalse();

    CompletableFuture.runAsync(
        () -> coverage.finishWrite(hash(5), true),
        CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS));

    assertThat(coverage.awaitWritesAfter(4, 5, TIMEOUT)).isTrue();
  }

  @Test
  void aReadIsRefusedWhenAWriteItWaitedForFails() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();
    // finished without being written
    CompletableFuture.runAsync(
        () -> coverage.finishWrite(hash(5), false),
        CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS));

    assertThat(coverage.awaitWritesAfter(4, 5, TIMEOUT)).isFalse();
  }

  @Test
  void aWriteAboveTheHeadDoesntHoldUpARead() {
    write(5);
    assertThat(coverage.startWrite(6, hash(6))).isTrue();

    assertThat(coverage.awaitWritesAfter(4, 5, SHORT)).isTrue();
  }

  @Test
  void anInterruptedWaitIsRefusedAndKeepsTheInterrupt() {
    assertThat(coverage.startWrite(5, hash(5))).isTrue();

    Thread.currentThread().interrupt();
    assertThat(coverage.awaitWritesAfter(4, 5, TIMEOUT)).isFalse();
    assertThat(Thread.interrupted()).isTrue();
  }

  @SuppressWarnings("BannedMethod")
  private List<String> warnings(final Runnable action) {
    final List<String> warnings = new ArrayList<>();
    final Logger logger = (Logger) LogManager.getLogger(ArchiveHistoryCoverage.class);
    final AbstractAppender appender =
        new AbstractAppender("warnings", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(final LogEvent event) {
            if (event.getLevel().equals(Level.WARN)) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          }
        };
    appender.start();
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
    return warnings;
  }

  private ArchiveHistoryCoverage open(final long chainHead) {
    return new ArchiveHistoryCoverage(db, "values", "Values", chainHead);
  }

  // a clean restart
  private ArchiveHistoryCoverage reopen(final long chainHead) {
    coverage.close();
    final ArchiveHistoryCoverage reopened = open(chainHead);
    // the writer writes these again
    reopened
        .pendingBlocks()
        .forEach(
            (hash, number) -> {
              reopened.startWrite(number, hash);
              reopened.finishWrite(hash, true);
            });
    return reopened;
  }

  // the state at this block can be rebuilt from history, and at the block before it can't
  private void assertEarliestState(final ArchiveHistoryCoverage history, final long block) {
    assertThat(history.hasStateAt(block)).isTrue();
    assertThat(history.hasStateAt(block - 1)).isFalse();
  }

  private void write(final long block) {
    write(coverage, block);
  }

  private void write(final ArchiveHistoryCoverage history, final long block) {
    assertThat(history.startWrite(block, hash(block))).isTrue();
    history.finishWrite(hash(block), true);
  }

  private void fail(final long block) {
    assertThat(coverage.startWrite(block, hash(block))).isTrue();
    coverage.finishWrite(hash(block), false);
  }

  private static Hash hash(final long number) {
    return Hash.hash(Bytes.ofUnsignedLong(number));
  }

  // storage whose commits fail while failCommits is set
  private SegmentedInMemoryKeyValueStorage failingOnDemand() {
    final SegmentedInMemoryKeyValueStorage storage =
        spy(new SegmentedInMemoryKeyValueStorage(List.of(ACCOUNT_INFO_STATE_ARCHIVE)));
    doAnswer(
            inv -> {
              if (failCommits.get()) {
                final SegmentedKeyValueStorageTransaction tx =
                    mock(SegmentedKeyValueStorageTransaction.class);
                doThrow(new StorageException("disk")).when(tx).commit();
                return tx;
              }
              return inv.callRealMethod();
            })
        .when(storage)
        .startBatchTransaction();
    return storage;
  }

  private void put(final String key, final Bytes value) {
    final SegmentedKeyValueStorageTransaction tx = db.startBatchTransaction();
    tx.put(ACCOUNT_INFO_STATE_ARCHIVE, key.getBytes(StandardCharsets.UTF_8), value.toArrayUnsafe());
    tx.commit();
  }
}
