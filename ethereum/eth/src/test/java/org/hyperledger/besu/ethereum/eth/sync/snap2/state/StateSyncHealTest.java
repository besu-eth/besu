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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.eth.sync.snap2.FakeSnapNetwork;
import org.hyperledger.besu.ethereum.eth.sync.snap2.QueuedExecutor;
import org.hyperledger.besu.ethereum.eth.sync.snap2.TestWorld;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStateStorage;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStorageFixture;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStorageFixture.Format;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStorageFixture.Storages;
import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.TestTries;
import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.WorldStateTrieBuilder;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.RangeManager;

import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Runs a download whose pivot moves heal the persisted state from trie nodes, on the test thread,
 * in rounds as {@link StateSyncTest} does.
 */
class StateSyncHealTest {

  // 16 account ranges, 4 KiB responses, 8 storages a request, 8 ranges of a large storage, healing
  private static final StateSync.Settings SETTINGS =
      new StateSync.Settings(16, 4096, 8, 8, 16, true);
  private static final int MAX_ROUNDS = 10_000;

  private final FakeSnapNetwork network = new FakeSnapNetwork();
  private final QueuedExecutor tasks = new QueuedExecutor();
  private StateSync stateSync;

  @AfterEach
  void stopTheDownload() {
    if (stateSync != null) {
      stateSync.stop();
    }
  }

  static Stream<Arguments> formatsAndSeeds() {
    return Stream.of(Format.values())
        .flatMap(
            format ->
                LongStream.of(11, 23, 37, 41, 59).mapToObj(seed -> Arguments.of(format, seed)));
  }

  // the moves change accounts and storages persisted, downloading, and not reached yet
  @ParameterizedTest
  @MethodSource("formatsAndSeeds")
  void followsAMovingPivotByHealing(final Format format, final long seed) {
    final Random random = new Random(seed);
    TestWorld world = TestWorld.random(random, 1500, 6, 800);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(100, world.root()));

    long block = 100;
    for (int move = 0; move < 4; move++) {
      final long progress = progress() + 50;
      runUntil(() -> progress() >= progress);
      block += 3;
      world = heal(world, random, block, 3, 25);
    }
    runToEnd();

    assertThat(completion).isCompleted();
    assertThat(stateSync.pivot().header().getNumber()).isEqualTo(block);
    assertThat(network.trieNodeRequestCount()).isPositive();
    final WorldStateTrieBuilder.Result built = build(storages);
    assertThat(built.root()).isEqualTo(world.root());
    // the build keeps the storage tries the heals wrote, so the flat slots must match them too
    assertFlatStateIs(storages.sync(), world);
    world.assertStoredIn(storages);
  }

  // large storages split in chunks are healed while some of their ranges are persisted
  @ParameterizedTest
  @MethodSource("formatsAndSeeds")
  void healsStoragesStillDownloading(final Format format, final long seed) {
    final Random random = new Random(seed);
    TestWorld world = TestWorld.random(random, 30, 4, 3_000);
    network.serve(world);
    network.maxResponseBytes(1024);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(1, world.root()));

    long block = 1;
    for (int move = 0; move < 3; move++) {
      final long progress = progress() + 1_000;
      runUntil(() -> progress() >= progress);
      block++;
      world = heal(world, random, block, 2, 10);
    }
    runToEnd();

    assertThat(completion).isCompleted();
    assertThat(build(storages).root()).isEqualTo(world.root());
    assertFlatStateIs(storages.sync(), world);
    world.assertStoredIn(storages);
  }

  // a heal after the download completed waits for the storages and bytecodes it asked for
  @ParameterizedTest
  @EnumSource(Format.class)
  void healsAfterTheDownloadCompleted(final Format format) {
    final Random random = new Random(7);
    final TestWorld world = TestWorld.random(random, 500, 3, 400);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(1, world.root()));
    runToEnd();
    assertThat(completion).isCompleted();

    final TestWorld next = heal(world, random, 2, 4, 40);

    assertThat(stateSync.pivot().header().getNumber()).isEqualTo(2);
    assertThat(build(storages).root()).isEqualTo(next.root());
    assertFlatStateIs(storages.sync(), next);
    next.assertStoredIn(storages);
  }

  // peers that lack the new pivot leave the state at the current one, which a later heal moves on
  @ParameterizedTest
  @EnumSource(Format.class)
  void keepsThePivotWhenPeersDoNotServeTheNodes(final Format format) {
    final Random random = new Random(13);
    final TestWorld world = TestWorld.random(random, 800, 3, 400);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(1, world.root()));
    runUntil(() -> progress() >= 300);
    final TestWorld unserved = world.copy();
    unserved.mutate(random, 30);

    final CompletableFuture<StateSync.HealOutcome> failed =
        stateSync.healTo(header(2, unserved.root()));
    runUntil(failed::isDone);

    assertThat(failed).isCompletedExceptionally();
    assertThatThrownBy(failed::join).hasRootCauseInstanceOf(HealAbortedException.class);
    assertThat(stateSync.pivot().header().getNumber()).isEqualTo(1);
    // the download went on at the pivot, and a heal to a newer one follows
    final TestWorld next = heal(world, random, 3, 3, 30);
    runToEnd();
    assertThat(completion).isCompleted();
    assertThat(build(storages).root()).isEqualTo(next.root());
    assertFlatStateIs(storages.sync(), next);
    next.assertStoredIn(storages);
  }

  // nothing moves the pivot while a heal after the completion waits for its downloads, so peers
  // that
  // stop serving it end the heal, and a heal to a newer pivot downloads what it left
  @ParameterizedTest
  @EnumSource(Format.class)
  void healsAgainWhenThePivotGoesStaleAfterTheCompletion(final Format format) {
    final Random random = new Random(31);
    final TestWorld world = TestWorld.random(random, 500, 3, 400);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(1, world.root()));
    runToEnd();
    assertThat(completion).isCompleted();
    final TestWorld next = world.copy();
    next.mutate(random, 60);
    network.serve(next);
    final CompletableFuture<StateSync.HealOutcome> stale = stateSync.healTo(header(2, next.root()));
    runUntil(() -> stateSync.pivot().header().getNumber() == 2);
    assertThat(stateSync.pendingStorageCount()).isPositive();

    network.forget(next.root());
    runUntil(stale::isDone);

    assertThat(stale).isCompletedExceptionally();
    assertThatThrownBy(stale::join).hasRootCauseInstanceOf(HealAbortedException.class);
    assertThat(stateSync.isPivotStale()).isTrue();
    final TestWorld last = heal(next, random, 3, 1, 10);
    assertThat(stateSync.pendingStorageCount()).isZero();
    assertThat(build(storages).root()).isEqualTo(last.root());
    assertFlatStateIs(storages.sync(), last);
    last.assertStoredIn(storages);
  }

  // the completion is over, so the failure goes to the heal that waits for its downloads
  @ParameterizedTest
  @EnumSource(Format.class)
  void failsAHealWhoseDownloadsFailAfterTheCompletion(final Format format) {
    final Random random = new Random(31);
    final TestWorld world = TestWorld.random(random, 500, 3, 400);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final CompletableFuture<Void> completion = start(storages.sync(), header(1, world.root()));
    runToEnd();
    assertThat(completion).isCompleted();
    final TestWorld next = world.copy();
    next.mutate(random, 60);
    network.serve(next);
    final CompletableFuture<StateSync.HealOutcome> healed =
        stateSync.healTo(header(2, next.root()));
    runUntil(() -> stateSync.pivot().header().getNumber() == 2);
    assertThat(stateSync.pendingStorageCount()).isPositive();

    // every slot its own answer, so that more requests follow, which fail as no peer would serve
    network.maxResponseBytes(1);
    network.failEveryRequest(new IllegalStateException("cannot encode the request"));
    runUntil(healed::isDone);

    assertThat(healed).isCompletedExceptionally();
    assertThatThrownBy(healed::join).hasRootCauseInstanceOf(IllegalStateException.class);
  }

  // a storage whose trie was left to the final build gets one once a heal downloads it again
  @ParameterizedTest
  @EnumSource(Format.class)
  void aStorageDownloadedAgainGetsItsTrie(final Format format) {
    final Random random = new Random(43);
    // two storages of 60 slots in one request: the answer completes the first and cuts the second
    final TestWorld world = TestWorld.random(random, 2, 2, 60);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    final AtomicBoolean failed = new AtomicBoolean();
    // the first commit holding a storage root node fails
    final SyncStateStorage storage =
        FailingTrieWriter.failingOnce(storages.sync(), Bytes::isEmpty, failed);
    final CompletableFuture<Void> completion = start(storage, header(1, world.root()));
    runToEnd();
    assertThat(completion).isCompleted();
    assertThat(failed).isTrue();
    assertThat(stateSync.storageTriesLeft()).isOne();

    final TestWorld next = world.copy();
    next.changeEveryStorage(random);
    network.serve(next);
    final CompletableFuture<StateSync.HealOutcome> healed =
        stateSync.healTo(header(2, next.root()));
    runUntil(healed::isDone);

    assertThat(healed).isCompleted();
    assertThat(healed.join().newStorages()).isOne();
    assertThat(stateSync.storageTriesLeft()).isZero();
    final WorldStateTrieBuilder.Result built = build(storages);
    assertThat(built.root()).isEqualTo(next.root());
    assertThat(built.keptStorageTries()).isEqualTo(2);
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aStopWithdrawsTheRequestsOfAHeal(final Format format) {
    final Random random = new Random(17);
    final TestWorld world = TestWorld.random(random, 800, 3, 400);
    network.serve(world);
    final Storages storages = SyncStorageFixture.create(format);
    start(storages.sync(), header(1, world.root()));
    runUntil(() -> progress() >= 300);
    final TestWorld next = world.copy();
    next.mutate(random, 30);
    network.serve(next);
    final CompletableFuture<StateSync.HealOutcome> healed =
        stateSync.healTo(header(2, next.root()));
    tasks.runAll();
    assertThat(network.unansweredRequests()).contains("trie_nodes");

    stateSync.stop();

    assertThat(network.withdrawnRequestCount()).isPositive();
    network.answerAll();
    tasks.runAll();
    assertThat(healed).isCompletedExceptionally();
    assertThat(stateSync.pivot().header().getNumber()).isEqualTo(1);
  }

  private CompletableFuture<Void> start(final SyncStateStorage storage, final BlockHeader pivot) {
    stateSync =
        new StateSync(
            storage,
            network,
            SETTINGS,
            tasks,
            tasks,
            () -> 0L,
            (withoutMoves, trieLeft) ->
                TestTries.updaterWithoutWorkers(storage, withoutMoves, trieLeft));
    final CompletableFuture<Void> completion = stateSync.start(pivot);
    tasks.runAll();
    return completion;
  }

  // moves the pivot over blocks that change the world, which no block access list tells
  private TestWorld heal(
      final TestWorld world,
      final Random random,
      final long toBlock,
      final int blocks,
      final int changes) {
    final TestWorld next = world.copy();
    for (int b = 0; b < blocks; b++) {
      next.mutate(random, changes);
    }
    next.destroyAndRecreate(random, 1, 1);
    network.serve(next);
    final CompletableFuture<StateSync.HealOutcome> healed =
        stateSync.healTo(header(toBlock, next.root()));
    runUntil(healed::isDone);
    assertThat(healed).isCompleted();
    network.forget(world.root());
    return next;
  }

  private void round() {
    network.answerAll();
    tasks.runAll();
  }

  private void runUntil(final BooleanSupplier condition) {
    tasks.runAll();
    for (int rounds = 0; network.hasUnanswered() && !condition.getAsBoolean(); rounds++) {
      assertThat(rounds).as("rounds").isLessThan(MAX_ROUNDS);
      round();
    }
  }

  private void runToEnd() {
    runUntil(() -> false);
  }

  private long progress() {
    return stateSync.downloadedAccounts() + stateSync.downloadedSlots();
  }

  private WorldStateTrieBuilder.Result build(final Storages storages) {
    stateSync.finishStorageTries();
    stateSync.stop();
    return TestTries.build(storages.sync(), stateSync::storageTrieLeft);
  }

  // the flat state holds exactly the accounts and slots of the world, once the build fixed roots
  private static void assertFlatStateIs(final SyncStateStorage storage, final TestWorld world) {
    final TreeMap<Bytes32, Bytes> accounts = new TreeMap<>();
    final Map<Bytes32, TreeMap<Bytes32, Bytes32>> slots = new TreeMap<>();
    storage.scan(
        RangeManager.MIN_RANGE,
        RangeManager.MAX_RANGE,
        new SyncStateStorage.ScanVisitor() {
          @Override
          public boolean onAccount(final Bytes32 accountHash, final Bytes account) {
            accounts.put(accountHash.copy(), account.copy());
            return true;
          }

          @Override
          public void onSlot(final Bytes32 accountHash, final Bytes32 slotHash, final Bytes value) {
            slots
                .computeIfAbsent(accountHash.copy(), unused -> new TreeMap<>())
                .put(slotHash.copy(), Bytes32.leftPad(value));
          }
        });
    assertThat(accounts).isEqualTo(world.accountLeaves());
    final Map<Bytes32, TreeMap<Bytes32, Bytes32>> expected = new TreeMap<>();
    for (final Map.Entry<Bytes32, NavigableMap<Bytes32, Bytes>> storageLeaves :
        world.storageLeaves().entrySet()) {
      final TreeMap<Bytes32, Bytes32> values = new TreeMap<>();
      storageLeaves
          .getValue()
          .forEach((slot, leaf) -> values.put(slot, Bytes32.leftPad(RLP.decodeOne(leaf))));
      expected.put(storageLeaves.getKey(), values);
    }
    assertThat(slots).isEqualTo(expected);
  }

  private static BlockHeader header(final long number, final Bytes32 root) {
    return new BlockHeaderTestFixture().number(number).stateRoot(Hash.wrap(root)).buildHeader();
  }
}
