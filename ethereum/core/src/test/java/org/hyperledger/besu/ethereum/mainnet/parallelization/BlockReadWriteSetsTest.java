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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Cell;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.RawWrite;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Read;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.ReadWriteSet;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Refresh;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Write;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.trie.common.MptStorageRootStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.StorageConsumingMap;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

class BlockReadWriteSetsTest {

  private static final Address CONTRACT =
      Address.fromHexString("0x00000000000000000000000000000000000c0de");
  private static final UInt256 KEY = UInt256.ONE;
  private static final Cell SLOT = new Cell(CONTRACT, new StorageSlotKey(KEY));
  private static final Cell OTHER_SLOT = new Cell(CONTRACT, new StorageSlotKey(UInt256.valueOf(2)));

  private static UInt256 v(final long value) {
    return UInt256.valueOf(value);
  }

  /**
   * A run that read the slot at {@code read} (parent {@code parent}) and left it at {@code write}.
   */
  private static ReadWriteSet readWrite(final long parent, final long read, final long write) {
    return readWriteSet(
        new Read[] {new Read(SLOT, v(read), v(parent))},
        read == write ? new Write[0] : new Write[] {new Write(SLOT, v(write))},
        Set.of(),
        false);
  }

  private static ReadWriteSet readWriteSet(
      final Read[] reads,
      final Write[] writes,
      final Set<Address> cleared,
      final boolean refreshed) {
    return new ReadWriteSet(null, reads, writes, cleared, refreshed, false);
  }

  /** A chain member that read the slot at {@code read} (parent 10) and left it at {@code write}. */
  private static ReadWriteSet chainMember(final long read, final long write) {
    return new ReadWriteSet(
        null,
        new Read[] {new Read(SLOT, v(read), v(10))},
        new Write[] {new Write(SLOT, v(write))},
        Set.of(),
        false,
        true);
  }

  /** The position the take returns, or -1 if it returns none. */
  private static int take(final BlockReadWriteSets readWriteSets) {
    final Refresh refresh = readWriteSets.takeInvalidated();
    return refresh == null ? -1 : refresh.position();
  }

  @Test
  void aReaderStoredBeforeItsWriterIsInvalidatedByIt() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(1, readWrite(10, 10, 11), true);

    readWriteSets.store(0, readWrite(10, 10, 11), true);

    assertThat(take(readWriteSets)).isEqualTo(1);
    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aReaderStoredAfterItsWriterInvalidatesItself() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);

    readWriteSets.store(1, readWrite(10, 10, 11), true);

    assertThat(take(readWriteSets)).isEqualTo(1);
  }

  @Test
  void aReaderOfTheValueItsWriterLeavesStaysValid() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);

    readWriteSets.store(1, readWrite(10, 11, 12), true);

    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void executedWritesReplaceWhatTheReadWriteSetPredicted() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    // predicted to leave 11, which the reader read
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWrite(10, 11, 12), true);
    assertThat(take(readWriteSets)).isEqualTo(-1);

    readWriteSets.reportExecuted(0, List.of(new RawWrite(CONTRACT, KEY, v(50))), Set.of());
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(1);
  }

  @Test
  void aTakenReadWriteSetKeepsItsPredictedWrites() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    final ReadWriteSet taken = readWrite(10, 10, 11);
    readWriteSets.store(0, taken, true);
    readWriteSets.store(1, readWrite(10, 11, 12), true);

    readWriteSets.reportTaken(0, taken);
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(-1);

    // a later reader still sees what the taken transaction wrote
    readWriteSets.store(2, readWrite(10, 10, 11), true);
    assertThat(take(readWriteSets)).isEqualTo(2);
  }

  @Test
  void anExecutedPositionTakesNoReadWriteSetAndIsNotInvalidated() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.reportExecuted(1, List.of(), Set.of());
    readWriteSets.applyReported();

    assertThat(readWriteSets.store(1, readWrite(10, 10, 11), false)).isFalse();

    readWriteSets.store(0, readWrite(10, 10, 11), true);
    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void onlyIfEmptyKeepsTheReadWriteSetStoredFirst() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(2);
    final ReadWriteSet refreshed =
        readWriteSet(new Read[] {new Read(SLOT, v(11), v(10))}, new Write[0], Set.of(), true);
    readWriteSets.store(1, refreshed, false);

    assertThat(readWriteSets.store(1, readWrite(10, 10, 11), true)).isFalse();
    assertThat(readWriteSets.latest(1)).isSameAs(refreshed);
  }

  @Test
  void seedsAreTheValuesTheWritesBeforeLeave() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWrite(10, 10, 11), true);

    final Refresh refresh = readWriteSets.takeInvalidated();

    assertThat(refresh.position()).isEqualTo(1);
    assertThat(refresh.seeds()).containsExactly(Map.entry(CONTRACT, Map.of(SLOT.slot(), v(11))));
  }

  @Test
  void aPositionWhoseReadsHoldAgainIsNoLongerInvalidated() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // read 10 where 0 leaves 11, and write 12
    readWriteSets.store(1, readWrite(10, 10, 12), true);
    // read 11 where 1 leaves 12
    readWriteSets.store(2, readWrite(10, 11, 13), true);

    // 0 refreshed onto the parent's 10, which 1 read
    readWriteSets.store(0, readWrite(10, 10, 10), false);

    assertThat(take(readWriteSets)).as("1 holds again, so 2 no longer waits").isEqualTo(2);
    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aRefreshedReadWriteSetReadingASeedWhoseWriterIsGoneMoves() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    // refreshed on 11, which no transaction before it writes any more: the slot is at the parent's
    readWriteSets.store(
        1,
        readWriteSet(new Read[] {new Read(SLOT, v(11), v(10))}, new Write[0], Set.of(), true),
        false);

    final Refresh refresh = readWriteSets.takeInvalidated();

    assertThat(refresh.position()).isEqualTo(1);
    assertThat(refresh.seeds()).isEmpty();
  }

  @Test
  void aClearedAccountIsNotTrackedAndItsReadersAreNotRefreshed() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWriteSet(new Read[0], new Write[0], Set.of(CONTRACT), false), true);
    readWriteSets.store(1, readWrite(10, 10, 11), true);

    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aSlotWrittenByTooManyTransactionsIsNoLongerTracked() {
    final int writers = BlockReadWriteSets.MAX_INDEXED_PER_SLOT + 1;
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(writers + 1);
    for (int i = 0; i < writers; i++) {
      readWriteSets.store(i, readWrite(10, 10 + i, 11 + i), true);
    }

    readWriteSets.store(writers, readWrite(10, 10, 11), true);

    assertThat(readWriteSets.seedFor(writers, CONTRACT, SLOT.slot())).isNull();
  }

  @Test
  void invalidatedPositionsAreTakenInBlockOrderAfterTheOneBlockProcessingReachesNext() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(5);
    readWriteSets.store(1, readWrite(10, 10, 11), true);
    readWriteSets.store(2, readWrite(10, 10, 10), true);
    readWriteSets.store(
        3,
        readWriteSet(
            new Read[] {new Read(OTHER_SLOT, v(0), v(0)), new Read(SLOT, v(10), v(10))},
            new Write[0],
            Set.of(),
            false),
        true);
    readWriteSets.store(0, readWrite(10, 10, 11), true);

    // block processing executed 1 and is at it: the next one, 2, is left to it
    readWriteSets.blockProcessingReached(1);
    readWriteSets.reportExecuted(1, List.of(new RawWrite(CONTRACT, KEY, v(11))), Set.of());
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(3);
    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aStoredRefreshReplacesThePredictionItsReadersRelyOn() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWrite(10, 11, 12), true);
    readWriteSets.store(2, readWrite(10, 12, 13), true);
    assertThat(take(readWriteSets)).isEqualTo(-1);

    // position 1 refreshed onto another value: the reader after it relied on its old write
    readWriteSets.store(
        1,
        readWriteSet(
            new Read[] {new Read(SLOT, v(11), v(10))},
            new Write[] {new Write(SLOT, v(20))},
            Set.of(),
            true),
        false);

    assertThat(take(readWriteSets)).isEqualTo(2);
  }

  @Test
  void aRefreshStoredAfterTheTakeGivesWayToTheTakenWrites() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    final ReadWriteSet run = readWrite(10, 11, 12);
    readWriteSets.store(1, run, true);
    // read 12 where 1 leaves 12
    readWriteSets.store(2, readWrite(10, 12, 13), true);

    // block processing takes the run while a refresh of it ends
    readWriteSets.reportTaken(1, run);
    readWriteSets.store(
        1,
        readWriteSet(
            new Read[] {new Read(SLOT, v(11), v(10))},
            new Write[] {new Write(SLOT, v(20))},
            Set.of(),
            true),
        false);
    readWriteSets.applyReported();

    assertThat(readWriteSets.latest(1)).isNull();
    assertThat(take(readWriteSets)).as("2 read what the taken run left").isEqualTo(-1);
  }

  @Test
  void readersPastTheCapAreNotInvalidatedButGetSeeds() {
    final int readers = BlockReadWriteSets.MAX_INDEXED_PER_SLOT + 1;
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(readers + 1);
    for (int i = 1; i <= readers; i++) {
      readWriteSets.store(i, readWrite(10, 10, 10), true);
    }

    readWriteSets.store(0, readWrite(10, 10, 11), true);

    final List<Integer> taken = new ArrayList<>();
    int position;
    while ((position = take(readWriteSets)) >= 0) {
      taken.add(position);
    }

    assertThat(taken).hasSize(BlockReadWriteSets.MAX_INDEXED_PER_SLOT).doesNotContain(readers);
    assertThat(readWriteSets.seedFor(readers, CONTRACT, SLOT.slot())).isEqualTo(v(11));
  }

  @Test
  void aPredictedWriteThatExecutionDoesNotMakeLeavesItsReadersOnTheParentsValue() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWrite(10, 11, 12), true);

    readWriteSets.reportExecuted(0, List.of(), Set.of());
    readWriteSets.applyReported();

    final Refresh refresh = readWriteSets.takeInvalidated();
    assertThat(refresh.position()).isEqualTo(1);
    assertThat(refresh.seeds()).isEmpty();
  }

  @Test
  void anAccountAnExecutedTransactionClearedIsNoLongerTracked() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(2, readWrite(10, 11, 12), true);

    readWriteSets.reportExecuted(0, List.of(new RawWrite(CONTRACT, KEY, v(50))), Set.of());
    readWriteSets.reportExecuted(1, List.of(), Set.of(CONTRACT));
    readWriteSets.applyReported();

    // the write at 0 replaced the one the reader read, but the clear untracked the account
    assertThat(take(readWriteSets)).as("its slot gets no seed").isEqualTo(-1);
    assertThat(readWriteSets.seedFor(2, CONTRACT, SLOT.slot())).isNull();
  }

  @Test
  void writesToAnUntrackedAccountInvalidateNoReader() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(3, readWrite(10, 11, 12), true);
    readWriteSets.reportExecuted(1, List.of(), Set.of(CONTRACT));
    readWriteSets.applyReported();

    readWriteSets.store(0, readWrite(10, 10, 20), false);

    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aBlockRunsAtMostItsRefreshes() {
    final int readers = BlockReadWriteSets.MAX_REFRESHES_PER_BLOCK + 1;
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(readers + 1);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    for (int i = 1; i <= readers; i++) {
      readWriteSets.store(i, readWrite(10, 10, 10), true);
    }

    for (int i = 1; i <= BlockReadWriteSets.MAX_REFRESHES_PER_BLOCK; i++) {
      assertThat(take(readWriteSets)).isEqualTo(i);
    }

    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void aPositionWhoseReadsHoldAgainCountsNoRefresh() {
    final int readers = BlockReadWriteSets.MAX_REFRESHES_PER_BLOCK + 1;
    final int first = readers + 1;
    final int second = readers + 2;
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(second + 1);
    final Write[] writes = new Write[readers];
    for (int i = 1; i <= readers; i++) {
      writes[i - 1] = new Write(cell(100 + i), v(11));
    }
    readWriteSets.store(0, readWriteSet(new Read[0], writes, Set.of(), false), true);
    // each read a slot of its own at the parent's 10, where 0 leaves 11
    for (int i = 1; i <= readers; i++) {
      readWriteSets.store(
          i,
          readWriteSet(
              new Read[] {new Read(cell(100 + i), v(10), v(10))}, new Write[0], Set.of(), false),
          true);
    }
    readWriteSets.store(
        first,
        readWriteSet(new Read[] {new Read(OTHER_SLOT, v(5), v(5))}, new Write[0], Set.of(), false),
        true);
    readWriteSets.store(
        second,
        readWriteSet(new Read[] {new Read(cell(3), v(5), v(5))}, new Write[0], Set.of(), false),
        true);

    // 0 refreshed: it leaves the readers' slots at the parent's 10 and writes the last two's
    readWriteSets.store(
        0,
        readWriteSet(
            new Read[0],
            new Write[] {new Write(OTHER_SLOT, v(6)), new Write(cell(3), v(6))},
            Set.of(),
            true),
        false);

    assertThat(take(readWriteSets)).isEqualTo(first);
    assertThat(take(readWriteSets)).isEqualTo(second);
  }

  @Test
  void aRunReadsEverySlotItLoadedAndWritesTheOnesItChanged() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    putSlot(run, CONTRACT, 1, 10, 10);
    putSlot(run, CONTRACT, 2, 5, 7);

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, null), null);

    assertThat(readWriteSet.reads)
        .containsExactlyInAnyOrder(new Read(cell(1), v(10), v(10)), new Read(cell(2), v(5), v(5)));
    assertThat(readWriteSet.writes).containsExactly(new Write(cell(2), v(7)));
    assertThat(readWriteSet.refreshed).isFalse();
    assertThat(readWriteSet.refreshable).isTrue();
  }

  @Test
  void aRefreshStartsFromItsSeeds() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    putSlot(run, CONTRACT, 1, 10, 12);
    putSlot(run, CONTRACT, 2, 5, 6);

    final ReadWriteSet readWriteSet =
        ReadWriteSet.of(
            context(run, null), Map.of(CONTRACT, Map.of(slotKey(1), v(12), slotKey(2), v(4))));

    assertThat(readWriteSet.reads)
        .containsExactlyInAnyOrder(new Read(cell(1), v(12), v(10)), new Read(cell(2), v(4), v(5)));
    // the run left slot 1 at its seed
    assertThat(readWriteSet.writes).containsExactly(new Write(cell(2), v(6)));
    assertThat(readWriteSet.refreshed).isTrue();
  }

  @Test
  void aChainedRunStartsFromItsPredecessorsValues() {
    final BonsaiWorldStateUpdateAccumulator predecessor = accumulator();
    putSlot(predecessor, CONTRACT, 1, 10, 11);

    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    putSlot(run, CONTRACT, 1, 10, 12);
    putSlot(run, CONTRACT, 2, 5, 5);

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, predecessor), null);

    assertThat(readWriteSet.reads)
        .containsExactlyInAnyOrder(new Read(cell(1), v(11), v(10)), new Read(cell(2), v(5), v(5)));
    assertThat(readWriteSet.writes).containsExactly(new Write(cell(1), v(12)));
  }

  @Test
  void aRunThatClearedStorageIsNotRefreshable() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    clearStorage(run, CONTRACT, account(Hash.fromHexStringLenient("0x1234")));

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, null), null);

    assertThat(readWriteSet.cleared).containsExactly(CONTRACT);
    assertThat(readWriteSet.refreshable).isFalse();
  }

  @Test
  void creatingAContractClearsNoStorage() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    clearStorage(run, CONTRACT, null);
    putSlot(run, CONTRACT, 1, 0, 7);

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, null), null);

    assertThat(readWriteSet.cleared).isEmpty();
    assertThat(readWriteSet.refreshable).isTrue();
    assertThat(readWriteSet.writes).containsExactly(new Write(cell(1), v(7)));
  }

  @Test
  void creatingAContractAtAFundedAddressClearsNoStorage() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    clearStorage(run, CONTRACT, account(Hash.EMPTY_TRIE_HASH));

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, null), null);

    assertThat(readWriteSet.cleared).isEmpty();
  }

  @Test
  void clearingStorageTheChainPredecessorWroteIsAClear() {
    final BonsaiWorldStateUpdateAccumulator predecessor = accumulator();
    putSlot(predecessor, CONTRACT, 1, 0, 11);

    final BonsaiWorldStateUpdateAccumulator run = chainedOn(predecessor);
    clearStorage(run, CONTRACT, null);

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, predecessor), null);

    assertThat(readWriteSet.cleared).containsExactly(CONTRACT);
  }

  @Test
  void aChainedRunDoesNotRepeatTheClearOfAContractItsPredecessorCreated() {
    final BonsaiWorldStateUpdateAccumulator predecessor = accumulator();
    clearStorage(predecessor, CONTRACT, null);
    putSlot(predecessor, CONTRACT, 1, 0, 11);

    final BonsaiWorldStateUpdateAccumulator run = chainedOn(predecessor);

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, predecessor), null);

    assertThat(readWriteSet.cleared).isEmpty();
  }

  @Test
  void aChainMembersReadWriteSetIsNotRefreshable() {
    final BonsaiWorldStateUpdateAccumulator predecessor = accumulator();
    putSlot(predecessor, CONTRACT, 1, 0, 11);
    final BonsaiWorldStateUpdateAccumulator run = chainedOn(predecessor);
    putSlot(run, CONTRACT, 2, 0, 12);

    assertThat(ReadWriteSet.of(context(run, predecessor), null).refreshable).isFalse();
    assertThat(ReadWriteSet.of(context(predecessor, null), null).refreshable).isTrue();
  }

  @Test
  void aSeedWinsOverTheChainPredecessorsValue() {
    final BonsaiWorldStateUpdateAccumulator predecessor = accumulator();
    putSlot(predecessor, CONTRACT, 1, 10, 11);

    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    putSlot(run, CONTRACT, 1, 10, 12);

    final ReadWriteSet readWriteSet =
        ReadWriteSet.of(context(run, predecessor), Map.of(CONTRACT, Map.of(slotKey(1), v(15))));

    assertThat(readWriteSet.reads).containsExactly(new Read(cell(1), v(15), v(10)));
  }

  @Test
  void aSlotTheRunDeletedIsWrittenAsZero() {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    storage(run, CONTRACT).put(slotKey(1), new BonsaiValue<>(v(5), null));

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context(run, null), null);

    assertThat(readWriteSet.reads).containsExactly(new Read(cell(1), v(5), v(5)));
    assertThat(readWriteSet.writes).containsExactly(new Write(cell(1), UInt256.ZERO));
  }

  @Test
  void aReaderWhoseWriterIsRefreshedIsTakenOnceTheRefreshEnds() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // read the parent's 10 where 0 leaves 11: invalidated, and writes 12
    readWriteSets.store(1, readWrite(10, 10, 12), true);
    // read 11 where 1 leaves 12: invalidated, and its writer 1 is invalidated too
    readWriteSets.store(2, readWrite(10, 11, 13), true);

    assertThat(take(readWriteSets)).isEqualTo(1);
    assertThat(take(readWriteSets)).as("1 is refreshed").isEqualTo(-1);

    readWriteSets.refreshEnds(1);
    assertThat(take(readWriteSets)).isEqualTo(2);
  }

  @Test
  void aReaderWhoseWriterWaitsForARefreshIsSkipped() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    // read slot 3 at 7 where the parent has 5: invalidated, and writes 11 over the parent's 10
    readWriteSets.store(
        1,
        readWriteSet(
            new Read[] {new Read(cell(3), v(7), v(5))},
            new Write[] {new Write(SLOT, v(11))},
            Set.of(),
            false),
        true);
    // read the parent's 10 where 1 leaves 11, and writes 6 over the parent's 5
    readWriteSets.store(
        2,
        readWriteSet(
            new Read[] {new Read(SLOT, v(10), v(10)), new Read(OTHER_SLOT, v(5), v(5))},
            new Write[] {new Write(OTHER_SLOT, v(6))},
            Set.of(),
            false),
        true);
    // read the parent's 5 where 2 leaves 6
    readWriteSets.store(
        3,
        readWriteSet(new Read[] {new Read(OTHER_SLOT, v(5), v(5))}, new Write[0], Set.of(), false),
        true);

    assertThat(take(readWriteSets)).isEqualTo(1);
    assertThat(take(readWriteSets)).as("1 is refreshed, 2 waits").isEqualTo(-1);

    readWriteSets.refreshEnds(1);
    assertThat(take(readWriteSets)).isEqualTo(2);
    readWriteSets.refreshEnds(2);
    assertThat(take(readWriteSets)).isEqualTo(3);
  }

  @Test
  void aWriterBlockProcessingReachedIsSettledOnceItsReportIsIndexed() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWrite(10, 10, 12), true);
    // read 11 where 1 leaves 12
    readWriteSets.store(3, readWrite(10, 11, 13), true);
    assertThat(take(readWriteSets)).isEqualTo(1);

    readWriteSets.blockProcessingReached(1);
    assertThat(take(readWriteSets)).as("1 can still write another value").isEqualTo(-1);

    // block processing executed 1 itself, which wrote 14 where its run wrote 12
    readWriteSets.reportExecuted(1, List.of(new RawWrite(CONTRACT, KEY, v(14))), Set.of());
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(3);
  }

  @Test
  void aWriterLeftToBlockProcessingKeepsItsReadersWaitingForItsReport() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // read 10 where 0 leaves 11, and write 12
    readWriteSets.store(1, readWrite(10, 10, 12), true);
    // read 10 where 1 leaves 12
    readWriteSets.store(2, readWrite(10, 10, 10), true);
    readWriteSets.store(3, readWrite(10, 10, 10), true);
    readWriteSets.blockProcessingReached(0);

    assertThat(take(readWriteSets)).as("1 is left to block processing").isEqualTo(-1);

    readWriteSets.blockProcessingReached(1);
    readWriteSets.reportExecuted(1, List.of(new RawWrite(CONTRACT, KEY, v(14))), Set.of());
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(3);
  }

  @Test
  void aPositionInvalidatedAgainDuringItsRefreshIsTakenAgainOnceItEnds() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // read 10 where 0 leaves 11
    readWriteSets.store(1, readWrite(10, 10, 10), true);
    assertThat(take(readWriteSets)).isEqualTo(1);

    // 0 refreshed onto 12 while 1 is refreshed from 11
    readWriteSets.store(
        0,
        readWriteSet(
            new Read[] {new Read(SLOT, v(10), v(10))},
            new Write[] {new Write(SLOT, v(12))},
            Set.of(),
            true),
        false);
    assertThat(take(readWriteSets)).as("1 is refreshed").isEqualTo(-1);

    readWriteSets.refreshEnds(1);
    assertThat(take(readWriteSets)).isEqualTo(1);
  }

  @Test
  void aChainMemberStaysInvalidatedAndItsReadersWaitForItsReport() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // read 10 where 0 leaves 11, and write 12
    readWriteSets.store(1, chainMember(10, 12), true);
    // read 10 where 1 leaves 12
    readWriteSets.store(2, readWrite(10, 10, 10), true);

    assertThat(take(readWriteSets)).as("1 is not refreshed, 2 waits").isEqualTo(-1);

    readWriteSets.reportExecuted(1, List.of(new RawWrite(CONTRACT, KEY, v(13))), Set.of());
    readWriteSets.applyReported();

    assertThat(take(readWriteSets)).isEqualTo(2);
  }

  @Test
  void aPositionThatReadASlotNoLongerTrackedIsNotTaken() {
    final Address other = Address.fromHexString("0x0000000000000000000000000000000000000ca7");
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    // clears the other account's storage, whose slots are no longer tracked
    readWriteSets.store(1, readWriteSet(new Read[0], new Write[0], Set.of(other), false), true);
    // read 10 where 0 leaves 11, and a slot of the other account
    readWriteSets.store(
        2,
        readWriteSet(
            new Read[] {
              new Read(SLOT, v(10), v(10)), new Read(new Cell(other, slotKey(1)), v(5), v(5))
            },
            new Write[0],
            Set.of(),
            false),
        true);

    assertThat(take(readWriteSets)).isEqualTo(-1);
  }

  @Test
  void theChangesMoveOnForWhatAWaitingWorkerCanDo() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);

    long seen = readWriteSets.changeCount();
    readWriteSets.store(1, readWrite(10, 10, 10), true);
    assertThat(readWriteSets.changeCount()).as("1 invalidated").isGreaterThan(seen);

    assertThat(take(readWriteSets)).isEqualTo(1);
    seen = readWriteSets.changeCount();
    readWriteSets.refreshEnds(1);
    assertThat(readWriteSets.changeCount()).as("1's refresh ended").isGreaterThan(seen);

    seen = readWriteSets.changeCount();
    readWriteSets.reportExecuted(0, List.of(), Set.of());
    assertThat(readWriteSets.changeCount()).as("0 executed").isGreaterThan(seen);

    seen = readWriteSets.changeCount();
    readWriteSets.finish();
    assertThat(readWriteSets.changeCount()).as("the block ended").isGreaterThan(seen);
  }

  @Test
  void aSlotsSeedIsTheValueTheWritersBeforeLeave() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(4);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(2, readWrite(10, 11, 13), true);

    assertThat(readWriteSets.seedFor(0, CONTRACT, SLOT.slot())).isNull();
    assertThat(readWriteSets.seedFor(1, CONTRACT, SLOT.slot())).isEqualTo(v(11));
    assertThat(readWriteSets.seedFor(3, CONTRACT, SLOT.slot())).isEqualTo(v(13));
    assertThat(readWriteSets.seedFor(3, CONTRACT, OTHER_SLOT.slot())).isNull();
  }

  @Test
  void aSlotOfAClearedAccountHasNoSeed() {
    final BlockReadWriteSets readWriteSets = new BlockReadWriteSets(3);
    readWriteSets.store(0, readWrite(10, 10, 11), true);
    readWriteSets.store(1, readWriteSet(new Read[0], new Write[0], Set.of(CONTRACT), false), true);

    assertThat(readWriteSets.seedFor(2, CONTRACT, SLOT.slot())).isNull();
  }

  private static Cell cell(final long slot) {
    return new Cell(CONTRACT, slotKey(slot));
  }

  private static StorageSlotKey slotKey(final long slot) {
    return new StorageSlotKey(UInt256.valueOf(slot));
  }

  private static BonsaiWorldStateUpdateAccumulator accumulator() {
    return new BonsaiWorldStateUpdateAccumulator(
        mock(BonsaiWorldState.class),
        (__, ___) -> {},
        (__, ___) -> {},
        EvmConfiguration.DEFAULT,
        new BonsaiCodeCache());
  }

  /** A chained run's accumulator, which starts from its predecessor's state as in a chain. */
  private static BonsaiWorldStateUpdateAccumulator chainedOn(
      final BonsaiWorldStateUpdateAccumulator predecessor) {
    final BonsaiWorldStateUpdateAccumulator run = accumulator();
    run.importStateChangesFromSource(predecessor);
    return run;
  }

  private static void putSlot(
      final BonsaiWorldStateUpdateAccumulator accumulator,
      final Address address,
      final long slot,
      final long prior,
      final long updated) {
    storage(accumulator, address).put(slotKey(slot), new BonsaiValue<>(v(prior), v(updated)));
  }

  private static StorageConsumingMap<StorageSlotKey, BonsaiValue<UInt256>> storage(
      final BonsaiWorldStateUpdateAccumulator accumulator, final Address address) {
    return accumulator
        .getStorageToUpdate()
        .computeIfAbsent(
            address,
            __ -> new StorageConsumingMap<>(address, new ConcurrentHashMap<>(), (___, ____) -> {}));
  }

  /** The run cleared the account's storage, which the parent holds as {@code prior}. */
  private static void clearStorage(
      final BonsaiWorldStateUpdateAccumulator accumulator,
      final Address address,
      final BonsaiAccount prior) {
    accumulator
        .getAccountsToUpdate()
        .put(address, new BonsaiValue<>(prior, account(Hash.EMPTY_TRIE_HASH)));
    accumulator.getStorageToClear().add(address);
  }

  private static BonsaiAccount account(final Hash storageRoot) {
    return new BonsaiAccount(
        mock(BonsaiWorldState.class),
        CONTRACT,
        Hash.hash(CONTRACT.getBytes()),
        0,
        Wei.ONE,
        new MptStorageRootStrategy(storageRoot),
        Hash.EMPTY,
        false,
        new BonsaiCodeCache());
  }

  private static ParallelizedTransactionContext context(
      final BonsaiWorldStateUpdateAccumulator run,
      final BonsaiWorldStateUpdateAccumulator predecessor) {
    return new ParallelizedTransactionContext(
        run, mock(TransactionProcessingResult.class), false, Wei.ZERO, predecessor);
  }
}
