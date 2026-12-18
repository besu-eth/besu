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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateLayerStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.trielogs.TrieLogEvent;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class TrieLogManagerTests {

  private static final BlockHeader blockHeader = new BlockHeaderTestFixture().buildHeader();

  @Mock(answer = Answers.RETURNS_DEEP_STUBS)
  BonsaiWorldState bonsaiWorldState;

  @Mock BonsaiWorldStateKeyValueStorage bonsaiWorldStateKeyValueStorage;
  @Mock BonsaiWorldState worldState;
  @Mock Blockchain blockchain;
  @Mock BonsaiWorldStateKeyValueStorage.Updater mockedUpdater;
  @Mock KeyValueStorageTransaction mockedTrieLogTransaction;

  BonsaiWorldStateUpdateAccumulator bonsaiUpdater =
      spy(
          new BonsaiWorldStateUpdateAccumulator(
              worldState,
              (__, ___) -> {},
              (__, ___) -> {},
              EvmConfiguration.DEFAULT,
              new BonsaiCodeCache()));

  TrieLogManager trieLogManager;

  @BeforeEach
  public void setup() {
    lenient()
        .when(bonsaiWorldState.getWorldStateStorage())
        .thenReturn(bonsaiWorldStateKeyValueStorage);
    lenient().when(bonsaiWorldStateKeyValueStorage.updater()).thenReturn(mockedUpdater);
    lenient()
        .when(mockedUpdater.getTrieLogStorageTransaction())
        .thenReturn(mockedTrieLogTransaction);

    trieLogManager = new TrieLogManager(blockchain, bonsaiWorldStateKeyValueStorage, 512, null);
  }

  @Test
  void testSaveTrieLogEvent() {
    AtomicBoolean eventFired = new AtomicBoolean(false);
    trieLogManager.subscribe(
        layer -> {
          assertThat(layer).isNotNull();
          eventFired.set(true);
        });
    trieLogManager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, bonsaiWorldState);

    assertThat(eventFired.get()).isTrue();
  }

  @Test
  void testNotOverrideExistingTrieLog() {

    when(trieLogManager.getTrieLogLayer(blockHeader.getBlockHash()))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(mock(TrieLog.class)));

    trieLogManager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, bonsaiWorldState);

    trieLogManager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, bonsaiWorldState);

    verify(mockedTrieLogTransaction, times(1))
        .put(eq(blockHeader.getBlockHash().getBytes().toArrayUnsafe()), any());
  }

  @Test
  void deferredTrieLogIsSavedWhenItsSaveRuns() {
    final AtomicBoolean eventFired = new AtomicBoolean(false);
    trieLogManager.subscribe(layer -> eventFired.set(true));

    final Runnable save = trieLogManager.deferTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader);

    assertThat(eventFired.get()).isFalse();
    verify(mockedTrieLogTransaction, never()).put(any(), any());

    save.run();

    assertThat(eventFired.get()).isTrue();
    verify(mockedTrieLogTransaction)
        .put(eq(blockHeader.getBlockHash().getBytes().toArrayUnsafe()), any());
  }

  @Test
  void observerIsToldOnlyOnTheFirstSaveOfABlock() {
    final TrieLogEvent.TrieLogObserver observer = mock(TrieLogEvent.TrieLogObserver.class);
    trieLogManager.subscribe(observer);

    trieLogManager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, bonsaiWorldState);
    verify(observer).onTrieLogAdded(any());

    // the trie log now exists, as on a roll of the head state or a re-execution after a reorg
    when(bonsaiWorldStateKeyValueStorage.getTrieLog(blockHeader.getBlockHash()))
        .thenReturn(Optional.of(new byte[0]));
    trieLogManager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, bonsaiWorldState);

    verify(observer, times(1)).onTrieLogAdded(any());
  }

  @Test
  void aTrieLogFirstSavedFromAFrozenLayerReachesRootStorageAndObserversOnce() {
    final BonsaiWorldStateKeyValueStorage root =
        new BonsaiWorldStateKeyValueStorage(
            new InMemoryKeyValueStorageProvider(),
            new NoOpMetricsSystem(),
            DataStorageConfiguration.DEFAULT_BONSAI_CONFIG);
    final TrieLogManager manager = new TrieLogManager(blockchain, root, 512, null);
    final TrieLogEvent.TrieLogObserver observer = mock(TrieLogEvent.TrieLogObserver.class);
    manager.subscribe(observer);
    final BonsaiWorldState frozen = mock(BonsaiWorldState.class);
    when(frozen.getWorldStateStorage()).thenReturn(new BonsaiWorldStateLayerStorage(root));
    final BonsaiWorldState head = mock(BonsaiWorldState.class);
    when(head.getWorldStateStorage()).thenReturn(root);

    // as when a block is validated on a frozen copy before it is imported
    manager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, frozen);
    assertThat(root.getTrieLog(blockHeader.getBlockHash())).isPresent();
    manager.saveTrieLog(bonsaiUpdater, Hash.ZERO, blockHeader, head);

    final ArgumentCaptor<TrieLogEvent> event = ArgumentCaptor.forClass(TrieLogEvent.class);
    verify(observer, times(1)).onTrieLogAdded(event.capture());
    assertThat(event.getValue().layer().getBlockHash()).isEqualTo(blockHeader.getBlockHash());
    assertThat(event.getValue().layer().getBlockNumber()).contains(blockHeader.getNumber());
  }
}
