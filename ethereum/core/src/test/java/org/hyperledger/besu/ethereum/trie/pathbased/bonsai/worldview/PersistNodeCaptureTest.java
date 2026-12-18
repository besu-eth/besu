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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.DefaultStateRootCommitter;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.history.TrieNodeCapture;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog.TrieLogHistoryListener;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;

import java.util.concurrent.atomic.AtomicReference;

import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** A persist captures trie nodes only when the history listener keeps node history. */
class PersistNodeCaptureTest {
  private static final Address ACCOUNT =
      Address.fromHexString("0x00000000000000000000000000000000000000aa");

  @Test
  void nothingIsCapturedWithoutAListenerThatWantsNodes() {
    final AtomicReference<TrieNodeCapture> seen = new AtomicReference<>();
    final var capture = persistOneBlock(false, seen);

    assertThat(capture).isNull();
  }

  @Test
  void theBlocksNodesAreCapturedWhenTheListenerWantsThem() {
    final AtomicReference<TrieNodeCapture> seen = new AtomicReference<>();
    final var capture = persistOneBlock(true, seen);

    assertThat(capture).isNotNull();
    // the account trie's root and the account's storage trie root were written
    assertThat(capture.written()).isNotEmpty();
    assertThat(capture.written().keySet()).anyMatch(k -> k.size() > 0 && k.size() != 1);
  }

  private TrieNodeCapture persistOneBlock(
      final boolean wantsNodes, final AtomicReference<TrieNodeCapture> seen) {
    final BonsaiWorldStateProvider provider =
        InMemoryKeyValueStorageProvider.createBonsaiInMemoryWorldStateArchive(
            Mockito.mock(Blockchain.class));
    provider
        .getTrieLogManager()
        .setHistoryListener(
            new TrieLogHistoryListener() {
              @Override
              public void onTrieLogSaved(
                  final BlockHeader header, final TrieLog trieLog, final TrieNodeCapture capture) {
                seen.set(capture);
              }

              @Override
              public boolean wantsNodeHistory() {
                return wantsNodes;
              }
            });
    final Hash root;
    try (BonsaiWorldState worldState = (BonsaiWorldState) provider.getWorldState()) {
      apply(worldState.updater());
      worldState.updater().commit();
      root = new DefaultStateRootCommitter().compute(worldState, null, worldState.updater()).root();
      ((BonsaiWorldStateUpdateAccumulator) worldState.updater()).reset();
    }
    final var header = new BlockHeaderTestFixture().number(1).stateRoot(root).buildHeader();
    try (BonsaiWorldState worldState = (BonsaiWorldState) provider.getWorldState()) {
      apply(worldState.updater());
      worldState.updater().commit();
      worldState.persist(header);
      assertThat(worldState.getNodeCapture()).isNull();
    }
    return seen.get();
  }

  private static void apply(final WorldUpdater updater) {
    final MutableAccount account = updater.getOrCreate(ACCOUNT);
    account.setBalance(Wei.of(10));
    account.setStorageValue(UInt256.ONE, UInt256.valueOf(3));
  }
}
