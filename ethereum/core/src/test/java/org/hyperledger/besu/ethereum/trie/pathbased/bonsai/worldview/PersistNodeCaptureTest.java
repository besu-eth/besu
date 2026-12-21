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
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.TrieNodeCapture;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.trienode.BonsaiTrieNodeStrategy;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.data.BlockHeader;

import java.util.concurrent.atomic.AtomicReference;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** A persist captures trie nodes only when the trie node strategy asks for them. */
class PersistNodeCaptureTest {
  private static final Address ACCOUNT =
      Address.fromHexString("0x00000000000000000000000000000000000000aa");

  @Test
  void nothingIsCapturedUnlessTheStrategyAsks() {
    final AtomicReference<TrieNodeCapture> seen = new AtomicReference<>();
    final var capture = persistOneBlock(false, Hash.ZERO, seen);

    assertThat(capture).isNull();
  }

  @Test
  void theBlocksNodesAreCapturedWhenTheStrategyAsks() {
    final AtomicReference<TrieNodeCapture> seen = new AtomicReference<>();
    final var capture = persistOneBlock(true, Hash.ZERO, seen);

    assertThat(capture).isNotNull();
    // the account trie's root and the account's storage trie root were written
    assertThat(capture.written()).isNotEmpty();
    assertThat(capture.written().keySet()).anyMatch(k -> k.size() > 0 && k.size() != 1);
  }

  @Test
  void aPersistNotFromTheBlocksParentIsNotCaptured() {
    final AtomicReference<TrieNodeCapture> seen = new AtomicReference<>();
    // as a roll does, moving the state across several blocks
    final var capture = persistOneBlock(true, Hash.hash(Bytes.of(1)), seen);

    assertThat(capture).isNull();
  }

  private TrieNodeCapture persistOneBlock(
      final boolean wantsNodes,
      final Hash parentHash,
      final AtomicReference<TrieNodeCapture> seen) {
    final BonsaiWorldStateProvider provider =
        InMemoryKeyValueStorageProvider.createBonsaiInMemoryWorldStateArchive(
            Mockito.mock(Blockchain.class));
    provider
        .getWorldStateKeyValueStorage()
        .setTrieNodeStrategy(
            new BonsaiTrieNodeStrategy() {
              @Override
              public boolean capturesNodes() {
                return wantsNodes;
              }

              @Override
              public void onNodesCaptured(final BlockHeader header, final TrieNodeCapture capture) {
                seen.set(capture);
              }
            });
    final Hash root;
    try (BonsaiWorldState worldState = (BonsaiWorldState) provider.getWorldState()) {
      apply(worldState.updater());
      worldState.updater().commit();
      root = new DefaultStateRootCommitter().compute(worldState, null, worldState.updater()).root();
      ((BonsaiWorldStateUpdateAccumulator) worldState.updater()).reset();
    }
    final var header =
        new BlockHeaderTestFixture().number(1).parentHash(parentHash).stateRoot(root).buildHeader();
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
