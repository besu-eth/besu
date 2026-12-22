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
package org.hyperledger.besu.ethereum.mainnet.staterootcommitter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE_ARCHIVE;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.GenesisState;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.mainnet.ImmutableBalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.ProtocolScheduleBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecAdapters;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.AccountChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BalanceChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.SlotChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.StorageChange;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListAccountLookup;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.ArchiveHistoryTag;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.trienode.ArchiveNodeHistoryWriter;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCache;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoader;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

/**
 * A block whose state root comes from its access list must write the same node history as one
 * computed the default way, on frozen and on persisting storage.
 */
class BalNodeHistoryTest {

  private static final Address CONTRACT =
      Address.fromHexString("0x00000000000000000000000000000000c0de");
  private static final Address EOA =
      Address.fromHexString("0x00000000000000000000000000000000000000e0");
  private static final StorageSlotKey SLOT = new StorageSlotKey(UInt256.valueOf(7));

  @Test
  void balBlockWritesTheSameNodeHistoryAsTheDefaultCommitter() {
    for (final boolean frozen : new boolean[] {true, false}) {
      final Map<Bytes, Bytes> viaDefault = nodeHistoryOfOneBlock(false, frozen);
      final Map<Bytes, Bytes> viaBal = nodeHistoryOfOneBlock(true, frozen);
      // the root node's row, which a restart looks for to tell whether the block was written
      assertThat(viaDefault)
          .containsKey(
              Bytes.concatenate(ArchiveNodeHistoryWriter.NODE_SEPARATOR, Bytes.ofUnsignedLong(1)));
      assertThat(viaBal).isEqualTo(viaDefault);
    }
  }

  private Map<Bytes, Bytes> nodeHistoryOfOneBlock(final boolean bal, final boolean frozen) {
    final InMemoryKeyValueStorageProvider provider = new InMemoryKeyValueStorageProvider();
    final var protocolSchedule =
        new ProtocolScheduleBuilder(
                GenesisConfig.mainnet().getConfigOptions(),
                Optional.of(BigInteger.valueOf(42)),
                ProtocolSpecAdapters.create(0, Function.identity()),
                false,
                EvmConfiguration.DEFAULT,
                MiningConfiguration.MINING_DISABLED,
                new BadBlockManager(),
                false,
                ImmutableBalConfiguration.builder().build(),
                new NoOpMetricsSystem())
            .createProtocolSchedule();
    final GenesisState genesis =
        GenesisState.fromConfig(GenesisConfig.mainnet(), protocolSchedule, new BonsaiCodeCache());
    final MutableBlockchain blockchain =
        InMemoryKeyValueStorageProvider.createInMemoryBlockchain(genesis.getBlock());
    final DataStorageConfiguration config = DataStorageConfiguration.DEFAULT_BONSAI_CONFIG;
    final BonsaiWorldStateKeyValueStorage head =
        new BonsaiWorldStateKeyValueStorage(provider, new NoOpMetricsSystem(), config);
    final var storage = head.getComposedWorldStateStorage();
    // installed before any state is cached, as the archive provider does: a layer keeps the
    // strategy it was made with
    final ArchiveNodeHistoryWriter writer =
        new ArchiveNodeHistoryWriter(
            head.getTrieNodeStrategy(),
            head,
            ArchiveHistoryTag.load(storage),
            blockchain,
            Executors.newSingleThreadExecutor());
    head.setTrieNodeStrategy(writer);
    final BonsaiWorldStateProvider archive =
        new BonsaiWorldStateProvider(
            head,
            blockchain,
            config.getExtraStorageConfiguration(),
            new BonsaiCachedMerkleTrieLoader(new NoOpMetricsSystem()),
            null,
            EvmConfiguration.DEFAULT,
            new BonsaiCodeCache());
    genesis.writeStateTo(archive.getWorldState());
    final ProtocolContext protocolContext =
        new ProtocolContext.Builder()
            .withBlockchain(blockchain)
            .withWorldStateArchive(archive)
            .build();
    final BlockHeader parent = blockchain.getChainHeadHeader();
    archive.getWorldState().persist(parent);

    final Hash root;
    try (BonsaiWorldState worldState = (BonsaiWorldState) archive.getWorldState()) {
      apply(worldState.updater());
      worldState.updater().commit();
      root = new DefaultStateRootCommitter().compute(worldState, null, worldState.updater()).root();
      ((BonsaiWorldStateUpdateAccumulator) worldState.updater()).reset();
    }
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .parentHash(parent.getHash())
            .number(parent.getNumber() + 1L)
            .stateRoot(root)
            .buildHeader();

    try (BonsaiWorldState worldState = (BonsaiWorldState) archive.getWorldState()) {
      apply(worldState.updater());
      worldState.updater().commit();
      if (frozen) {
        worldState.freezeStorage();
        // as newPayload runs it: no trie nodes reach storage, and the trie log waits
        worldState.deferTrieLog();
      }
      worldState.persist(
          header,
          bal
              ? new BalStateRootCommitter(
                      protocolContext,
                      header,
                      BlockAccessListAccountLookup.of(accessList()),
                      frozen)
                  .start()
              : new DefaultStateRootCommitter());
      worldState.takeTrieLogWrite().run();
    }
    writer.close();
    // the block's own rows, without the tag that ends their keys, as each database has its own salt
    try (var entries = storage.stream(TRIE_BRANCH_STORAGE_ARCHIVE)) {
      return entries
          .filter(e -> Bytes.wrap(e.getKey()).slice(e.getKey().length - 12, 8).toLong() == 1)
          .collect(
              Collectors.toMap(
                  e -> Bytes.wrap(e.getKey(), 0, e.getKey().length - 4),
                  e -> Bytes.wrap(e.getValue())));
    }
  }

  private static void apply(final WorldUpdater updater) {
    final MutableAccount contract = updater.getOrCreate(CONTRACT);
    contract.setBalance(Wei.of(5_000_000));
    contract.setStorageValue(SLOT.getSlotKey().orElseThrow(), UInt256.valueOf(0xABCD));
    updater.getOrCreate(EOA).setBalance(Wei.of(10_000_000));
  }

  private static BlockAccessList accessList() {
    return new BlockAccessList(
        List.of(
            new AccountChanges(
                CONTRACT,
                List.of(
                    new SlotChanges(SLOT, List.of(new StorageChange(0, UInt256.valueOf(0xABCD))))),
                List.of(),
                List.of(new BalanceChange(0, Wei.of(5_000_000))),
                List.of(),
                List.of()),
            new AccountChanges(
                EOA,
                List.of(),
                List.of(),
                List.of(new BalanceChange(0, Wei.of(10_000_000))),
                List.of(),
                List.of())));
  }
}
