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
package org.hyperledger.besu.chainimport;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.cli.config.EthNetworkConfig;
import org.hyperledger.besu.components.BesuComponent;
import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.NetworkDefinition;
import org.hyperledger.besu.controller.BesuController;
import org.hyperledger.besu.cryptoservices.NodeKeyUtils;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.SyncMode;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.p2p.config.NetworkingConfiguration;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.testutil.BlockTestUtil;
import org.hyperledger.besu.testutil.TestClock;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.io.Resources;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.junit.jupiter.MockitoExtension;

/** Tests for {@link RlpBlockImporter}. */
@ExtendWith(MockitoExtension.class)
public final class RlpBlockImporterTest {

  // Block hashes of the pos-side-chain resources
  private static final Hash POS_GENESIS =
      Hash.fromHexString("0xfc96de622c494ad156bddd8953449830246ebf75564ef37aaf9142db066497c0");
  private static final Hash POS_A1 =
      Hash.fromHexString("0xc5a489e9fa5b946aed40f09ed0074d3cfef7e28bddcc9f3996e2934155e79639");
  private static final Hash POS_A3 =
      Hash.fromHexString("0x3339fd43c6afc5d4ff580df7fe698f6575560b6611421f9656b1e6f1c8b223be");
  private static final Hash POS_B4 =
      Hash.fromHexString("0xd73a4a15d2b9f759009538aafd443198d1e8cd0b2509556f596b7f3a4b345343");

  @TempDir Path dataDir;

  private final RlpBlockImporter rlpBlockImporter = new RlpBlockImporter();

  @Test
  public void blockImport() throws IOException {
    final Path source = dataDir.resolve("1000.blocks");
    BlockTestUtil.write1000Blocks(source);
    final BesuController targetController =
        new BesuController.Builder()
            .fromEthNetworkConfig(
                EthNetworkConfig.getNetworkConfig(NetworkDefinition.MAINNET), SyncMode.FULL)
            .synchronizerConfiguration(SynchronizerConfiguration.builder().build())
            .ethProtocolConfiguration(EthProtocolConfiguration.DEFAULT)
            .storageProvider(new InMemoryKeyValueStorageProvider())
            .networkId(BigInteger.ONE)
            .miningParameters(MiningConfiguration.newDefault())
            .nodeKey(NodeKeyUtils.generate())
            .metricsSystem(new NoOpMetricsSystem())
            .dataDirectory(dataDir)
            .clock(TestClock.fixed())
            .transactionPoolConfiguration(TransactionPoolConfiguration.DEFAULT)
            .evmConfiguration(EvmConfiguration.DEFAULT)
            .networkConfiguration(NetworkingConfiguration.DEFAULT)
            .besuComponent(mock(BesuComponent.class))
            .apiConfiguration(ImmutableApiConfiguration.builder().build())
            .build();
    final RlpBlockImporter.ImportResult result =
        rlpBlockImporter.importBlockchain(source, targetController, false);
    // Don't count the Genesis block
    assertThat(result.count).isEqualTo(999);
    assertThat(result.td).isEqualTo(UInt256.valueOf(21991996248790L));
  }

  @Test
  public void ibftImport() throws IOException {
    final Path source = dataDir.resolve("ibft.blocks");
    final String config =
        Resources.toString(this.getClass().getResource("/ibft-genesis-2.json"), UTF_8);

    try {
      Files.write(
          source,
          Resources.toByteArray(this.getClass().getResource("/ibft.blocks")),
          StandardOpenOption.CREATE,
          StandardOpenOption.TRUNCATE_EXISTING);
    } catch (final IOException ex) {
      throw new IllegalStateException(ex);
    }

    final BesuController controller =
        new BesuController.Builder()
            .fromGenesisFile(GenesisConfig.fromConfig(config), SyncMode.FULL)
            .synchronizerConfiguration(SynchronizerConfiguration.builder().build())
            .ethProtocolConfiguration(EthProtocolConfiguration.DEFAULT)
            .storageProvider(new InMemoryKeyValueStorageProvider())
            .networkId(BigInteger.valueOf(1337))
            .miningParameters(MiningConfiguration.newDefault())
            .nodeKey(NodeKeyUtils.generate())
            .metricsSystem(new NoOpMetricsSystem())
            .dataDirectory(dataDir)
            .clock(TestClock.fixed())
            .transactionPoolConfiguration(TransactionPoolConfiguration.DEFAULT)
            .evmConfiguration(EvmConfiguration.DEFAULT)
            .networkConfiguration(NetworkingConfiguration.DEFAULT)
            .besuComponent(mock(BesuComponent.class))
            .apiConfiguration(ImmutableApiConfiguration.builder().build())
            .build();
    final RlpBlockImporter.ImportResult result =
        rlpBlockImporter.importBlockchain(source, controller, true);

    // Don't count the Genesis block
    assertThat(result.count).isEqualTo(100);
  }

  /**
   * After the merge, a valid block imported on a side chain becomes the chain head, as it would
   * after the consensus client's fork choice update. The blocks are the Cancun blocks of
   * ethereum/tests BlockchainTests/InvalidBlocks/bcMultiChainTest/UncleFromSideChain.json: chain A
   * has blocks 1 to 3, side chain B blocks 1 to 4, leaving out the invalid block with uncles.
   */
  @Test
  public void posSideChainImportMovesChainHead() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_GENESIS);

    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);

    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);
    final BlockHeader head = blockchain.getChainHeadHeader();
    assertThat(head.getHash()).isEqualTo(POS_B4);
    assertThat(controller.getProtocolContext().getWorldStateArchive().getWorldState().rootHash())
        .isEqualTo(head.getStateRoot());
  }

  /**
   * A side chain that forks below the finalized block is imported, but does not become the head, as
   * the Engine API would not make it the head either.
   */
  @Test
  public void posSideChainBelowFinalizedDoesNotMoveChainHead() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    // chain B forks from the genesis block, below A1
    blockchain.setFinalized(POS_A1);

    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(blockchain.contains(POS_B4)).isTrue();
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);
    assertThat(blockchain.getFinalized()).contains(POS_A1);
    // The head world state is left at B4, not A3: MainnetBlockImporter moves it to every imported
    // block, including one that stays a side block (#11903)
  }

  /**
   * When the new head does not descend from the safe block, the safe block moves back to the
   * finalized block, or to genesis without one, so that it stays on the canonical chain.
   */
  @Test
  public void posSideChainImportMovesSafeBlockOffTheOldChain() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    blockchain.setSafeBlock(blockchain.getBlockHashByNumber(2).orElseThrow());

    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_B4);
    assertThat(blockchain.getSafeBlock()).contains(POS_GENESIS);
    assertThat(blockchain.getFinalized()).isEmpty();
  }

  /**
   * Importing a file again makes its last block the head when an earlier import stored it as a side
   * block, as when the earlier import's fork choice update failed.
   */
  @Test
  public void posSideChainStoredByEarlierImportBecomesHeadOnRetry() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    // Store chain B as side blocks
    blockchain.setFinalized(POS_A1);
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);
    blockchain.setFinalized(POS_GENESIS);

    final RlpBlockImporter.ImportResult result =
        rlpBlockImporter.importBlockchain(
            resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(result.count).isZero();
    final BlockHeader head = blockchain.getChainHeadHeader();
    assertThat(head.getHash()).isEqualTo(POS_B4);
    assertThat(controller.getProtocolContext().getWorldStateArchive().getWorldState().rootHash())
        .isEqualTo(head.getStateRoot());
  }

  /**
   * Retrying a stored side block that still does not descend from the finalized block fails the
   * import, rather than reporting success with the head elsewhere.
   */
  @Test
  public void posStoredSideBlockBelowFinalizedFailsOnRetry() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    blockchain.setFinalized(POS_A1);
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);

    final Path chainB = resourceFile("pos-side-chain-b.blocks");
    assertThatThrownBy(() -> rlpBlockImporter.importBlockchain(chainB, controller, true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Block 4 does not descend from the finalized block");
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);
  }

  /**
   * Importing a file again whose last block is already the head reconciles the safe block. The fork
   * choice update moves the head before the safe block, so an interrupted import can leave the safe
   * block on the old chain.
   */
  @Test
  public void posReimportOfHeadMovesSafeBlockOffTheOldChain() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    final Hash a2 = blockchain.getBlockHashByNumber(2).orElseThrow();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_B4);
    // As if the import had stopped after moving the head, with the safe block still on chain A
    blockchain.setSafeBlock(a2);

    final RlpBlockImporter.ImportResult result =
        rlpBlockImporter.importBlockchain(
            resourceFile("pos-side-chain-b.blocks"), controller, true);
    assertThat(result.count).isZero();
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_B4);
    assertThat(blockchain.getSafeBlock()).contains(POS_GENESIS);
  }

  /**
   * A finalized block hash that is stored without its block, as one received from a consensus
   * client before sync downloads it, fails the import rather than skipping the finality check.
   */
  @Test
  public void posSideChainImportFailsWhenFinalizedBlockIsNotStored() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    rlpBlockImporter.importBlockchain(resourceFile("pos-side-chain-a.blocks"), controller, true);
    final Hash unstored = Hash.hash(Bytes.of(1));
    blockchain.setFinalized(unstored);

    final Path chainB = resourceFile("pos-side-chain-b.blocks");
    assertThatThrownBy(() -> rlpBlockImporter.importBlockchain(chainB, controller, true))
        .hasRootCauseMessage(
            "Unable to make block 1 the chain head: the finalized block "
                + unstored.toHexString()
                + " is not stored");
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);
    assertThat(blockchain.getFinalized()).contains(unstored);
  }

  /** The import waits for the transaction pool to apply its block added events. */
  @Test
  public void importWaitsForTransactionPool() {
    final TransactionPool transactionPool = mock(TransactionPool.class);
    final AtomicBoolean applied = new AtomicBoolean();
    doAnswer(
            invocation -> {
              final Runnable action = invocation.getArgument(0);
              CompletableFuture.runAsync(
                  () -> {
                    applied.set(true);
                    action.run();
                  },
                  CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS));
              return null;
            })
        .when(transactionPool)
        .runAfterBlockAddedEventsProcessed(any());

    RlpBlockImporter.awaitTransactionPool(transactionPool);
    assertThat(applied).isTrue();
  }

  /** Importing canonical blocks behind the head again leaves the head where it is. */
  @Test
  public void posReimportOfCanonicalBlocksBehindHeadKeepsChainHead() throws IOException {
    final BesuController controller = posSideChainController();
    final MutableBlockchain blockchain = controller.getProtocolContext().getBlockchain();
    final Path chainA = resourceFile("pos-side-chain-a.blocks");
    rlpBlockImporter.importBlockchain(chainA, controller, true);

    // blocks 1 and 2 only
    final RlpBlockImporter.ImportResult result =
        rlpBlockImporter.importBlockchain(chainA, controller, true, 0, 3);
    assertThat(result.count).isZero();
    assertThat(blockchain.getChainHeadHash()).isEqualTo(POS_A3);
  }

  private BesuController posSideChainController() throws IOException {
    final String config =
        Resources.toString(this.getClass().getResource("/pos-side-chain-genesis.json"), UTF_8);
    return new BesuController.Builder()
        .fromGenesisFile(GenesisConfig.fromConfig(config), SyncMode.FULL)
        .synchronizerConfiguration(SynchronizerConfiguration.builder().build())
        .ethProtocolConfiguration(EthProtocolConfiguration.DEFAULT)
        .storageProvider(new InMemoryKeyValueStorageProvider())
        .networkId(BigInteger.ONE)
        .miningParameters(MiningConfiguration.newDefault())
        .nodeKey(NodeKeyUtils.generate())
        .metricsSystem(new NoOpMetricsSystem())
        .dataDirectory(dataDir)
        .clock(TestClock.fixed())
        .transactionPoolConfiguration(TransactionPoolConfiguration.DEFAULT)
        .evmConfiguration(EvmConfiguration.DEFAULT)
        .networkConfiguration(NetworkingConfiguration.DEFAULT)
        .besuComponent(mock(BesuComponent.class))
        .apiConfiguration(ImmutableApiConfiguration.builder().build())
        .build();
  }

  private Path resourceFile(final String name) throws IOException {
    final Path file = dataDir.resolve(name);
    Files.write(file, Resources.toByteArray(this.getClass().getResource("/" + name)));
    return file;
  }
}
