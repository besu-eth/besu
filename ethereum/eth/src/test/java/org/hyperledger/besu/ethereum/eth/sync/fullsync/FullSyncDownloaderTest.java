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
package org.hyperledger.besu.ethereum.eth.sync.fullsync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockchainSetupUtil;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManager;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManagerTestBuilder;
import org.hyperledger.besu.ethereum.eth.manager.EthProtocolManagerTestUtil;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.manager.RespondingEthPeer;
import org.hyperledger.besu.ethereum.eth.sync.ChainDownloader;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.TrailingPeerRequirements;
import org.hyperledger.besu.ethereum.eth.sync.state.SyncState;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.metrics.SyncDurationMetrics;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.provider.ValueSource;

public class FullSyncDownloaderTest {

  protected ProtocolSchedule protocolSchedule;
  protected EthProtocolManager ethProtocolManager;
  protected EthContext ethContext;
  protected ProtocolContext protocolContext;
  private SyncState syncState;
  @TempDir Path dataDirectory;

  private BlockchainSetupUtil localBlockchainSetup;
  protected MutableBlockchain localBlockchain;
  private final MetricsSystem metricsSystem = new NoOpMetricsSystem();

  static class FullSyncDownloaderTestArguments implements ArgumentsProvider {
    @Override
    public Stream<? extends Arguments> provideArguments(final ExtensionContext context) {
      return Stream.of(
          Arguments.of(DataStorageFormat.BONSAI), Arguments.of(DataStorageFormat.FOREST));
    }
  }

  public void setupTest(final DataStorageFormat storageFormat) {
    localBlockchainSetup = BlockchainSetupUtil.forTesting(storageFormat);
    localBlockchain = localBlockchainSetup.getBlockchain();

    protocolSchedule = localBlockchainSetup.getProtocolSchedule();
    protocolContext = localBlockchainSetup.getProtocolContext();
    ethProtocolManager =
        EthProtocolManagerTestBuilder.builder()
            .setProtocolSchedule(protocolSchedule)
            .setBlockchain(localBlockchain)
            .setEthScheduler(new EthScheduler(1, 1, 1, 1, new NoOpMetricsSystem()))
            .setWorldStateArchive(localBlockchainSetup.getWorldArchive())
            .setTransactionPool(localBlockchainSetup.getTransactionPool())
            .setEthereumWireProtocolConfiguration(EthProtocolConfiguration.DEFAULT)
            .build();
    ethContext = ethProtocolManager.ethContext();
    syncState = new SyncState(protocolContext.getBlockchain(), ethContext.getEthPeers());
  }

  @AfterEach
  public void tearDown() {
    if (ethProtocolManager != null) {
      ethProtocolManager.stop();
    }
  }

  private FullSyncDownloader downloader(final SynchronizerConfiguration syncConfig) {
    return downloader(syncConfig, SyncTerminationCondition.never());
  }

  private FullSyncDownloader downloader(
      final SynchronizerConfiguration syncConfig, final SyncTerminationCondition termination) {
    return new FullSyncDownloader(
        syncConfig,
        protocolSchedule,
        protocolContext,
        ethContext,
        syncState,
        metricsSystem,
        termination,
        null,
        SyncDurationMetrics.NO_OP_SYNC_DURATION_METRICS,
        dataDirectory);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void waitsForFileImportThenPropagatesNetworkSyncFailure(final boolean ere) {
    setupTest(DataStorageFormat.BONSAI);
    final var fileFuture = new CompletableFuture<Void>();
    final var networkFuture = new CompletableFuture<Void>();
    final var network = mock(ChainDownloader.class);
    when(network.start()).thenReturn(networkFuture);
    try (var creation = mockStatic(FullSyncChainDownloader.class);
        var imports =
            mockConstruction(
                FileImportChainDownloader.class,
                (mock, context) -> when(mock.start()).thenReturn(fileFuture))) {
      creation
          .when(
              () ->
                  FullSyncChainDownloader.create(
                      any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(network);
      final var synchronizer =
          downloader(
              SynchronizerConfiguration.builder()
                  .era1ImportPrepipelineEnabled(!ere)
                  .ereImportPrepipelineEnabled(ere)
                  .ereDataUri(URI.create("file:///unused/"))
                  .build());
      final var result = synchronizer.start();
      if (ere) {
        assertThat(syncState.isInitialSyncPhaseDone()).isFalse();
        assertThat(syncState.syncStatus().orElseThrow().getCurrentBlock()).isZero();
        localBlockchainSetup.importFirstBlocks(2);
        final var progress = syncState.syncStatus().orElseThrow();
        assertThat(progress.getStartingBlock()).isZero();
        assertThat(localBlockchain.getChainHeadBlockNumber()).isPositive();
        assertThat(progress.getCurrentBlock()).isEqualTo(localBlockchain.getChainHeadBlockNumber());
      } else {
        assertThat(syncState.syncStatus()).isEmpty();
      }
      assertThat(imports.constructed()).hasSize(1);
      verify(network, never()).start();
      fileFuture.complete(null);
      assertThat(syncState.syncStatus()).isEmpty();
      assertThat(syncState.isInitialSyncPhaseDone()).isTrue();
      verify(network).start();
      assertThat(result).isNotDone();
      networkFuture.completeExceptionally(new IOException("network sync failed"));
      assertThatThrownBy(result::join).hasRootCauseMessage("network sync failed");
      synchronizer.stop();
      verify(imports.constructed().getFirst()).cancel();
      verify(network).cancel();
    }
  }

  @Test
  void doesNotStartNetworkSyncWhenEreImportFails() {
    setupTest(DataStorageFormat.BONSAI);
    final var fileFuture = new CompletableFuture<Void>();
    final var network = mock(ChainDownloader.class);
    try (var creation = mockStatic(FullSyncChainDownloader.class);
        var imports =
            mockConstruction(
                FileImportChainDownloader.class,
                (mock, context) -> when(mock.start()).thenReturn(fileFuture))) {
      creation
          .when(
              () ->
                  FullSyncChainDownloader.create(
                      any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(network);
      final var result =
          downloader(
                  SynchronizerConfiguration.builder()
                      .ereImportPrepipelineEnabled(true)
                      .ereDataUri(URI.create("file:///unused/"))
                      .build())
              .start();
      fileFuture.completeExceptionally(new IOException("archive import failed"));
      assertThatThrownBy(result::join)
          .hasCauseInstanceOf(FileImportException.class)
          .hasRootCauseMessage("archive import failed");
      verify(network, never()).start();
      assertThat(imports.constructed()).hasSize(1);
      assertThat(syncState.isInitialSyncPhaseDone()).isFalse();
    }
  }

  @Test
  void completesEreImportAfterTerminalDifficultyWithoutStartingNetworkDownload() {
    setupTest(DataStorageFormat.BONSAI);
    final var fileFuture = new CompletableFuture<Void>();
    final var network = mock(ChainDownloader.class);
    try (var creation = mockStatic(FullSyncChainDownloader.class);
        var imports =
            mockConstruction(
                FileImportChainDownloader.class,
                (mock, context) -> when(mock.start()).thenReturn(fileFuture))) {
      creation
          .when(
              () ->
                  FullSyncChainDownloader.create(
                      any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(network);
      final var result =
          downloader(
                  SynchronizerConfiguration.builder()
                      .ereImportPrepipelineEnabled(true)
                      .ereDataUri(URI.create("file:///unused/"))
                      .build(),
                  () -> true)
              .start();
      assertThat(imports.constructed()).hasSize(1);
      assertThat(syncState.isInitialSyncPhaseDone()).isFalse();
      assertThat(result).isNotDone();
      fileFuture.complete(null);
      assertThat(result).isCompleted();
      assertThat(syncState.isInitialSyncPhaseDone()).isTrue();
      verify(network, never()).start();
    }
  }

  @ParameterizedTest
  @ArgumentsSource(FullSyncDownloaderTestArguments.class)
  public void shouldLimitTrailingPeersWhenBehindChain(final DataStorageFormat storageFormat) {
    setupTest(storageFormat);
    localBlockchainSetup.importFirstBlocks(2);
    final int maxTailingPeers = 5;
    final FullSyncDownloader synchronizer =
        downloader(SynchronizerConfiguration.builder().maxTrailingPeers(maxTailingPeers).build());

    final RespondingEthPeer bestPeer =
        EthProtocolManagerTestUtil.createPeer(ethProtocolManager, 100);
    syncState.setSyncTarget(bestPeer.getEthPeer(), localBlockchain.getChainHeadHeader());

    final TrailingPeerRequirements expected =
        new TrailingPeerRequirements(localBlockchain.getChainHeadBlockNumber(), maxTailingPeers);
    assertThat(synchronizer.calculateTrailingPeerRequirements()).isEqualTo(expected);
  }

  @ParameterizedTest
  @ArgumentsSource(FullSyncDownloaderTestArguments.class)
  public void shouldNotLimitTrailingPeersWhenInSync(final DataStorageFormat storageFormat) {
    setupTest(storageFormat);
    localBlockchainSetup.importFirstBlocks(2);
    final int maxTailingPeers = 5;
    final FullSyncDownloader synchronizer =
        downloader(SynchronizerConfiguration.builder().maxTrailingPeers(maxTailingPeers).build());

    final RespondingEthPeer bestPeer = EthProtocolManagerTestUtil.createPeer(ethProtocolManager, 2);
    syncState.setSyncTarget(bestPeer.getEthPeer(), localBlockchain.getChainHeadHeader());

    assertThat(synchronizer.calculateTrailingPeerRequirements())
        .isEqualTo(TrailingPeerRequirements.UNRESTRICTED);
  }
}
