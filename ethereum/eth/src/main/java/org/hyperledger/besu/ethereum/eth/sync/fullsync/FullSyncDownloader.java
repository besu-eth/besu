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

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskExecutor;
import org.hyperledger.besu.ethereum.eth.sync.ChainDownloader;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.TrailingPeerRequirements;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.era1prepipeline.Era1ImportPrepipelineFactory;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.ereprepipeline.EreImportPrepipelineFactory;
import org.hyperledger.besu.ethereum.eth.sync.state.SyncState;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.metrics.SyncDurationMetrics;
import org.hyperledger.besu.plugin.services.MetricsSystem;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FullSyncDownloader {

  private static final Logger LOG = LoggerFactory.getLogger(FullSyncDownloader.class);
  private final ChainDownloader chainDownloader;
  private final Optional<ChainDownloader> fileImportDownloader;
  private final SynchronizerConfiguration syncConfig;
  private final ProtocolContext protocolContext;
  private final SyncState syncState;
  private final SyncTerminationCondition terminationCondition;

  public FullSyncDownloader(
      final SynchronizerConfiguration syncConfig,
      final ProtocolSchedule protocolSchedule,
      final ProtocolContext protocolContext,
      final EthContext ethContext,
      final SyncState syncState,
      final MetricsSystem metricsSystem,
      final SyncTerminationCondition terminationCondition,
      final PeerTaskExecutor peerTaskExecutor,
      final SyncDurationMetrics syncDurationMetrics,
      final Path dataDirectory) {
    this.syncConfig = syncConfig;
    this.protocolContext = protocolContext;
    this.syncState = syncState;
    this.terminationCondition = terminationCondition;

    final int concurrency = syncConfig.era1ImportPrepipelineConcurrency();
    final Optional<FileImportPipelineFactory> factory =
        syncConfig
            .fileImportPrepipeline()
            .map(
                format ->
                    switch (format) {
                      case ERA1 ->
                          new Era1ImportPrepipelineFactory(
                              metricsSystem,
                              syncConfig.era1DataUri(),
                              concurrency,
                              protocolSchedule,
                              protocolContext,
                              ethContext,
                              terminationCondition);
                      case ERE ->
                          new EreImportPrepipelineFactory(
                              metricsSystem,
                              syncConfig.ereDataUri().orElseThrow(),
                              concurrency,
                              protocolSchedule,
                              protocolContext,
                              ethContext,
                              terminationCondition,
                              dataDirectory);
                    });
    this.fileImportDownloader =
        factory.map(
            pipeline ->
                new FileImportChainDownloader(
                    pipeline, protocolContext.getBlockchain(), ethContext.getScheduler()));

    this.chainDownloader =
        FullSyncChainDownloader.create(
            syncConfig,
            protocolSchedule,
            protocolContext,
            ethContext,
            syncState,
            metricsSystem,
            terminationCondition,
            syncDurationMetrics,
            peerTaskExecutor);
  }

  public CompletableFuture<Void> start() {
    if (fileImportDownloader.isEmpty()) {
      return chainDownloader.start();
    }
    final var prepipeline = syncConfig.fileImportPrepipeline().orElseThrow();
    LOG.info("Starting {} file import", prepipeline);
    final var downloader = fileImportDownloader.orElseThrow();
    final CompletableFuture<Void> imported =
        prepipeline.ownsInitialSyncPhase() ? startInitialImport(downloader) : downloader.start();
    return imported
        .exceptionally(
            error -> {
              final Throwable cause =
                  error instanceof CompletionException ? error.getCause() : error;
              if (cause instanceof CancellationException cancelled) {
                throw cancelled;
              }
              throw new FileImportException(prepipeline + " archive import failed", cause);
            })
        .thenCompose(
            ignored -> {
              if (prepipeline.ownsInitialSyncPhase()) {
                syncState.markInitialSyncPhaseAsDone();
                if (terminationCondition.shouldStopDownload()) {
                  LOG.info(
                      "{} import complete. Waiting for consensus-client forkchoice.", prepipeline);
                  return CompletableFuture.completedFuture(null);
                }
              }
              LOG.info("Starting full sync.");
              return chainDownloader.start();
            });
  }

  private CompletableFuture<Void> startInitialImport(final ChainDownloader downloader) {
    final var blockchain = protocolContext.getBlockchain();
    final long start = blockchain.getChainHeadBlockNumber();
    syncState.markInitialSyncRestart();
    syncState.setSyncProgress(start, start);
    final long observer =
        blockchain.observeBlockAdded(
            event -> {
              if (event.isNewCanonicalHead()) {
                syncState.setSyncProgress(start, event.getHeader().getNumber());
              }
            });
    return downloader.start().whenComplete((result, error) -> blockchain.removeObserver(observer));
  }

  public void stop() {
    fileImportDownloader.ifPresent((p) -> p.cancel());
    chainDownloader.cancel();
  }

  public TrailingPeerRequirements calculateTrailingPeerRequirements() {
    return syncState.isInSync()
        ? TrailingPeerRequirements.UNRESTRICTED
        : new TrailingPeerRequirements(
            protocolContext.getBlockchain().getChainHeadBlockNumber(),
            syncConfig.getMaxTrailingPeers());
  }
}
