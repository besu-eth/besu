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
package org.hyperledger.besu.ethereum.eth.sync.fullsync.ereprepipeline;

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.FileImportPipelineFactory;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.SyncTerminationCondition;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ScheduleBasedBlockHeaderFunctions;
import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.services.pipeline.Pipeline;
import org.hyperledger.besu.services.pipeline.PipelineBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.CompletableFuture;

import com.google.common.collect.Iterators;

/** Imports Ere archives through the existing full block validation path. */
public class EreImportPrepipelineFactory implements FileImportPipelineFactory {
  private final MetricsSystem metrics;
  private final URI directory;
  private final int concurrency;
  private final ProtocolSchedule schedule;
  private final ProtocolContext context;
  private final EthContext ethContext;
  private final SyncTerminationCondition mergeTransitionReached;
  private final EreFileReader reader;
  private final EreImportCheckpoint checkpoint;
  private boolean alreadyComplete;

  public EreImportPrepipelineFactory(
      final MetricsSystem metrics,
      final URI directory,
      final int concurrency,
      final ProtocolSchedule schedule,
      final ProtocolContext context,
      final EthContext ethContext,
      final SyncTerminationCondition mergeTransitionReached,
      final Path dataDirectory) {
    this.metrics = metrics;
    this.directory = directory;
    this.concurrency = concurrency;
    this.schedule = schedule;
    this.context = context;
    this.ethContext = ethContext;
    this.mergeTransitionReached = mergeTransitionReached;
    final Path staging = dataDirectory.resolve("ere");
    this.reader = new EreFileReader(ScheduleBasedBlockHeaderFunctions.create(schedule), staging);
    this.checkpoint = new EreImportCheckpoint(staging, directory);
  }

  @Override
  public Pipeline<URI> createFileImportPipelineForCurrentBlockNumber(final long head) {
    final var counter =
        metrics.createLabelledCounter(
            BesuMetricCategory.SYNCHRONIZER,
            "ere_file_import_prepipeline_processed_total",
            "Number of entries processed by each Ere pipeline stage",
            "step",
            "action");
    final var blockchain = context.getBlockchain();
    final var currentHead = blockchain.getBlockHeader(head).orElseThrow();
    final var genesis = blockchain.getBlockHeader(0).orElseThrow().getHash();
    final Iterator<URI> source;
    try {
      reader.initialize();
      alreadyComplete = checkpoint.isComplete(blockchain);
      source =
          alreadyComplete
              ? Collections.emptyIterator()
              : Iterators.transform(new EreFileSource(directory, head), reader::reserveDownload);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to initialize Ere staging", e);
    }
    final var importBlock =
        new EreImportBlockStep(schedule, context, ethContext, mergeTransitionReached);
    return PipelineBuilder.createPipelineFrom(
            "Ere file source", source, 1, counter, true, "Ere file import prepipeline")
        .thenProcessAsyncOrdered(
            "Stage Ere archive",
            uri ->
                ethContext
                    .getScheduler()
                    .scheduleServiceTask(
                        () -> {
                          try {
                            return CompletableFuture.completedFuture(reader.prepare(uri));
                          } catch (IOException e) {
                            return CompletableFuture.failedFuture(e);
                          }
                        }),
            Math.min(concurrency, EreFileReader.MAX_STAGED_ARCHIVES))
        .andFinishWith(
            "Import Ere blocks",
            archive -> {
              // Consume the lazy stream on the import thread. A bad component must not abort an
              // earlier block mid-import or race a restart from the last canonical block.
              try (var blocks = reader.read(archive, currentHead, genesis)) {
                blocks.forEachOrdered(importBlock);
              }
            });
  }

  @Override
  public void onImportComplete() {
    if (!alreadyComplete) {
      checkpoint.save(context.getBlockchain().getChainHeadHeader());
    }
  }

  @Override
  public void close() {
    reader.close();
  }
}
