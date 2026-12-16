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
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.FullImportBlockStep;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.SyncTerminationCondition;
import org.hyperledger.besu.ethereum.eth.sync.tasks.exceptions.InvalidBlockException;
import org.hyperledger.besu.ethereum.mainnet.BlockImportResult.BlockImportStatus;
import org.hyperledger.besu.ethereum.mainnet.HeaderValidationMode;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;

import java.util.function.Consumer;

/** Imports finalized history in order, including the part beyond terminal difficulty. */
final class EreImportBlockStep implements Consumer<Block> {
  private final ProtocolSchedule schedule;
  private final ProtocolContext context;
  private final FullImportBlockStep importer;
  private final SyncTerminationCondition mergeTransitionReached;

  EreImportBlockStep(
      final ProtocolSchedule schedule,
      final ProtocolContext context,
      final EthContext ethContext,
      final SyncTerminationCondition mergeTransitionReached) {
    this.schedule = schedule;
    this.context = context;
    this.mergeTransitionReached = mergeTransitionReached;
    // Archive import continues across the Merge.
    importer =
        new FullImportBlockStep(
            schedule,
            context,
            ethContext,
            SyncTerminationCondition.never(),
            HeaderValidationMode.FULL);
  }

  @Override
  public void accept(final Block block) {
    final var header = block.getHeader();
    final var blockchain = context.getBlockchain();
    final var head = blockchain.getChainHeadHeader();
    final boolean postMerge = schedule.getByBlockHeader(header).isPoS();
    if (header.getNumber() != head.getNumber() + 1
        || !header.getParentHash().equals(head.getHash())
        || postMerge != header.getDifficulty().isZero()
        || (!postMerge && mergeTransitionReached.shouldStopDownload())) {
      throw InvalidBlockException.fromInvalidBlock(header);
    }

    if (importer.importBlock(block) == BlockImportStatus.ALREADY_IMPORTED) {
      // The importer skips known payloads. Only advance over the same, previously executed body.
      if (blockchain.getBlockBody(header.getHash()).filter(block.getBody()::equals).isEmpty()
          || context
              .getWorldStateArchive()
              .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(header))
              .isEmpty()
          || !blockchain.forwardToBlock(header)) {
        throw InvalidBlockException.fromInvalidBlock(header);
      }
    }
    if (!blockchain.getChainHeadHeader().getHash().equals(header.getHash())) {
      throw new IllegalStateException(
          "Canonical head changed during Ere import at block " + header.getNumber());
    }
  }
}
