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
package org.hyperledger.besu.ethereum.eth.sync.backwardsync;

import static org.hyperledger.besu.util.log.LogUtil.throttledLog;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Last stage of the headers pipeline: stores each batch, highest header first, once checked to be
 * the parent chain of the headers already stored. A batch that is not is downloaded again by hash.
 * It also finds the finalized block the consensus client sent, which makes every header below it
 * finalized too.
 */
class StoreHeadersStep implements Consumer<List<BlockHeader>> {

  /** Downloads up to {@code count} headers from the one with {@code hash} down, highest first. */
  interface HeadersByHash {
    List<BlockHeader> download(Hash hash, int count);
  }

  private static final Logger LOG = LoggerFactory.getLogger(StoreHeadersStep.class);
  private static final int LOG_INTERVAL_SECONDS = 10;

  private final HeaderStore headerStore;
  private final Supplier<Hash> finalizedBlockHash;
  private final HeadersByHash headersByHash;
  private final long targetNumber;
  private final AtomicBoolean shouldLog = new AtomicBoolean(true);
  private BlockHeader lowest;
  private long finalizedNumber;

  /**
   * @param target the header of the head to sync to, already stored
   */
  StoreHeadersStep(
      final HeaderStore headerStore,
      final BlockHeader target,
      final Supplier<Hash> finalizedBlockHash,
      final HeadersByHash headersByHash) {
    this.headerStore = headerStore;
    this.finalizedBlockHash = finalizedBlockHash;
    this.headersByHash = headersByHash;
    this.targetNumber = target.getNumber();
    this.lowest = target;
    this.finalizedNumber =
        target.getHash().equals(finalizedBlockHash.get()) ? target.getNumber() : -1;
  }

  @Override
  public void accept(final List<BlockHeader> batch) {
    if (isParentChain(batch)) {
      store(batch);
    } else {
      // a peer on another chain answers a request by number with its own headers, not one by hash
      LOG.debug(
          "Headers down to #{} are not the parents of {}, downloading them by hash",
          batch.getLast().getNumber(),
          lowest.toLogString());
      downloadByHashDownTo(batch.getLast().getNumber());
    }
    logProgress();
  }

  /** The lowest stored header, the next batch to store being its parent chain. */
  BlockHeader lowest() {
    return lowest;
  }

  /** The number of the finalized block among the stored headers, -1 if it is not one of them. */
  long finalizedNumber() {
    return finalizedNumber;
  }

  private void downloadByHashDownTo(final long bottom) {
    while (lowest.getNumber() > bottom) {
      final List<BlockHeader> parents =
          headersByHash.download(
              lowest.getParentHash(), Math.toIntExact(lowest.getNumber() - bottom));
      if (parents.isEmpty() || !isParentChain(parents)) {
        throw new IllegalStateException("Cannot download the parents of " + lowest.toLogString());
      }
      store(parents);
    }
  }

  private boolean isParentChain(final List<BlockHeader> headers) {
    BlockHeader child = lowest;
    for (final BlockHeader header : headers) {
      if (!header.getHash().equals(child.getParentHash())) {
        return false;
      }
      child = header;
    }
    return true;
  }

  private void store(final List<BlockHeader> headers) {
    final Hash finalized = finalizedBlockHash.get();
    for (final BlockHeader header : headers) {
      if (header.getHash().equals(finalized)) {
        finalizedNumber = header.getNumber();
      }
    }
    headerStore.putAll(headers);
    lowest = headers.getLast();
  }

  private void logProgress() {
    throttledLog(
        () ->
            LOG.info(
                String.format(
                    "Backward sync downloaded %,d headers, down to #%,d",
                    targetNumber - lowest.getNumber() + 1, lowest.getNumber())),
        shouldLog,
        LOG_INTERVAL_SECONDS);
  }
}
