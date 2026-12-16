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
package org.hyperledger.besu.ethereum.eth.sync.fullsync.era1prepipeline;

import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderFunctions;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.ArchiveClient;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPInput;
import org.hyperledger.besu.util.e2store.E2StoreReader;
import org.hyperledger.besu.util.era1.Era1BlockIndex;
import org.hyperledger.besu.util.era1.Era1ExecutionBlockBody;
import org.hyperledger.besu.util.era1.Era1ExecutionBlockHeader;
import org.hyperledger.besu.util.era1.Era1ExecutionBlockReceipts;
import org.hyperledger.besu.util.era1.Era1Reader;
import org.hyperledger.besu.util.era1.Era1ReaderListener;
import org.hyperledger.besu.util.io.InputStreamFactory;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Era1FileReader implements Function<URI, CompletableFuture<List<Block>>> {
  private static final Logger LOG = LoggerFactory.getLogger(Era1FileReader.class);

  private final BlockHeaderFunctions blockHeaderFunctions;
  private final EthScheduler ethScheduler;

  public Era1FileReader(
      final BlockHeaderFunctions blockHeaderFunctions, final EthScheduler ethScheduler) {
    this.blockHeaderFunctions = blockHeaderFunctions;
    this.ethScheduler = ethScheduler;
  }

  @Override
  public CompletableFuture<List<Block>> apply(final URI pathUri) {
    return ethScheduler.scheduleServiceTask(
        () -> {
          LOG.info("Reading ERA1 archive for import");
          try {
            return CompletableFuture.completedFuture(
                ArchiveClient.read(pathUri, "ERA1 archive", (input, size) -> readBlocks(input)));
          } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
          }
        });
  }

  private List<Block> readBlocks(final InputStream input) throws IOException {
    final var reader = new Era1Reader(new SnappyFactory(), new InputStreamFactory());

    final List<Block> blocks = new ArrayList<>(E2StoreReader.MAX_BLOCKS);
    reader.read(
        input,
        new Era1ReaderListener() {
          private BlockHeader header;

          @Override
          public void handleExecutionBlockHeader(final Era1ExecutionBlockHeader entry) {
            header =
                BlockHeader.readFrom(
                    new BytesValueRLPInput(Bytes.wrap(entry.header()), false),
                    blockHeaderFunctions);
          }

          @Override
          public void handleExecutionBlockBody(final Era1ExecutionBlockBody entry) {
            final var body =
                BlockBody.readWrappedBodyFrom(
                    new BytesValueRLPInput(Bytes.wrap(entry.block()), false),
                    blockHeaderFunctions,
                    true);
            blocks.add(new Block(header, body));
          }

          @Override
          public void handleExecutionBlockReceipts(final Era1ExecutionBlockReceipts receipts) {
            // Full sync computes receipts during block execution.
          }

          @Override
          public void handleBlockIndex(final Era1BlockIndex index) {
            // The reader validates the index during the sequential scan.
          }
        });
    return blocks;
  }
}
