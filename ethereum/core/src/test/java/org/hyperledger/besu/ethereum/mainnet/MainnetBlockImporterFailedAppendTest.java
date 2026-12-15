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
package org.hyperledger.besu.ethereum.mainnet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.BlockValidator;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.BlockchainStorage;
import org.hyperledger.besu.ethereum.chain.DefaultBlockchain;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator.BlockOptions;
import org.hyperledger.besu.ethereum.mainnet.BlockImportResult.BlockImportStatus;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueStoragePrefixedKeyBlockchainStorage;
import org.hyperledger.besu.ethereum.storage.keyvalue.VariablesKeyValueStorage;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.services.kvstore.InMemoryKeyValueStorage;

import java.util.Optional;

import org.junit.jupiter.api.Test;

/** Imports through a real blockchain, with its block caches, whose storage fails a commit. */
class MainnetBlockImporterFailedAppendTest {

  private final BlockDataGenerator gen = new BlockDataGenerator();

  @Test
  void importsABlockAgainAfterItsAppendFailedAndThenItsChild() {
    final Block genesisBlock = gen.genesisBlock();
    final BlockchainStorage storage =
        spy(
            new KeyValueStoragePrefixedKeyBlockchainStorage(
                new InMemoryKeyValueStorage(),
                new VariablesKeyValueStorage(new InMemoryKeyValueStorage()),
                new MainnetBlockHeaderFunctions(),
                false));
    final MutableBlockchain blockchain =
        DefaultBlockchain.createMutable(
            genesisBlock,
            storage,
            new NoOpMetricsSystem(),
            0,
            null,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE,
            DefaultBlockchain.DEFAULT_BLOCKS_TO_CACHE);
    final ProtocolContext context = mock(ProtocolContext.class);
    when(context.getBlockchain()).thenReturn(blockchain);
    when(context.getWorldStateArchive()).thenReturn(mock(WorldStateArchive.class));
    final MainnetBlockImporter importer = new MainnetBlockImporter(validatorAcceptingAnyBlock());
    final Block block = blockAbove(genesisBlock);
    final Block child = blockAbove(block);

    final BlockchainStorage.Updater failing = spy(storage.updater());
    doThrow(new StorageException("not committed")).when(failing).commit();
    doReturn(failing).doCallRealMethod().when(storage).updater();
    assertThatThrownBy(() -> importBlock(importer, context, block))
        .isInstanceOf(StorageException.class)
        .hasMessage("not committed");

    // not reported as already imported, so that the import of the block is retried
    assertThat(importBlock(importer, context, block)).isEqualTo(BlockImportStatus.IMPORTED);
    assertThat(importBlock(importer, context, child)).isEqualTo(BlockImportStatus.IMPORTED);
    assertThat(blockchain.getChainHeadHash()).isEqualTo(child.getHash());
    assertThat(importBlock(importer, context, block)).isEqualTo(BlockImportStatus.ALREADY_IMPORTED);
  }

  private Block blockAbove(final Block parent) {
    return gen.block(
        new BlockOptions()
            .setBlockNumber(parent.getHeader().getNumber() + 1)
            .setParentHash(parent.getHash()));
  }

  private static BlockImportStatus importBlock(
      final MainnetBlockImporter importer, final ProtocolContext context, final Block block) {
    return importer
        .importBlock(context, block, HeaderValidationMode.FULL, HeaderValidationMode.FULL)
        .getStatus();
  }

  // the block is valid and its execution gives the receipts that match its transactions
  private BlockValidator validatorAcceptingAnyBlock() {
    final BlockValidator validator = mock(BlockValidator.class);
    when(validator.validateAndProcessBlock(any(), any(), any(), any(), any(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              final Block block = invocation.getArgument(1);
              return new BlockProcessingResult(
                  Optional.of(new BlockProcessingOutputs(null, gen.receipts(block))));
            });
    return validator;
  }
}
