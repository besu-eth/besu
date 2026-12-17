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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.storage.StorageProvider;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageTransaction;

import org.junit.jupiter.api.Test;

class BackwardSyncTest {

  private final StorageProvider storageProvider = new InMemoryKeyValueStorageProvider();

  @Test
  void clearsTheBlocksAndTheChainAPreviousSyncLeftOnDisk() {
    final KeyValueStorage blocks = storage(KeyValueSegmentIdentifier.BACKWARD_SYNC_BLOCKS);
    final KeyValueStorage chain = storage(KeyValueSegmentIdentifier.BACKWARD_SYNC_CHAIN);
    put(blocks);
    put(chain);

    new BackwardSync(
        mock(ProtocolContext.class),
        mock(ProtocolSchedule.class),
        SynchronizerConfiguration.builder().build(),
        new NoOpMetricsSystem(),
        mock(EthContext.class),
        storageProvider);

    assertThat(blocks.streamKeys()).isEmpty();
    assertThat(chain.streamKeys()).isEmpty();
  }

  private KeyValueStorage storage(final KeyValueSegmentIdentifier segment) {
    return storageProvider.getStorageBySegmentIdentifier(segment);
  }

  private static void put(final KeyValueStorage storage) {
    final KeyValueStorageTransaction transaction = storage.startTransaction();
    transaction.put(new byte[] {1}, new byte[] {2});
    transaction.commit();
  }
}
