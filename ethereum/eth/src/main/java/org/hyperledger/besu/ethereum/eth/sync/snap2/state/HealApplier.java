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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStateStorage;

import java.util.Map;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes32;

/**
 * Writes what a heal found to the flat state and the trie node store. A failure leaves it partly
 * written: the download must then stop rather than write it again.
 */
final class HealApplier {

  private HealApplier() {}

  static void apply(final HealedState healed, final SyncStateStorage storage) {
    // first, as the slots written next belong to storages that stay
    healed.droppedStorages.forEach(storage::deleteStorage);
    final Writes writes = new Writes(storage);
    try {
      healed.accounts.forEach((account, value) -> writes.batch().putAccount(account, value));
      healed.removedAccounts.forEach(account -> writes.batch().removeAccount(account));
      for (final Map.Entry<Bytes32, TreeMap<Bytes32, Bytes32>> storageSlots :
          healed.slots.entrySet()) {
        final Bytes32 account = storageSlots.getKey();
        if (healed.droppedStorages.contains(account)) {
          continue;
        }
        storageSlots
            .getValue()
            .forEach(
                (slot, value) -> {
                  if (value == null || value.isZero()) {
                    writes.batch().removeStorage(account, slot);
                  } else {
                    writes.batch().putStorage(account, slot, value);
                  }
                });
      }
      writes.commit();
    } catch (final RuntimeException e) {
      writes.abort();
      throw e;
    }
    final SyncStateStorage.TrieWriter nodes = storage.trieWriter();
    try {
      for (final HealedState.Node node : healed.nodes) {
        write(nodes, node);
      }
      // last, as a stored root node tells that the trie of a storage is complete
      for (final HealedState.Node node : healed.storageRoots) {
        write(nodes, node);
      }
      nodes.commit();
    } catch (final RuntimeException e) {
      nodes.abort();
      throw e;
    }
  }

  private static void write(final SyncStateStorage.TrieWriter nodes, final HealedState.Node node) {
    if (node.account() == null) {
      nodes.accountNode(node.location(), node.hash(), node.rlp());
    } else {
      nodes.storageNode(node.account(), node.location(), node.hash(), node.rlp());
    }
  }

  // a batch committed every StateDiffApplier.WRITES_PER_COMMIT writes
  private static final class Writes {
    private final SyncStateStorage storage;
    private SyncStateStorage.Batch batch;
    private int count;

    private Writes(final SyncStateStorage storage) {
      this.storage = storage;
      this.batch = storage.batch();
    }

    private SyncStateStorage.Batch batch() {
      if (count == StateDiffApplier.WRITES_PER_COMMIT) {
        batch.commit();
        batch = storage.batch();
        count = 0;
      }
      count++;
      return batch;
    }

    private void commit() {
      batch.commit();
    }

    private void abort() {
      batch.abort();
    }
  }
}
