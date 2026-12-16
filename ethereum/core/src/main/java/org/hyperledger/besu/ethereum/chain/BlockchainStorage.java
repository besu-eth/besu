/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.ethereum.chain;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.SyncBlockAccessList;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

public interface BlockchainStorage {

  Optional<Hash> getChainHead();

  Collection<Hash> getForkHeads();

  Optional<Hash> getFinalized();

  Optional<Hash> getSafeBlock();

  Optional<BlockHeader> getBlockHeader(Hash blockHash);

  Optional<BlockBody> getBlockBody(Hash blockHash);

  Optional<Bytes> getBlockBodyRlp(Hash blockHash);

  Optional<BlockAccessList> getBlockAccessList(Hash blockHash);

  Optional<Bytes> getBlockAccessListRlp(Hash blockHash);

  /**
   * Decodes a block access list in the format {@link Updater#putBlockAccessList} stores it.
   *
   * @param rlp The stored RLP.
   * @return The decoded block access list.
   */
  BlockAccessList decodeBlockAccessList(Bytes rlp);

  Optional<List<TransactionReceipt>> getTransactionReceipts(Hash blockHash);

  Optional<Hash> getBlockHash(long blockNumber);

  Optional<Difficulty> getTotalDifficulty(Hash blockHash);

  Optional<TransactionLocation> getTransactionLocation(Hash transactionHash);

  Optional<Hash> getTransactionHashBySenderAndNonce(Address sender, long nonce);

  Optional<InclusionListStatus> getInclusionListStatus(Hash blockHash);

  /**
   * Returns the block from which a sync stored every body and receipts up to the chain head, or
   * empty when no sync recorded one.
   */
  Optional<Long> getBodiesFrom();

  /** Returns the floor of the last sync, or empty when no sync recorded one. */
  Optional<Long> getSyncFloor();

  Updater updater();

  /** Returns an updater committed as one write batch, for writes that never conflict. */
  default Updater batchUpdater() {
    return updater();
  }

  /**
   * Returns an updater committed as one write batch whose block data skips the write-ahead log: a
   * crash, or closing the storage, loses it until {@link #flush()} returns. For blocks that can be
   * downloaded again.
   */
  default Updater unloggedBatchUpdater() {
    return batchUpdater();
  }

  /** Writes the block data held in memory to disk, and returns once it is there. */
  default void flush() {}

  /**
   * Returns whether the storage is behind with putting the block data on disk. Storing more while
   * it is can make the storage stop every write, the import of a block included.
   */
  default boolean isBehindOnWrites() {
    return false;
  }

  interface Updater {

    void putBlockHeader(Hash blockHash, BlockHeader blockHeader);

    void putBlockBody(Hash blockHash, BlockBody blockBody);

    void putSyncBlockBody(Hash blockHash, SyncBlockBody blockBody);

    /**
     * Puts the supplied block access list in the database against the supplied block hash.
     *
     * @param blockHash The block hash to store the block access list against
     * @param blockAccessList The block access list to be stored
     * @return The RLP that was stored
     */
    Bytes putBlockAccessList(Hash blockHash, BlockAccessList blockAccessList);

    void putSyncBlockAccessList(Hash blockHash, SyncBlockAccessList syncBlockAccessList);

    void putTransactionLocation(Hash transactionHash, TransactionLocation transactionLocation);

    /**
     * Puts the supplied TransactionReceipts in the database against the supplied block Hash
     *
     * @param blockHash The block hash to store the receipts against
     * @param transactionReceipts The receipts to be stored
     */
    void putTransactionReceipts(Hash blockHash, List<TransactionReceipt> transactionReceipts);

    /**
     * Puts the supplied SyncTransactionReceipts' rawRlp in the database against the supplied block
     * Hash. This is done for performance reasons during sync.
     *
     * @param blockHash The block hash to store the receipts against
     * @param transactionReceipts The receipts to be stored
     */
    void putSyncTransactionReceipts(
        Hash blockHash, List<SyncTransactionReceipt> transactionReceipts);

    void putBlockHash(long blockNumber, Hash blockHash);

    void putTotalDifficulty(Hash blockHash, Difficulty totalDifficulty);

    void setChainHead(Hash blockHash);

    void setForkHeads(Collection<Hash> forkHeadHashes);

    void setFinalized(Hash blockHash);

    void setSafeBlock(Hash blockHash);

    /** Records that every block from this one up to the chain head has its body and receipts. */
    void setBodiesFrom(long blockNumber);

    /** Records the floor of a sync. */
    void setSyncFloor(long blockNumber);

    void removeBlockHash(long blockNumber);

    void removeBlockHeader(final Hash blockHash);

    void removeBlockBody(final Hash blockHash);

    void removeBlockAccessList(final Hash blockHash);

    void removeTransactionReceipts(final Hash blockHash);

    void removeTransactionLocation(Hash transactionHash);

    void putTransactionHashBySenderAndNonce(Address sender, long nonce, Hash transactionHash);

    void removeTransactionHashBySenderAndNonce(Address sender, long nonce);

    void removeTotalDifficulty(final Hash blockHash);

    void removeInclusionListStatus(Hash blockHash);

    void putInclusionListStatus(Hash blockHash, InclusionListStatus inclusionListStatus);

    void commit();

    void rollback();
  }
}
