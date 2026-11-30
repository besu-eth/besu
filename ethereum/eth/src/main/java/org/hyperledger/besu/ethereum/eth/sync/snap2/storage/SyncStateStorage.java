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
package org.hyperledger.besu.ethereum.eth.sync.snap2.storage;

import org.hyperledger.besu.ethereum.core.BlockHeader;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Storage used by the sync: a flat view of the state (accounts and slots keyed by hash), the
 * bytecode store and the trie node store of the target world state format.
 */
public interface SyncStateStorage {

  /** Returns the full RLP of an account. */
  Optional<Bytes> getAccount(Bytes32 accountHash);

  /** Returns whether a bytecode is already stored. */
  boolean hasCode(Bytes32 codeHash);

  /** Starts a batch of flat writes. */
  Batch batch();

  /** Fills a batch and commits it, or aborts it if that fails. */
  default void write(final Consumer<Batch> writes) {
    final Batch batch = batch();
    try {
      writes.accept(batch);
      batch.commit();
    } catch (final RuntimeException e) {
      batch.abort();
      throw e;
    }
  }

  /**
   * Visits accounts with hash in {@code [from, to]} in key order, each followed by its slots in key
   * order. Slots of a missing account are visited too, after the previous account.
   */
  void scan(Bytes32 from, Bytes32 to, ScanVisitor visitor);

  /**
   * Returns whether the storage trie of an account with this root is completely written, by its
   * root node: true only for a root the account still has, a failed update may leave the old one.
   */
  boolean hasStorageTrie(Bytes32 accountHash, Bytes32 storageRoot);

  /**
   * Visits the slots of an account with hash in {@code [from, to]} in key order; a value may come
   * without its leading zeros.
   */
  void scanStorage(
      Bytes32 accountHash, Bytes32 from, Bytes32 to, BiConsumer<Bytes32, Bytes> visitor);

  /** Returns a node of the account trie, by its location and hash. */
  Optional<Bytes> accountTrieNode(Bytes location, Bytes32 hash);

  /** Returns a node of the storage trie of an account, by its location and hash. */
  Optional<Bytes> storageTrieNode(Bytes32 accountHash, Bytes location, Bytes32 hash);

  /** Removes every slot of an account, committing in bounded batches. */
  void deleteStorage(Bytes32 accountHash);

  /** Creates a writer of trie nodes, not shared between threads. */
  TrieWriter trieWriter();

  /**
   * Creates the trie node writer of one partition of the final build, whose accounts come in key
   * order, so that it can write sorted files; not shared between threads.
   */
  default TrieWriter partitionTrieWriter() {
    return trieWriter();
  }

  /**
   * Gets the storage ready for the reads of the final build, once the state is downloaded.
   *
   * @return completes once it is ready; cancelling it only stops the wait
   */
  default CompletableFuture<Void> prepareTrieBuild() {
    return CompletableFuture.completedFuture(null);
  }

  /** Records the world state root and the block it belongs to, once every node is written. */
  void saveWorldState(BlockHeader header, Bytes rootNode);

  /** Wipes the state before a new sync. */
  void prepareForSync();

  /** Releases what the sync no longer needs once the world state is complete. */
  void completeSync();

  /**
   * Ends what {@link #prepareForSync} started once the sync stopped or failed, so that a later sync
   * on the same database can start again. What was written stays.
   */
  default void abandonSync() {}

  /**
   * Returns the writer of the downloaded accounts and slots as sorted files, when the storage takes
   * them in that way. Without it they are written with {@link #batch()}.
   */
  default Optional<SortedWrites> sortedWrites() {
    return Optional.empty();
  }

  /**
   * Writes the downloaded accounts and slots as sorted runs that the storage takes in as files.
   * What is handed over is only readable after {@link #flush()}, which has to come before anything
   * reads or overwrites it.
   */
  interface SortedWrites {
    /**
     * Starts a download of the given account ranges.
     *
     * @param rangeLimits the last key of every account range, in key order
     * @param storagePending whether the storage of an account is still to be downloaded. It has to
     *     hold before the account is handed over to {@link #accounts}, or the account counts as
     *     having nothing left to download
     */
    void start(List<Bytes32> rangeLimits, Predicate<Bytes32> storagePending);

    /**
     * Accounts of a range, in key order and after those handed over for the range before.
     *
     * @param rangeLimit the last key of the range
     * @param hashes the account hashes
     * @param accounts the full RLP of the accounts
     * @param withStorage the hashes of those accounts whose storage is to be downloaded, in order
     * @param rangeDone whether the range is complete
     */
    void accounts(
        Bytes32 rangeLimit,
        List<Bytes32> hashes,
        List<Bytes> accounts,
        List<Bytes32> withStorage,
        boolean rangeDone);

    /**
     * Slots of an account in key order, after those handed over for the same stream.
     *
     * @param accountHash the account
     * @param stream the requests the slots come from, which follow each other
     * @param slotHashes the slot hashes
     * @param values the slot values on 32 bytes
     */
    void storage(
        Bytes32 accountHash, Object stream, List<Bytes32> slotHashes, List<Bytes32> values);

    /** The storage of the account is downloaded. */
    void storageComplete(Bytes32 accountHash);

    /** The slots of the account are about to be removed: what is not stored yet is dropped. */
    void storageRemoved(Bytes32 accountHash);

    /** Stores what was handed over and returns once it is readable. */
    void flush();

    /** Drops what is not stored yet, and returns once no file is being stored. */
    void close();
  }

  /** Batch of flat writes. */
  interface Batch {
    void putAccount(Bytes32 accountHash, Bytes account);

    void removeAccount(Bytes32 accountHash);

    /** Stores a non-zero slot value, given on 32 bytes. */
    void putStorage(Bytes32 accountHash, Bytes32 slotHash, Bytes32 value);

    void removeStorage(Bytes32 accountHash, Bytes32 slotHash);

    void putCode(Bytes32 codeHash, Bytes code);

    /** Writes the batch, or drops its accounts and slots if that fails: its code may stay. */
    void commit();

    /** Drops the writes, or does nothing once {@link #commit()} has started or after an abort. */
    void abort();
  }

  /** Visitor of the flat state. */
  interface ScanVisitor {
    /** Visits an account and returns whether its slots are to be visited too. */
    boolean onAccount(Bytes32 accountHash, Bytes account);

    /** Visits a slot, whose value may come without its leading zeros. */
    void onSlot(Bytes32 accountHash, Bytes32 slotHash, Bytes value);
  }

  /** Writer of trie nodes, committing in bounded batches. */
  interface TrieWriter {
    void accountNode(Bytes location, Bytes32 hash, Bytes rlp);

    void storageNode(Bytes32 accountHash, Bytes location, Bytes32 hash, Bytes rlp);

    /** Writes the nodes put since the last commit, or drops them if that fails. */
    void commit();

    /** Drops the nodes put since the last {@link #commit()}, even a failed one. */
    void abort();
  }
}
