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
package org.hyperledger.besu.evm.frame;

import org.hyperledger.besu.collections.undo.UndoMap;
import org.hyperledger.besu.collections.undo.UndoScalar;
import org.hyperledger.besu.collections.undo.UndoSet;
import org.hyperledger.besu.collections.undo.UndoTable;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.internal.AddressStorageSlotKey;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import com.google.common.collect.TreeBasedTable;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Transaction-lifetime values shared across all message frames of a transaction.
 *
 * <p>Holds the immutable per-transaction inputs (originator, gas price, block values, …) and the
 * mutable counters whose state must persist across frame boundaries: the {@link UndoScalar} /
 * {@link UndoSet} / {@link UndoTable} fields are rolled back on revert via {@link #undoChanges}.
 */
public class TxValues {

  private final BlockHashLookup blockHashLookup;
  private final int maxStackSize;
  private final UndoSet<Address> warmedUpAddresses;
  private final UndoTable<Address, Bytes32, Boolean> warmedUpStorage;
  // Mutable only for EIP-8141 frame transactions, where each frame rebinds ORIGIN to its caller.
  private Address originator;
  private final Wei gasPrice;
  private final Wei blobGasPrice;
  private final BlockValues blockValues;
  private final Deque<MessageFrame> messageFrameStack;
  private final Address miningBeneficiary;
  private final Optional<List<VersionedHash>> versionedHashes;
  private final UndoMap<AddressStorageSlotKey, Bytes32> transientStorage;
  private final UndoSet<Address> creates;
  private final UndoSet<Address> selfDestructs;
  private final UndoSet<Address> adoptedCode;
  private final UndoMap<Address, Code> pendingCode;
  private final UndoScalar<Long> gasRefunds;
  private final UndoScalar<Long> stateGasUsed;
  private final UndoScalar<Long> stateGasReservoir;
  // Present only while processing an EIP-8141 frame transaction.
  private Optional<FrameTransactionContext> frameTransactionContext = Optional.empty();

  TxValues(
      final BlockHashLookup blockHashLookup,
      final int maxStackSize,
      final UndoSet<Address> warmedUpAddresses,
      final UndoTable<Address, Bytes32, Boolean> warmedUpStorage,
      final Address originator,
      final Wei gasPrice,
      final Wei blobGasPrice,
      final BlockValues blockValues,
      final Deque<MessageFrame> messageFrameStack,
      final Address miningBeneficiary,
      final Optional<List<VersionedHash>> versionedHashes,
      final UndoMap<AddressStorageSlotKey, Bytes32> transientStorage,
      final UndoSet<Address> creates,
      final UndoSet<Address> selfDestructs,
      final UndoSet<Address> adoptedCode,
      final UndoMap<Address, Code> pendingCode,
      final UndoScalar<Long> gasRefunds,
      final UndoScalar<Long> stateGasUsed,
      final UndoScalar<Long> stateGasReservoir) {
    this.blockHashLookup = blockHashLookup;
    this.maxStackSize = maxStackSize;
    this.warmedUpAddresses = warmedUpAddresses;
    this.warmedUpStorage = warmedUpStorage;
    this.originator = originator;
    this.gasPrice = gasPrice;
    this.blobGasPrice = blobGasPrice;
    this.blockValues = blockValues;
    this.messageFrameStack = messageFrameStack;
    this.miningBeneficiary = miningBeneficiary;
    this.versionedHashes = versionedHashes;
    this.transientStorage = transientStorage;
    this.creates = creates;
    this.selfDestructs = selfDestructs;
    this.adoptedCode = adoptedCode;
    this.pendingCode = pendingCode;
    this.gasRefunds = gasRefunds;
    this.stateGasUsed = stateGasUsed;
    this.stateGasReservoir = stateGasReservoir;
  }

  /**
   * Creates a new TxValues for the initial (depth-0) frame of a transaction. The EIP-8037 state-gas
   * reservoir it starts with is passed in via {@code initialStateGasReservoir} so the frame is
   * constructed with its final value and no post-hoc setter is required.
   *
   * @param blockHashLookup block hash lookup function
   * @param maxStackSize maximum stack size
   * @param warmedUpAddresses pre-warmed addresses
   * @param originator the transaction originator
   * @param gasPrice the gas price
   * @param blobGasPrice the blob gas price
   * @param blockValues the block values
   * @param miningBeneficiary the mining beneficiary
   * @param versionedHashes optional versioned hashes
   * @param initialStateGasReservoir state-gas reservoir balance at frame entry
   * @return a new TxValues instance
   */
  public static TxValues forTransaction(
      final BlockHashLookup blockHashLookup,
      final int maxStackSize,
      final UndoSet<Address> warmedUpAddresses,
      final Address originator,
      final Wei gasPrice,
      final Wei blobGasPrice,
      final BlockValues blockValues,
      final Address miningBeneficiary,
      final Optional<List<VersionedHash>> versionedHashes,
      final long initialStateGasReservoir) {
    return new TxValues(
        blockHashLookup,
        maxStackSize,
        warmedUpAddresses,
        UndoTable.of(TreeBasedTable.create()),
        originator,
        gasPrice,
        blobGasPrice,
        blockValues,
        new ArrayDeque<>(),
        miningBeneficiary,
        versionedHashes,
        new UndoMap<>(new HashMap<>()),
        UndoSet.of(new HashSet<>()),
        UndoSet.of(new HashSet<>()),
        UndoSet.of(new HashSet<>()),
        new UndoMap<>(new HashMap<>()),
        new UndoScalar<>(0L),
        new UndoScalar<>(0L),
        new UndoScalar<>(initialStateGasReservoir));
  }

  /**
   * For all data stored in this object, undo the changes since the mark.
   *
   * @param mark the mark to which it should be rolled back to
   */
  public void undoChanges(final long mark) {
    warmedUpAddresses.undo(mark);
    warmedUpStorage.undo(mark);
    transientStorage.undo(mark);
    creates.undo(mark);
    selfDestructs.undo(mark);
    adoptedCode.undo(mark);
    pendingCode.undo(mark);
    gasRefunds.undo(mark);
    stateGasUsed.undo(mark);
    stateGasReservoir.undo(mark);
    frameTransactionContext.ifPresent(context -> context.undoChanges(mark));
  }

  /**
   * The EIP-8141 frame transaction context, present only while processing a frame transaction.
   *
   * @return the frame transaction context
   */
  public Optional<FrameTransactionContext> frameTransactionContext() {
    return frameTransactionContext;
  }

  /**
   * Attaches the EIP-8141 frame transaction context. Set once by the frame transaction processor
   * before the first frame executes.
   *
   * @param context the frame transaction context
   */
  public void setFrameTransactionContext(final FrameTransactionContext context) {
    this.frameTransactionContext = Optional.of(context);
  }

  /**
   * Rebinds the transaction originator. Used only by the EIP-8141 frame transaction processor,
   * which sets ORIGIN to each frame's caller between frames.
   *
   * @param originator the new originator
   */
  public void setOriginator(final Address originator) {
    this.originator = originator;
  }

  /**
   * Returns the block hash lookup function.
   *
   * @return the block hash lookup function
   */
  public BlockHashLookup blockHashLookup() {
    return blockHashLookup;
  }

  /**
   * Returns the maximum stack size.
   *
   * @return the maximum stack size
   */
  public int maxStackSize() {
    return maxStackSize;
  }

  /**
   * Returns the set of warmed-up addresses.
   *
   * @return the warmed-up addresses
   */
  public UndoSet<Address> warmedUpAddresses() {
    return warmedUpAddresses;
  }

  /**
   * Returns the warmed-up storage slots.
   *
   * @return the warmed-up storage slots
   */
  public UndoTable<Address, Bytes32, Boolean> warmedUpStorage() {
    return warmedUpStorage;
  }

  /**
   * Returns the transaction originator.
   *
   * @return the transaction originator
   */
  public Address originator() {
    return originator;
  }

  /**
   * Returns the transaction gas price.
   *
   * @return the transaction gas price
   */
  public Wei gasPrice() {
    return gasPrice;
  }

  /**
   * Returns the transaction blob gas price.
   *
   * @return the transaction blob gas price
   */
  public Wei blobGasPrice() {
    return blobGasPrice;
  }

  /**
   * Returns the block values.
   *
   * @return the block values
   */
  public BlockValues blockValues() {
    return blockValues;
  }

  /**
   * Returns the message frame stack for the transaction.
   *
   * @return the message frame stack
   */
  public Deque<MessageFrame> messageFrameStack() {
    return messageFrameStack;
  }

  /**
   * Returns the mining beneficiary address.
   *
   * @return the mining beneficiary
   */
  public Address miningBeneficiary() {
    return miningBeneficiary;
  }

  /**
   * Returns the optional versioned hashes.
   *
   * @return the versioned hashes
   */
  public Optional<List<VersionedHash>> versionedHashes() {
    return versionedHashes;
  }

  /**
   * Returns the transient storage.
   *
   * @return the transient storage
   */
  public UndoMap<AddressStorageSlotKey, Bytes32> transientStorage() {
    return transientStorage;
  }

  /**
   * Returns the set of addresses created in this transaction.
   *
   * @return the creates set
   */
  public UndoSet<Address> creates() {
    return creates;
  }

  /**
   * Returns the set of addresses self-destructed in this transaction.
   *
   * @return the self-destructs set
   */
  public UndoSet<Address> selfDestructs() {
    return selfDestructs;
  }

  /**
   * Returns the set of addresses whose code was last written in this transaction from code adopted
   * through EIP-8298 SETCODEFROM, which the block access list records as a code hash instead of
   * bytecode.
   *
   * @return the adopted-code set
   */
  public UndoSet<Address> adoptedCode() {
    return adoptedCode;
  }

  /**
   * Returns the code each account adopted through EIP-8298 SETCODEFROM and has not yet been
   * written, keyed by the adopting account.
   *
   * @return the pending code
   */
  public UndoMap<Address, Code> pendingCode() {
    return pendingCode;
  }

  /**
   * Writes the code pending for every account and clears it, as EIP-8298 does when a top-level
   * frame ends successfully. An account that already holds its pending code is not written.
   *
   * @param updater the updater that the top-level frame's changes were committed to
   */
  public void writePendingCode(final WorldUpdater updater) {
    if (pendingCode.isEmpty()) {
      return;
    }
    pendingCode.forEach((address, code) -> writeCode(updater, address, code));
    pendingCode.clear();
  }

  /**
   * Writes the code pending for one account and clears it, as EIP-8298 does when the creation of
   * that account completes.
   *
   * @param updater the updater of the creation frame
   * @param address the created account, which must have pending code
   */
  public void writePendingCode(final WorldUpdater updater, final Address address) {
    writeCode(updater, address, pendingCode.remove(address));
  }

  private void writeCode(final WorldUpdater updater, final Address address, final Code code) {
    final MutableAccount account = updater.getOrCreate(address);
    if (!account.getCodeHash().equals(code.getCodeHash())) {
      account.setCode(code.getBytes());
      adoptedCode.add(address);
    }
  }

  /**
   * Returns the accumulated execution-gas refund counter.
   *
   * @return the gas refunds
   */
  public UndoScalar<Long> gasRefunds() {
    return gasRefunds;
  }

  /**
   * Returns the cumulative state gas used (EIP-8037).
   *
   * @return the state gas used counter
   */
  public UndoScalar<Long> stateGasUsed() {
    return stateGasUsed;
  }

  /**
   * Returns the state-gas reservoir balance (EIP-8037).
   *
   * @return the state gas reservoir
   */
  public UndoScalar<Long> stateGasReservoir() {
    return stateGasReservoir;
  }
}
