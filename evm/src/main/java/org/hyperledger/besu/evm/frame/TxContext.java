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
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.internal.AddressStorageSlotKey;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Transaction-lifetime values shared across all message frames of a transaction.
 *
 * <p>Holds the immutable per-transaction inputs (originator, gas price, block values, …) and the
 * mutable counters whose state must persist across frame boundaries: the Undo collections stored as
 * fields are rolled back on revert via {@link #undoChanges}.
 */
public class TxContext {

  private final BlockHashLookup blockHashLookup;
  private final int maxStackSize;
  private final UndoSet<Address> warmedUpAddresses;
  private final UndoSet<AddressStorageSlotKey> warmedUpStorage;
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
  private final UndoScalar<Long> gasRefunds;
  private final UndoScalar<Long> stateGasUsed;
  private final UndoScalar<Long> stateGasReservoir;
  private final OperationTracer operationTracer;
  private final boolean isTracingEnabled;
  private final boolean isExtendedTracingEnabled;
  private final boolean traceOperations;
  // Present only while processing an EIP-8141 frame transaction.
  private Optional<FrameTransactionContext> frameTransactionContext = Optional.empty();
  // EIP-7851: the delegate each account set through SETSELFDELEGATE, not yet written.
  private final UndoMap<Address, Address> pendingDelegations = new UndoMap<>(new HashMap<>());
  // EIP-8565: the vouch storage. Unlike transient storage, it lasts across the frames of an
  // EIP-8141 frame transaction.
  private final UndoMap<AddressStorageSlotKey, Bytes32> vouchStorage =
      new UndoMap<>(new HashMap<>());

  TxContext(
      final BlockHashLookup blockHashLookup,
      final int maxStackSize,
      final UndoSet<Address> warmedUpAddresses,
      final UndoSet<AddressStorageSlotKey> warmedUpStorage,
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
      final UndoScalar<Long> gasRefunds,
      final UndoScalar<Long> stateGasUsed,
      final UndoScalar<Long> stateGasReservoir,
      final OperationTracer operationTracer) {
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
    this.gasRefunds = gasRefunds;
    this.stateGasUsed = stateGasUsed;
    this.stateGasReservoir = stateGasReservoir;
    this.operationTracer = operationTracer;
    this.isTracingEnabled = operationTracer.isEnabled();
    this.isExtendedTracingEnabled = operationTracer.isExtendedTracing();
    this.traceOperations = operationTracer.tracesOperations();
  }

  /**
   * Creates a new TxContext for the initial (depth-0) frame of a transaction. The EIP-8037
   * state-gas reservoir it starts with is passed in via {@code initialStateGasReservoir} so the
   * frame is constructed with its final value and no post-hoc setter is required.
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
   * @param operationTracer the tracer observing this transaction, {@link
   *     OperationTracer#NO_TRACING} when it is not traced
   * @return a new TxContext instance
   */
  public static TxContext forTransaction(
      final BlockHashLookup blockHashLookup,
      final int maxStackSize,
      final UndoSet<Address> warmedUpAddresses,
      final Address originator,
      final Wei gasPrice,
      final Wei blobGasPrice,
      final BlockValues blockValues,
      final Address miningBeneficiary,
      final Optional<List<VersionedHash>> versionedHashes,
      final long initialStateGasReservoir,
      final OperationTracer operationTracer) {
    return new TxContext(
        blockHashLookup,
        maxStackSize,
        warmedUpAddresses,
        UndoSet.of(new HashSet<>()),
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
        new UndoScalar<>(0L),
        new UndoScalar<>(0L),
        new UndoScalar<>(initialStateGasReservoir),
        operationTracer);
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
    gasRefunds.undo(mark);
    stateGasUsed.undo(mark);
    stateGasReservoir.undo(mark);
    pendingDelegations.undo(mark);
    vouchStorage.undo(mark);
    frameTransactionContext.ifPresent(context -> context.undoChanges(mark));
  }

  /**
   * Records an EIP-7851 SETSELFDELEGATE: the account is to hold an ECDSA-disabled delegation to the
   * delegate. It replaces any delegate the account set earlier, and is rolled back with the frame.
   *
   * @param authority the account that executed SETSELFDELEGATE
   * @param delegate the new delegation target
   */
  public void setPendingDelegation(final Address authority, final Address delegate) {
    pendingDelegations.put(authority, delegate);
  }

  /**
   * Returns the delegate that an EIP-7851 SETSELFDELEGATE recorded for the account and that is not
   * yet written.
   *
   * @param authority the account
   * @return the pending delegate, or empty if none is pending
   */
  public Optional<Address> getPendingDelegation(final Address authority) {
    return Optional.ofNullable(pendingDelegations.get(authority));
  }

  /**
   * Removes and returns the delegate that an EIP-7851 SETSELFDELEGATE recorded for the account. The
   * removal is rolled back with the frame.
   *
   * @param authority the account
   * @return the pending delegate, or empty if none was pending
   */
  public Optional<Address> takePendingDelegation(final Address authority) {
    return Optional.ofNullable(pendingDelegations.remove(authority));
  }

  /**
   * Writes every pending EIP-7851 delegation as {@code 0xef0101 || delegate} and clears them, as
   * EIP-7851 does when a top-level frame, or a frame of an EIP-8141 frame transaction, ends without
   * reverting or halting.
   *
   * @param updater the top-level frame's updater, not yet committed
   */
  public void writePendingDelegations(final WorldUpdater updater) {
    if (pendingDelegations.isEmpty()) {
      return;
    }
    pendingDelegations.forEach(
        (authority, delegate) ->
            updater
                .getOrCreate(authority)
                .setCode(
                    Bytes.concatenate(
                        CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX,
                        delegate.getBytes())));
    pendingDelegations.clear();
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
  public UndoSet<AddressStorageSlotKey> warmedUpStorage() {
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
   * Returns the EIP-8565 vouch storage, which only VOUCH writes and only the EIP-8151 ECRECOVER
   * reads. It is empty when the transaction begins and is discarded with it.
   *
   * @return the vouch storage
   */
  public UndoMap<AddressStorageSlotKey, Bytes32> vouchStorage() {
    return vouchStorage;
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

  /**
   * Returns the tracer observing this transaction.
   *
   * @return the tracer, {@link OperationTracer#NO_TRACING} when the transaction is not traced
   */
  public OperationTracer operationTracer() {
    return operationTracer;
  }

  /**
   * Returns whether the tracer is enabled, read once when the transaction started.
   *
   * @return true if the tracer is enabled
   * @see OperationTracer#isEnabled()
   */
  public boolean isTracingEnabled() {
    return isTracingEnabled;
  }

  /**
   * Returns whether the tracer asks for extended tracing, read once when the transaction started.
   *
   * @return true if extended tracing is enabled
   * @see OperationTracer#isExtendedTracing()
   */
  public boolean isExtendedTracingEnabled() {
    return isExtendedTracingEnabled;
  }

  /**
   * Returns whether the tracer wants the per-operation calls, read once when the transaction
   * started.
   *
   * @return true if the tracer needs the per-operation calls
   * @see OperationTracer#tracesOperations()
   */
  public boolean traceOperations() {
    return traceOperations;
  }
}
