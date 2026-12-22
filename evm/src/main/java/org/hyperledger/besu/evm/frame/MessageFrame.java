/*
 * Copyright ConsenSys AG.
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

import static com.google.common.base.Preconditions.checkState;
import static java.util.Collections.emptySet;
import static org.hyperledger.besu.evm.internal.Words.clampedAdd;

import org.hyperledger.besu.collections.undo.UndoSet;
import org.hyperledger.besu.crypto.KeccakF1600;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.internal.AddressStorageSlotKey;
import org.hyperledger.besu.evm.internal.MemoryEntry;
import org.hyperledger.besu.evm.internal.OperandStack;
import org.hyperledger.besu.evm.internal.StorageEntry;
import org.hyperledger.besu.evm.internal.UnderflowException;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.v2.operation.StackUtil;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A container object for all the states associated with a message.
 *
 * <p>A message corresponds to an interaction between two accounts. A Transaction spawns at least
 * one message when it's processed. Messages can also spawn messages depending on the code executed
 * within a message.
 *
 * <p>Note that there is no specific Message object in the code base. Instead, message executions
 * correspond to a {@code MessageFrame} and a specific AbstractMessageProcessor. Currently, there
 * are two such AbstractMessageProcessor types:
 *
 * <p><b>Message Call ({@code MESSAGE_CALL})</b>
 *
 * <p>A message call consists of applying a set of changes to an account on behalf of another
 * account. At the minimal end of changes is a value transfer between a sender and recipient
 * account. If the recipient account contains code, that code is also executed.
 *
 * <p><b>Contract Creation ({@code CONTRACT_CREATION})</b>
 *
 * <p>A contract creation, as its name suggests, creates contract accounts. Contract initialization
 * code and a value are supplied to initialize the contract account code and balance, respectively.
 */
public class MessageFrame {

  private static final Logger LOG = LoggerFactory.getLogger(MessageFrame.class);

  /**
   * Message Frame State.
   *
   * <h2>Message Frame Lifecycle</h2>
   *
   * <p>The diagram below presents the message frame lifecycle:
   *
   * <pre>
   *            ------------------------------------------------------
   *            |                                                    |
   *            |                                                    v
   *            |               ---------------------     ---------------------
   *            |               |                   |     |                   |
   *            |               |    CODE_SUCCESS   | --&gt; | COMPLETED_SUCCESS |
   *            |               |                   |     |                   |
   *            |               ---------------------     ---------------------
   *            |                         ^
   *            |                         |
   *  ---------------------     ---------------------     ---------------------
   *  |                   |     |                   | --&gt; |                   |
   *  |    NOT_STARTED    | --&gt; |   CODE_EXECUTING  |     |   CODE_SUSPENDED  |
   *  |                   |     |                   | &lt;-- |                   |
   *  ---------------------     ---------------------     ---------------------
   *            |                         |
   *            |                         |
   *            |                         |                 ---------------------
   *            |                         |                 |                   |
   *            |                         |------------&gt; |      REVERTED     |
   *            |                         |                 |                   |
   *            |                         |                 ---------------------
   *            |                         |
   *            |                         v
   *            |               ---------------------     ---------------------
   *            |               |                   |     |                   |
   *            |-------------&gt; |  EXCEPTIONAL_HALT | --&gt; | COMPLETED_FAILURE |
   *                            |                   |     |                   |
   *                            ---------------------     ---------------------
   * </pre>
   *
   * <b>Message Not Started ({@link #NOT_STARTED})</b>
   *
   * <p>The message has not begun to execute yet.
   *
   * <p><b>Code Executing ({@link #CODE_EXECUTING})</b>
   *
   * <p>The message contains code and has begun executing it. The execution will continue until it
   * is halted due to (1) spawning a child message (2) encountering an exceptional halting condition
   * (2) completing successfully.
   *
   * <p><b>Code Suspended Execution ({@link #CODE_SUSPENDED})</b>
   *
   * <p>The message has spawned a child message and has suspended its execution until the child
   * message has completed and notified its parent message. The message will then continue executing
   * code ({@link #CODE_EXECUTING}) again.
   *
   * <p><b>Code Execution Completed Successfully ({@link #CODE_SUSPENDED})</b>
   *
   * <p>The code within the message has executed to completion successfully.
   *
   * <p><b>Message Exceptionally Halted ({@link #EXCEPTIONAL_HALT})</b>
   *
   * <p>The message execution has encountered an exceptional halting condition at some point during
   * its execution.
   *
   * <p><b>Message Reverted ({@link #REVERT})</b>
   *
   * <p>The message execution has requested to revert state during execution.
   *
   * <p><b>Message Execution Failed ({@link #COMPLETED_FAILED})</b>
   *
   * <p>The message execution failed to execute successfully; most likely due to encountering an
   * exceptional halting condition. At this point the message frame is finalized and the parent is
   * notified.
   *
   * <p><b>Message Execution Completed Successfully ({@link #COMPLETED_SUCCESS})</b>
   *
   * <p>The message execution completed successfully and needs to finalized and propagated to the
   * parent message that spawned it.
   */
  public enum State {

    /** Message execution has not started. */
    NOT_STARTED,

    /** Code execution within the message is in progress. */
    CODE_EXECUTING,

    /** Code execution within the message has finished successfully. */
    CODE_SUCCESS,

    /** Code execution within the message has been suspended. */
    CODE_SUSPENDED,

    /** An exceptional halting condition has occurred. */
    EXCEPTIONAL_HALT,

    /** State changes were reverted during execution. */
    REVERT,

    /** The message execution has failed to complete successfully. */
    COMPLETED_FAILED,

    /** The message execution has completed successfully. */
    COMPLETED_SUCCESS,
  }

  /** The message type the frame corresponds to. */
  public enum Type {

    /** A Contract creation message. */
    CONTRACT_CREATION,

    /** A message call message. */
    MESSAGE_CALL,
  }

  /** The constant DEFAULT_MAX_STACK_SIZE. */
  public static final int DEFAULT_MAX_STACK_SIZE = 1024;

  /** The constant MAX_CALL_DEPTH. */
  public static final int MAX_CALL_DEPTH = 1024;

  // Global data fields.
  private final WorldUpdater worldUpdater;

  // Metadata fields.
  private final Type type;
  private State state = State.NOT_STARTED;

  // Machine state fields.
  private long gasRemaining;
  private int pc;
  private final Memory memory = new Memory();
  // null on a frame EVM v2 runs, which only uses the v2 stack
  private final OperandStack stack;
  // EVM v2 stack: 4 longs per 256-bit word (index 0 = most significant, index 3 = least
  // significant). Null once released, so that a completed frame cannot touch a later frame's stack
  private long[] stackDataV2;
  // EVM v2: the array the input data lies in, from inputDataOffsetV2 for inputDataSizeV2 bytes.
  // For a frame a CALL creates it is the caller's memory, which cannot change while the caller is
  // suspended; for any other frame it is materialised from the input data on first use, while the
  // offset (0) and size (the input data's size) are set when the frame is built. Must not be
  // modified
  private byte[] inputDataArrayV2;
  private int inputDataOffsetV2;
  private int inputDataSizeV2;
  // the call depth whose free v2 stack this frame takes and returns
  private final int stackDepthV2;
  private int stackTopV2;
  // Tracer view of the v2 stack: the item last handed out per slot, reused while the slot is
  // unchanged so that tracers snapshotting the stack every step share objects, as on v1
  private Bytes32[] stackViewV2;
  // Only a tracer that traces operations reads the memory and storage updates operations record,
  // so the v2 write methods record them only for one
  private boolean recordsUpdatesForTracerV2 = true;
  private Bytes output = Bytes.EMPTY;
  private Bytes returnData = Bytes.EMPTY;
  private Code createdCode = null;
  private final boolean isStatic;

  // EIP-8037: state gas drawn from gasRemaining once the reservoir ran dry. Frame-local, so
  // refunds and failures can unwind it separately.
  private long stateGasSpilled = 0L;

  // Transaction state fields.
  private final List<Log> logs = new ArrayList<>();
  private final Map<Address, Wei> refunds = new HashMap<>();

  // Execution Environment fields.
  private final Address recipient;
  private final Address contract;
  private final Bytes inputData;
  private final Address sender;
  private final Wei value;
  private final Wei apparentValue;
  private final Code code;

  private Optional<Bytes> revertReason;

  private final Map<String, Object> contextVariables;

  private Optional<ExceptionalHaltReason> exceptionalHaltReason = Optional.empty();
  private Operation currentOperation;
  private final Consumer<MessageFrame> completer;
  private Optional<MemoryEntry> maybeUpdatedMemory = Optional.empty();
  private Optional<StorageEntry> maybeUpdatedStorage = Optional.empty();

  private final TxContext txContext;

  private Optional<Eip7928AccessList> eip7928AccessList = Optional.empty();

  /** The mark of the undoable collections at the creation of this message frame */
  private long undoMark;

  /**
   * Starts the child frame of an EVM v2 CALL, CALLCODE, DELEGATECALL or STATICCALL. Unlike {@link
   * Builder#build()} it warms no address: the call operation has warmed the contract, and the
   * sender is the address of the calling frame, which is warm since that frame started.
   *
   * @param parent the frame of the call operation
   * @param initialGas the gas the call passes on
   * @param recipient the address of the child frame
   * @param contract the address whose code the child frame runs
   * @param inputData the call data
   * @param sender the sender of the call
   * @param value the value the call transfers
   * @param apparentValue the value the child frame sees
   * @param code the code the child frame runs
   * @param isStatic whether the call is static, besides a static parent
   * @param completer called when the child frame completes
   * @return the child frame, on top of the frame stack
   */
  public static MessageFrame childCallFrameV2(
      final MessageFrame parent,
      final long initialGas,
      final Address recipient,
      final Address contract,
      final Bytes inputData,
      final Address sender,
      final Wei value,
      final Wei apparentValue,
      final Code code,
      final boolean isStatic,
      final Consumer<MessageFrame> completer) {
    final MessageFrame child =
        new MessageFrame(
            true,
            Type.MESSAGE_CALL,
            parent.getWorldUpdater().updater(),
            initialGas,
            recipient,
            contract,
            inputData,
            sender,
            value,
            apparentValue,
            code,
            isStatic || parent.isStatic,
            completer,
            Map.of(),
            Optional.empty(),
            parent.txContext,
            parent.eip7928AccessList);
    parent.txContext.messageFrameStack().addFirst(child);
    return child;
  }

  /**
   * Builder builder.
   *
   * @return the builder
   */
  public static Builder builder() {
    return new Builder();
  }

  private MessageFrame(
      final boolean enableEvmV2,
      final Type type,
      final WorldUpdater worldUpdater,
      final long initialGas,
      final Address recipient,
      final Address contract,
      final Bytes inputData,
      final Address sender,
      final Wei value,
      final Wei apparentValue,
      final Code code,
      final boolean isStatic,
      final Consumer<MessageFrame> completer,
      final Map<String, Object> contextVariables,
      final Optional<Bytes> revertReason,
      final TxContext txContext,
      final Optional<Eip7928AccessList> eip7928AccessList) {

    this.txContext = txContext;
    this.type = type;
    this.worldUpdater = worldUpdater;
    this.gasRemaining = initialGas;
    this.stack = enableEvmV2 ? null : new OperandStack(txContext.maxStackSize());
    this.stackDepthV2 = txContext.messageFrameStack().size();
    // an EVM v2 frame always has the default stack size, as EvmConfiguration rejects any other
    this.stackDataV2 = enableEvmV2 ? StacksV2.take(stackDepthV2) : null;
    this.stackTopV2 = 0;
    this.pc = 0;
    this.recipient = recipient;
    this.contract = contract;
    this.inputData = inputData;
    this.inputDataSizeV2 = inputData.size();
    this.sender = sender;
    this.value = value;
    this.apparentValue = apparentValue;
    this.code = code;
    this.isStatic = isStatic;
    this.completer = completer;
    this.contextVariables = contextVariables;
    this.revertReason = revertReason;
    this.eip7928AccessList = eip7928AccessList;
    this.undoMark = txContext.transientStorage().mark();
  }

  /**
   * Return the program counter.
   *
   * @return the program counter
   */
  public int getPC() {
    return pc;
  }

  /**
   * Set the program counter.
   *
   * @param pc The new program counter value
   */
  public void setPC(final int pc) {
    this.pc = pc;
  }

  /** Deducts the remaining gas. */
  public void clearGasRemaining() {
    this.gasRemaining = 0L;
  }

  /**
   * Decrement the amount of remaining gas.
   *
   * @param amount The amount of gas to deduct
   * @return the amount of gas available, after deductions.
   */
  public long decrementRemainingGas(final long amount) {
    this.gasRemaining -= amount;
    return this.gasRemaining;
  }

  /**
   * Return the amount of remaining gas.
   *
   * @return the amount of remaining gas
   */
  public long getRemainingGas() {
    return gasRemaining;
  }

  /**
   * Increment the amount of remaining gas.
   *
   * @param amount The amount of gas to increment
   */
  public void incrementRemainingGas(final long amount) {
    this.gasRemaining += amount;
  }

  /**
   * Set the amount of remaining gas.
   *
   * @param amount The amount of remaining gas
   */
  public void setGasRemaining(final long amount) {
    this.gasRemaining = amount;
  }

  /**
   * Return the output data.
   *
   * @return the output data
   */
  public Bytes getOutputData() {
    return output;
  }

  /**
   * Set the output data.
   *
   * @param output The output data
   */
  public void setOutputData(final Bytes output) {
    this.output = output;
  }

  /**
   * Sets the created code from CREATE* operations
   *
   * @param createdCode the code that was created
   */
  public void setCreatedCode(final Code createdCode) {
    this.createdCode = createdCode;
  }

  /**
   * gets the created code from CREATE* operations
   *
   * @return the code that was created
   */
  public Code getCreatedCode() {
    return createdCode;
  }

  /** Clears the output data buffer. */
  public void clearOutputData() {
    setOutputData(Bytes.EMPTY);
  }

  /**
   * Return the return data.
   *
   * @return the return data
   */
  public Bytes getReturnData() {
    return returnData;
  }

  /**
   * Set the return data.
   *
   * @param returnData The return data
   */
  public void setReturnData(final Bytes returnData) {
    this.returnData = returnData;
  }

  /** Clear the return data buffer. */
  public void clearReturnData() {
    setReturnData(Bytes.EMPTY);
  }

  /**
   * Returns the item at the specified offset in the stack.
   *
   * <p>Reads the EVM v1 stack only. A tracer reads the stack of a frame EVM v2 runs through {@link
   * org.hyperledger.besu.evm.tracing.TracedStack}.
   *
   * @param offset The item's position relative to the top of the stack
   * @return The item at the specified offset in the stack
   * @throws UnderflowException if the offset is out of range
   * @throws NullPointerException if EVM v2 runs the frame, which has no EVM v1 stack
   */
  public Bytes getStackItem(final int offset) {
    return stack.get(offset);
  }

  /**
   * Removes the item at the top of the stack.
   *
   * @return the item at the top of the stack
   * @throws UnderflowException if the stack is empty
   */
  public Bytes popStackItem() {
    return stack.pop();
  }

  /**
   * Removes the corresponding number of items from the top of the stack.
   *
   * @param n The number of items to pop off the stack
   */
  public void popStackItems(final int n) {
    stack.bulkPop(n);
  }

  /**
   * Pushes the corresponding item onto the top of the stack
   *
   * @param value The value to push onto the stack.
   */
  public void pushStackItem(final Bytes value) {
    stack.push(value);
  }

  /**
   * Sets the stack item at the specified offset from the top of the stack to the value
   *
   * @param offset The item's position relative to the top of the stack
   * @param value The value to set the stack item to
   * @throws IllegalStateException if the stack is too small
   */
  public void setStackItem(final int offset, final Bytes value) {
    stack.set(offset, value);
  }

  /**
   * Return the current stack size.
   *
   * <p>Reads the EVM v1 stack only. A tracer reads the stack of a frame EVM v2 runs through {@link
   * org.hyperledger.besu.evm.tracing.TracedStack}.
   *
   * @return The current stack size
   * @throws NullPointerException if EVM v2 runs the frame, which has no EVM v1 stack
   */
  public int stackSize() {
    return stack.size();
  }

  // region --- EVM v2 long[] stack operations ---
  // ---------------------------------------------------------------------------

  /**
   * Returns whether EVM v2 runs the frame, and so whether its stack is the v2 stack rather than the
   * one {@link #getStackItem} and {@link #stackSize} read.
   *
   * @return true if EVM v2 runs the frame
   */
  public boolean runsOnEvmV2() {
    return stack == null;
  }

  /**
   * Returns the item at the specified offset in the v2 stack, for tracers. Repeated reads of an
   * unchanged item return the same object, so that tracers snapshotting the stack every step share
   * items, as they do on v1.
   *
   * @param offset the item's position relative to the top of the stack
   * @return the item at the specified offset in the stack
   * @throws UnderflowException if the offset is out of range
   */
  public Bytes stackItemV2(final int offset) {
    if (offset < 0 || offset >= stackTopV2) {
      throw new UnderflowException();
    }
    final int slot = stackTopV2 - 1 - offset;
    if (stackViewV2 == null) {
      stackViewV2 = new Bytes32[DEFAULT_MAX_STACK_SIZE];
    }
    final Bytes32 cached = stackViewV2[slot];
    if (cached != null && StackUtil.wordEquals(cached, stackDataV2, stackTopV2, offset)) {
      return cached;
    }
    final Bytes32 item = StackUtil.readBytes32At(stackDataV2, stackTopV2, offset);
    stackViewV2[slot] = item;
    return item;
  }

  /**
   * Returns the backing long[] array of the operand stack.
   *
   * @return the raw data array
   */
  public long[] stackDataV2() {
    return stackDataV2;
  }

  /**
   * Sets the input data of a frame a CALL creates to read from the caller's memory, so that it is
   * not copied. The caller is suspended while this frame runs, so its memory cannot change.
   *
   * @param caller the frame whose memory holds the input data, already expanded to cover it
   * @param offset the offset of the input data in the caller's memory
   * @param size the size of the input data
   */
  public void inputDataFromCallerMemoryV2(
      final MessageFrame caller, final long offset, final long size) {
    if (size == 0) {
      inputDataArrayV2 = Bytes.EMPTY.toArrayUnsafe();
      inputDataOffsetV2 = 0;
      inputDataSizeV2 = 0;
    } else {
      inputDataArrayV2 = caller.memory.arrayV2();
      inputDataOffsetV2 = (int) offset;
      inputDataSizeV2 = (int) size;
    }
  }

  /**
   * Returns the array the input data lies in, from {@link #inputDataOffsetV2()} for {@link
   * #inputDataSizeV2()} bytes. Unless a CALL set it, it is materialised from the input data on the
   * first call. The array must not be modified.
   *
   * @return the array the input data lies in
   */
  public byte[] inputDataArrayV2() {
    byte[] array = inputDataArrayV2;
    if (array == null) {
      // the offset is already 0 and the size the input data's size
      array = inputData.toArrayUnsafe();
      inputDataArrayV2 = array;
    }
    return array;
  }

  /**
   * Returns the offset of the input data in {@link #inputDataArrayV2()}.
   *
   * @return the offset of the input data
   */
  public int inputDataOffsetV2() {
    return inputDataOffsetV2;
  }

  /**
   * Returns the size of the input data in {@link #inputDataArrayV2()}.
   *
   * @return the size of the input data
   */
  public int inputDataSizeV2() {
    return inputDataSizeV2;
  }

  /**
   * Returns the current stack top (item count, 0 = empty).
   *
   * @return the item count
   */
  public int stackTopV2() {
    return stackTopV2;
  }

  /**
   * Sets the stack top (item count). Used after StackMath operations.
   *
   * @param newTop the new item count
   */
  public void setTopV2(final int newTop) {
    this.stackTopV2 = newTop;
  }

  /**
   * Returns true if the stack has at least {@code n} items.
   *
   * @param n the number of items required
   * @return true if the stack contains at least n items
   */
  public boolean stackHasItemsV2(final int n) {
    return stackTopV2 >= n;
  }

  /**
   * Returns true if the stack has space for {@code n} more items.
   *
   * @param n the number of additional items
   * @return true if the stack can accommodate n more items
   */
  public boolean stackHasSpaceV2(final int n) {
    return stackTopV2 + n <= DEFAULT_MAX_STACK_SIZE;
  }

  /**
   * Hands the v2 stack to the next frame at this frame's depth. Call it after the frame's
   * completion has been notified; reading the frame's v2 stack afterwards fails.
   */
  public void releaseStackV2() {
    if (stackDataV2 != null) {
      StacksV2.release(stackDepthV2, stackDataV2);
      stackDataV2 = null;
    }
  }

  /**
   * Sets whether the v2 write methods record their memory and storage updates, read through {@link
   * #getMaybeUpdatedMemory} and {@link #getMaybeUpdatedStorage}.
   *
   * @param recordsUpdates true if the frame runs for a tracer that traces operations
   */
  public void setRecordsUpdatesForTracerV2(final boolean recordsUpdates) {
    this.recordsUpdatesForTracerV2 = recordsUpdates;
  }

  /**
   * Reads one 256-bit word directly into a v2 stack slot, recording the memory read for operation
   * tracers only when required.
   *
   * @param location the memory byte offset
   * @param stack the v2 operand stack
   * @param slot the destination 256-bit stack slot index
   */
  public void readMemoryWordV2(final long location, final long[] stack, final int slot) {
    memory.readWordV2(location, stack, slot << 2);
    if (recordsUpdatesForTracerV2) {
      setUpdatedMemory(location, memory.getBytes(location, Bytes32.SIZE));
    }
  }

  /**
   * Writes one 256-bit v2 stack slot directly to memory, recording the stored bytes for tracers
   * only when required.
   *
   * @param location the memory byte offset
   * @param stack the v2 operand stack
   * @param slot the source 256-bit stack slot index
   */
  public void writeMemoryWordV2(final long location, final long[] stack, final int slot) {
    memory.writeWordV2(location, stack, slot << 2);
    if (recordsUpdatesForTracerV2) {
      setUpdatedMemory(location, memory.getBytes(location, Bytes32.SIZE));
    }
  }

  /**
   * As {@link #writeMemory(long, byte, boolean)} for a memory opcode, recording the update only for
   * a tracer that traces operations.
   *
   * @param offset The offset in memory
   * @param value The value to set in memory
   */
  public void writeMemoryV2(final long offset, final byte value) {
    writeMemory(offset, value, recordsUpdatesForTracerV2);
  }

  /**
   * As {@link #writeMemory(long, long, Bytes, boolean)} for a memory opcode, recording the update
   * only for a tracer that traces operations.
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to write
   * @param value The value to write
   */
  public void writeMemoryV2(final long offset, final long length, final Bytes value) {
    writeMemory(offset, length, value, recordsUpdatesForTracerV2);
  }

  /**
   * As {@link #writeMemory(long, long, long, Bytes, boolean)} for a memory opcode, recording the
   * update only for a tracer that traces operations.
   *
   * @param offset The offset in memory to start writing
   * @param sourceOffset The offset in the source value to start writing
   * @param length The length of the bytes to write
   * @param value The value to write
   */
  public void writeMemoryV2(
      final long offset, final long sourceOffset, final long length, final Bytes value) {
    writeMemory(offset, sourceOffset, length, value, recordsUpdatesForTracerV2);
  }

  /**
   * Applies the EIP-8563 Keccak-f[1600] permutation in place to the 200 bytes of memory at {@code
   * offset}, expanding the memory to cover them.
   *
   * @param offset the offset in memory of the state
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void permuteMemoryKeccakF1600(final long offset, final boolean explicitMemoryUpdate) {
    memory.permuteKeccakF1600(offset);
    if (explicitMemoryUpdate) {
      setUpdatedMemory(offset, memory.getBytes(offset, KeccakF1600.STATE_SIZE));
    }
  }

  /**
   * As {@link #permuteMemoryKeccakF1600(long, boolean)} for a memory opcode, recording the update
   * only for a tracer that traces operations.
   *
   * @param offset the offset in memory of the state
   */
  public void permuteMemoryKeccakF1600V2(final long offset) {
    permuteMemoryKeccakF1600(offset, recordsUpdatesForTracerV2);
  }

  /**
   * As {@link #copyMemory(long, long, long, boolean)} for a memory opcode, recording the update
   * only for a tracer that traces operations.
   *
   * @param dst The destination address
   * @param src The source address
   * @param length the number of bytes to copy
   */
  public void copyMemoryV2(final long dst, final long src, final long length) {
    copyMemory(dst, src, length, recordsUpdatesForTracerV2);
  }

  /**
   * As {@link #storageWasUpdated}, recording the update only for a tracer that traces operations.
   *
   * @param storageAddress the storage address
   * @param value the value
   */
  public void storageWasUpdatedV2(final UInt256 storageAddress, final Bytes value) {
    if (recordsUpdatesForTracerV2) {
      maybeUpdatedStorage = Optional.of(new StorageEntry(storageAddress, value));
    }
  }

  // ---------------------------------------------------------------------------
  // endregion

  /**
   * Returns whether the message frame is static or not.
   *
   * @return {@code} true if the frame is static; otherwise {@code false}
   */
  public boolean isStatic() {
    return isStatic;
  }

  /**
   * Returns the memory size for specified memory access.
   *
   * @param offset The offset in memory
   * @param length The length of the memory access
   * @return the memory size for specified memory access
   */
  public long calculateMemoryExpansion(final long offset, final long length) {
    return memory.calculateNewActiveWords(offset, length);
  }

  /**
   * Expands memory to accommodate the specified memory access.
   *
   * @param offset The offset in memory
   * @param length The length of the memory access
   */
  public void expandMemory(final long offset, final long length) {
    memory.ensureCapacityForBytes(offset, length);
  }

  /**
   * Returns the number of bytes in memory.
   *
   * @return the number of bytes in memory
   */
  public long memoryByteSize() {
    return memory.getActiveBytes();
  }

  /**
   * Returns the number of words in memory.
   *
   * @return the number of words in memory
   */
  public int memoryWordSize() {
    return memory.getActiveWords();
  }

  /**
   * Returns the revertReason as string
   *
   * @return the revertReason string
   */
  public Optional<Bytes> getRevertReason() {
    return revertReason;
  }

  /**
   * Sets revert reason.
   *
   * @param revertReason the revert reason
   */
  public void setRevertReason(final Bytes revertReason) {
    this.revertReason = Optional.ofNullable(revertReason);
  }

  /**
   * Read bytes in memory as mutable. Contents should not be considered stable outside the scope of
   * the current operation.
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to read
   * @return The bytes in the specified range
   */
  public MutableBytes readMutableMemory(final long offset, final long length) {
    return readMutableMemory(offset, length, false);
  }

  /**
   * Read bytes in memory without expanding the word capacity.
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to read
   * @return The bytes in the specified range
   */
  public Bytes shadowReadMemory(final long offset, final long length) {
    return memory.getBytesWithoutGrowth(offset, length);
  }

  /**
   * Read bytes in memory .
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to read
   * @return The bytes in the specified range
   */
  public Bytes readMemory(final long offset, final long length) {
    return readMutableMemory(offset, length, false).copy();
  }

  /**
   * Read bytes in memory. Contents should not be considered stable outside the scope of the current
   * operation.
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to read
   * @param explicitMemoryRead true if triggered by a memory opcode, false otherwise
   * @return The bytes in the specified range
   */
  public MutableBytes readMutableMemory(
      final long offset, final long length, final boolean explicitMemoryRead) {
    final MutableBytes memBytes = memory.getMutableBytes(offset, length);
    if (explicitMemoryRead) {
      setUpdatedMemory(offset, memBytes);
    }
    return memBytes;
  }

  /**
   * Write byte to memory
   *
   * @param offset The offset in memory
   * @param value The value to set in memory
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void writeMemory(final long offset, final byte value, final boolean explicitMemoryUpdate) {
    memory.setByte(offset, value);
    if (explicitMemoryUpdate) {
      setUpdatedMemory(offset, Bytes.of(value));
    }
  }

  /**
   * Write bytes to memory
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to write
   * @param value The value to write
   */
  public void writeMemory(final long offset, final long length, final Bytes value) {
    writeMemory(offset, length, value, false);
  }

  /**
   * Write bytes to memory
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to write
   * @param value The value to write
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void writeMemory(
      final long offset, final long length, final Bytes value, final boolean explicitMemoryUpdate) {
    memory.setBytes(offset, length, value);
    if (explicitMemoryUpdate) {
      setUpdatedMemory(offset, 0, length, value);
    }
  }

  /**
   * Copy the bytes from the value param into memory at the specified offset. In cases where the
   * value does not have numBytes bytes the appropriate amount of zero bytes will be added before
   * writing the value bytes.
   *
   * @param offset The offset in memory
   * @param length The length of the bytes to write
   * @param value The value to write
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void writeMemoryRightAligned(
      final long offset, final long length, final Bytes value, final boolean explicitMemoryUpdate) {
    memory.setBytesRightAligned(offset, length, value);
    if (explicitMemoryUpdate) {
      setUpdatedMemoryRightAligned(offset, length, value);
    }
  }

  /**
   * Write bytes to memory
   *
   * @param offset The offset in memory to start writing
   * @param sourceOffset The offset in the source value to start writing
   * @param length The length of the bytes to write
   * @param value The value to write
   */
  public void writeMemory(
      final long offset, final long sourceOffset, final long length, final Bytes value) {
    writeMemory(offset, sourceOffset, length, value, false);
  }

  /**
   * Write bytes to memory
   *
   * @param offset The offset in memory to start writing
   * @param sourceOffset The offset in the source value to start writing
   * @param length The length of the bytes to write
   * @param value The value to write
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void writeMemory(
      final long offset,
      final long sourceOffset,
      final long length,
      final Bytes value,
      final boolean explicitMemoryUpdate) {
    memory.setBytes(offset, sourceOffset, length, value);
    if (explicitMemoryUpdate && length > 0) {
      setUpdatedMemory(offset, sourceOffset, length, value);
    }
  }

  /**
   * Copies bytes within memory.
   *
   * <p>Copying behaves as if the values are copied to an intermediate buffer before writing.
   *
   * @param dst The destination address
   * @param src The source address
   * @param length the number of bytes to copy
   * @param explicitMemoryUpdate true if triggered by a memory opcode, false otherwise
   */
  public void copyMemory(
      final long dst, final long src, final long length, final boolean explicitMemoryUpdate) {
    if (length > 0) {
      memory.copy(dst, src, length);
      if (explicitMemoryUpdate) {
        setUpdatedMemory(dst, memory.getBytes(dst, length));
      }
    }
  }

  private void setUpdatedMemory(
      final long offset, final long sourceOffset, final long length, final Bytes value) {
    if (sourceOffset >= 0 && length > 0) {
      final int srcSize = value.size();
      // sourceOffset + length can overflow, as the source offset is clamped to Long.MAX_VALUE
      if (sourceOffset >= srcSize || length > srcSize - sourceOffset) {
        final MutableBytes paddedAnswer = MutableBytes.create((int) length);
        if (sourceOffset < srcSize) {
          value.slice((int) sourceOffset, (int) (srcSize - sourceOffset)).copyTo(paddedAnswer, 0);
        }
        setUpdatedMemory(offset, paddedAnswer.copy());
      } else {
        setUpdatedMemory(offset, value.slice((int) sourceOffset, (int) length).copy());
      }
    }
  }

  private void setUpdatedMemoryRightAligned(
      final long offset, final long length, final Bytes value) {
    if (length > 0) {
      final int srcSize = value.size();
      if (length > srcSize) {
        final MutableBytes paddedAnswer = MutableBytes.create((int) length);
        if ((long) 0 < srcSize) {
          value.slice(0, srcSize).copyTo(paddedAnswer, (int) (length - srcSize));
        }
        setUpdatedMemory(offset, paddedAnswer.copy());
      } else {
        setUpdatedMemory(offset, value.slice(0, (int) length).copy());
      }
    }
  }

  private void setUpdatedMemory(final long offset, final Bytes value) {
    maybeUpdatedMemory = Optional.of(new MemoryEntry(offset, value));
  }

  /**
   * Storage was updated.
   *
   * @param storageAddress the storage address
   * @param value the value
   */
  public void storageWasUpdated(final UInt256 storageAddress, final Bytes value) {
    maybeUpdatedStorage = Optional.of(new StorageEntry(storageAddress, value));
  }

  /**
   * Accumulate a log.
   *
   * @param log The log to accumulate
   */
  public void addLog(final Log log) {
    logs.add(log);
  }

  /**
   * Accumulate logs.
   *
   * @param logs The logs to accumulate
   */
  public void addLogs(final List<Log> logs) {
    this.logs.addAll(logs);
  }

  /** Clear the accumulated logs. */
  public void clearLogs() {
    logs.clear();
  }

  /**
   * Return the accumulated logs.
   *
   * @return the accumulated logs
   */
  public List<Log> getLogs() {
    return logs;
  }

  /**
   * Increment the gas refund.
   *
   * @param amount The amount to increment the refund
   */
  public void incrementGasRefund(final long amount) {
    this.txContext.gasRefunds().set(this.txContext.gasRefunds().get() + amount);
  }

  /** Clear the accumulated gas refund. */
  public void clearGasRefund() {
    this.txContext.gasRefunds().set(0L);
  }

  /**
   * Return the accumulated gas refund.
   *
   * @return accumulated gas refund
   */
  public long getGasRefund() {
    return txContext.gasRefunds().get();
  }

  // ============================================================
  // EIP-8037 state gas accounting
  // ============================================================
  // stateGasUsed and stateGasReservoir live transaction-wide on TxContext as UndoScalars, so they
  // roll back on frame failure. The frame-failure handler restores any state-gas spill by
  // crediting the reservoir on the way out.

  // ---- stateGasUsed ----

  /**
   * Returns the accumulated state gas used.
   *
   * @return the accumulated state gas used
   */
  public long getStateGasUsed() {
    return txContext.stateGasUsed().get();
  }

  /**
   * Decrements stateGasUsed for in-frame refunds (SSTORE 0→X→0, CREATE silent failure).
   * UndoScalar-scoped: refunds propagate to parents only on full success. A same-tx SELFDESTRUCT
   * does not refund state gas (EIP-8037, "Gas refills for SELFDESTRUCT").
   *
   * @param amount the amount to subtract
   */
  public void decrementStateGasUsed(final long amount) {
    txContext.stateGasUsed().set(txContext.stateGasUsed().get() - amount);
  }

  // ---- stateGasReservoir ----

  /**
   * Returns the state gas reservoir.
   *
   * @return the state gas reservoir
   */
  public long getStateGasReservoir() {
    return txContext.stateGasReservoir().get();
  }

  /**
   * Sets the reservoir to {@code amount} (used by the transaction processor to seed it).
   *
   * @param amount the value to set the reservoir to
   */
  public void setStateGasReservoir(final long amount) {
    txContext.stateGasReservoir().set(amount);
  }

  /**
   * Credits {@code amount} to the reservoir (used by refunds).
   *
   * @param amount the amount to add to the reservoir
   */
  public void incrementStateGasReservoir(final long amount) {
    final long before = txContext.stateGasReservoir().get();
    final long after = clampedAdd(before, amount);
    txContext.stateGasReservoir().set(after);
    if (LOG.isTraceEnabled()) {
      LOG.trace(
          "EIP-8037 CREDIT_RESERVOIR depth={} amount={} reservoirBefore={} reservoirAfter={}",
          getDepth(),
          amount,
          before,
          after);
    }
  }

  // ---- stateGasSpilled ----

  /**
   * Returns the net state gas this frame has spilled into gasRemaining.
   *
   * @return the spilled state gas
   */
  public long getStateGasSpilled() {
    return stateGasSpilled;
  }

  /**
   * Adds to this frame's spilled state gas, so a parent can absorb a successful child's spill.
   *
   * @param amount the amount to add
   */
  public void incrementStateGasSpilled(final long amount) {
    this.stateGasSpilled += amount;
  }

  /** Clears the spill once its charges are unwound, so they cannot be refunded twice. */
  public void resetStateGasSpilled() {
    this.stateGasSpilled = 0L;
  }

  // ---- consume ----

  /**
   * Consumes state gas: draws from the reservoir first, then from gasRemaining. Also increments
   * stateGasUsed. Returns false (without mutating) if insufficient total gas.
   *
   * @param amount the amount of state gas to consume
   * @return true if the full amount was consumed, false if insufficient gas (no mutation)
   */
  public boolean consumeStateGas(final long amount) {
    final long reservoirBefore = txContext.stateGasReservoir().get();
    final long gasLeftBefore = gasRemaining;
    // EIP-8141: each frame's state-gas pool is explicit and isolated; execution gas can never be
    // spent on state charges, so the reservoir never spills into gasRemaining.
    if (txContext.frameTransactionContext().isPresent()) {
      if (reservoirBefore < amount) {
        traceConsumeState(
            amount, reservoirBefore, gasLeftBefore, false, reservoirBefore, gasLeftBefore);
        return false;
      }
      txContext.stateGasReservoir().set(reservoirBefore - amount);
      txContext.stateGasUsed().set(txContext.stateGasUsed().get() + amount);
      traceConsumeState(
          amount, reservoirBefore, gasLeftBefore, true, reservoirBefore - amount, gasLeftBefore);
      return true;
    }
    final long fromReservoir = Math.min(reservoirBefore, amount);
    final long fromGas = amount - fromReservoir;
    if (gasRemaining < fromGas) {
      traceConsumeState(
          amount, reservoirBefore, gasLeftBefore, false, reservoirBefore, gasLeftBefore);
      return false;
    }
    txContext.stateGasReservoir().set(reservoirBefore - fromReservoir);
    gasRemaining -= fromGas;
    // Track the spill so refunds can unwind it back to gasRemaining first (LIFO).
    stateGasSpilled += fromGas;
    txContext.stateGasUsed().set(txContext.stateGasUsed().get() + amount);
    traceConsumeState(
        amount,
        reservoirBefore,
        gasLeftBefore,
        true,
        txContext.stateGasReservoir().get(),
        gasRemaining);
    return true;
  }

  private void traceConsumeState(
      final long amount,
      final long reservoirBefore,
      final long gasLeftBefore,
      final boolean ok,
      final long reservoirAfter,
      final long gasLeftAfter) {
    if (LOG.isTraceEnabled()) {
      LOG.trace(
          "EIP-8037 CONSUME_STATE depth={} requested={} reservoirBefore={} gasLeftBefore={} ok={} reservoirAfter={} gasLeftAfter={} stateGasUsedAfter={}",
          getDepth(),
          amount,
          reservoirBefore,
          gasLeftBefore,
          ok,
          reservoirAfter,
          gasLeftAfter,
          txContext.stateGasUsed().get());
    }
  }

  /**
   * Credits state gas back in LIFO order: the frame's spill first, then the reservoir. The order is
   * observable, since a sub-call can only draw state gas from the reservoir.
   *
   * @param amount the refill amount
   */
  public void refillStateGasReservoir(final long amount) {
    // EIP-8141: no spill exists; the refill goes straight back to the frame's pool.
    if (txContext.frameTransactionContext().isPresent()) {
      incrementStateGasReservoir(amount);
      decrementStateGasUsed(amount);
      return;
    }
    final long fromGasLeft = Math.min(amount, stateGasSpilled);
    if (fromGasLeft > 0L) {
      incrementRemainingGas(fromGasLeft);
      stateGasSpilled -= fromGasLeft;
    }
    final long toReservoir = amount - fromGasLeft;
    if (toReservoir > 0L) {
      incrementStateGasReservoir(toReservoir);
    }
    decrementStateGasUsed(amount);
  }

  /**
   * EIP-8037: settle state gas into gas_left after a successful child frame merges its spill.
   *
   * <p>When a child succeeds, its {@code state_gas_from_gas_left} is absorbed into the parent's
   * before this step runs. The reservoir may now hold gas that was originally drawn from {@code
   * gas_left} (charged in a different frame), so it has to be moved from the reservoir to the
   * parent's execution gas. {@code evm_state_gas_used} is unchanged — no state creation is undone
   * by this step.
   */
  public void settleStateGasOnChildSuccess() {
    final long reservoir = txContext.stateGasReservoir().get();
    final long spilled = stateGasSpilled;
    final long d = Math.min(reservoir, spilled);
    if (d > 0L) {
      gasRemaining += d;
      txContext.stateGasReservoir().set(reservoir - d);
      stateGasSpilled = spilled - d;
    }
  }

  /**
   * Consumes SSTORE state gas, recording the executing EIP-8141 frame as the outstanding charge
   * owner so a later refill can reattribute it. Outside frame transactions this is identical to
   * {@link #consumeStateGas(long)}.
   *
   * @param address the account whose slot was set
   * @param slotKey the storage slot
   * @param amount the state gas to consume
   * @return true if the full amount was consumed, false on insufficiency (no mutation)
   */
  public boolean consumeStateGasForStorageSet(
      final Address address, final Bytes32 slotKey, final long amount) {
    if (!consumeStateGas(amount)) {
      return false;
    }
    txContext
        .frameTransactionContext()
        .ifPresent(context -> context.recordSlotCharge(address, slotKey));
    return true;
  }

  /**
   * Refills SSTORE state gas for a cleared slot. In an EIP-8141 frame transaction the refill is
   * reattributed to the frame that paid the outstanding charge: the current frame's pool is
   * credited only when it is the owner, otherwise only the owner's receipt is reduced. Outside
   * frame transactions this is identical to {@link #refillStateGasReservoir(long)}.
   *
   * @param address the account whose slot was cleared
   * @param slotKey the storage slot
   * @param amount the state gas to refill
   */
  public void refillStateGasForStorageClear(
      final Address address, final Bytes32 slotKey, final long amount) {
    final var maybeContext = txContext.frameTransactionContext();
    if (maybeContext.isEmpty()) {
      refillStateGasReservoir(amount);
      return;
    }
    final FrameTransactionContext context = maybeContext.get();
    final Integer owner = context.removeSlotCharge(address, slotKey);
    if (owner == null || owner == context.currentFrameIndex()) {
      // Spendable refill: the executing frame reclaims its own outstanding charge.
      refillStateGasReservoir(amount);
    } else {
      // Non-spendable: reduce the owning frame's receipt so settlement returns the gas, without
      // growing the current frame's pool.
      context.reduceFrameStateGasUsed(owner, amount);
      decrementStateGasUsed(amount);
    }
  }

  /**
   * The EIP-8141 frame transaction context, when processing a frame transaction.
   *
   * @return the frame transaction context
   */
  public Optional<FrameTransactionContext> getFrameTransactionContext() {
    return txContext.frameTransactionContext();
  }

  // ============================================================
  // End EIP-8037 state gas accounting
  // ============================================================

  /**
   * Add recipient to the self-destruct set if not already present.
   *
   * @param address The recipient to self-destruct
   */
  public void addSelfDestruct(final Address address) {
    txContext.selfDestructs().add(address);
  }

  /**
   * Add addresses to the self-destruct set if they are not already present.
   *
   * @param addresses The addresses to self-destruct
   */
  public void addSelfDestructs(final Set<Address> addresses) {
    txContext.selfDestructs().addAll(addresses);
  }

  /**
   * Returns the self-destruct set.
   *
   * @return the self-destruct set
   */
  public Set<Address> getSelfDestructs() {
    return txContext.selfDestructs();
  }

  /**
   * Add recipient to the create set if not already present.
   *
   * @param address The recipient to create
   */
  public void addCreate(final Address address) {
    txContext.creates().add(address);
  }

  /**
   * Add addresses to the create set if they are not already present.
   *
   * @param addresses The addresses to create
   */
  public void addCreates(final Set<Address> addresses) {
    txContext.creates().addAll(addresses);
  }

  /**
   * Returns the create set.
   *
   * @return the create set
   */
  public Set<Address> getCreates() {
    return txContext.creates();
  }

  /**
   * Was the account at this address created in this transaction? (in any of the previously executed
   * message frames in this transaction).
   *
   * @param address the address to check
   * @return true if the account was created in any parent or prior message frame in this
   *     transaction. False if the account existed in the world state at the beginning of the
   *     transaction.
   */
  public boolean wasCreatedInTransaction(final Address address) {
    return txContext.creates().contains((address));
  }

  /**
   * Records an EIP-7851 SETSELFDELEGATE by this frame's recipient: it is to hold an ECDSA-disabled
   * delegation to the delegate once the top-level frame ends successfully. The record is rolled
   * back with the frame.
   *
   * @param delegate the new delegation target
   */
  public void setPendingDelegation(final Address delegate) {
    txContext.setPendingDelegation(recipient, delegate);
  }

  /**
   * Returns the delegate that an EIP-7851 SETSELFDELEGATE recorded for this frame's recipient and
   * that is not yet written.
   *
   * @return the pending delegate, or empty if none is pending
   */
  public Optional<Address> getPendingDelegation() {
    return txContext.getPendingDelegation(recipient);
  }

  /**
   * Removes and returns the delegate that an EIP-7851 SETSELFDELEGATE recorded for this frame's
   * recipient. A creation frame takes the delegation of the account it creates when its initcode
   * completes, so that the top-level write never sets that account's code.
   *
   * @return the pending delegate, or empty if none was pending
   */
  public Optional<Address> takePendingDelegation() {
    return txContext.takePendingDelegation(recipient);
  }

  /**
   * Writes the EIP-7851 delegations pending in this transaction and clears them. Called when a
   * top-level frame ends successfully.
   *
   * @param updater the top-level frame's updater, not yet committed
   */
  public void writePendingDelegations(final WorldUpdater updater) {
    txContext.writePendingDelegations(updater);
  }

  /**
   * Add refund to the refunds map if not already present.
   *
   * @param beneficiary the beneficiary of the refund.
   * @param amount the amount of the refund.
   */
  public void addRefund(final Address beneficiary, final Wei amount) {
    refunds.put(beneficiary, amount);
  }

  /**
   * Returns the refunds map.
   *
   * @return the refunds map
   */
  public Map<Address, Wei> getRefunds() {
    return refunds;
  }

  /**
   * "Warms up" the address as per EIP-2929
   *
   * @param address the address to warm up
   * @return true if the address was already warmed up
   */
  public boolean warmUpAddress(final Address address) {
    return !txContext.warmedUpAddresses().add(address);
  }

  /**
   * Returns whether an address has been warmed up. Is deliberately publicly exposed for access from
   * tracers.
   *
   * @param address the address context
   * @return whether the address has been warmed up
   */
  public boolean isAddressWarm(final Address address) {
    return txContext.warmedUpAddresses().contains(address);
  }

  /**
   * "Warms up" the storage slot as per EIP-2929
   *
   * @param address the address whose storage is being warmed up
   * @param slot the slot being warmed up
   * @return true if the storage slot was already warmed up
   */
  public boolean warmUpStorage(final Address address, final Bytes32 slot) {
    return !txContext.warmedUpStorage().add(new AddressStorageSlotKey(address, slot));
  }

  /**
   * "Warms up" the storage slots as per EIP-2929
   *
   * @param addressToSlotKeys the set of joint address/slot keys that are being warmed up
   */
  public void warmUpStorage(final Set<AddressStorageSlotKey> addressToSlotKeys) {
    txContext.warmedUpStorage().addAll(addressToSlotKeys);
  }

  /**
   * Return the world state.
   *
   * @return the world state
   */
  public WorldUpdater getWorldUpdater() {
    return worldUpdater;
  }

  /**
   * Returns the message frame type.
   *
   * @return the message frame type
   */
  public Type getType() {
    return type;
  }

  /**
   * Returns the current execution state.
   *
   * @return the current execution state
   */
  public State getState() {
    return state;
  }

  /**
   * Sets the current execution state.
   *
   * @param state The new execution state
   */
  public void setState(final State state) {
    this.state = state;
  }

  /**
   * Returns the code currently being executed.
   *
   * @return the code currently being executed
   */
  public Code getCode() {
    return code;
  }

  /**
   * Returns the current input data.
   *
   * @return the current input data
   */
  public Bytes getInputData() {
    return inputData;
  }

  /**
   * Returns the recipient account recipient
   *
   * @return the callee account recipient
   */
  public Address getRecipientAddress() {
    return recipient;
  }

  /**
   * Returns the message stack size.
   *
   * @return the message stack size
   */
  public int getMessageStackSize() {
    return txContext.messageFrameStack().size();
  }

  /**
   * Returns the Call Depth, where the rootmost call is depth 0
   *
   * @return the call depth
   */
  public int getDepth() {
    return getMessageStackSize() - 1;
  }

  /**
   * Returns the recipient that originated the message.
   *
   * @return the recipient that originated the message
   */
  public Address getOriginatorAddress() {
    return txContext.originator();
  }

  /**
   * Returns the recipient of the code currently executing.
   *
   * @return the recipient of the code currently executing
   */
  public Address getContractAddress() {
    return contract;
  }

  /**
   * Returns the current gas price.
   *
   * @return the current gas price
   */
  public Wei getGasPrice() {
    return txContext.gasPrice();
  }

  /**
   * Returns the current blob gas price.
   *
   * @return the current blob gas price
   */
  public Wei getBlobGasPrice() {
    return txContext.blobGasPrice();
  }

  /**
   * Returns the recipient of the sender.
   *
   * @return the recipient of the sender
   */
  public Address getSenderAddress() {
    return sender;
  }

  /**
   * Returns the value being transferred.
   *
   * @return the value being transferred
   */
  public Wei getValue() {
    return value;
  }

  /**
   * Returns the apparent value being transferred.
   *
   * @return the apparent value being transferred
   */
  public Wei getApparentValue() {
    return apparentValue;
  }

  /**
   * Returns the current block header.
   *
   * @return the current block header
   */
  public BlockValues getBlockValues() {
    return txContext.blockValues();
  }

  /**
   * Returns the tracer observing the transaction this frame belongs to. Every frame of a
   * transaction shares it.
   *
   * @return the tracer, {@link OperationTracer#NO_TRACING} when the transaction is not traced
   */
  public OperationTracer getOperationTracer() {
    return txContext.operationTracer();
  }

  /**
   * Returns whether the tracer is enabled. Read once when the transaction started, so this costs no
   * call on the tracer itself.
   *
   * @return true if the tracer is enabled
   * @see OperationTracer#isEnabled()
   */
  public boolean isTracingEnabled() {
    return txContext.isTracingEnabled();
  }

  /**
   * Returns whether the tracer asks for extended tracing. Read once when the transaction started,
   * so this costs no call on the tracer itself.
   *
   * @return true if extended tracing is enabled
   * @see OperationTracer#isExtendedTracing()
   */
  public boolean isExtendedTracingEnabled() {
    return txContext.isExtendedTracingEnabled();
  }

  /**
   * Returns whether the tracer wants the per-operation calls. Read once when the transaction
   * started, so this costs no call on the tracer itself.
   *
   * @return true if the tracer needs the per-operation calls
   * @see OperationTracer#tracesOperations()
   */
  public boolean traceOperations() {
    return txContext.traceOperations();
  }

  /** Performs updates based on the message frame's execution. */
  public void notifyCompletion() {
    completer.accept(this);
  }

  /**
   * Returns the current message frame stack.
   *
   * @return the current message frame stack
   */
  public Deque<MessageFrame> getMessageFrameStack() {
    return txContext.messageFrameStack();
  }

  /**
   * Sets exceptional halt reason.
   *
   * @param exceptionalHaltReason the exceptional halt reason
   */
  public void setExceptionalHaltReason(
      final Optional<ExceptionalHaltReason> exceptionalHaltReason) {
    this.exceptionalHaltReason = exceptionalHaltReason;
  }

  /**
   * Gets exceptional halt reason.
   *
   * @return the exceptional halt reason
   */
  public Optional<ExceptionalHaltReason> getExceptionalHaltReason() {
    return exceptionalHaltReason;
  }

  /**
   * Returns the current miningBeneficiary (aka coinbase)
   *
   * @return the current mining beneficiary
   */
  public Address getMiningBeneficiary() {
    return txContext.miningBeneficiary();
  }

  /**
   * Gets block hash lookup.
   *
   * @return the block hash lookup
   */
  public BlockHashLookup getBlockHashLookup() {
    return txContext.blockHashLookup();
  }

  /**
   * Gets current operation.
   *
   * @return the current operation
   */
  public Operation getCurrentOperation() {
    return currentOperation;
  }

  /**
   * Gets max stack size.
   *
   * @return the max stack size
   */
  public int getMaxStackSize() {
    return txContext.maxStackSize();
  }

  /**
   * Gets context variable.
   *
   * @param <T> the type parameter
   * @param name the name
   * @return the context variable
   */
  @SuppressWarnings({"unchecked", "TypeParameterUnusedInFormals"})
  public <T> T getContextVariable(final String name) {
    return (T) contextVariables.get(name);
  }

  /**
   * Gets context variable.
   *
   * @param <T> the type parameter
   * @param name the name
   * @param defaultValue the default value
   * @return the context variable
   */
  @SuppressWarnings("unchecked")
  public <T> T getContextVariable(final String name, final T defaultValue) {
    return (T) contextVariables.getOrDefault(name, defaultValue);
  }

  /**
   * Has context variable.
   *
   * @param name the name
   * @return the boolean
   */
  public boolean hasContextVariable(final String name) {
    return contextVariables.containsKey(name);
  }

  /**
   * Sets current operation.
   *
   * @param currentOperation the current operation
   */
  public void setCurrentOperation(final Operation currentOperation) {
    this.currentOperation = currentOperation;
  }

  /**
   * Gets warmedUp Storage.
   *
   * @return the warmed up storage
   */
  public UndoSet<AddressStorageSlotKey> getWarmedUpStorage() {
    return txContext.warmedUpStorage();
  }

  /**
   * Gets the memory update recorded for tracers since the last {@link #reset}. On EVM v2 it is
   * recorded only for a tracer that traces operations, so there an empty value can also mean that
   * nothing was recorded.
   *
   * @return the maybe updated memory
   */
  public Optional<MemoryEntry> getMaybeUpdatedMemory() {
    return maybeUpdatedMemory;
  }

  /**
   * Gets the storage update recorded for tracers since the last {@link #reset}. On EVM v2 it is
   * recorded only for a tracer that traces operations, so there an empty value can also mean that
   * nothing was recorded.
   *
   * @return the maybe updated storage
   */
  public Optional<StorageEntry> getMaybeUpdatedStorage() {
    return maybeUpdatedStorage;
  }

  /**
   * Gets the transient storage value, including values from parent frames if not set
   *
   * @param accountAddress The address of the executing context
   * @param slot the slot to retrieve
   * @return the data value read
   */
  public Bytes32 getTransientStorageValue(final Address accountAddress, final Bytes32 slot) {
    Bytes32 v = txContext.transientStorage().get(new AddressStorageSlotKey(accountAddress, slot));
    return v == null ? Bytes32.ZERO : v;
  }

  /**
   * Gets the transient storage value, including values from parent frames if not set
   *
   * @param accountAddress The address of the executing context
   * @param slot the slot to set
   * @param value the value to set in the transient store
   */
  public void setTransientStorageValue(
      final Address accountAddress, final Bytes32 slot, final Bytes32 value) {
    txContext.transientStorage().put(new AddressStorageSlotKey(accountAddress, slot), value);
  }

  /** Undo all the changes done by this message frame, such as when a revert is called for. */
  public void rollback() {
    txContext.undoChanges(undoMark);
  }

  /**
   * Advances the undo mark, so that a rollback of the initial frame cannot undo the transaction's
   * top-frame preparation charges, which persist regardless of the execution outcome.
   */
  public void advanceUndoMark() {
    this.undoMark = txContext.transientStorage().mark();
  }

  /**
   * Accessor for versionedHashes, if present.
   *
   * @return optional list of hashes
   */
  public Optional<List<VersionedHash>> getVersionedHashes() {
    return txContext.versionedHashes();
  }

  /**
   * Accessor for Eip7928AccessList, if present.
   *
   * @return optional Eip7928AccessList
   */
  public Optional<Eip7928AccessList> getEip7928AccessList() {
    return eip7928AccessList;
  }

  /** Reset. */
  public void reset() {
    maybeUpdatedMemory = Optional.empty();
    maybeUpdatedStorage = Optional.empty();
  }

  /** The MessageFrame Builder. */
  public static class Builder {

    private MessageFrame parentMessageFrame;
    private Type type;
    private WorldUpdater worldUpdater;
    private Long initialGas;
    private Address address;
    private Address originator;
    private Address contract;
    private Wei gasPrice;
    private Wei blobGasPrice = Wei.ZERO;
    private Bytes inputData;
    private Address sender;
    private Wei value;
    private Wei apparentValue;
    private Code code;
    private BlockValues blockValues;
    private int maxStackSize = DEFAULT_MAX_STACK_SIZE;
    private boolean isStatic = false;
    private Consumer<MessageFrame> completer;
    private Address miningBeneficiary;
    private BlockHashLookup blockHashLookup;
    private Map<String, Object> contextVariables;
    private Optional<Bytes> reason = Optional.empty();
    private Set<Address> eip2930AccessListWarmAddresses = emptySet();
    private Set<AddressStorageSlotKey> eip2930AccessListWarmStorage = emptySet();
    private Optional<Eip7928AccessList> eip7928AccessList = Optional.empty();

    private Optional<List<VersionedHash>> versionedHashes = Optional.empty();

    private long initialStateGasReservoir = 0L;

    private TxContext existingTxContext;

    private boolean enableEvmV2 = false;

    private OperationTracer operationTracer = OperationTracer.NO_TRACING;

    /** Instantiates a new Builder. */
    public Builder() {
      // constructor added to deal with JavaDoc linting rules.
    }

    /**
     * The "parent" message frame. When present some fields will be populated from the parent and
     * ignored if passed in via builder
     *
     * @param parentMessageFrame the parent message frame
     * @return the builder
     */
    public Builder parentMessageFrame(final MessageFrame parentMessageFrame) {
      this.parentMessageFrame = parentMessageFrame;
      return this;
    }

    /**
     * Sets Type.
     *
     * @param type the type
     * @return the builder
     */
    public Builder type(final Type type) {
      this.type = type;
      return this;
    }

    /**
     * Sets World updater.
     *
     * @param worldUpdater the world updater
     * @return the builder
     */
    public Builder worldUpdater(final WorldUpdater worldUpdater) {
      this.worldUpdater = worldUpdater;
      return this;
    }

    /**
     * Sets Initial gas.
     *
     * @param initialGas the initial gas
     * @return the builder
     */
    public Builder initialGas(final long initialGas) {
      this.initialGas = initialGas;
      return this;
    }

    /**
     * Sets Address.
     *
     * @param address the address
     * @return the builder
     */
    public Builder address(final Address address) {
      this.address = address;
      return this;
    }

    /**
     * Sets Originator.
     *
     * @param originator the originator
     * @return the builder
     */
    public Builder originator(final Address originator) {
      this.originator = originator;
      return this;
    }

    /**
     * Sets Contract.
     *
     * @param contract the contract
     * @return the builder
     */
    public Builder contract(final Address contract) {
      this.contract = contract;
      return this;
    }

    /**
     * Sets Gas price.
     *
     * @param gasPrice the gas price
     * @return the builder
     */
    public Builder gasPrice(final Wei gasPrice) {
      this.gasPrice = gasPrice;
      return this;
    }

    /**
     * Sets Blob Gas price.
     *
     * @param blobGasPrice the blob gas price
     * @return the builder
     */
    public Builder blobGasPrice(final Wei blobGasPrice) {
      this.blobGasPrice = blobGasPrice;
      return this;
    }

    /**
     * Sets Input data.
     *
     * @param inputData the input data
     * @return the builder
     */
    public Builder inputData(final Bytes inputData) {
      this.inputData = inputData;
      return this;
    }

    /**
     * Sets Sender address.
     *
     * @param sender the sender
     * @return the builder
     */
    public Builder sender(final Address sender) {
      this.sender = sender;
      return this;
    }

    /**
     * Sets Value.
     *
     * @param value the value
     * @return the builder
     */
    public Builder value(final Wei value) {
      this.value = value;
      return this;
    }

    /**
     * Sets Apparent value.
     *
     * @param apparentValue the apparent value
     * @return the builder
     */
    public Builder apparentValue(final Wei apparentValue) {
      this.apparentValue = apparentValue;
      return this;
    }

    /**
     * Sets Code.
     *
     * @param code the code
     * @return the builder
     */
    public Builder code(final Code code) {
      this.code = code;
      return this;
    }

    /**
     * Sets Block values.
     *
     * @param blockValues the block values
     * @return the builder
     */
    public Builder blockValues(final BlockValues blockValues) {
      this.blockValues = blockValues;
      return this;
    }

    /**
     * Sets Is static.
     *
     * @param isStatic the is static
     * @return the builder
     */
    public Builder isStatic(final boolean isStatic) {
      this.isStatic = isStatic;
      return this;
    }

    /**
     * Sets Max stack size. A frame on EVM v2 ignores it and always uses {@link
     * MessageFrame#DEFAULT_MAX_STACK_SIZE}.
     *
     * @param maxStackSize the max stack size
     * @return the builder
     */
    public Builder maxStackSize(final int maxStackSize) {
      this.maxStackSize = maxStackSize;
      return this;
    }

    /**
     * Sets Completer.
     *
     * @param completer the completer
     * @return the builder
     */
    public Builder completer(final Consumer<MessageFrame> completer) {
      this.completer = completer;
      return this;
    }

    /**
     * Sets Mining beneficiary.
     *
     * @param miningBeneficiary the mining beneficiary
     * @return the builder
     */
    public Builder miningBeneficiary(final Address miningBeneficiary) {
      this.miningBeneficiary = miningBeneficiary;
      return this;
    }

    /**
     * Sets Block hash lookup.
     *
     * @param blockHashLookup the block hash lookup
     * @return the builder
     */
    public Builder blockHashLookup(final BlockHashLookup blockHashLookup) {
      this.blockHashLookup = blockHashLookup;
      return this;
    }

    /**
     * Sets Context variables.
     *
     * @param contextVariables the context variables
     * @return the builder
     */
    public Builder contextVariables(final Map<String, Object> contextVariables) {
      this.contextVariables = contextVariables;
      return this;
    }

    /**
     * Sets Reason.
     *
     * @param reason the reason
     * @return the builder
     */
    public Builder reason(final Bytes reason) {
      this.reason = Optional.ofNullable(reason);
      return this;
    }

    /**
     * Sets EIP 2930 Access list warm addresses.
     *
     * @param accessListWarmAddresses the access list warm addresses
     * @return the builder
     */
    public Builder eip2930AccessListWarmAddresses(final Set<Address> accessListWarmAddresses) {
      this.eip2930AccessListWarmAddresses = accessListWarmAddresses;
      return this;
    }

    /**
     * Sets EIP 2930 Access list warm storage.
     *
     * @param accessListWarmStorage the access list warm storage
     * @return the builder
     */
    public Builder eip2930AccessListWarmStorage(
        final Set<AddressStorageSlotKey> accessListWarmStorage) {
      this.eip2930AccessListWarmStorage = accessListWarmStorage;
      return this;
    }

    /**
     * Sets EIP 7928 access list to record account and storage accesses.
     *
     * @param eip7928AccessList access list to record account and storage accesses
     * @return the builder
     */
    public Builder eip7928AccessList(final Eip7928AccessList eip7928AccessList) {
      this.eip7928AccessList = Optional.of(eip7928AccessList);
      return this;
    }

    /**
     * Sets versioned hashes list.
     *
     * @param versionedHashes the Optional list of versioned hashes
     * @return the builder
     */
    public Builder versionedHashes(final Optional<List<VersionedHash>> versionedHashes) {
      this.versionedHashes = versionedHashes;
      return this;
    }

    /**
     * Sets whether the experimental EVM v2 (long[] stack) runs the frame. A frame built for EVM v2
     * has no v1 stack. A child frame runs on the interpreter of its parent, so it is built for EVM
     * v2 when its parent runs on it, whatever this is set to.
     *
     * @param enableEvmV2 true to enable EVM v2
     * @return the builder
     */
    public Builder enableEvmV2(final boolean enableEvmV2) {
      this.enableEvmV2 = enableEvmV2;
      return this;
    }

    /**
     * EIP-8037: initial state-gas reservoir for the transaction's top-level frame. Ignored for
     * child frames (they inherit the parent's {@link TxContext}). Default 0.
     *
     * @param initialStateGasReservoir the reservoir value at frame entry
     * @return the builder
     */
    public Builder initialStateGasReservoir(final long initialStateGasReservoir) {
      this.initialStateGasReservoir = initialStateGasReservoir;
      return this;
    }

    /**
     * Sets the tracer observing the transaction this frame belongs to. Ignored for child frames:
     * they inherit the parent's {@link TxContext}, which holds the tracer for the whole
     * transaction. Defaults to {@link OperationTracer#NO_TRACING}.
     *
     * @param operationTracer the tracer, never null
     * @return the builder
     */
    public Builder operationTracer(final OperationTracer operationTracer) {
      this.operationTracer = operationTracer;
      return this;
    }

    /**
     * Injects an existing {@link TxContext} into a top-level frame, so several sequential top-level
     * frames can share one transaction-scoped context (EIP-8141 frame transactions). The caller
     * manages warm-address seeding: unlike a normal top frame, neither the contract nor the sender
     * is auto-warmed, per EIP-8141 ("being a frame target does not warm an address").
     *
     * @param txContext the transaction context to share
     * @return the builder
     */
    public Builder txContext(final TxContext txContext) {
      this.existingTxContext = txContext;
      return this;
    }

    private void validate() {
      if (parentMessageFrame == null) {
        checkState(worldUpdater != null, "Missing message frame world updater");
        checkState(originator != null, "Missing message frame originator");
        checkState(gasPrice != null, "Missing message frame getGasRemaining price");
        checkState(blobGasPrice != null, "Missing message frame blob gas price");
        checkState(blockValues != null, "Missing message frame block header");
        checkState(miningBeneficiary != null, "Missing mining beneficiary");
        checkState(blockHashLookup != null, "Missing block hash lookup");
        checkState(operationTracer != null, "Missing operation tracer");
      }
      checkState(type != null, "Missing message frame type");
      checkState(initialGas != null, "Missing message frame initial getGasRemaining");
      checkState(address != null, "Missing message frame recipient");
      checkState(contract != null, "Missing message frame contract");
      checkState(inputData != null, "Missing message frame input data");
      checkState(sender != null, "Missing message frame sender");
      checkState(value != null, "Missing message frame value");
      checkState(apparentValue != null, "Missing message frame apparent value");
      checkState(code != null, "Missing message frame code");
      checkState(completer != null, "Missing message frame completer");
    }

    /**
     * Build MessageFrame.
     *
     * @return instance of MessageFrame
     */
    public MessageFrame build() {
      validate();

      WorldUpdater updater;
      boolean newStatic;
      TxContext newTxContext;
      boolean newEnableEvmV2;

      if (parentMessageFrame == null && existingTxContext != null) {
        newTxContext = existingTxContext;
        updater = worldUpdater;
        newStatic = isStatic;
        MessageFrame injectedFrame =
            new MessageFrame(
                enableEvmV2,
                type,
                updater,
                initialGas,
                address,
                contract,
                inputData,
                sender,
                value,
                apparentValue,
                code,
                newStatic,
                completer,
                contextVariables == null ? Map.of() : contextVariables,
                reason,
                newTxContext,
                eip7928AccessList);
        newTxContext.messageFrameStack().addFirst(injectedFrame);
        return injectedFrame;
      }

      if (parentMessageFrame == null) {
        HashSet<Address> warmedUpAddresses = new HashSet<>();
        warmedUpAddresses.add(contract);
        newTxContext =
            TxContext.forTransaction(
                blockHashLookup,
                maxStackSize,
                UndoSet.of(warmedUpAddresses),
                originator,
                gasPrice,
                blobGasPrice,
                blockValues,
                miningBeneficiary,
                versionedHashes,
                initialStateGasReservoir,
                operationTracer);
        updater = worldUpdater;
        newStatic = isStatic;
        newEnableEvmV2 = enableEvmV2;
      } else {
        newTxContext = parentMessageFrame.txContext;
        updater = parentMessageFrame.getWorldUpdater().updater();
        newStatic = isStatic || parentMessageFrame.isStatic;
        newEnableEvmV2 = parentMessageFrame.runsOnEvmV2();
        parentMessageFrame.warmUpAddress(contract);
      }

      MessageFrame messageFrame =
          new MessageFrame(
              newEnableEvmV2,
              type,
              updater,
              initialGas,
              address,
              contract,
              inputData,
              sender,
              value,
              apparentValue,
              code,
              newStatic,
              completer,
              contextVariables == null ? Map.of() : contextVariables,
              reason,
              newTxContext,
              eip7928AccessList);
      newTxContext.messageFrameStack().addFirst(messageFrame);
      // EIP-2929 warms the transaction sender. A child frame's sender is the caller (or, for
      // DELEGATECALL, the caller's sender) and is never warmed by the call itself: in an ordinary
      // transaction it is already warm, and in an EIP-8141 frame it may be ENTRY_POINT or a proof
      // frame's verifier, which must stay cold.
      if (parentMessageFrame == null) {
        messageFrame.warmUpAddress(sender);
      }
      for (Address a : eip2930AccessListWarmAddresses) {
        messageFrame.warmUpAddress(a);
      }
      messageFrame.warmUpStorage(eip2930AccessListWarmStorage);
      return messageFrame;
    }
  }
}
