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
package org.hyperledger.besu.ethereum.transaction;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.BLOCK_NUMBERS_NOT_ASCENDING;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.EMPTY_BLOCK_STATE_CALLS;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.INVALID_PRECOMPILE_ADDRESS;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.PRECOMPILE_MOVE_TO_SELF;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.TIMESTAMPS_NOT_ASCENDING;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.TOO_MANY_BLOCK_CALLS;

import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StateOverride;
import org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public class BlockSimulationParameter {
  private static final int MAX_BLOCK_CALL_SIZE = 256;
  static final BlockSimulationParameter EMPTY = new BlockSimulationParameterBuilder().build();

  final List<? extends BlockStateCall> blockStateCalls;
  private final boolean validation;
  private final boolean enforceConsensusGasLimit;
  private final boolean traceTransfers;
  private final boolean returnFullTransactions;
  private final boolean returnTrieLog;
  private final SECPSignature fakeSignature;

  public BlockSimulationParameter(
      final List<? extends BlockStateCall> blockStateCalls,
      final boolean validation,
      final boolean traceTransfers,
      final boolean returnFullTransactions) {
    this(blockStateCalls, validation, traceTransfers, returnFullTransactions, false);
  }

  public BlockSimulationParameter(
      final List<? extends BlockStateCall> blockStateCalls,
      final boolean validation,
      final boolean traceTransfers,
      final boolean returnFullTransactions,
      final boolean returnTrieLog) {
    this(
        blockStateCalls,
        validation,
        false,
        traceTransfers,
        returnFullTransactions,
        returnTrieLog,
        new SECPSignature(BigInteger.ZERO, BigInteger.ZERO, (byte) 0));
  }

  public BlockSimulationParameter(
      final List<? extends BlockStateCall> blockStateCalls,
      final boolean validation,
      final boolean enforceConsensusGasLimit,
      final boolean traceTransfers,
      final boolean returnFullTransactions,
      final boolean returnTrieLog,
      final SECPSignature fakeSignature) {
    checkNotNull(blockStateCalls);
    this.blockStateCalls = blockStateCalls;
    this.validation = validation;
    this.enforceConsensusGasLimit = enforceConsensusGasLimit;
    this.traceTransfers = traceTransfers;
    this.returnFullTransactions = returnFullTransactions;
    this.returnTrieLog = returnTrieLog;
    this.fakeSignature = fakeSignature;
  }

  public List<? extends BlockStateCall> getBlockStateCalls() {
    return blockStateCalls;
  }

  public boolean isValidation() {
    return validation;
  }

  public boolean isEnforceConsensusGasLimit() {
    return enforceConsensusGasLimit;
  }

  public boolean isTraceTransfers() {
    return traceTransfers;
  }

  public boolean isReturnFullTransactions() {
    return returnFullTransactions;
  }

  public boolean isReturnTrieLog() {
    return returnTrieLog;
  }

  public SECPSignature getFakeSignature() {
    return fakeSignature;
  }

  public Optional<BlockStateCallError> validate(final Set<Address> validPrecompileAddresses) {
    if (blockStateCalls.isEmpty()) {
      return Optional.of(EMPTY_BLOCK_STATE_CALLS);
    }
    if (blockStateCalls.size() > MAX_BLOCK_CALL_SIZE) {
      return Optional.of(TOO_MANY_BLOCK_CALLS);
    }

    Optional<BlockStateCallError> blockNumberError = validateBlockNumbers();
    if (blockNumberError.isPresent()) {
      return blockNumberError;
    }

    Optional<BlockStateCallError> timestampError = validateTimestamps();
    if (timestampError.isPresent()) {
      return timestampError;
    }

    return validateStateOverrides(validPrecompileAddresses);
  }

  private Optional<BlockStateCallError> validateBlockNumbers() {
    long previousBlockNumber = -1;
    for (BlockStateCall call : blockStateCalls) {
      Optional<Long> blockNumberOverride = call.getBlockOverrides().getBlockNumber();
      if (blockNumberOverride.isPresent()) {
        long currentBlockNumber = blockNumberOverride.get();
        if (currentBlockNumber <= previousBlockNumber) {
          return Optional.of(BLOCK_NUMBERS_NOT_ASCENDING);
        }
        previousBlockNumber = currentBlockNumber;
      }
    }
    return Optional.empty();
  }

  private Optional<BlockStateCallError> validateTimestamps() {
    Optional<Long> previousTimestamp = Optional.empty();
    for (BlockStateCall call : blockStateCalls) {
      final Optional<Long> timestamp = call.getBlockOverrides().getTimestamp();
      if (timestamp.isEmpty()) {
        continue;
      }
      if (previousTimestamp.isPresent()
          && Long.compareUnsigned(timestamp.get(), previousTimestamp.get()) <= 0) {
        return Optional.of(TIMESTAMPS_NOT_ASCENDING);
      }
      previousTimestamp = timestamp;
    }
    return Optional.empty();
  }

  private Optional<BlockStateCallError> validateStateOverrides(
      final Set<Address> validPrecompileAddresses) {
    for (BlockStateCall call : blockStateCalls) {
      if (call.getStateOverrideMap().isPresent()) {
        var stateOverrideMap = call.getStateOverrideMap().get();
        for (Address stateOverride : stateOverrideMap.keySet()) {
          final StateOverride override = stateOverrideMap.get(stateOverride);
          if (override.getMovePrecompileToAddress().isPresent()) {
            if (!validPrecompileAddresses.contains(stateOverride)) {
              return Optional.of(INVALID_PRECOMPILE_ADDRESS);
            }
            if (override.getMovePrecompileToAddress().get().equals(stateOverride)) {
              return Optional.of(PRECOMPILE_MOVE_TO_SELF);
            }
          }
        }
      }
    }
    return Optional.empty();
  }

  public static class BlockSimulationParameterBuilder {
    private List<? extends BlockStateCall> blockStateCalls = List.of();
    private boolean validation = false;
    private boolean enforceConsensusGasLimit = false;
    private boolean traceTransfers = false;
    private boolean returnFullTransactions = false;
    private boolean returnTrieLog = false;
    private SECPSignature fakeSignature =
        new SECPSignature(BigInteger.ZERO, BigInteger.ZERO, (byte) 0);

    public BlockSimulationParameterBuilder blockStateCalls(
        final List<? extends BlockStateCall> blockStateCalls) {
      this.blockStateCalls = blockStateCalls;
      return this;
    }

    public BlockSimulationParameterBuilder validation(final boolean validation) {
      this.validation = validation;
      return this;
    }

    public BlockSimulationParameterBuilder enforceConsensusGasLimit(
        final boolean enforceConsensusGasLimit) {
      this.enforceConsensusGasLimit = enforceConsensusGasLimit;
      return this;
    }

    public BlockSimulationParameterBuilder traceTransfers(final boolean traceTransfers) {
      this.traceTransfers = traceTransfers;
      return this;
    }

    public BlockSimulationParameterBuilder returnFullTransactions(
        final boolean returnFullTransactions) {
      this.returnFullTransactions = returnFullTransactions;
      return this;
    }

    public BlockSimulationParameterBuilder returnTrieLog(final boolean returnTrieLog) {
      this.returnTrieLog = returnTrieLog;
      return this;
    }

    public BlockSimulationParameterBuilder fakeSignature(final SECPSignature fakeSignature) {
      this.fakeSignature = fakeSignature;
      return this;
    }

    public BlockSimulationParameter build() {
      return new BlockSimulationParameter(
          blockStateCalls,
          validation,
          enforceConsensusGasLimit,
          traceTransfers,
          returnFullTransactions,
          returnTrieLog,
          fakeSignature);
    }
  }
}
