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
package org.hyperledger.besu.ethereum.transaction.exceptions;

/**
 * An enumeration of errors that can occur during a block state call.
 *
 * <p>These errors are returned as JSON-RPC errors.
 */
public enum BlockStateCallError {
  /** No block state calls. */
  EMPTY_BLOCK_STATE_CALLS(-32602, "empty input"),
  /** Too many block calls. */
  TOO_MANY_BLOCK_CALLS(-38026, "Too many block calls"),
  /** The block number is not ascending. */
  BLOCK_NUMBERS_NOT_ASCENDING(-38020, "Block numbers are not ascending"),
  /** The timestamp is not ascending. */
  TIMESTAMPS_NOT_ASCENDING(-38021, "Timestamps are not ascending"),
  /** Invalid precompile address. */
  INVALID_PRECOMPILE_ADDRESS(-32000, "Invalid precompile address"),
  /** Move precompile target is the source address. */
  PRECOMPILE_MOVE_TO_SELF(-38022, "MovePrecompileToAddress referenced itself in replacement"),
  /** Difficulty override of a block after the merge. */
  DIFFICULTY_OVERRIDE_AFTER_MERGE(-32602, "Difficulty override is not allowed after the merge"),
  /** Duplicated move precompile target. */
  DUPLICATED_PRECOMPILE_TARGET(-38023, "Duplicated move precompile target"),
  /** Transaction nonce is too low. */
  NONCE_TOO_LOW(-38010, "Nonce too low"),
  /** Transaction nonce is too high. */
  NONCE_TOO_HIGH(-38011, "Nonce too high"),
  /** Block gas limit exceeded by the block's transactions. */
  BLOCK_GAS_LIMIT_EXCEEDED(-38015, "Transaction gas exceeds block gas limit"),
  /** Upfront cost exceeds balance. */
  UPFRONT_COST_EXCEEDS_BALANCE(-38014, "Upfront cost exceeds balance"),
  /** Gas price too low. */
  GAS_PRICE_TOO_LOW(-32602, "Gas price too low"),
  /** Max fee per gas is below the block base fee. */
  GAS_PRICE_BELOW_BASE_FEE(-38012, "BaseFeePerGas too low"),
  /** Transaction gas limit exceeds the EIP-7825 cap. */
  TRANSACTION_GAS_LIMIT_TOO_HIGH(-32602, "Transaction gas limit too high"),
  /** Intrinsic gas exceeds gas limit. */
  INTRINSIC_GAS_EXCEEDS_GAS_LIMIT(-38013, "Intrinsic gas exceeds gas limit"),
  /** Init code is larger than the maximum init code size. */
  MAX_INIT_CODE_SIZE_EXCEEDED(-38025, "Max init code size exceeded"),
  /** Max priority fee per gas is greater than max fee per gas. */
  MAX_PRIORITY_FEE_PER_GAS_EXCEEDS_MAX_FEE_PER_GAS(
      -32602, "Max priority fee per gas exceeds max fee per gas"),
  /** Transaction chain id is not the chain id of this node. */
  WRONG_CHAIN_ID(-32000, "Wrong chain id"),
  /** Unknown error. */
  UNKNOWN(-32603, "Internal error"),
  /** Empty simulation result. */
  EMPTY_SIMULATION_RESULT(-32602, "Transaction simulation returned no result");

  private final int code;
  private final String message;

  /**
   * Create a new BlockStateCallError.
   *
   * @param code The error code.
   * @param message The error message.
   */
  BlockStateCallError(final int code, final String message) {
    this.code = code;
    this.message = message;
  }

  /**
   * Returns the error code.
   *
   * @return The error code.
   */
  public int getCode() {
    return code;
  }

  /**
   * Returns the error message.
   *
   * @return The error message.
   */
  public String getMessage() {
    return message;
  }
}
