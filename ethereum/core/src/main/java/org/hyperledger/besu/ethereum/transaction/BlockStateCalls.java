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

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError;
import org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallException;
import org.hyperledger.besu.plugin.data.BlockOverrides;

import java.util.ArrayList;
import java.util.List;

/**
 * A class that manages a chain of BlockStateCalls. It fills gaps between blocks and sets the
 * correct block number and timestamp when they are not set.
 */
public class BlockStateCalls {
  private static final long MAX_BLOCK_CALL_SIZE = 256;

  /**
   * Normalizes a list of BlockStateCalls by filling gaps and setting the correct block number and
   * timestamp.
   *
   * @param blockStateCalls the list of BlockStateCalls to normalize
   * @param header the initial block header
   * @param timestampStepSeconds takes the candidate number, preceding timestamp, and preceding
   *     effective difficulty, and returns the step in seconds
   * @return a normalized list of BlockStateCalls
   */
  public static List<BlockStateCall> fillBlockStateCalls(
      final List<? extends BlockStateCall> blockStateCalls,
      final BlockHeader header,
      final TimestampStep timestampStepSeconds) {
    checkBlockNumbersWithinLimit(blockStateCalls, header);
    List<BlockStateCall> filledCalls = new ArrayList<>();
    long currentBlock = header.getNumber();
    long currentTimestamp = header.getTimestamp();
    Difficulty currentDifficulty = header.getDifficulty();
    for (BlockStateCall blockStateCall : blockStateCalls) {
      long nextBlockNumber =
          blockStateCall.getBlockOverrides().getBlockNumber().orElse(currentBlock + 1);
      List<BlockStateCall> intermediateBlocks =
          generateIntermediateBlocks(
              nextBlockNumber,
              currentBlock,
              currentTimestamp,
              currentDifficulty,
              timestampStepSeconds);
      // Add intermediate blocks
      for (BlockStateCall intermediateBlock : intermediateBlocks) {
        add(filledCalls, intermediateBlock, currentBlock, currentTimestamp);
        currentBlock = intermediateBlock.getBlockOverrides().getBlockNumber().orElseThrow();
        currentTimestamp = intermediateBlock.getBlockOverrides().getTimestamp().orElseThrow();
      }
      // set the block number and timestamp if they are not set
      if (blockStateCall.getBlockOverrides().getBlockNumber().isEmpty()) {
        blockStateCall.getBlockOverrides().setBlockNumber(currentBlock + 1);
      }
      if (blockStateCall.getBlockOverrides().getTimestamp().isEmpty()) {
        blockStateCall
            .getBlockOverrides()
            .setTimestamp(
                currentTimestamp
                    + timestampStepSeconds.seconds(
                        currentBlock + 1, currentTimestamp, currentDifficulty));
      }
      // Add the current block
      add(filledCalls, blockStateCall, currentBlock, currentTimestamp);
      currentBlock = blockStateCall.getBlockOverrides().getBlockNumber().orElseThrow();
      currentTimestamp = blockStateCall.getBlockOverrides().getTimestamp().orElseThrow();
      currentDifficulty =
          blockStateCall
              .getBlockOverrides()
              .getDifficulty()
              .map(Difficulty::of)
              .orElse(currentDifficulty);
    }
    return filledCalls;
  }

  private static void add(
      final List<BlockStateCall> blockStateCalls,
      final BlockStateCall blockStateCall,
      final long currentBlockNumber,
      final long currentTimestamp) {
    long blockNumber = blockStateCall.getBlockOverrides().getBlockNumber().orElseThrow();
    long timestamp = blockStateCall.getBlockOverrides().getTimestamp().orElseThrow();
    if (blockNumber <= currentBlockNumber) {
      throw new BlockStateCallException(
          String.format(
              "Block number is invalid. Trying to add a call at block number %s, while current block number is %s.",
              blockNumber, currentBlockNumber),
          BlockStateCallError.BLOCK_NUMBERS_NOT_ASCENDING);
    }
    if (timestamp <= currentTimestamp) {
      throw new BlockStateCallException(
          String.format(
              "Timestamp is invalid. Trying to add a call at timestamp %s, while current timestamp is %s.",
              timestamp, currentTimestamp),
          BlockStateCallError.TIMESTAMPS_NOT_ASCENDING);
    }
    blockStateCalls.add(blockStateCall);
  }

  private static List<BlockStateCall> generateIntermediateBlocks(
      final long targetBlockNumber,
      final long startBlockNumber,
      final long startTimestamp,
      final Difficulty startDifficulty,
      final TimestampStep timestampStepSeconds) {
    List<BlockStateCall> intermediateBlocks = new ArrayList<>();
    long currentTimestamp = startTimestamp;
    Difficulty currentDifficulty = startDifficulty;
    // counts up to the target rather than subtracting from it, which could overflow: a target
    // below the start generates nothing, and the ascending check rejects it
    for (long nextBlockNumber = startBlockNumber + 1;
        nextBlockNumber < targetBlockNumber;
        nextBlockNumber++) {
      long nextTimestamp =
          currentTimestamp
              + timestampStepSeconds.seconds(nextBlockNumber, currentTimestamp, currentDifficulty);
      var nextBlockOverrides =
          BlockOverrides.builder().blockNumber(nextBlockNumber).timestamp(nextTimestamp).build();
      intermediateBlocks.add(new BlockStateCall(nextBlockOverrides));
      currentTimestamp = nextTimestamp;
    }
    return intermediateBlocks;
  }

  /**
   * Rejects the calls if any block they produce, by its own number or the one implied by its
   * position, is past the limit. Checks each block number on its own, so a large number cannot wrap
   * around and pass, and no filler block is ever generated beyond the limit.
   */
  private static void checkBlockNumbersWithinLimit(
      final List<? extends BlockStateCall> blockStateCalls, final BlockHeader header) {
    final long limit = header.getNumber() + MAX_BLOCK_CALL_SIZE;
    long blockNumber = header.getNumber();
    for (BlockStateCall blockStateCall : blockStateCalls) {
      // blockNumber is at most limit here, so adding one cannot overflow
      blockNumber = blockStateCall.getBlockOverrides().getBlockNumber().orElse(blockNumber + 1);
      if (blockNumber > limit) {
        throw new BlockStateCallException(
            String.format(
                "Block number %d exceeds the limit of %d (header: %d + MAX_BLOCK_CALL_SIZE: %d)",
                blockNumber, limit, header.getNumber(), MAX_BLOCK_CALL_SIZE),
            BlockStateCallError.TOO_MANY_BLOCK_CALLS);
      }
    }
  }
}
