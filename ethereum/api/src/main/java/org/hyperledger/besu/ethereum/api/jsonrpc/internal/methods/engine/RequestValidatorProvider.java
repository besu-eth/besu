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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.engine;

import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestsValidator;

import java.util.Optional;

public class RequestValidatorProvider {

  public static RequestsValidator getRequestsValidator(
      final ProtocolSchedule protocolSchedule, final long blockTimestamp, final long blockNumber) {
    final BlockHeader blockHeader =
        BlockHeaderBuilder.createDefault()
            .timestamp(blockTimestamp)
            .number(scheduleBlockNumber(blockNumber))
            .buildBlockHeader();
    return Optional.ofNullable(protocolSchedule.getByBlockHeader(blockHeader))
        .map(ProtocolSpec::getRequestsValidator)
        .orElse(v -> true);
  }

  /**
   * Maps a payload's uint64 block number to the block number used to look up its protocol spec.
   *
   * <p>A block number above {@link Long#MAX_VALUE} is carried as a negative long, which the block
   * header builder rejects. It is past every block milestone just as {@link Long#MAX_VALUE} is, so
   * it maps to {@link Long#MAX_VALUE}.
   *
   * @param blockNumber the uint64 block number carried in a long
   * @return the block number, or {@link Long#MAX_VALUE} if it is above that value
   */
  static long scheduleBlockNumber(final long blockNumber) {
    return blockNumber < 0 ? Long.MAX_VALUE : blockNumber;
  }
}
