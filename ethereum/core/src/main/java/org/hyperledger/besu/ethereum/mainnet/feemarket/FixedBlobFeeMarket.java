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
package org.hyperledger.besu.ethereum.mainnet.feemarket;

import org.hyperledger.besu.datatypes.Wei;

import java.util.Optional;

/**
 * A blob fee market whose base fee per gas is fixed, for the {@code fixedBaseFee} genesis option on
 * forks with blobs. Only the base fee is fixed; the blob base fee follows EIP-4844.
 */
public class FixedBlobFeeMarket extends BlobFeeMarket {

  FixedBlobFeeMarket(
      final long londonForkBlockNumber, final Wei fixedBaseFee, final long baseFeeUpdateFraction) {
    super(londonForkBlockNumber, Optional.of(fixedBaseFee), baseFeeUpdateFraction);
  }

  @Override
  public Wei computeBaseFee(
      final long blockNumber,
      final Wei parentBaseFee,
      final long parentBlockGasUsed,
      final long targetGasUsed) {
    return baseFeeInitialValue;
  }

  @Override
  public ValidationMode baseFeeValidationMode(final long blockNumber) {
    return ValidationMode.NONE;
  }
}
