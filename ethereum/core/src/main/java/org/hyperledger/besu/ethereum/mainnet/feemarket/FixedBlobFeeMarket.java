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
package org.hyperledger.besu.ethereum.mainnet.feemarket;

import org.hyperledger.besu.datatypes.Wei;

/**
 * The {@code fixedBaseFee} fee market for forks with blobs. Like {@link ZeroBlobFeeMarket}, it only
 * reports that it implements blob fees, so blocks carry the blob gas fields. The blob base fee
 * stays 0, as with {@link FixedBaseFeeMarket}.
 */
public class FixedBlobFeeMarket extends FixedBaseFeeMarket {

  FixedBlobFeeMarket(final long londonForkBlockNumber, final Wei fixedBaseFee) {
    super(londonForkBlockNumber, fixedBaseFee);
  }

  @Override
  public boolean implementsBlobFee() {
    return true;
  }
}
