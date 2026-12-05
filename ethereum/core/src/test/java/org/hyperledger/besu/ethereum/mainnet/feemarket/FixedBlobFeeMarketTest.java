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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Wei;

import org.junit.jupiter.api.Test;

class FixedBlobFeeMarketTest {

  private static final long FORK_BLOCK = 0;
  private final BaseFeeMarket fixedBlobFeeMarket = FeeMarket.fixedBlobFee(FORK_BLOCK, Wei.of(7));

  @Test
  void implementsBlobFee() {
    assertThat(fixedBlobFeeMarket.implementsBlobFee()).isTrue();
  }

  @Test
  void baseFeeStaysFixed() {
    assertThat(fixedBlobFeeMarket.getInitialBasefee()).isEqualTo(Wei.of(7));
    assertThat(fixedBlobFeeMarket.computeBaseFee(1L, Wei.of(1000), 30_000_000L, 15_000_000L))
        .isEqualTo(Wei.of(7));
    assertThat(fixedBlobFeeMarket.computeBaseFee(1L, Wei.of(1), 0L, 15_000_000L))
        .isEqualTo(Wei.of(7));
    assertThat(fixedBlobFeeMarket.baseFeeValidationMode(FORK_BLOCK + 1))
        .isEqualTo(BaseFeeMarket.ValidationMode.NONE);
  }

  // Existing fixedBaseFee chains on Cancun price blobs at 0, so the blob base fee must not change.
  @Test
  void blobGasPriceStaysZeroAsWithFixedBaseFeeMarket() {
    final BaseFeeMarket fixedBaseFeeMarket = FeeMarket.fixedBaseFee(FORK_BLOCK, Wei.of(7));
    for (final long excessBlobGas : new long[] {0L, 10_000_000L, 100_000_000L}) {
      assertThat(fixedBlobFeeMarket.blobGasPricePerGas(BlobGas.of(excessBlobGas)))
          .isEqualTo(Wei.ZERO)
          .isEqualTo(fixedBaseFeeMarket.blobGasPricePerGas(BlobGas.of(excessBlobGas)));
    }
  }
}
