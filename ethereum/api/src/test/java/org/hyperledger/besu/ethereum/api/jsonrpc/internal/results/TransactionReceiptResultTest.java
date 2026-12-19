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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.query.TransactionReceiptWithMetadata;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

public class TransactionReceiptResultTest {

  @Test
  public void frameTransactionEffectiveGasPriceIsBaseFeePlusTip() {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .createTransaction(new BlockDataGenerator().generateKeyPair());

    final TransactionReceiptStatusResult result =
        new TransactionReceiptStatusResult(
            TransactionReceiptWithMetadata.create(
                new TransactionReceipt(1, 21_000L, List.of(), Optional.empty()),
                frameTx,
                frameTx.getHash(),
                0,
                21_000L,
                Optional.of(Wei.of(7L)),
                Hash.ZERO,
                0L,
                1L,
                Optional.empty(),
                Optional.empty(),
                0));

    // the base fee of 7 plus the full tip of 500
    assertThat(result.getEffectiveGasPrice()).isEqualTo("0x1fb");
  }

  @Test
  public void frameTransactionEffectiveGasPriceIncludesBlobFeeInRequiredFee() {
    // required = 100,000 * 10 gwei + 131,072 * 1 gwei; the budget leaves 1 gwei per gas for a tip
    final TransactionReceiptStatusResult result =
        frameReceiptResult(Optional.of(131_072L), Optional.of(gwei(1)));

    // 10 gwei base fee + 1 gwei tip, below the 2 gwei max priority fee
    assertThat(result.getEffectiveGasPrice()).isEqualTo("0x28fa6ae00");
  }

  @Test
  public void frameTransactionEffectiveGasPriceWithoutBlobsPaysFullTip() {
    final TransactionReceiptStatusResult result =
        frameReceiptResult(Optional.of(0L), Optional.of(gwei(1)));

    // 10 gwei base fee + the full 2 gwei tip
    assertThat(result.getEffectiveGasPrice()).isEqualTo("0x2cb417800");
  }

  private static TransactionReceiptStatusResult frameReceiptResult(
      final Optional<Long> blobGasUsed, final Optional<Wei> blobGasPrice) {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .gasLimit(100_000L)
            .maxPriorityFeePerGas(Optional.of(gwei(2)))
            .maxFee(Optional.of(gwei(100_000L * 10 + 131_072L + 100_000L)))
            .createTransaction(new BlockDataGenerator().generateKeyPair());

    return new TransactionReceiptStatusResult(
        TransactionReceiptWithMetadata.create(
            new TransactionReceipt(1, 21_000L, List.of(), Optional.empty()),
            frameTx,
            frameTx.getHash(),
            0,
            21_000L,
            Optional.of(gwei(10)),
            Hash.ZERO,
            0L,
            1L,
            blobGasUsed,
            blobGasPrice,
            0));
  }

  private static Wei gwei(final long amount) {
    return Wei.of(amount * 1_000_000_000L);
  }
}
