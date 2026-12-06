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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;

import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class BlockStateCallExceptionTest {

  static Stream<Arguments> invalidReasonCodes() {
    return Stream.of(
        Arguments.of(TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE, -38014),
        Arguments.of(TransactionInvalidReason.INSUFFICIENT_FUNDS_FOR_TRANSFER, -38014),
        Arguments.of(TransactionInvalidReason.UPFRONT_COST_EXCEEDS_UINT256, -38014),
        Arguments.of(TransactionInvalidReason.GAS_PRICE_TOO_LOW, -32602),
        Arguments.of(TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE, -38012),
        Arguments.of(TransactionInvalidReason.INTRINSIC_GAS_EXCEEDS_GAS_LIMIT, -38013),
        Arguments.of(TransactionInvalidReason.NONCE_TOO_LOW, -38010),
        Arguments.of(TransactionInvalidReason.NONCE_TOO_HIGH, -38011),
        Arguments.of(TransactionInvalidReason.INITCODE_TOO_LARGE, -38025),
        Arguments.of(
            TransactionInvalidReason.MAX_PRIORITY_FEE_PER_GAS_EXCEEDS_MAX_FEE_PER_GAS, -32602),
        Arguments.of(TransactionInvalidReason.WRONG_CHAIN_ID, -32000));
  }

  @ParameterizedTest
  @MethodSource("invalidReasonCodes")
  void mapsInvalidReasonToSpecErrorCode(
      final TransactionInvalidReason reason, final int expectedCode) {
    final BlockStateCallException exception =
        new BlockStateCallException("validation message", reason);

    assertThat(exception.getError().getCode()).isEqualTo(expectedCode);
    assertThat(exception.getMessage()).isEqualTo("validation message");
  }
}
