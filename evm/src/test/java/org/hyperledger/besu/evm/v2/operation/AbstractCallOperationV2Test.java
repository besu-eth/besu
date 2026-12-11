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
package org.hyperledger.besu.evm.v2.operation;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Wei;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AbstractCallOperationV2Test {

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "0x07",
    "0x0100000000000000000000000000000000000000000000000000000000000000",
    "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
  })
  void readsTheValueOfACall(final String value) {
    assertThat(AbstractCallOperationV2.readCallValue(callStack(value), 3))
        .isEqualTo(Wei.wrap(Bytes32.fromHexStringLenient(value)));
  }

  @Test
  void readsNoValueAsTheSharedZero() {
    assertThat(AbstractCallOperationV2.readCallValue(callStack("0x00"), 3)).isSameAs(Wei.ZERO);
  }

  /** A stack whose third item from the top holds the value, and whose other items are not zero. */
  private static long[] callStack(final String value) {
    final long[] stack = new long[12];
    StackUtil.setBytes32(Bytes32.fromHexStringLenient(value), stack, 0);
    StackUtil.setBytes32(Bytes32.fromHexStringLenient("0xaa"), stack, 1);
    StackUtil.setBytes32(Bytes32.fromHexStringLenient("0xbb"), stack, 2);
    return stack;
  }
}
