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
package org.hyperledger.besu.ethereum.core.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class QuantityJsonTest {

  @Test
  void parseUint64AcceptsCanonicalHex() {
    assertThat(QuantityJson.parseUint64("0x0")).isEqualTo(0L);
    assertThat(QuantityJson.parseUint64("0x6ae89c4e")).isEqualTo(0x6ae89c4eL);
    assertThat(QuantityJson.parseUint64("0xffffffffffffffff")).isEqualTo(-1L);
  }

  @Test
  void parseUint64AcceptsUpperCaseHexDigits() {
    assertThat(QuantityJson.parseUint64("0xDEAD")).isEqualTo(0xdeadL);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "1793629250",
        "6ae89c4e",
        "0X6ae89c4e",
        "0x06ae89c4e",
        "0x",
        "0x10000000000000000",
        ""
      })
  void parseUint64RejectsNonQuantity(final String value) {
    assertThatThrownBy(() -> QuantityJson.parseUint64(value))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid QUANTITY");
  }

  @Test
  void parseUint64RejectsNull() {
    assertThatThrownBy(() -> QuantityJson.parseUint64(null))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
