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
package org.hyperledger.besu.datatypes.parameters;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class UnsignedLongParameterTest {

  @Test
  void acceptsNonNegativeNumbers() {
    assertThat(new UnsignedLongParameter(0L).getValue()).isEqualTo(0L);
    assertThat(new UnsignedLongParameter(Long.MAX_VALUE).getValue()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void rejectsNegativeNumbers() {
    assertThatThrownBy(() -> new UnsignedLongParameter(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("negative value -1 for an unsigned quantity");
    assertThatThrownBy(() -> new UnsignedLongParameter(Long.MIN_VALUE))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void readsHexQuantitiesOfTwoToThe63AndMoreAsUnsigned() {
    assertThat(new UnsignedLongParameter("0x8000000000000000").getValue())
        .isEqualTo(Long.MIN_VALUE);
    assertThat(new UnsignedLongParameter("0xffffffffffffffff").getValue()).isEqualTo(-1L);
  }
}
