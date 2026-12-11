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
package org.hyperledger.besu.evmtool;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BenchmarkSubCommandTest {

  @ParameterizedTest
  @CsvSource({"4000000000, 4000 MHz", "2500000000, 2500 MHz", "-1, unknown"})
  void formatsMaxCpuFrequency(final long frequencyHz, final String expected) {
    assertThat(BenchmarkSubCommand.formatMaxCpuFrequency(frequencyHz)).isEqualTo(expected);
  }
}
