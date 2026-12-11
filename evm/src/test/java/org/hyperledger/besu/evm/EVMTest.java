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
package org.hyperledger.besu.evm;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.util.function.Function;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class EVMTest {

  static Stream<Arguments> delegationIndicators() {
    final Function<EvmConfiguration, EVM> prague = MainnetEVMs::prague;
    final Function<EvmConfiguration, EVM> amsterdam = MainnetEVMs::amsterdam;
    final Function<EvmConfiguration, EVM> bogota = MainnetEVMs::bogota;
    return Stream.of(
        Arguments.of("prague", prague, "ef0100", true),
        Arguments.of("prague", prague, "ef0101", false),
        Arguments.of("amsterdam", amsterdam, "ef0100", true),
        Arguments.of("amsterdam", amsterdam, "ef0101", false),
        Arguments.of("bogota", bogota, "ef0100", true),
        Arguments.of("bogota", bogota, "ef0101", true),
        Arguments.of("bogota", bogota, "ef0102", false));
  }

  /** EIP-7851 adds the 0xef0101 prefix in Bogota; before then it is ordinary code. */
  @ParameterizedTest(name = "{0}: {2}")
  @MethodSource("delegationIndicators")
  void isDelegationIndicatorFollowsTheFork(
      final String fork,
      final Function<EvmConfiguration, EVM> evm,
      final String prefix,
      final boolean expected) {
    final Bytes code = Bytes.fromHexString(prefix + "d1".repeat(Address.SIZE));

    assertThat(evm.apply(EvmConfiguration.DEFAULT).isDelegationIndicator(code)).isEqualTo(expected);
  }
}
