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
package org.hyperledger.besu.ethereum.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.transaction.exceptions.BlockStateCallError.TIMESTAMPS_NOT_ASCENDING;

import org.hyperledger.besu.ethereum.transaction.BlockSimulationParameter.BlockSimulationParameterBuilder;
import org.hyperledger.besu.plugin.data.BlockOverrides;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BlockSimulationParameterTest {
  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, -1L})
  void shouldAcceptFirstTimestampAboveSignedLongMax(final long timestamp) {
    var parameter =
        new BlockSimulationParameterBuilder().blockStateCalls(List.of(at(timestamp))).build();

    assertThat(parameter.validate(Set.of())).isEmpty();
  }

  @Test
  void shouldAcceptIncreasingTimestampsAcrossSignedBoundary() {
    var parameter =
        new BlockSimulationParameterBuilder()
            .blockStateCalls(List.of(at(Long.MAX_VALUE), at(Long.MIN_VALUE), at(-1L)))
            .build();

    assertThat(parameter.validate(Set.of())).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, Long.MAX_VALUE})
  void shouldRejectEqualOrEarlierTimestampAfterOmittedTime(final long timestamp) {
    var parameter =
        new BlockSimulationParameterBuilder()
            .blockStateCalls(List.of(at(Long.MIN_VALUE), at(null), at(timestamp)))
            .build();

    assertThat(parameter.validate(Set.of())).contains(TIMESTAMPS_NOT_ASCENDING);
  }

  private static BlockStateCall at(final Long timestamp) {
    return new BlockStateCall(BlockOverrides.builder().timestamp(timestamp).build());
  }
}
