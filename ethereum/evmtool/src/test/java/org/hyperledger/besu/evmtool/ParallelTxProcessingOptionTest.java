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

import org.hyperledger.besu.ethereum.mainnet.parallelization.MainnetParallelBlockProcessor;
import org.hyperledger.besu.ethereum.referencetests.ReferenceTestProtocolSchedules;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import picocli.CommandLine;

/** The --parallel-tx-processing option of the block-test and engine-test fixture runners. */
class ParallelTxProcessingOptionTest {

  private static final String OPTION = "--parallel-tx-processing";

  static Stream<Object> runners() {
    return Stream.of(
        new BlockchainTestSubCommand(new EvmToolCommand()),
        new EngineTestSubCommand(new EvmToolCommand()));
  }

  @ParameterizedTest
  @MethodSource("runners")
  void runsTransactionsInParallelByDefault(final Object runner) {
    assertThat(parse(runner)).isTrue();
  }

  @ParameterizedTest
  @MethodSource("runners")
  void runsTransactionsSequentiallyWhenSetToFalse(final Object runner) {
    assertThat(parse(runner, OPTION + "=false")).isFalse();
  }

  @ParameterizedTest
  @MethodSource("runners")
  void runsTransactionsInParallelWhenSetToTrue(final Object runner) {
    assertThat(parse(runner, OPTION + "=true")).isTrue();
  }

  @Test
  void parallelSchedulesRunBlocksOnTheParallelBlockProcessor() {
    assertThat(
            ReferenceTestProtocolSchedules.cached(EvmConfiguration.DEFAULT, null, true)
                .geSpecByName("Prague")
                .getBlockProcessor())
        .isInstanceOf(MainnetParallelBlockProcessor.class);
    assertThat(
            ReferenceTestProtocolSchedules.cached(EvmConfiguration.DEFAULT, null, false)
                .geSpecByName("Prague")
                .getBlockProcessor())
        .isNotInstanceOf(MainnetParallelBlockProcessor.class);
  }

  private static boolean parse(final Object runner, final String... args) {
    final CommandLine commandLine = new CommandLine(runner);
    commandLine.parseArgs(args);
    return commandLine.getCommandSpec().findOption(OPTION).getValue();
  }
}
