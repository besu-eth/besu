/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.evmtool.benchmarks;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Optional;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BenchmarkExecutorTest {

  @ParameterizedTest
  @CsvSource({
    ", , , 1",
    ", 100, , 2147483647",
    "100, , , 1",
    "100, 100, , 2147483647",
    ", , 5, 5",
    "100, 100, 5, 5"
  })
  void reportsExecutionTimeLimit(
      final Integer warmIterations,
      final Integer execIterations,
      final Integer execTime,
      final double expectedSeconds) {
    final BenchmarkConfig config =
        new BenchmarkConfig(
            false,
            false,
            Optional.empty(),
            Optional.empty(),
            Optional.ofNullable(execIterations),
            Optional.ofNullable(execTime),
            Optional.ofNullable(warmIterations),
            Optional.empty(),
            false);
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (final PrintStream stream = new PrintStream(output, false, UTF_8)) {
      final BenchmarkExecutor executor = new SHA256Benchmark(stream, config);
      executor.logPrecompilePerformance("sample", 1, 1.0);
    }

    assertThat(output.toString(UTF_8).lines()).contains("--exec-time=" + expectedSeconds + "s");
  }
}
