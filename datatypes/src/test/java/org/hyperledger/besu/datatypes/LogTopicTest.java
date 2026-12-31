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
package org.hyperledger.besu.datatypes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;

class LogTopicTest {

  @Test
  void fromHexStringStrictPreservesLeadingZeros() {
    final String topic = "0x" + "00".repeat(28) + "656d6974";
    assertThat(LogTopic.fromHexStringStrict(topic).toHexString()).isEqualTo(topic);
  }

  @ParameterizedTest
  @NullSource
  @MethodSource("invalidTopics")
  void fromHexStringStrictRejectsInvalidTopics(final String topic) {
    assertThatIllegalArgumentException().isThrownBy(() -> LogTopic.fromHexStringStrict(topic));
  }

  private static List<String> invalidTopics() {
    return List.of(
        "0x",
        "0x656d6974",
        "0x" + "ab".repeat(31),
        "0x" + "ab".repeat(33),
        "0x" + "a".repeat(63),
        "0x" + "g".repeat(64),
        "ab".repeat(32),
        "0X" + "ab".repeat(32));
  }

  @Test
  void fromHexStringStillPadsShortTopics() {
    assertThat(LogTopic.fromHexString("0x656d6974").toHexString())
        .isEqualTo("0x" + "00".repeat(28) + "656d6974");
  }

  @Test
  void fromHexStringStillAcceptsNull() {
    assertThat(LogTopic.fromHexString(null)).isNull();
  }
}
