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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.ethereum.api.jsonrpc.JsonRpcObjectMapperFactory;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Withdrawal;

import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import org.apache.tuweni.units.bigints.UInt64;
import org.junit.jupiter.api.Test;

class BlockResultTest {

  private static final String EXPECTED_WITHDRAWALS =
      "[{\"index\":\"0x1\",\"validatorIndex\":\"0x10000\","
          + "\"address\":\"0x0100000000000000000000000000000000000000\","
          + "\"amount\":\"0x3b9aca00\"}]";

  private final BlockResult blockResult =
      new BlockResult(
          new BlockHeaderTestFixture().buildHeader(),
          List.of(),
          List.of(),
          0,
          false,
          Optional.of(
              List.of(
                  new Withdrawal(
                      UInt64.ONE,
                      UInt64.valueOf(0x10000),
                      Address.fromHexString("0x0100000000000000000000000000000000000000"),
                      GWei.of(1_000_000_000L)))));

  @Test
  void serializesWithdrawalsAsQuantitiesWithTheResponseMapper() {
    assertThat(withdrawalsJson(JsonRpcObjectMapperFactory.getResponseMapper()))
        .isEqualTo(EXPECTED_WITHDRAWALS);
  }

  @Test
  void serializesWithdrawalsAsQuantitiesWithAMapperWithoutBesuModules() {
    assertThat(withdrawalsJson(new ObjectMapper().registerModule(new Jdk8Module())))
        .isEqualTo(EXPECTED_WITHDRAWALS);
  }

  private String withdrawalsJson(final ObjectMapper mapper) {
    final JsonNode json = mapper.valueToTree(blockResult);
    return json.get("withdrawals").toString();
  }
}
