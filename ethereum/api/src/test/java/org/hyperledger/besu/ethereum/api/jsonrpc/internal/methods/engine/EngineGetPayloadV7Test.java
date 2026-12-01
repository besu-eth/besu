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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.BOGOTA;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.JsonRpcObjectMapperFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ConstructorArgumentsBuilder;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.EngineGetPayloadResultV7;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.OmissionClaim;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class EngineGetPayloadV7Test extends EngineGetPayloadV6Test {

  private static final ObjectMapper RESPONSE_MAPPER =
      JsonRpcObjectMapperFactory.getResponseMapper();

  private static final OmissionClaim OMISSION_CLAIM =
      new OmissionClaim(Hash.hash(Bytes32.fromHexStringLenient("0x7805")), 2);

  @Override
  protected EngineGetPayloadV1 createMethodInstance() {
    return new EngineGetPayloadV7(
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .mergeCoordinator(mergeMiningCoordinator)
            .ethPeers(ethPeers)
            .metricsSystem(metricsSystem)
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build(),
        BOGOTA,
        null);
  }

  @Override
  @Test
  public void shouldReturnExpectedMethodName() {
    assertThat(method.getName()).isEqualTo("engine_getPayloadV7");
  }

  @Override
  protected String getMethodName() {
    return RpcMethod.ENGINE_GET_PAYLOAD_V7.getMethodName();
  }

  @Override
  protected long getMinSupportedTimestamp() {
    return bogotaHardfork.milestone();
  }

  @Override
  protected List<OmissionClaim> defaultOmissionClaims() {
    return List.of(OMISSION_CLAIM);
  }

  @Override
  protected void assertPayloadResult(final Object result) {
    super.assertPayloadResult(result);
    assertThat(result).isInstanceOf(EngineGetPayloadResultV7.class);
    final EngineGetPayloadResultV7 res = (EngineGetPayloadResultV7) result;
    final Map<String, Object> wireResult =
        RESPONSE_MAPPER.convertValue(res, new TypeReference<>() {});
    assertThat(wireResult.get("omissionClaims"))
        .isEqualTo(
            List.of(
                Map.of(
                    "transactionHash",
                    OMISSION_CLAIM.transactionHash().toHexString(),
                    "evaluationIndex",
                    "0x2")));
  }
}
