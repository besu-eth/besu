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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.BlockResultFactory;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.core.Synchronizer;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;

import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A safe or finalized tag that does not resolve to a block gets the response of an unknown block:
 * null for the block getters, whose result for an unknown block is null.
 */
public class UnresolvedBlockTagTest {

  // A mock returns no safe and no finalized block header.
  private final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);

  static Stream<Arguments> blockGetters() {
    return Stream.of("safe", "finalized")
        .flatMap(
            tag ->
                Stream.of(
                    Arguments.of("eth_getBlockByNumber", new Object[] {tag, false}),
                    Arguments.of("eth_getBlockTransactionCountByNumber", new Object[] {tag}),
                    Arguments.of(
                        "eth_getTransactionByBlockNumberAndIndex", new Object[] {tag, "0x0"}),
                    Arguments.of("eth_getBlockReceipts", new Object[] {tag}),
                    Arguments.of("eth_getBlockAccessList", new Object[] {tag}),
                    Arguments.of("eth_getUncleCountByBlockNumber", new Object[] {tag}),
                    Arguments.of("eth_getUncleByBlockNumberAndIndex", new Object[] {tag, "0x0"})));
  }

  @ParameterizedTest
  @MethodSource("blockGetters")
  public void blockGetterReturnsNullForUnresolvedTag(final String name, final Object[] params) {
    final JsonRpcResponse response = method(name).response(request(name, params));

    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    assertThat(((JsonRpcSuccessResponse) response).getResult()).isNull();
  }

  @ParameterizedTest
  @MethodSource("stateGetters")
  public void stateGetterKeepsUnknownBlockErrorForUnresolvedTag(
      final String name, final Object[] params) {
    final JsonRpcResponse response = method(name).response(request(name, params));

    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) response).getErrorType())
        .isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
  }

  static Stream<Arguments> stateGetters() {
    return Stream.of("safe", "finalized")
        .map(
            tag ->
                Arguments.of(
                    "eth_getBalance",
                    new Object[] {"0x0000000000000000000000000000000000000001", tag}));
  }

  private JsonRpcMethod method(final String name) {
    return switch (name) {
      case "eth_getBlockByNumber" ->
          new EthGetBlockByNumber(
              blockchainQueries, mock(BlockResultFactory.class), mock(Synchronizer.class));
      case "eth_getBlockTransactionCountByNumber" ->
          new EthGetBlockTransactionCountByNumber(blockchainQueries);
      case "eth_getTransactionByBlockNumberAndIndex" ->
          new EthGetTransactionByBlockNumberAndIndex(blockchainQueries);
      case "eth_getBlockReceipts" ->
          new EthGetBlockReceipts(blockchainQueries, mock(ProtocolSchedule.class));
      case "eth_getBlockAccessList" -> new EthGetBlockAccessList(blockchainQueries);
      case "eth_getUncleCountByBlockNumber" -> new EthGetUncleCountByBlockNumber(blockchainQueries);
      case "eth_getUncleByBlockNumberAndIndex" ->
          new EthGetUncleByBlockNumberAndIndex(blockchainQueries);
      case "eth_getBalance" -> new EthGetBalance(blockchainQueries);
      default -> throw new IllegalArgumentException(name);
    };
  }

  private static JsonRpcRequestContext request(final String name, final Object[] params) {
    return new JsonRpcRequestContext(new JsonRpcRequest("2.0", name, params));
  }
}
