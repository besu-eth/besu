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
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A block number above the head, or a block hash with no block, is an unknown block. EIP-1898
 * recommends a -32001 error then, so the six methods it covers return one, and so does
 * eth_getStorageValues, which reads state like eth_getStorageAt. The block getters whose result
 * schema allows null keep returning null.
 */
public class UnknownBlockResponseTest {

  private static final String ADDRESS = "0x0000000000000000000000000000000000000001";
  private static final String UNKNOWN_HASH =
      "0xabababababababababababababababababababababababababababababababab";

  // A mock has head block 0 and no block header for any hash.
  private final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);

  static List<Object> unknownBlocks() {
    return List.of(
        "0x3e8",
        UNKNOWN_HASH,
        Map.of("blockNumber", "0x3e8"),
        Map.of("blockHash", UNKNOWN_HASH),
        Map.of("blockHash", UNKNOWN_HASH, "requireCanonical", true));
  }

  static Stream<Arguments> stateMethods() {
    return unknownBlocks().stream()
        .flatMap(
            block ->
                Stream.of(
                    Arguments.of("eth_getBalance", new Object[] {ADDRESS, block}),
                    Arguments.of("eth_getCode", new Object[] {ADDRESS, block}),
                    Arguments.of("eth_getStorageAt", new Object[] {ADDRESS, "0x0", block}),
                    Arguments.of(
                        "eth_getStorageValues",
                        new Object[] {Map.of(ADDRESS, List.of("0x0")), block}),
                    Arguments.of("eth_getTransactionCount", new Object[] {ADDRESS, block}),
                    Arguments.of("eth_getProof", new Object[] {ADDRESS, new String[0], block}),
                    Arguments.of("eth_call", new Object[] {Map.of("to", ADDRESS), block})));
  }

  static Stream<Arguments> blockGetters() {
    return unknownBlocks().stream()
        .flatMap(
            block ->
                Stream.of(
                    Arguments.of("eth_getBlockReceipts", new Object[] {block}),
                    Arguments.of("eth_getBlockAccessList", new Object[] {block})));
  }

  @ParameterizedTest
  @MethodSource("stateMethods")
  public void stateMethodReturnsResourceNotFoundForUnknownBlock(
      final String name, final Object[] params) {
    final JsonRpcResponse response = method(name).response(request(name, params));

    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) response).getErrorType())
        .isEqualTo(RpcErrorType.RESOURCE_NOT_FOUND);
  }

  @ParameterizedTest
  @MethodSource("blockGetters")
  public void blockGetterReturnsNullForUnknownBlock(final String name, final Object[] params) {
    final JsonRpcResponse response = method(name).response(request(name, params));

    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    assertThat(((JsonRpcSuccessResponse) response).getResult()).isNull();
  }

  private JsonRpcMethod method(final String name) {
    return switch (name) {
      case "eth_getBalance" -> new EthGetBalance(blockchainQueries);
      case "eth_getCode" -> new EthGetCode(blockchainQueries);
      case "eth_getStorageAt" -> new EthGetStorageAt(blockchainQueries);
      case "eth_getStorageValues" -> new EthGetStorageValues(blockchainQueries);
      case "eth_getTransactionCount" ->
          new EthGetTransactionCount(blockchainQueries, mock(TransactionPool.class));
      case "eth_getProof" -> new EthGetProof(blockchainQueries);
      case "eth_call" ->
          new EthCall(blockchainQueries, mock(TransactionSimulator.class), new NoOpMetricsSystem());
      case "eth_getBlockReceipts" ->
          new EthGetBlockReceipts(blockchainQueries, mock(ProtocolSchedule.class));
      case "eth_getBlockAccessList" -> new EthGetBlockAccessList(blockchainQueries);
      default -> throw new IllegalArgumentException(name);
    };
  }

  private static JsonRpcRequestContext request(final String name, final Object[] params) {
    return new JsonRpcRequestContext(new JsonRpcRequest("2.0", name, params));
  }
}
