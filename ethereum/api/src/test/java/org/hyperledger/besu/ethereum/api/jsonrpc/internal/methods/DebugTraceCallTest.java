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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcError;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.transaction.PreCloseStateHandler;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulatorResult;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;

class DebugTraceCallTest {

  private static final String BLOCK_OVERRIDES_MESSAGE =
      "Block overrides are not supported in the trace config; use eth_simulateV1";
  private static final Map<String, Object> CALL = Map.of("to", "0x" + "11".repeat(20));

  private final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);
  private final ProtocolSchedule protocolSchedule =
      mock(ProtocolSchedule.class, Answers.RETURNS_DEEP_STUBS);
  private final BlockHeader blockHeader = mock(BlockHeader.class, Answers.RETURNS_DEEP_STUBS);
  private final TransactionSimulator transactionSimulator = mock(TransactionSimulator.class);
  private final DebugTraceCall method =
      new DebugTraceCall(blockchainQueries, protocolSchedule, transactionSimulator);

  @BeforeEach
  void setUp() {
    when(blockchainQueries.headBlockNumber()).thenReturn(1L);
    when(blockchainQueries.getBlockHeaderByNumber(1L)).thenReturn(Optional.of(blockHeader));
  }

  @Test
  void rejectsTraceConfigWithBlockOverrides() {
    final JsonRpcRequestContext request =
        request(Map.of("blockOverrides", Map.of("time", "0x80000000")));

    final JsonRpcResponse response = method.response(request);

    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    final JsonRpcError error = ((JsonRpcErrorResponse) response).getError();
    assertThat(error.getCode()).isEqualTo(RpcErrorType.INVALID_PARAMS.getCode());
    assertThat(error.getMessage()).isEqualTo(BLOCK_OVERRIDES_MESSAGE);
    verifyNoInteractions(transactionSimulator);
  }

  @Test
  void doesNotRejectTraceConfigWithoutBlockOverrides() {
    method.response(request(Map.of("enableMemory", true)));

    verify(transactionSimulator).process(any(), any(), any(), any(), any(), eq(blockHeader));
  }

  @Test
  void tracesAtBlockNumberObject() {
    // The head is block 1, so ask for block 0 to tell it apart from latest.
    final BlockHeader blockZeroHeader = mock(BlockHeader.class, Answers.RETURNS_DEEP_STUBS);
    when(blockchainQueries.getBlockHeaderByNumber(0L)).thenReturn(Optional.of(blockZeroHeader));

    method.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0",
                "debug_traceCall",
                new Object[] {CALL, Map.of("blockNumber", "0x0"), Map.of()})));

    verify(transactionSimulator).process(any(), any(), any(), any(), any(), eq(blockZeroHeader));
  }

  @Test
  void mapsInvalidTransactionReasonToItsDeclaredError() {
    final String reason = "gasPrice is less than the current BaseFee";
    final TransactionSimulatorResult invalid =
        new TransactionSimulatorResult(
            mock(Transaction.class),
            TransactionProcessingResult.invalid(
                ValidationResult.invalid(
                    TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE, reason)));
    when(transactionSimulator.process(any(), any(), any(), any(), any(), eq(blockHeader)))
        .thenAnswer(
            invocation -> {
              final PreCloseStateHandler<?> handler = invocation.getArgument(4);
              return handler.apply(null, Optional.of(invalid));
            });

    final JsonRpcResponse response = method.response(request(Map.of()));

    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    final JsonRpcError error = ((JsonRpcErrorResponse) response).getError();
    assertThat(error.getCode()).isEqualTo(RpcErrorType.GAS_PRICE_BELOW_CURRENT_BASE_FEE.getCode());
    assertThat(error.getMessage())
        .isEqualTo(
            RpcErrorType.GAS_PRICE_BELOW_CURRENT_BASE_FEE.getMessage() + " (" + reason + ")");
    assertThat(error.getData()).isNull();
  }

  private static JsonRpcRequestContext request(final Map<String, Object> traceConfig) {
    return new JsonRpcRequestContext(
        new JsonRpcRequest("2.0", "debug_traceCall", new Object[] {CALL, "latest", traceConfig}));
  }
}
