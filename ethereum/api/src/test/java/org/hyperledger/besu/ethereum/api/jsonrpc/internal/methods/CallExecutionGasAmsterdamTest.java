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

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.ethereum.api.ImmutableApiConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.CreateAccessListResult;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Runs calls at an Amsterdam block with a gas limit above TX_MAX_GAS_LIMIT (2^24). EIP-8037 caps
 * the execution gas of a transaction at that value, but eth_call, debug_traceCall, trace_call and
 * trace_callMany give the whole gas limit to execution.
 */
public class CallExecutionGasAmsterdamTest {

  private static final String GENESIS_RESOURCE =
      "/org/hyperledger/besu/ethereum/api/jsonrpc/trace/signed-transaction/genesis-amsterdam.json";
  private static final String BLOCK = "0x0";
  private static final long GAS = 100_000_000L;
  private static final long GAS_BELOW_CAP = 1_000_000L;
  // GAS PUSH0 MSTORE PUSH1 0x20 PUSH0 RETURN: returns the gas left at the first opcode
  private static final String GAS_READER = "0x00000000000000000000000000000000000ca5ca";
  private static final String GAS_READER_CODE = "0x5a5f5260205ff3";
  // PUSH4 2^24 GAS GT PUSH1 0x0d JUMPI PUSH0 PUSH0 REVERT JUMPDEST STOP: reverts unless more than
  // 2^24 execution gas is left
  private static final String CAP_CHECKER = "0x00000000000000000000000000000000000ca5cb";
  private static final String CAP_CHECKER_CODE = "0x63010000005a11600d575f5ffd5b00";

  private final ObjectMapper mapper = new ObjectMapper();

  private EthCall ethCall;
  private TraceCall traceCall;
  private TraceCallMany traceCallMany;
  private DebugTraceCall debugTraceCall;
  private EthEstimateGas ethEstimateGas;
  private EthCreateAccessList ethCreateAccessList;

  @BeforeEach
  public void setUp() throws Exception {
    final ObjectNode genesis =
        (ObjectNode)
            mapper.readTree(CallExecutionGasAmsterdamTest.class.getResource(GENESIS_RESOURCE));
    final ObjectNode alloc = (ObjectNode) genesis.get("alloc");
    alloc.putObject(GAS_READER).put("code", GAS_READER_CODE).put("balance", "0x0");
    alloc.putObject(CAP_CHECKER).put("code", CAP_CHECKER_CODE).put("balance", "0x0");
    final ExecutionContextTestFixture fixture =
        ExecutionContextTestFixture.builder(GenesisConfig.fromConfig(genesis))
            .dataStorageFormat(DataStorageFormat.BONSAI)
            .build();
    final BlockchainQueries blockchainQueries =
        new BlockchainQueries(
            fixture.getProtocolSchedule(),
            fixture.getBlockchain(),
            fixture.getStateArchive(),
            MiningConfiguration.MINING_DISABLED);
    final TransactionSimulator transactionSimulator =
        new TransactionSimulator(
            fixture.getBlockchain(),
            fixture.getStateArchive(),
            fixture.getProtocolSchedule(),
            MiningConfiguration.MINING_DISABLED,
            0L);

    ethCall = new EthCall(blockchainQueries, transactionSimulator, new NoOpMetricsSystem());
    traceCall =
        new TraceCall(blockchainQueries, fixture.getProtocolSchedule(), transactionSimulator);
    traceCallMany =
        new TraceCallMany(blockchainQueries, fixture.getProtocolSchedule(), transactionSimulator);
    debugTraceCall =
        new DebugTraceCall(blockchainQueries, fixture.getProtocolSchedule(), transactionSimulator);
    ethEstimateGas =
        new EthEstimateGas(
            blockchainQueries, transactionSimulator, ImmutableApiConfiguration.builder().build());
    ethCreateAccessList =
        new EthCreateAccessList(
            blockchainQueries, transactionSimulator, fixture.getProtocolSchedule());
  }

  @Test
  public void ethCallGetsTheWholeGasLimitAsExecutionGas() throws Exception {
    assertThat(ethCallGasLeft(GAS) - ethCallGasLeft(GAS_BELOW_CAP)).isEqualTo(GAS - GAS_BELOW_CAP);
  }

  @Test
  public void traceCallGetsTheWholeGasLimitAsExecutionGas() throws Exception {
    assertThat(traceCallGasLeft(GAS) - traceCallGasLeft(GAS_BELOW_CAP))
        .isEqualTo(GAS - GAS_BELOW_CAP);
  }

  @Test
  public void traceCallManyGetsTheWholeGasLimitAsExecutionGas() throws Exception {
    assertThat(traceCallManyGasLeft(GAS) - traceCallManyGasLeft(GAS_BELOW_CAP))
        .isEqualTo(GAS - GAS_BELOW_CAP);
  }

  @Test
  public void debugTraceCallGetsTheWholeGasLimitAsExecutionGas() throws Exception {
    assertThat(debugTraceCallGasLeft(GAS) - debugTraceCallGasLeft(GAS_BELOW_CAP))
        .isEqualTo(GAS - GAS_BELOW_CAP);
  }

  @Test
  public void ethEstimateGasKeepsTheExecutionGasCap() throws Exception {
    assertThat(success(ethCall, "eth_call", call(CAP_CHECKER, GAS) + ",\"" + BLOCK + "\""))
        .isEqualTo("0x");

    final JsonRpcResponse response =
        ethEstimateGas.response(
            request("eth_estimateGas", call(CAP_CHECKER, GAS) + ",\"" + BLOCK + "\""));
    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) response).getErrorType())
        .isEqualTo(RpcErrorType.REVERT_ERROR);
  }

  @Test
  public void ethCreateAccessListKeepsTheExecutionGasCap() throws Exception {
    final CreateAccessListResult result =
        (CreateAccessListResult)
            success(
                ethCreateAccessList,
                "eth_createAccessList",
                call(CAP_CHECKER, GAS) + ",\"" + BLOCK + "\"");
    assertThat(result.getErrorMessage()).contains("execution reverted");
  }

  private long ethCallGasLeft(final long gas) throws Exception {
    return quantity(
        (String) success(ethCall, "eth_call", call(GAS_READER, gas) + ",\"" + BLOCK + "\""));
  }

  private long traceCallGasLeft(final long gas) throws Exception {
    final JsonNode trace =
        mapper.valueToTree(
            success(
                traceCall, "trace_call", call(GAS_READER, gas) + ",[\"trace\"],\"" + BLOCK + "\""));
    return quantity(trace.get("output").asText());
  }

  private long traceCallManyGasLeft(final long gas) throws Exception {
    final JsonNode traces =
        mapper.valueToTree(
            success(
                traceCallMany,
                "trace_callMany",
                "[[" + call(GAS_READER, gas) + ",[\"trace\"]]],\"" + BLOCK + "\""));
    return quantity(traces.get(0).get("output").asText());
  }

  private long debugTraceCallGasLeft(final long gas) throws Exception {
    final JsonNode trace =
        mapper.valueToTree(
            success(
                debugTraceCall, "debug_traceCall", call(GAS_READER, gas) + ",\"" + BLOCK + "\""));
    return trace.get("structLogs").get(0).get("gas").asLong();
  }

  private static long quantity(final String word) {
    return Bytes.fromHexString(word).trimLeadingZeros().toLong();
  }

  private static String call(final String to, final long gas) {
    return "{\"to\":\"" + to + "\",\"gas\":\"0x" + Long.toHexString(gas) + "\"}";
  }

  private static Object success(final JsonRpcMethod method, final String name, final String params)
      throws Exception {
    final JsonRpcResponse response = method.response(request(name, params));
    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    return ((JsonRpcSuccessResponse) response).getResult();
  }

  private static JsonRpcRequestContext request(final String name, final String params)
      throws Exception {
    final String json =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"" + name + "\",\"params\":[" + params + "]}";
    return new JsonRpcRequestContext(new ObjectMapper().readValue(json, JsonRpcRequest.class));
  }
}
