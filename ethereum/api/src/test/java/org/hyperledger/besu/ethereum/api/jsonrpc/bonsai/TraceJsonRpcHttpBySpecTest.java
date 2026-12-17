/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.api.jsonrpc.bonsai;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.api.jsonrpc.AbstractJsonRpcHttpBySpecTest;
import org.hyperledger.besu.ethereum.core.BlockchainSetupUtil;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TraceJsonRpcHttpBySpecTest extends AbstractJsonRpcHttpBySpecTest {

  @Override
  protected void doSetup() throws Exception {
    setupBonsaiBlockchain();
    startService();
  }

  @Override
  protected BlockchainSetupUtil getBlockchainSetupUtil(final DataStorageFormat storageFormat) {
    return createBlockchainSetupUtil(
        "trace/chain-data/genesis.json", "trace/chain-data/blocks.bin", storageFormat);
  }

  @ParameterizedTest
  @CsvSource({
    "f1,0,50", "f1,4,50", "f4,0,50", "f4,4,50",
    "f1,0,53", "f1,4,53", "f4,0,53", "f4,4,53"
  })
  void callMemoryHoldsOnlyCopiedOutput(
      final String opcode, final int outputSize, final String afterCall) throws Exception {
    // Store input, call identity with output at offset 32, then either POP the result or MSTORE8
    // 0xaa at the result as offset, and return unrelated bytes at offset 0.
    final String beforeCall =
        "63deadbeef60005260aa600"
            + outputSize
            + "60206004601c"
            + (opcode.equals("f1") ? "6000" : "")
            + "6004615000";
    final String code = beforeCall + opcode + afterCall + "63cafebabe6000526004601cf3";
    final JsonNode result = traceVm(code, 0xfffff);
    assertThat(result.get("output").asText()).isEqualTo("0xcafebabe");
    final JsonNode memory =
        opAt(result.get("vmTrace").get("ops"), beforeCall.length() / 2).get("ex").get("mem");
    if (outputSize == 0) {
      assertThat(memory.isNull()).isTrue();
    } else {
      assertThat(memory.get("off").asInt()).isEqualTo(32);
      assertThat(memory.get("data").asText()).isEqualTo("0xdeadbeef");
    }
  }

  @ParameterizedTest
  @CsvSource({
    "f1,f3,6,0xdeadbeef,0x1",
    "f2,f3,2,0xdead,0x1",
    "f4,fd,6,0xdeadbeef,0x0",
    "fa,fd,2,0xdead,0x0"
  })
  void callMemoryCopiesCalleeOutputWithinWindow(
      final String opcode,
      final String halt,
      final int outputSize,
      final String expected,
      final String success)
      throws Exception {
    // Deploy runtime code that returns or reverts with four bytes. Leave the output window
    // and empty input on the stack below the address produced by CREATE.
    final String runtime = "63deadbeef6000526004601c" + halt;
    final String init = "6c" + runtime + "600052600d6013f3";
    final String deployment = createChild(init);
    final String beforeCall =
        "60aa600"
            + outputSize
            + "602560006000"
            + (opcode.equals("f1") || opcode.equals("f2") ? "6000" : "")
            + deployment.substring(0, deployment.length() - 2)
            + "615000";
    // MSTORE8 immediately after the call writes elsewhere, using the success flag as its offset.
    final String code = beforeCall + opcode + "5360046025f3";
    final JsonNode result = traceVm(code, 1_000_000);
    final JsonNode call = opAt(result.get("vmTrace").get("ops"), beforeCall.length() / 2);
    assertThat(call.get("sub").get("code").asText()).isEqualTo("0x" + runtime);
    assertThat(call.get("ex").get("push").get(0).asText()).isEqualTo(success);
    final JsonNode memory = call.get("ex").get("mem");
    assertThat(memory.get("off").asInt()).isEqualTo(37);
    assertThat(memory.get("data").asText()).isEqualTo(expected);
    assertThat(result.get("output").asText()).isEqualTo(outputSize == 2 ? "0xdead0000" : expected);
  }

  @ParameterizedTest
  @CsvSource({"53086, false", "53089, true"})
  void rootOpcodeReportsEffectsOnlyWithSufficientGas(final long gas, final boolean succeeds)
      throws Exception {
    // Istanbul creation costs 53,080 intrinsic gas. Two PUSHes cost six more;
    // ADD needs another three, so only the second case can execute it.
    final JsonNode result = traceVm("6001600201", gas);
    final JsonNode ops = result.get("vmTrace").get("ops");
    final JsonNode add = ops.get(ops.size() - 1);
    assertThat(add.get("pc").asInt()).isEqualTo(4);
    if (succeeds) {
      assertThat(result.get("trace").get(0).has("error")).isFalse();
      assertThat(add.get("ex").get("push").get(0).asText()).isEqualTo("0x3");
      assertThat(add.get("ex").get("used").asLong()).isZero();
    } else {
      assertThat(result.get("trace").get(0).get("error").asText()).isEqualTo("Out of gas");
      assertThat(add.get("ex").isNull()).isTrue();
    }
  }

  // Pushes CALL(gas=1, to=0x06 ecAdd, no value/input/output), then STOPs. ecAdd needs 150 gas, so
  // the precompile halts while the CALL itself succeeds and pushes 0.
  private static final String UNDERFUNDED_EC_ADD_CALL = "6000600060006000600060066001f100";

  @Test
  void rootCallToUnderfundedPrecompileKeepsReport() throws Exception {
    assertUnderfundedPrecompileCallReport(
        traceVm(UNDERFUNDED_EC_ADD_CALL, 100_000).get("vmTrace").get("ops"));
  }

  @Test
  void nestedCallToUnderfundedPrecompileKeepsReport() throws Exception {
    final JsonNode result = traceVm(createChild(UNDERFUNDED_EC_ADD_CALL), 200_000);
    final JsonNode create = opAt(result.get("vmTrace").get("ops"), 26);
    assertThat(create.get("ex").get("push").get(0).asText()).isNotEqualTo("0x0");
    assertUnderfundedPrecompileCallReport(create.get("sub").get("ops"));
  }

  @ParameterizedTest
  @CsvSource({
    // PUSH2 0x2000 PUSH1 0 RETURN completes, then the 1,638,400 gas code deposit fails
    "6120006000f3, 5, false",
    // PUSH4 0xffffffff PUSH1 0 RETURN cannot pay for the memory it returns
    "63ffffffff6000f3, 7, true"
  })
  void creationReturnReportsEffectsUnlessItHalts(
      final String initCode, final int pc, final boolean halts) throws Exception {
    final JsonNode result = traceVm(initCode, 100_000);
    assertThat(result.get("trace").get(0).get("error").asText()).isEqualTo("Out of gas");
    final JsonNode root = opAt(result.get("vmTrace").get("ops"), pc);
    assertThat(root.get("ex").isNull()).isEqualTo(halts);

    final JsonNode create =
        opAt(
            traceVm(createChild(initCode), 200_000).get("vmTrace").get("ops"),
            initCode.length() / 2 + 10);
    assertThat(create.get("ex").get("push").get(0).asText()).isEqualTo("0x0");
    final JsonNode nested = opAt(create.get("sub").get("ops"), pc);
    assertThat(nested.get("ex").isNull()).isEqualTo(halts);
  }

  @ParameterizedTest
  @CsvSource({
    // CALL(GAS, 0x04, 0, 0, 0, 0xffffffff, 1) cannot pay for the output window
    "600163ffffffff60006000600060045af100, 16",
    // CREATE(0, 0xffffffff, 0x20) cannot pay for the init code memory
    "602063ffffffff6000f0, 9"
  })
  void rootCallOutOfGasOmitsSubtrace(final String code, final int pc) throws Exception {
    final JsonNode call = opAt(traceVm(code, 100_000).get("vmTrace").get("ops"), pc);
    assertThat(call.get("ex").isNull()).isTrue();
    assertThat(call.get("sub").isNull()).isTrue();
  }

  @Test
  void nestedOpcodeOutOfGasOmitsReport() throws Exception {
    // Child init code PUSH4 0xffffffff MLOAD cannot pay for the memory expansion.
    final JsonNode result = traceVm(createChild("63ffffffff51"), 200_000);
    assertThat(result.get("trace").get(0).has("error")).isFalse();
    final JsonNode create = opAt(result.get("vmTrace").get("ops"), 16);
    assertThat(create.get("ex").get("push").get(0).asText()).isEqualTo("0x0");
    final JsonNode mload = opAt(create.get("sub").get("ops"), 5);
    assertThat(mload.get("ex").isNull()).isTrue();
  }

  private static void assertUnderfundedPrecompileCallReport(final JsonNode ops) {
    final JsonNode call = opAt(ops, 14);
    final JsonNode stop = opAt(ops, 15);
    assertThat(call.get("ex").isNull()).isFalse();
    assertThat(call.get("ex").get("push").get(0).asText()).isEqualTo("0x0");
    assertThat(call.get("ex").get("used").asLong())
        .isEqualTo(stop.get("ex").get("used").asLong())
        .isPositive();
  }

  private static JsonNode opAt(final JsonNode ops, final int pc) {
    for (final JsonNode op : ops) {
      if (op.get("pc").asInt() == pc) {
        return op;
      }
    }
    throw new AssertionError("no op at pc " + pc + " in " + ops);
  }

  /**
   * Root init code that stores {@code childInitCode} in memory, CREATEs a child running it (at pc
   * {@code size + 10}), then STOPs.
   */
  private static String createChild(final String childInitCode) {
    final int size = childInitCode.length() / 2;
    return String.format(
        "%02x%s60005260%02x60%02x6000f000", 0x5f + size, childInitCode, size, 32 - size);
  }

  @ParameterizedTest
  @ValueSource(strings = {"fe", "50"})
  void parentResumesAfterImmediateChildHalt(final String childOpcode) throws Exception {
    // CREATE executes a single INVALID or stack-underflowing POP; the parent then returns 42.
    final JsonNode result =
        traceVm("60" + childOpcode + "600053600160006000f050602a60005260206000f3", 1_000_000);
    assertThat(result.get("output").asText())
        .isEqualTo("0x000000000000000000000000000000000000000000000000000000000000002a");
    final JsonNode ops = result.get("vmTrace").get("ops");
    final int[] expectedPcs = {0, 2, 4, 5, 7, 9, 11, 12, 13, 15, 17, 18, 20, 22};
    assertThat(ops.size()).isEqualTo(expectedPcs.length);
    for (int i = 0; i < expectedPcs.length; i++) {
      assertThat(ops.get(i).get("pc").asInt()).isEqualTo(expectedPcs[i]);
    }
    final JsonNode child = ops.get(6).get("sub");
    assertThat(child.get("ops").isEmpty()).isTrue();
    final JsonNode root = traceVm(childOpcode, 1_000_000).get("vmTrace");
    assertThat(root.get("ops").isEmpty()).isTrue();
    assertThat(root.get("code").asText()).isEqualTo("0x" + childOpcode);
    assertThat(child.get("code").asText()).isEqualTo(root.get("code").asText());
  }

  @ParameterizedTest
  @ValueSource(strings = {"fe", "50"})
  void calledCodeIsKeptWhenItsFirstOpcodeHalts(final String opcode) throws Exception {
    // Deploy a single INVALID or stack-underflowing POP, then call it.
    final String sender = "0xfe3b557e8fb62b89f4916b721be55ceb828dbd73";
    final Address target =
        Address.contractAddress(Address.fromHexString(sender), transactionCount(sender));
    final JsonNode results =
        traceCallMany(
            "[{\"from\":\""
                + sender
                + "\",\"data\":\"0x60"
                + opcode
                + "60005360016000f3\"},[\"trace\"]],"
                + "[{\"from\":\""
                + sender
                + "\",\"to\":\""
                + target
                + "\"},[\"vmTrace\"]]");
    assertThat(results.get(0).get("trace").get(0).get("result").get("address").asText())
        .isEqualTo(target.toHexString());
    final JsonNode root = results.get(1).get("vmTrace");
    assertThat(root.get("code").asText()).isEqualTo("0x" + opcode);
    assertThat(root.get("ops").isEmpty()).isTrue();
  }

  @Test
  void repeatedFailedCallsUseTheirOwnResumptionGas() throws Exception {
    // The genesis target executes PUSH1 1 followed by an invalid opcode. Repeated calls
    // at the same PC expose an index that drifts behind the raw frames after each halt.
    final String beforeCall =
        "60405b60006000600060006000" + "7300c00000000000000000000000000000000000006103e8";
    final JsonNode result = traceVm(beforeCall + "f150600190038060025700", 1_000_000);
    assertThat(result.get("trace").get(0).has("error")).isFalse();
    final JsonNode ops = result.get("vmTrace").get("ops");
    final int callPc = beforeCall.length() / 2;
    int calls = 0;
    for (int i = 0; i < ops.size(); i++) {
      final JsonNode op = ops.get(i);
      if (op.get("pc").asInt() == callPc) {
        calls++;
        final JsonNode pop = ops.get(i + 1);
        assertThat(pop.get("pc").asInt()).isEqualTo(callPc + 1);
        // The next parent instruction is POP, costing two gas.
        assertThat(op.get("ex").get("used").asLong())
            .as("call %s resumption gas", calls)
            .isEqualTo(pop.get("ex").get("used").asLong() + 2);
      }
    }
    assertThat(calls).isEqualTo(64);
  }

  private JsonNode traceVm(final String code, final long gas) throws Exception {
    final String request =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"trace_call\",\"params\":[{"
            + "\"from\":\"0x627306090abab3a6e1400e9345bc60c78a8bef57\",\"gas\":\"0x"
            + Long.toHexString(gas)
            + "\",\"data\":\"0x"
            + code
            + "\"},[\"vmTrace\",\"trace\"],\"latest\"]}";
    try (Response response =
        client
            .newCall(
                new Request.Builder().url(baseUrl).post(RequestBody.create(request, JSON)).build())
            .execute()) {
      assertThat(response.code()).isEqualTo(200);
      final JsonNode body = new ObjectMapper().readTree(response.body().string());
      assertThat(body.has("error")).isFalse();
      assertThat(body.has("result")).isTrue();
      return body.get("result");
    }
  }

  @Test
  void callManyPricesEachCallFromItsOwnOriginalStorage() throws Exception {
    // 0x0090... increments storage slot 0 (3 at the chain head). Each trace_callMany entry is a
    // separate transaction, so the second call's SSTORE sees original == current == 4 and costs
    // the same EIP-2200 5,000 gas as the first, not the 800 of a slot already dirty in the call.
    final String call =
        "[{\"from\":\"0xfe3b557e8fb62b89f4916b721be55ceb828dbd73\","
            + "\"to\":\"0x0090000000000000000000000000000000000000\"},"
            + "[\"trace\",\"vmTrace\",\"stateDiff\"]]";
    final JsonNode results = traceCallMany(call + "," + call);
    for (int i = 0; i < 2; i++) {
      final JsonNode result = results.get(i);
      // 0x16c6 = SLOAD 800 + SSTORE 5,000 + MSTORE8 6 + eight 3-gas ops; ops[8] is the SSTORE.
      assertThat(result.get("trace").get(0).get("result").get("gasUsed").asText())
          .isEqualTo("0x16c6");
      assertThat(result.get("vmTrace").get("ops").get(8).get("cost").asLong()).isEqualTo(5000);
      final JsonNode slot =
          result
              .get("stateDiff")
              .get("0x0090000000000000000000000000000000000000")
              .get("storage")
              .get("0x0000000000000000000000000000000000000000000000000000000000000000")
              .get("*");
      assertThat(slot.get("from").asText()).isEqualTo(String.format("0x%064x", 3 + i));
      assertThat(slot.get("to").asText()).isEqualTo(String.format("0x%064x", 4 + i));
    }
  }

  private long transactionCount(final String address) throws Exception {
    final String request =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_getTransactionCount\",\"params\":[\""
            + address
            + "\",\"latest\"]}";
    try (Response response =
        client
            .newCall(
                new Request.Builder().url(baseUrl).post(RequestBody.create(request, JSON)).build())
            .execute()) {
      return Long.decode(
          new ObjectMapper().readTree(response.body().string()).get("result").asText());
    }
  }

  private JsonNode traceCallMany(final String calls) throws Exception {
    final String request =
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"trace_callMany\",\"params\":[["
            + calls
            + "],\"latest\"]}";
    try (Response response =
        client
            .newCall(
                new Request.Builder().url(baseUrl).post(RequestBody.create(request, JSON)).build())
            .execute()) {
      assertThat(response.code()).isEqualTo(200);
      final JsonNode body = new ObjectMapper().readTree(response.body().string());
      assertThat(body.has("error")).isFalse();
      return body.get("result");
    }
  }

  public static Object[][] specs() {
    return AbstractJsonRpcHttpBySpecTest.findSpecFiles(
        new String[] {
          "trace/specs/trace-block",
          "trace/specs/trace-replay-transaction",
          "trace/specs/trace-get",
          "trace/specs/trace-transaction",
          "trace/specs/replay-trace-transaction/flat",
          "trace/specs/replay-trace-transaction/vm-trace",
          "trace/specs/replay-trace-transaction/statediff",
          "trace/specs/replay-trace-transaction/all",
          "trace/specs/replay-trace-transaction/halt-cases",
          "trace/specs/trace-filter",
          "trace/specs/trace-call",
          "trace/specs/trace-callMany",
          "trace/specs/trace-raw-transaction"
        });
  }
}
