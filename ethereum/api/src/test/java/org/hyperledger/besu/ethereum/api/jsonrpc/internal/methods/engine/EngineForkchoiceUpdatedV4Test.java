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
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.AMSTERDAM;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.api.jsonrpc.RpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.ConstructorArgumentsBuilder;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.ForkchoiceStateV1;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.PayloadAttributesV4;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.Quantity;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.manager.EthPeers;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class EngineForkchoiceUpdatedV4Test extends EngineForkchoiceUpdatedV3Test {

  @Override
  protected EngineForkchoiceUpdatedV1<?, ?> createMethodInstance() {
    // V4 has no upper bound (null maxFork = open-ended).
    return new EngineForkchoiceUpdatedV4<>(
        new ConstructorArgumentsBuilder()
            .protocolSchedule(protocolSchedule)
            .protocolContext(protocolContext)
            .vertx(vertx)
            .engineCallListener(engineCallListener)
            .mergeCoordinator(mergeCoordinator)
            .ethPeers(mock(EthPeers.class))
            .metricsSystem(new NoOpMetricsSystem())
            .transactionPool(transactionPool)
            .maxRequestBlocks(0)
            .build(),
        AMSTERDAM,
        null);
  }

  private JsonRpcResponse respWithCustodyColumns(
      final ForkchoiceStateV1 forkchoiceParam,
      final Optional<Object> payloadParam,
      final Object custodyColumnsParam) {
    return method.response(
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0",
                getMethodName(),
                new Object[] {forkchoiceParam, payloadParam.orElse(null), custodyColumnsParam})));
  }

  @Override
  protected long getMinSupportedTimestamp() {
    return amsterdamHardfork.milestone();
  }

  @Override
  protected OptionalLong getMaxSupportedTimestamp() {
    return OptionalLong.empty();
  }

  @Override
  @Test
  public void shouldReturnExpectedMethodName() {
    assertThat(method.getName()).isEqualTo("engine_forkchoiceUpdatedV4");
  }

  @Override
  protected String getMethodName() {
    return RpcMethod.ENGINE_FORKCHOICE_UPDATED_V4.getMethodName();
  }

  @Override
  protected Object validPayloadAttributesForBlock(final BlockHeader head) {
    return new PayloadAttributesV4(
        Quantity.create(head.getTimestamp() + 1),
        Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
        Address.ECREC.toString(),
        Collections.emptyList(),
        Bytes32.ZERO.toHexString(),
        "0x1",
        "0x1C9C380");
  }

  @Override
  protected Object invalidTimestampPayloadAttributesForBlock(final BlockHeader head) {
    return new PayloadAttributesV4(
        Quantity.create(head.getTimestamp()),
        Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
        Address.ECREC.toString(),
        Collections.emptyList(),
        Bytes32.ZERO.toHexString(),
        "0x1",
        null);
  }

  @Override
  protected Object payloadAttributesWithNullWithdrawalsForBlock(final BlockHeader head) {
    return new PayloadAttributesV4(
        Quantity.create(head.getTimestamp() + 1),
        Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
        Address.ECREC.toString(),
        null,
        Bytes32.ZERO.toHexString(),
        "0x1",
        null);
  }

  // ---- V4-specific tests ----

  @Test
  public void shouldReturnInvalidPayloadAttributesForMalformedSlotNumber() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    // "-0x1" is not a uint64, so the attributes do not match the PayloadAttributesV4 structure.
    final PayloadAttributesV4 payloadWithMalformedSlot =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            "-0x1",
            "0x1C9C380");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(payloadWithMalformedSlot));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
  }

  @Test
  public void shouldReturnValidForZeroSlotNumber() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    final PayloadAttributesV4 payloadWithZeroSlot =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            "0x0",
            "0x1C9C380");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(payloadWithZeroSlot));

    assertThat(resp).isInstanceOf(JsonRpcSuccessResponse.class);
  }

  @Test
  public void shouldReturnInvalidPayloadAttributesWhenSlotNumberMissing() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    final PayloadAttributesV4 payloadWithMissingSlot =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            null,
            "0x1C9C380");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(payloadWithMissingSlot));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
  }

  @Test
  public void shouldReturnInvalidPayloadAttributesWhenTargetGasLimitMissing() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    final PayloadAttributesV4 payloadWithMissingTargetGasLimit =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            "0x1",
            null);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(payloadWithMissingTargetGasLimit));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
  }

  @Test
  public void shouldReturnInvalidPayloadAttributesWhenSlotNumberAbsentFromJson() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    // The JSON object omits "slotNumber" entirely, so it cannot match PayloadAttributesV4.
    final Map<String, Object> attributes = baseAttributesJson(mockHeader);
    attributes.remove("slotNumber");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(attributes));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
  }

  @Test
  public void shouldReturnInvalidPayloadAttributesWhenSlotNumberExplicitlyNullInJson() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    // A null "slotNumber" counts as not provided, so it is rejected like an absent field.
    final Map<String, Object> attributes = baseAttributesJson(mockHeader);
    attributes.put("slotNumber", null);

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(attributes));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
  }

  @Test
  public void shouldCheckSlotNumberBeforeTargetGasLimitWhenBothMissingFromJson() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    // Both new fields are absent; slotNumber is checked first, so its reason is the error data.
    final Map<String, Object> attributes = baseAttributesJson(mockHeader);
    attributes.remove("slotNumber");
    attributes.remove("targetGasLimit");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(attributes));

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_PAYLOAD_ATTRIBUTES);
    assertThat(((JsonRpcErrorResponse) resp).getError().getData())
        .isEqualTo("Missing or malformed slotNumber");
  }

  /** A JSON object with every valid PayloadAttributesV4 field, for a test to drop or null one. */
  private Map<String, Object> baseAttributesJson(final BlockHeader head) {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("timestamp", Quantity.create(head.getTimestamp() + 1));
    attributes.put("prevRandao", Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString());
    attributes.put("suggestedFeeRecipient", Address.ECREC.toString());
    attributes.put("withdrawals", Collections.emptyList());
    attributes.put("parentBeaconBlockRoot", Bytes32.ZERO.toHexString());
    attributes.put("slotNumber", "0x1");
    attributes.put("targetGasLimit", "0x1C9C380");
    return attributes;
  }

  @Test
  public void shouldForwardTargetGasLimitToPreparePayload() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();
    final long targetGasLimitValue = 30_000_000L;

    final PayloadAttributesV4 attrs =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            "0x1",
            "0x" + Long.toHexString(targetGasLimitValue));

    resp(
        new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO), Optional.of(attrs));

    final ArgumentCaptor<MergeMiningCoordinator.PreparePayloadArgs> captor =
        ArgumentCaptor.forClass(MergeMiningCoordinator.PreparePayloadArgs.class);
    verify(mergeCoordinator).preparePayload(captor.capture());
    assertThat(captor.getValue().targetGasLimit()).contains(targetGasLimitValue);
  }

  @Test
  public void shouldForwardMaxUint64TargetGasLimitClampedToPreparePayload() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    final PayloadAttributesV4 attrs =
        new PayloadAttributesV4(
            Quantity.create(mockHeader.getTimestamp() + 1),
            Bytes32.fromHexStringLenient("0xDEADBEEF").toHexString(),
            Address.ECREC.toString(),
            Collections.emptyList(),
            Bytes32.ZERO.toHexString(),
            "0x1",
            "0xffffffffffffffff");

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.of(attrs));

    assertThat(resp).isInstanceOf(JsonRpcSuccessResponse.class);
    final ArgumentCaptor<MergeMiningCoordinator.PreparePayloadArgs> captor =
        ArgumentCaptor.forClass(MergeMiningCoordinator.PreparePayloadArgs.class);
    verify(mergeCoordinator).preparePayload(captor.capture());
    assertThat(captor.getValue().targetGasLimit()).contains(Long.MAX_VALUE);
  }

  // ---- custodyColumns (EIP-8070 Engine API) tests ----

  @Test
  public void shouldPersistValidCustodyColumns() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();
    final Bytes custodyColumns = Bytes.repeat((byte) 0xAB, 16);

    final JsonRpcResponse resp =
        respWithCustodyColumns(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.empty(),
            custodyColumns);

    assertThat(resp).isInstanceOf(JsonRpcSuccessResponse.class);
    verify(transactionPool).updateBlobCustodyColumns(custodyColumns);
  }

  @Test
  public void shouldNotTouchTransactionPoolWhenCustodyColumnsOmitted() {
    final BlockHeader mockHeader = setupValidForkchoiceUpdate();

    final JsonRpcResponse resp =
        resp(
            new ForkchoiceStateV1(mockHeader.getBlockHash(), Hash.ZERO, Hash.ZERO),
            Optional.empty());

    assertThat(resp).isInstanceOf(JsonRpcSuccessResponse.class);
    verifyNoInteractions(transactionPool);
  }

  @Test
  public void shouldRejectWrongLengthCustodyColumnsBeforeTouchingForkchoice() {
    final Bytes badCustodyColumns = Bytes.repeat((byte) 0xAB, 10);

    final JsonRpcResponse resp =
        respWithCustodyColumns(
            new ForkchoiceStateV1(Hash.ZERO, Hash.ZERO, Hash.ZERO),
            Optional.empty(),
            badCustodyColumns);

    assertThat(resp).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) resp).getErrorType())
        .isEqualTo(RpcErrorType.INVALID_CUSTODY_COLUMNS_PARAMS);
    verifyNoInteractions(mergeCoordinator);
    verifyNoInteractions(transactionPool);
  }
}
