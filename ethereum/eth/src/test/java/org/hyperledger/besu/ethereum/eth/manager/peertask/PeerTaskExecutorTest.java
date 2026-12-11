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
package org.hyperledger.besu.ethereum.eth.manager.peertask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION;
import static org.hyperledger.besu.ethereum.eth.core.Utils.serializeReceiptsList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ProtocolScheduleFixture;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncBlockBody;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.SyncTransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.EthProtocolVersion;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncBlockBodiesFromPeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.task.GetSyncReceiptsFromPeerTask;
import org.hyperledger.besu.ethereum.eth.messages.BlockBodiesMessage;
import org.hyperledger.besu.ethereum.eth.messages.ReceiptsMessage;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.p2p.rlpx.connections.PeerConnection;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.SubProtocol;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.SimpleNoCopyRlpEncoder;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

public class PeerTaskExecutorTest {
  private static final Set<Capability> ETH69 = Set.of(EthProtocolVersion.V69.getCapability());
  private static final TransactionReceipt RECEIPT =
      new TransactionReceipt(1, 21_000L, List.of(), Optional.empty());

  private @Mock PeerSelector peerSelector;
  private @Mock PeerTaskRequestSender requestSender;
  private @Mock PeerTask<Object> peerTask;
  private @Mock SubProtocol subprotocol;
  private @Mock MessageData requestMessageData;
  private @Mock MessageData responseMessageData;
  private @Mock EthPeer ethPeer;
  private AutoCloseable mockCloser;

  private PeerTaskExecutor peerTaskExecutor;

  @BeforeEach
  public void beforeTest() {
    mockCloser = MockitoAnnotations.openMocks(this);
    peerTaskExecutor = new PeerTaskExecutor(peerSelector, requestSender, new NoOpMetricsSystem());
    when(ethPeer.getAgreedCapabilities()).thenReturn(Set.of(EthProtocol.LATEST));
  }

  @AfterEach
  public void afterTest() throws Exception {
    mockCloser.close();
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndSuccessfulFlow()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    Object responseObject = new Object();

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any()))
        .thenReturn(PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).recordUsefulResponse();

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertSame(responseObject, result.result().get());
    assertEquals(PeerTaskExecutorResponseCode.SUCCESS, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndPeerShouldBeDisconnected()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    Object responseObject = new Object();

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any()))
        .thenReturn(PeerTaskValidationResponse.NON_SEQUENTIAL_HEADERS_RETURNED);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer)
        .disconnect(DisconnectMessage.DisconnectReason.BREACH_OF_PROTOCOL_NON_SEQUENTIAL_HEADERS);

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertSame(responseObject, result.result().get());
    assertEquals(PeerTaskExecutorResponseCode.INVALID_RESPONSE, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndPeerSuppliedMalformedRlp()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any()))
        .thenThrow(new MalformedRlpFromPeerException(new Exception(), Bytes.EMPTY));

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);

    assertNotNull(result);
    assertFalse(result.result().isPresent());
    assertEquals(PeerTaskExecutorResponseCode.PEER_DISCONNECTED, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndPeerResponseFailingToDecode()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(responseMessageData.getData()).thenReturn(Bytes.EMPTY);
    when(peerTask.processResponse(any(), any())).thenThrow(new RLPException("malformed"));

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);

    assertNotNull(result);
    assertFalse(result.result().isPresent());
    assertEquals(PeerTaskExecutorResponseCode.PEER_DISCONNECTED, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerDisconnectsAPeerSendingANonCanonicalFrameTransactionInABody()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {
    final Transaction frameTransaction =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .createTransaction(SignatureAlgorithmFactory.getInstance().generateKeyPair());
    // EIP-8141: no encoding of a frame transaction without proofs has a trailing byte
    final Bytes nonCanonical =
        Bytes.concatenate(
            TransactionEncoder.encodeOpaqueBytes(frameTransaction, EncodingContext.BLOCK_BODY),
            Bytes.of(0));
    final BytesValueRLPOutput bodies = new BytesValueRLPOutput();
    bodies.startList();
    bodies.startList();
    bodies.writeList(List.of(nonCanonical), (transaction, out) -> out.writeBytes(transaction));
    bodies.writeEmptyList();
    bodies.endList();
    bodies.endList();
    when(requestSender.sendRequest(any(), any(), eq(ethPeer)))
        .thenReturn(BlockBodiesMessage.createUnsafe(bodies.encoded()));

    final PeerTaskExecutorResult<List<SyncBlock>> result =
        peerTaskExecutor.executeAgainstPeer(
            new GetSyncBlockBodiesFromPeerTask(
                List.of(new BlockHeaderTestFixture().buildHeader()),
                ProtocolScheduleFixture.MAINNET),
            ethPeer);

    verify(ethPeer).disconnect(DisconnectReason.BREACH_OF_PROTOCOL_MALFORMED_MESSAGE_RECEIVED);
    assertThat(result.responseCode()).isEqualTo(PeerTaskExecutorResponseCode.PEER_DISCONNECTED);
    assertThat(result.result()).isEmpty();
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndPartialSuccessfulFlow()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    Object responseObject = new Object();

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any())).thenReturn(PeerTaskValidationResponse.NO_RESULTS_RETURNED);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertEquals(PeerTaskExecutorResponseCode.INVALID_RESPONSE, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithRetriesAndSuccessfulFlowAfterFirstFailure()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {
    Object responseObject = new Object();
    int requestMessageDataCode = 123;
    String protocolName = "snap";

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(2);

    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn(protocolName);
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenThrow(new TimeoutException())
        .thenReturn(responseMessageData);
    when(requestMessageData.getCode()).thenReturn(requestMessageDataCode);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any()))
        .thenReturn(PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).recordRequestTimeout(protocolName, requestMessageDataCode);
    verify(ethPeer).recordUsefulResponse();

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertSame(responseObject, result.result().get());
    assertEquals(PeerTaskExecutorResponseCode.SUCCESS, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndPeerNotConnected()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenThrow(new PeerConnection.PeerNotConnected(""));

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    assertNotNull(result);
    assertTrue(result.result().isEmpty());
    assertEquals(PeerTaskExecutorResponseCode.PEER_DISCONNECTED, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndTimeoutException()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {
    int requestMessageDataCode = 123;
    String protocolName = "snap";

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn(protocolName);
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenThrow(new TimeoutException());
    when(requestMessageData.getCode()).thenReturn(requestMessageDataCode);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).recordRequestTimeout(protocolName, requestMessageDataCode);

    assertNotNull(result);
    assertTrue(result.result().isEmpty());
    assertEquals(PeerTaskExecutorResponseCode.TIMEOUT, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithNoRetriesAndInvalidResponseMessage()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenThrow(new InvalidPeerTaskResponseException());

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).recordUselessResponse(null);

    assertNotNull(result);
    assertTrue(result.result().isEmpty());
    assertEquals(PeerTaskExecutorResponseCode.INVALID_RESPONSE, result.responseCode());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testExecuteWithNoRetriesAndSuccessFlow()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {
    Object responseObject = new Object();

    when(peerSelector.getPeer(any(Predicate.class))).thenReturn(Optional.of(ethPeer));

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithOtherPeer()).thenReturn(0);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn("subprotocol");
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any()))
        .thenReturn(PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.executeAgainstPeer(peerTask, ethPeer);

    verify(ethPeer).recordUsefulResponse();

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertSame(responseObject, result.result().get());
    assertEquals(PeerTaskExecutorResponseCode.SUCCESS, result.responseCode());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testExecuteWithPeerSwitchingAndSuccessFlow()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          InvalidPeerTaskResponseException,
          MalformedRlpFromPeerException {
    Object responseObject = new Object();
    int requestMessageDataCode = 123;
    String protocolName = "snap";
    EthPeer peer2 = Mockito.mock(EthPeer.class);

    when(peerSelector.getPeer(any(Predicate.class)))
        .thenReturn(Optional.of(ethPeer))
        .thenReturn(Optional.of(peer2));

    when(peerTask.getRequestMessage(any())).thenReturn(requestMessageData);
    when(peerTask.getRetriesWithOtherPeer()).thenReturn(2);
    when(peerTask.getRetriesWithSamePeer()).thenReturn(0);
    when(peerTask.getSubProtocol()).thenReturn(subprotocol);
    when(subprotocol.getName()).thenReturn(protocolName);
    when(requestSender.sendRequest(subprotocol, requestMessageData, ethPeer))
        .thenThrow(new TimeoutException());
    when(requestMessageData.getCode()).thenReturn(requestMessageDataCode);
    when(requestSender.sendRequest(subprotocol, requestMessageData, peer2))
        .thenReturn(responseMessageData);
    when(peerTask.processResponse(any(), any())).thenReturn(responseObject);
    when(peerTask.validateResult(any()))
        .thenReturn(PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD);

    PeerTaskExecutorResult<Object> result = peerTaskExecutor.execute(peerTask);

    verify(ethPeer).recordRequestTimeout(protocolName, requestMessageDataCode);
    verify(peer2).recordUsefulResponse();

    assertNotNull(result);
    assertTrue(result.result().isPresent());
    assertSame(responseObject, result.result().get());
    assertEquals(PeerTaskExecutorResponseCode.SUCCESS, result.responseCode());
  }

  @Test
  public void testExecuteAgainstPeerWithEmptyReceiptsResponseDoesNotRetrySamePeer()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {
    when(ethPeer.getAgreedCapabilities()).thenReturn(ETH69);
    when(requestSender.sendRequest(any(), any(), eq(ethPeer)))
        .thenReturn(receiptsMessage(List.of()));

    PeerTaskExecutorResult<GetSyncReceiptsFromPeerTask.Response> result =
        peerTaskExecutor.executeAgainstPeer(receiptsTask(), ethPeer);

    assertEquals(PeerTaskExecutorResponseCode.INVALID_RESPONSE, result.responseCode());
    verify(requestSender).sendRequest(any(), any(), eq(ethPeer));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testExecuteWithPeerSwitchingAfterEmptyReceiptsInEachBatch()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {
    EthPeer peer2 = Mockito.mock(EthPeer.class);
    when(ethPeer.getAgreedCapabilities()).thenReturn(ETH69);
    when(peer2.getAgreedCapabilities()).thenReturn(ETH69);
    // the empty peer is ranked first for every batch, as on a tie in EthPeers.getPeer
    when(peerSelector.getPeer(any(Predicate.class)))
        .thenReturn(Optional.of(ethPeer))
        .thenReturn(Optional.of(peer2))
        .thenReturn(Optional.of(ethPeer))
        .thenReturn(Optional.of(peer2));
    when(requestSender.sendRequest(any(), any(), eq(ethPeer)))
        .thenReturn(receiptsMessage(List.of()));
    when(requestSender.sendRequest(any(), any(), eq(peer2)))
        .thenAnswer(invocation -> receiptsMessage(List.of(List.of(RECEIPT))));

    assertEquals(
        PeerTaskExecutorResponseCode.SUCCESS,
        peerTaskExecutor.execute(receiptsTask()).responseCode());
    assertEquals(
        PeerTaskExecutorResponseCode.SUCCESS,
        peerTaskExecutor.execute(receiptsTask()).responseCode());

    verify(requestSender, times(2)).sendRequest(any(), any(), eq(ethPeer));
    verify(requestSender, times(2)).sendRequest(any(), any(), eq(peer2));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testExecuteWithSinglePeerReturnsNoPeerAvailableAfterEmptyReceipts()
      throws PeerConnection.PeerNotConnected,
          ExecutionException,
          InterruptedException,
          TimeoutException {
    when(ethPeer.getAgreedCapabilities()).thenReturn(ETH69);
    // the only peer has been asked, so no other peer is left
    when(peerSelector.getPeer(any(Predicate.class)))
        .thenReturn(Optional.of(ethPeer))
        .thenReturn(Optional.empty());
    when(requestSender.sendRequest(any(), any(), eq(ethPeer)))
        .thenReturn(receiptsMessage(List.of()));

    assertEquals(
        PeerTaskExecutorResponseCode.NO_PEER_AVAILABLE,
        peerTaskExecutor.execute(receiptsTask()).responseCode());
    verify(requestSender).sendRequest(any(), any(), eq(ethPeer));
  }

  private static GetSyncReceiptsFromPeerTask receiptsTask() {
    SyncBlockBody body = Mockito.mock(SyncBlockBody.class);
    when(body.getTransactionCount()).thenReturn(1);
    BlockHeader header =
        new BlockHeaderTestFixture()
            .receiptsRoot(BodyValidation.receiptsRoot(List.of(RECEIPT)))
            .buildHeader();
    return new GetSyncReceiptsFromPeerTask(
        new GetSyncReceiptsFromPeerTask.Request(List.of(new SyncBlock(header, body)), List.of()),
        Mockito.mock(ProtocolSchedule.class),
        new SyncTransactionReceiptEncoder(new SimpleNoCopyRlpEncoder()));
  }

  private static MessageData receiptsMessage(final List<List<TransactionReceipt>> receipts) {
    return ReceiptsMessage.createUnsafe(
        serializeReceiptsList(receipts, ETH69_RECEIPT_CONFIGURATION));
  }
}
