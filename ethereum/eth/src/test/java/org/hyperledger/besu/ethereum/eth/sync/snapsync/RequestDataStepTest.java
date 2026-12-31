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
package org.hyperledger.besu.ethereum.eth.sync.snapsync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.trie.RangeManager.MAX_RANGE;
import static org.hyperledger.besu.ethereum.trie.RangeManager.MIN_RANGE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.messages.snap.AccountRangeMessage;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.AccountRangeDataRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.SnapDataRequest;
import org.hyperledger.besu.ethereum.eth.sync.snapsync.request.SnapRequestContext;
import org.hyperledger.besu.ethereum.worldstate.WorldStateStorageCoordinator;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.services.tasks.Task;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RequestDataStepTest {

  private final Hash stateRoot = Hash.hash(Bytes.of(1));
  private final EthContext ethContext = mock(EthContext.class);
  private RequestDataStep requestDataStep;

  @BeforeEach
  void createRequestDataStep() {
    final SnapSyncProcessState snapSyncState = mock(SnapSyncProcessState.class);
    when(snapSyncState.getPivotBlockHeader())
        .thenReturn(Optional.of(new BlockHeaderTestFixture().stateRoot(stateRoot).buildHeader()));
    requestDataStep =
        new RequestDataStep(
            ethContext,
            mock(WorldStateStorageCoordinator.class),
            snapSyncState,
            mock(SnapRequestContext.class),
            SnapSyncConfiguration.getDefault(),
            new NoOpMetricsSystem());
  }

  @Test
  void anExceptionWhileProcessingAnAccountRangeResponseLeavesTheRequestToRetry() {
    // the peer task hands any answer with a proof to the request
    FakeSnapPeer.answerEveryRequestWith(
        ethContext,
        AccountRangeMessage.create(Map.of(), List.of(Bytes.of(1))).wrapMessageData(BigInteger.ONE));
    final AccountRangeDataRequest request =
        spy(SnapDataRequest.createAccountRangeDataRequest(stateRoot, MIN_RANGE, MAX_RANGE));
    doThrow(new IllegalStateException()).when(request).addResponse(any(), any(), any());
    final Task<SnapDataRequest> task = new StubTask(request);

    // a failed future would fail the download pipeline and restart snap sync
    assertThat(requestDataStep.requestAccount(task).join()).isSameAs(task);
    verify(request).addResponse(any(), any(), any());
    assertThat(request.isResponseReceived()).isFalse();
  }
}
