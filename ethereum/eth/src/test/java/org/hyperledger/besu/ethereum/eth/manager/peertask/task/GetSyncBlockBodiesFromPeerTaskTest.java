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
package org.hyperledger.besu.ethereum.eth.manager.peertask.task;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.messages.BlockBodiesMessage;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class GetSyncBlockBodiesFromPeerTaskTest {

  private static ProtocolSchedule protocolSchedule;

  @BeforeAll
  public static void setup() {
    protocolSchedule = mock(ProtocolSchedule.class);
    final ProtocolSpec protocolSpec = mock(ProtocolSpec.class);
    when(protocolSpec.isPoS()).thenReturn(true);
    when(protocolSchedule.getByBlockHeader(Mockito.any())).thenReturn(protocolSpec);
  }

  @Test
  public void rejectsResponseWithMoreBodiesThanRequested() {
    final GetSyncBlockBodiesFromPeerTask task =
        new GetSyncBlockBodiesFromPeerTask(List.of(mockBlockHeader()), protocolSchedule);
    final byte[] emptyBodies = new byte[1_000];
    Arrays.fill(emptyBodies, (byte) 0xc0);
    final MessageData bodiesMessage =
        BlockBodiesMessage.createUnsafe(
            Bytes.concatenate(Bytes.fromHexString("0xf903e8"), Bytes.wrap(emptyBodies)));

    Assertions.assertThrows(
        RLPException.class, () -> task.processResponse(bodiesMessage, Set.of()));
  }

  private BlockHeader mockBlockHeader() {
    final BlockHeader blockHeader = mock(BlockHeader.class);
    when(blockHeader.getNumber()).thenReturn(1L);
    when(blockHeader.getHash()).thenReturn(Hash.ZERO);
    when(blockHeader.getBlockHash()).thenReturn(Hash.ZERO);
    return blockHeader;
  }
}
