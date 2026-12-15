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
package org.hyperledger.besu.evmtool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.merge.blockcreation.MergeMiningCoordinator.ForkchoiceResult;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EvmToolMergeCoordinatorTest {

  private static final Hash HEAD_HASH =
      Hash.fromHexString("0x5f9b7daddf4753cebbae3b69846a116f54eff5c4aab34e30929281ae2db2646f");

  private final ProtocolContext protocolContext = mock(ProtocolContext.class);
  private final MutableBlockchain blockchain = mock(MutableBlockchain.class);
  private final WorldStateArchive worldStateArchive = mock(WorldStateArchive.class);
  private final BlockHeader head = mock(BlockHeader.class);
  private EvmToolMergeCoordinator coordinator;

  @BeforeEach
  void setUp() {
    when(head.getHash()).thenReturn(HEAD_HASH);
    when(head.getBlockHash()).thenReturn(HEAD_HASH);
    when(head.getStateRoot()).thenReturn(Hash.EMPTY_TRIE_HASH);
    when(protocolContext.getBlockchain()).thenReturn(blockchain);
    when(protocolContext.getWorldStateArchive()).thenReturn(worldStateArchive);
    when(blockchain.contains(HEAD_HASH)).thenReturn(true);
    when(blockchain.getChainHeadHash()).thenReturn(HEAD_HASH);
    coordinator =
        new EvmToolMergeCoordinator(
            protocolContext, mock(ProtocolSchedule.class), mock(EthScheduler.class));
  }

  @Test
  void forkchoiceUpdateMovesTheHeadWorldStateToTheNewHead() {
    when(worldStateArchive.getWorldState(any(WorldStateQueryParams.class)))
        .thenReturn(Optional.of(mock(MutableWorldState.class)));

    final ForkchoiceResult result = coordinator.updateForkChoice(head, Hash.ZERO, Hash.ZERO);

    assertThat(result.getStatus()).isEqualTo(ForkchoiceResult.Status.VALID);
    verify(worldStateArchive)
        .getWorldState(
            argThat(
                params ->
                    params.shouldWorldStateUpdateHead()
                        && params.getBlockHash().equals(HEAD_HASH)));
  }

  @Test
  void forkchoiceUpdateFailsWhenTheHeadWorldStateCannotBeMovedToTheNewHead() {
    // as when the trie log saved by the block's import does not reproduce its state root
    when(worldStateArchive.getWorldState(any(WorldStateQueryParams.class)))
        .thenReturn(Optional.empty());

    final ForkchoiceResult result = coordinator.updateForkChoice(head, Hash.ZERO, Hash.ZERO);

    assertThat(result.getStatus()).isEqualTo(ForkchoiceResult.Status.INTERNAL_ERROR);
    assertThat(result.getErrorMessage()).contains("Failed to set new head");
  }
}
