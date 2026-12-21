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
package org.hyperledger.besu.consensus.common.bft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.consensus.common.EpochManager;
import org.hyperledger.besu.consensus.common.ForkSpec;
import org.hyperledger.besu.consensus.common.ForksSchedule;
import org.hyperledger.besu.consensus.common.MigratingConsensusContext;
import org.hyperledger.besu.consensus.common.MigratingProtocolContext;
import org.hyperledger.besu.consensus.common.validator.ValidatorProvider;
import org.hyperledger.besu.consensus.common.validator.VoteProvider;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.ConsensusContext;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.plugin.ServiceManager;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

class ChainHeadValidatorProviderTest {

  private static final long MIGRATION_BLOCK = 10L;

  private final MutableBlockchain blockchain = mock(MutableBlockchain.class);
  private final BlockHeader chainHead = mock(BlockHeader.class);

  private final VoteProvider ibft2Votes = mock(VoteProvider.class);
  private final VoteProvider qbftVotes = mock(VoteProvider.class);
  private final ValidatorProvider ibft2Validators = validatorProvider(ibft2Votes, "0x01");
  private final ValidatorProvider qbftValidators = validatorProvider(qbftVotes, "0x02");

  @Test
  void followsTheConsensusContextOfTheNextBlock() {
    final ChainHeadValidatorProvider provider =
        new ChainHeadValidatorProvider(migratingProtocolContext());

    // Created before the migration block, as JSON-RPC methods are on a node that restarted with
    // the migration genesis while IBFT2 was still running
    when(chainHead.getNumber()).thenReturn(MIGRATION_BLOCK - 2);
    assertThat(provider.getVoteProviderAtHead()).contains(ibft2Votes);
    assertThat(provider.getValidatorsAtHead()).containsExactly(Address.fromHexString("0x01"));

    // The chain head is now the block before the migration block, so the next block is QBFT
    when(chainHead.getNumber()).thenReturn(MIGRATION_BLOCK - 1);
    assertThat(provider.getVoteProviderAtHead()).contains(qbftVotes);
    assertThat(provider.getValidatorsAtHead()).containsExactly(Address.fromHexString("0x02"));
  }

  private MigratingProtocolContext migratingProtocolContext() {
    when(blockchain.getChainHeadHeader()).thenReturn(chainHead);
    final ForksSchedule<ConsensusContext> contextSchedule =
        new ForksSchedule<>(
            List.of(
                new ForkSpec<>(0L, bftContext(ibft2Validators)),
                new ForkSpec<>(MIGRATION_BLOCK, bftContext(qbftValidators))));
    return new MigratingProtocolContext(
        blockchain,
        mock(WorldStateArchive.class),
        new MigratingConsensusContext(contextSchedule),
        new BadBlockManager(),
        new ServiceManager.SimpleServiceManager());
  }

  private static BftContext bftContext(final ValidatorProvider validatorProvider) {
    return new BftContext(
        validatorProvider, mock(EpochManager.class), mock(BftBlockInterface.class));
  }

  private static ValidatorProvider validatorProvider(
      final VoteProvider voteProvider, final String validator) {
    final ValidatorProvider validatorProvider = mock(ValidatorProvider.class);
    when(validatorProvider.getVoteProviderAtHead()).thenReturn(Optional.of(voteProvider));
    when(validatorProvider.getValidatorsAtHead())
        .thenReturn(List.of(Address.fromHexString(validator)));
    return validatorProvider;
  }
}
