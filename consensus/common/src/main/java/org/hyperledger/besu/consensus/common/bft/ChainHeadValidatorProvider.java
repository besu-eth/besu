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

import org.hyperledger.besu.consensus.common.validator.ValidatorProvider;
import org.hyperledger.besu.consensus.common.validator.VoteProvider;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;

import java.util.Collection;
import java.util.Optional;

/**
 * A {@link ValidatorProvider} that looks up the {@link BftContext} for the next block on every
 * call, instead of once when it is created.
 *
 * <p>On a network migrating between consensus mechanisms (IBFT 2.0 to QBFT), the consensus context
 * depends on the chain head. A provider taken from the context at startup keeps the context of the
 * mechanism that was running then, so, for example, a validator vote proposed over JSON-RPC after
 * the migration block would go to a vote queue that the new mechanism never reads.
 */
public class ChainHeadValidatorProvider implements ValidatorProvider {

  private final ProtocolContext protocolContext;

  /**
   * Instantiates a new chain head validator provider.
   *
   * @param protocolContext the protocol context to look up the consensus context in
   */
  public ChainHeadValidatorProvider(final ProtocolContext protocolContext) {
    this.protocolContext = protocolContext;
  }

  private ValidatorProvider current() {
    return protocolContext.getConsensusContext(BftContext.class).getValidatorProvider();
  }

  @Override
  public Collection<Address> getValidatorsAtHead() {
    return current().getValidatorsAtHead();
  }

  @Override
  public Collection<Address> getValidatorsAfterBlock(final BlockHeader header) {
    return current().getValidatorsAfterBlock(header);
  }

  @Override
  public Collection<Address> getValidatorsForBlock(final BlockHeader header) {
    return current().getValidatorsForBlock(header);
  }

  @Override
  public Optional<VoteProvider> getVoteProviderAtHead() {
    return current().getVoteProviderAtHead();
  }

  @Override
  public Optional<VoteProvider> getVoteProviderAfterBlock(final BlockHeader header) {
    return current().getVoteProviderAfterBlock(header);
  }
}
