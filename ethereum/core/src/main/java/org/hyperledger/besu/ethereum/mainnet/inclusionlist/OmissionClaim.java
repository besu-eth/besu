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
package org.hyperledger.besu.ethereum.mainnet.inclusionlist;

import org.hyperledger.besu.datatypes.Hash;

/**
 * An EIP-7805 omission claim ({@code OmissionClaimV1}): the builder's claim that the inclusion list
 * transaction {@code transactionHash} could not be included in the payload, to be verified against
 * the state at {@code evaluationIndex}.
 *
 * <p>An {@code evaluationIndex} of {@code 0} refers to the state before the first transaction of
 * the payload, and one of {@code len(transactions)} to the state after the last one.
 *
 * @param transactionHash the hash of the inclusion list transaction whose omission is claimed
 * @param evaluationIndex the index in the payload's transactions at which the omission is evaluated
 */
public record OmissionClaim(Hash transactionHash, long evaluationIndex) {}
