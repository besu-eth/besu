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
package org.hyperledger.besu.evm.gascalculator;

import org.hyperledger.besu.datatypes.Address;

import java.util.Set;

/**
 * Gas calculator for Bogota, with the EIP-8141 protocol verifiers and the EIP-8483 block access
 * list system-item allowance.
 */
public class BogotaGasCalculator extends AmsterdamGasCalculator {

  private static final Set<Address> PROTOCOL_VERIFIERS =
      Set.of(Address.SECP256K1_VERIFIER, Address.LEANSPHINCS_VERIFIER);

  // EIP-8483 BAL_SYSTEM_ITEMS: covers two full PQ registration dequeues (up to 9,224 items) and
  // the items of the other system calls and withdrawals.
  private static final long BLOCK_ACCESS_LIST_SYSTEM_ITEMS = 12_000L;

  /** Instantiates a new Bogota gas calculator. */
  public BogotaGasCalculator() {
    super();
  }

  @Override
  public long getBlockAccessListSystemItems() {
    return BLOCK_ACCESS_LIST_SYSTEM_ITEMS;
  }

  @Override
  public boolean isProtocolVerifier(final Address address) {
    return PROTOCOL_VERIFIERS.contains(address);
  }
}
