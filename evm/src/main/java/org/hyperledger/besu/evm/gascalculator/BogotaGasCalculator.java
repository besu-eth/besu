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
 * Gas calculator for Bogota: Amsterdam's, with the EIP-8141 protocol verifiers. They are not
 * precompiles, so they keep ordinary warm and cold access pricing.
 */
public class BogotaGasCalculator extends AmsterdamGasCalculator {

  private static final Set<Address> PROTOCOL_VERIFIERS =
      Set.of(Address.SECP256K1_VERIFIER, Address.P256_VERIFIER, Address.LEANSPHINCS_VERIFIER);

  /** Instantiates a new Bogota gas calculator. */
  public BogotaGasCalculator() {
    super();
  }

  @Override
  public boolean isProtocolVerifier(final Address address) {
    return PROTOCOL_VERIFIERS.contains(address);
  }
}
