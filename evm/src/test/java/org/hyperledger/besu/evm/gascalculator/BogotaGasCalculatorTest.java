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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;

import java.util.List;

import org.junit.jupiter.api.Test;

class BogotaGasCalculatorTest {

  private static final List<Address> VERIFIERS =
      List.of(Address.SECP256K1_VERIFIER, Address.LEANSPHINCS_VERIFIER);

  private final GasCalculator bogota = new BogotaGasCalculator();

  @Test
  void onlyTheEip8141AddressesAreProtocolVerifiers() {
    assertThat(VERIFIERS).allMatch(bogota::isProtocolVerifier);
    assertThat(
            List.of(
                Address.fromHexString("0x81a0"),
                // the removed P-256 verifier
                Address.fromHexString("0x81a2"),
                Address.fromHexString("0x81a4"),
                Address.ECREC,
                Address.P256_VERIFY,
                Address.ZERO))
        .noneMatch(bogota::isProtocolVerifier);
  }

  /** A delegation to a verifier runs no code, yet a verifier is priced as an ordinary account. */
  @Test
  void aProtocolVerifierIsACodelessDelegationTargetButNotAPrecompile() {
    assertThat(VERIFIERS)
        .noneMatch(bogota::isPrecompile)
        .allMatch(bogota::isCodelessDelegationTarget);
    assertThat(bogota.isCodelessDelegationTarget(Address.ECREC)).isTrue();
    assertThat(bogota.isCodelessDelegationTarget(Address.fromHexString("0x81a4"))).isFalse();
  }

  @Test
  void bogotaAllowsTheEip8483SystemItemsInTheBlockAccessList() {
    assertThat(bogota.getBlockAccessListSystemItems()).isEqualTo(12_000L);
    assertThat(new AmsterdamGasCalculator().getBlockAccessListSystemItems()).isZero();
  }

  @Test
  void beforeBogotaAVerifierAddressIsAnOrdinaryAccount() {
    final GasCalculator amsterdam = new AmsterdamGasCalculator();

    assertThat(VERIFIERS)
        .noneMatch(amsterdam::isProtocolVerifier)
        .noneMatch(amsterdam::isCodelessDelegationTarget);
  }
}
