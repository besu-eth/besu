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
package org.hyperledger.besu.ethereum.mainnet.requests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.datatypes.Address;

import java.util.NoSuchElementException;

import org.junit.jupiter.api.Test;

public class RequestContractAddressesTest {

  @Test
  public void defaultsWithdrawalAndConsolidationAddressesWhenAbsent() {
    final String json =
        """
        {"config": {
          "depositContractAddress": "0x00000000219ab540356cBB839Cbe05303d7705Fa"
        }}
        """;

    final RequestContractAddresses addresses =
        RequestContractAddresses.fromGenesis(GenesisConfig.fromConfig(json).getConfigOptions());

    assertThat(addresses.getWithdrawalRequestContractAddress())
        .isEqualTo(RequestContractAddresses.DEFAULT_WITHDRAWAL_REQUEST_CONTRACT_ADDRESS);
    assertThat(addresses.getConsolidationRequestContractAddress())
        .isEqualTo(RequestContractAddresses.DEFAULT_CONSOLIDATION_REQUEST_CONTRACT_ADDRESS);
    assertThat(addresses.getPqValidatorRegistrationRequestContractAddress())
        .isEqualTo(
            RequestContractAddresses.DEFAULT_PQ_VALIDATOR_REGISTRATION_REQUEST_CONTRACT_ADDRESS)
        .isEqualTo(Address.fromHexString("0x8b60B223EedAaffD3d87794C0233a8cB540a8483"));
    assertThat(addresses.getPqBuilderRegistrationRequestContractAddress())
        .isEqualTo(
            RequestContractAddresses.DEFAULT_PQ_BUILDER_REGISTRATION_REQUEST_CONTRACT_ADDRESS)
        .isEqualTo(Address.fromHexString("0xfdA7E1f25B9142e1E4E3e2B01cF8Be40620b8483"));
    assertThat(addresses.getDepositContractAddress())
        .isEqualTo(Address.fromHexString("0x00000000219ab540356cBB839Cbe05303d7705Fa"));
  }

  @Test
  public void configuredRequestAddressesOverrideDefaults() {
    final String json =
        """
        {"config": {
          "depositContractAddress": "0x0000000000000000000000000000000000000001",
          "withdrawalRequestContractAddress": "0x0000000000000000000000000000000000000002",
          "consolidationRequestContractAddress": "0x0000000000000000000000000000000000000003",
          "pqValidatorRegistrationRequestContractAddress": "0x0000000000000000000000000000000000000006",
          "pqBuilderRegistrationRequestContractAddress": "0x0000000000000000000000000000000000000007"
        }}
        """;

    final RequestContractAddresses addresses =
        RequestContractAddresses.fromGenesis(GenesisConfig.fromConfig(json).getConfigOptions());

    assertThat(addresses.getWithdrawalRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000002"));
    assertThat(addresses.getConsolidationRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000003"));
    assertThat(addresses.getPqValidatorRegistrationRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000006"));
    assertThat(addresses.getPqBuilderRegistrationRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000007"));
  }

  @Test
  public void depositContractAddressIsRequired() {
    assertThatExceptionOfType(NoSuchElementException.class)
        .isThrownBy(
            () ->
                RequestContractAddresses.fromGenesis(
                    GenesisConfig.fromConfig("{\"config\": {}}").getConfigOptions()))
        .withMessageContaining("Deposit Contract Address not found");
  }

  @Test
  public void reportsDefaultBuilderAddressesWhenEitherIsAbsent() {
    final String none = "{\"config\": {}}";
    final String depositOnly =
        """
        {"config": {
          "builderDepositRequestContractAddress": "0x0000000000000000000000000000000000000004"
        }}
        """;
    final String exitOnly =
        """
        {"config": {
          "builderExitRequestContractAddress": "0x0000000000000000000000000000000000000005"
        }}
        """;

    for (final String json : new String[] {none, depositOnly, exitOnly}) {
      assertThat(
              RequestContractAddresses.usesDefaultBuilderAddresses(
                  GenesisConfig.fromConfig(json).getConfigOptions()))
          .as(json)
          .isTrue();
    }
  }

  @Test
  public void doesNotReportDefaultsWhenBothBuilderAddressesAreConfigured() {
    final String json =
        """
        {"config": {
          "depositContractAddress": "0x0000000000000000000000000000000000000001",
          "builderDepositRequestContractAddress": "0x0000000000000000000000000000000000000004",
          "builderExitRequestContractAddress": "0x0000000000000000000000000000000000000005"
        }}
        """;
    final var options = GenesisConfig.fromConfig(json).getConfigOptions();

    assertThat(RequestContractAddresses.usesDefaultBuilderAddresses(options)).isFalse();
    final RequestContractAddresses addresses = RequestContractAddresses.fromGenesis(options);
    assertThat(addresses.getBuilderDepositRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000004"));
    assertThat(addresses.getBuilderExitRequestContractAddress())
        .isEqualTo(Address.fromHexString("0x0000000000000000000000000000000000000005"));
  }

  @Test
  public void reportsDefaultPqRegistrationAddressesWhenEitherIsAbsent() {
    final String none = "{\"config\": {}}";
    final String validatorOnly =
        """
        {"config": {
          "pqValidatorRegistrationRequestContractAddress": "0x8483000000000000000000000000000000000001"
        }}
        """;
    final String builderOnly =
        """
        {"config": {
          "pqBuilderRegistrationRequestContractAddress": "0x8483000000000000000000000000000000000002"
        }}
        """;

    for (final String json : new String[] {none, validatorOnly, builderOnly}) {
      assertThat(
              RequestContractAddresses.usesDefaultPqRegistrationAddresses(
                  GenesisConfig.fromConfig(json).getConfigOptions()))
          .as(json)
          .isTrue();
    }
  }

  @Test
  public void doesNotReportDefaultsWhenBothPqRegistrationAddressesAreConfigured() {
    final String json =
        """
        {"config": {
          "pqValidatorRegistrationRequestContractAddress": "0x8483000000000000000000000000000000000001",
          "pqBuilderRegistrationRequestContractAddress": "0x8483000000000000000000000000000000000002"
        }}
        """;

    assertThat(
            RequestContractAddresses.usesDefaultPqRegistrationAddresses(
                GenesisConfig.fromConfig(json).getConfigOptions()))
        .isFalse();
  }
}
