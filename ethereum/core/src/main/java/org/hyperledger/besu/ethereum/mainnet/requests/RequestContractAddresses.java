/*
 * Copyright contributors to Hyperledger Besu.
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

import org.hyperledger.besu.config.GenesisConfigOptions;
import org.hyperledger.besu.datatypes.Address;

import java.util.NoSuchElementException;

public class RequestContractAddresses {
  /** EIP-7002 withdrawal request predeploy (spec-fixed default when not configured). */
  public static final Address DEFAULT_WITHDRAWAL_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0x00000961Ef480Eb55e80D19ad83579A64c007002");

  /** EIP-7251 consolidation request predeploy (spec-fixed default when not configured). */
  public static final Address DEFAULT_CONSOLIDATION_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0x0000BBdDc7CE488642fb579F8B00f3a590007251");

  /** EIP-8282 builder deposit request predeploy (spec-fixed default when not configured). */
  public static final Address DEFAULT_BUILDER_DEPOSIT_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0x0000BFF46984E3725691FA540A8C7589300D8282");

  /** EIP-8282 builder exit request predeploy (spec-fixed default when not configured). */
  public static final Address DEFAULT_BUILDER_EXIT_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0x000064D678505AD48F8CCB093BC65613800E8282");

  /**
   * EIP-8483 validator PQ registration request predeploy, at its EIP-7997 {@code CREATE2} address
   * (salt 20016546) for the ethereum/sys-asm 38c6ece0 init code (leanVM bindings-v0.25.0, 150-byte
   * records). The address changes whenever that init code does.
   */
  public static final Address DEFAULT_PQ_VALIDATOR_REGISTRATION_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0x8874C93c00294137fc7f76089058d1cdf40A8483");

  /**
   * EIP-8483 builder PQ registration request predeploy, at its EIP-7997 {@code CREATE2} address
   * (salt 11116990) for the ethereum/sys-asm 38c6ece0 init code (108-byte records).
   */
  public static final Address DEFAULT_PQ_BUILDER_REGISTRATION_REQUEST_CONTRACT_ADDRESS =
      Address.fromHexString("0xB02e5E352e1aBbD14eBB6968110CAc90270b8483");

  private final Address withdrawalRequestContractAddress;
  private final Address depositContractAddress;
  private final Address consolidationRequestContractAddress;
  private final Address builderDepositRequestContractAddress;
  private final Address builderExitRequestContractAddress;
  private final Address pqValidatorRegistrationRequestContractAddress;
  private final Address pqBuilderRegistrationRequestContractAddress;

  private RequestContractAddresses(
      final Address withdrawalRequestContractAddress,
      final Address depositContractAddress,
      final Address consolidationRequestContractAddress,
      final Address builderDepositRequestContractAddress,
      final Address builderExitRequestContractAddress,
      final Address pqValidatorRegistrationRequestContractAddress,
      final Address pqBuilderRegistrationRequestContractAddress) {
    this.withdrawalRequestContractAddress = withdrawalRequestContractAddress;
    this.depositContractAddress = depositContractAddress;
    this.consolidationRequestContractAddress = consolidationRequestContractAddress;
    this.builderDepositRequestContractAddress = builderDepositRequestContractAddress;
    this.builderExitRequestContractAddress = builderExitRequestContractAddress;
    this.pqValidatorRegistrationRequestContractAddress =
        pqValidatorRegistrationRequestContractAddress;
    this.pqBuilderRegistrationRequestContractAddress = pqBuilderRegistrationRequestContractAddress;
  }

  public static RequestContractAddresses fromGenesis(
      final GenesisConfigOptions genesisConfigOptions) {
    return new RequestContractAddresses(
        genesisConfigOptions
            .getWithdrawalRequestContractAddress()
            .orElse(DEFAULT_WITHDRAWAL_REQUEST_CONTRACT_ADDRESS),
        // The deposit contract address differs per network, so it has no default.
        genesisConfigOptions
            .getDepositContractAddress()
            .orElseThrow(() -> new NoSuchElementException("Deposit Contract Address not found")),
        genesisConfigOptions
            .getConsolidationRequestContractAddress()
            .orElse(DEFAULT_CONSOLIDATION_REQUEST_CONTRACT_ADDRESS),
        genesisConfigOptions
            .getBuilderDepositRequestContractAddress()
            .orElse(DEFAULT_BUILDER_DEPOSIT_REQUEST_CONTRACT_ADDRESS),
        genesisConfigOptions
            .getBuilderExitRequestContractAddress()
            .orElse(DEFAULT_BUILDER_EXIT_REQUEST_CONTRACT_ADDRESS),
        genesisConfigOptions
            .getPqValidatorRegistrationRequestContractAddress()
            .orElse(DEFAULT_PQ_VALIDATOR_REGISTRATION_REQUEST_CONTRACT_ADDRESS),
        genesisConfigOptions
            .getPqBuilderRegistrationRequestContractAddress()
            .orElse(DEFAULT_PQ_BUILDER_REGISTRATION_REQUEST_CONTRACT_ADDRESS));
  }

  /**
   * Whether the genesis leaves either EIP-8282 builder request contract address unset, so that
   * {@link #fromGenesis} falls back to the spec-fixed default for it.
   *
   * @param genesisConfigOptions the genesis config options
   * @return true if the builder deposit or builder exit address is not configured
   */
  public static boolean usesDefaultBuilderAddresses(
      final GenesisConfigOptions genesisConfigOptions) {
    return genesisConfigOptions.getBuilderDepositRequestContractAddress().isEmpty()
        || genesisConfigOptions.getBuilderExitRequestContractAddress().isEmpty();
  }

  /**
   * Whether the genesis leaves either EIP-8483 PQ registration request contract address unset, so
   * that {@link #fromGenesis} falls back to the provisional default for it.
   *
   * @param genesisConfigOptions the genesis config options
   * @return true if the validator or builder PQ registration address is not configured
   */
  public static boolean usesDefaultPqRegistrationAddresses(
      final GenesisConfigOptions genesisConfigOptions) {
    return genesisConfigOptions.getPqValidatorRegistrationRequestContractAddress().isEmpty()
        || genesisConfigOptions.getPqBuilderRegistrationRequestContractAddress().isEmpty();
  }

  public Address getWithdrawalRequestContractAddress() {
    return withdrawalRequestContractAddress;
  }

  public Address getDepositContractAddress() {
    return depositContractAddress;
  }

  public Address getConsolidationRequestContractAddress() {
    return consolidationRequestContractAddress;
  }

  public Address getBuilderDepositRequestContractAddress() {
    return builderDepositRequestContractAddress;
  }

  public Address getBuilderExitRequestContractAddress() {
    return builderExitRequestContractAddress;
  }

  public Address getPqValidatorRegistrationRequestContractAddress() {
    return pqValidatorRegistrationRequestContractAddress;
  }

  public Address getPqBuilderRegistrationRequestContractAddress() {
    return pqBuilderRegistrationRequestContractAddress;
  }
}
