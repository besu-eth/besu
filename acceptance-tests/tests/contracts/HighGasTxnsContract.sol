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
pragma solidity >=0.8.0 <0.9.0;

/**
 * Supports high-gas transaction tests by burning EVM *execution* gas (keccak compute) until only
 * `reserve` gas remains. The loop cost is execution gas, not EIP-8037 state gas, so on a chain that
 * caps execution at TX_MAX_GAS_LIMIT (2^24) this transaction can never report more than ~2^24
 * gasUsed, no matter how high its gas limit. Once the BFT pertxgaslimit override also raises the
 * execution cap, a 40M-limit call here consumes ~40M. The BFT soak test tells the two apart with a
 * gasUsed assertion.
 */
contract HighGasTxnsContract {
    uint256 public result;

    function burnDownTo(uint256 reserve) external returns (uint256) {
        uint256 acc = result + 1;
        // Leave `reserve` execution gas for the trailing SSTORE/return.
        while (gasleft() > reserve) {
            acc = uint256(keccak256(abi.encodePacked(acc)));
        }
        result = acc;
        return acc;
    }
}
