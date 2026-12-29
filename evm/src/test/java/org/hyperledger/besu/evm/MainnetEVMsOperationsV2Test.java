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
package org.hyperledger.besu.evm;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.operation.InvalidOperation;
import org.hyperledger.besu.evm.operation.JumpOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.SStoreOperation;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.v2.operation.AbstractOperationV2;
import org.hyperledger.besu.evm.v2.operation.InvalidOperationV2;
import org.hyperledger.besu.evm.v2.operation.SStoreOperationV2;

import java.math.BigInteger;
import java.util.List;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

class MainnetEVMsOperationsV2Test {

  static final List<Function<EvmConfiguration, EVM>> FORKS =
      List.of(
          MainnetEVMs::frontier,
          MainnetEVMs::homestead,
          MainnetEVMs::spuriousDragon,
          MainnetEVMs::tangerineWhistle,
          MainnetEVMs::byzantium,
          MainnetEVMs::constantinople,
          MainnetEVMs::petersburg,
          MainnetEVMs::istanbul,
          MainnetEVMs::berlin,
          MainnetEVMs::london,
          MainnetEVMs::paris,
          MainnetEVMs::shanghai,
          MainnetEVMs::cancun,
          MainnetEVMs::prague,
          c -> MainnetEVMs.osaka(BigInteger.ONE, c),
          MainnetEVMs::amsterdam,
          MainnetEVMs::heze,
          MainnetEVMs::bogota,
          MainnetEVMs::polis,
          MainnetEVMs::bangkok,
          MainnetEVMs::futureEips,
          MainnetEVMs::experimentalEips);

  @ParameterizedTest
  @FieldSource("FORKS")
  void registersAV2OperationForEveryV1Operation(final Function<EvmConfiguration, EVM> fork) {
    final EVM evmV1 = fork.apply(TestEvmConfigurations.EVM_V1);
    final EVM evmV2 = fork.apply(TestEvmConfigurations.EVM_V2);
    final Operation[] v1 = evmV1.getOperationsUnsafe();
    final Operation[] v2 = evmV2.getOperationsUnsafe();

    assertThat(evmV2.getChainId()).isEqualTo(evmV1.getChainId());
    for (int opcode = 0; opcode < 256; opcode++) {
      final String at = String.format("%s opcode 0x%02x", evmV2.getEvmVersion(), opcode);
      if (v1[opcode] == null) {
        assertThat(v2[opcode]).as(at).isNull();
        continue;
      }

      assertThat(v1[opcode]).as(at).isNotInstanceOf(AbstractOperationV2.class);
      assertThat(v2[opcode]).as(at).isInstanceOf(AbstractOperationV2.class);
      assertThat(v2[opcode] instanceof InvalidOperationV2)
          .as(at)
          .isEqualTo(v1[opcode] instanceof InvalidOperation);
      assertThat(v2[opcode].getOpcode()).as(at).isEqualTo(v1[opcode].getOpcode());
      assertThat(v2[opcode].getName()).as(at).isEqualTo(v1[opcode].getName());
      assertThat(v2[opcode].getStackItemsProduced())
          .as(at)
          .isEqualTo(v1[opcode].getStackItemsProduced());
      // v1 JUMP declares two stack items consumed, but it takes only the destination
      if (!(v1[opcode] instanceof JumpOperation)) {
        assertThat(v2[opcode].getStackItemsConsumed())
            .as(at)
            .isEqualTo(v1[opcode].getStackItemsConsumed());
      }
      if (v1[opcode] instanceof SStoreOperation sStore) {
        assertThat(((SStoreOperationV2) v2[opcode]).getMinimumGasRemaining())
            .as(at)
            .isEqualTo(sStore.getMinimumGasRemaining());
      }
    }
  }

  @Test
  void reportsTheChainIdOfTheForkWithEvmV2() {
    final EVM evm = MainnetEVMs.cancun(BigInteger.valueOf(0x1234), TestEvmConfigurations.EVM_V2);

    assertThat(evm.getChainId()).contains(Bytes32.fromHexString("0x1234"));
  }
}
