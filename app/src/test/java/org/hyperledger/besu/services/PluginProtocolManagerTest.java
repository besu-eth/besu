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
package org.hyperledger.besu.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

import java.util.List;

import org.junit.jupiter.api.Test;

class PluginProtocolManagerTest {

  @Test
  void advertisesEveryVersion() {
    final SubProtocolDefinition definition = mock(SubProtocolDefinition.class);
    when(definition.getName()).thenReturn("abc");
    when(definition.getVersions()).thenReturn(List.of(1, 2));
    final PluginProtocolManager protocolManager = new PluginProtocolManager(definition);

    assertThat(protocolManager.getSupportedProtocol()).isEqualTo("abc");
    assertThat(protocolManager.getSupportedCapabilities())
        .containsExactly(Capability.create("abc", 1), Capability.create("abc", 2));
    assertThat(protocolManager.getHighestProtocolVersion()).isEqualTo(2);
  }
}
