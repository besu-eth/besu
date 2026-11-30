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

import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.CapabilityMultiplexer;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.CapabilityMultiplexer.ProtocolMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.SubProtocol;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

class PluginSubProtocolTest {

  // sorts before eth, so it would shift eth's codes if a peer without it counted it
  private static final Capability ABC_1 = Capability.create("abc", 1);

  private final SubProtocolDefinition definition = mock(SubProtocolDefinition.class);

  @Test
  void subProtocolDelegatesToTheDefinition() {
    when(definition.getName()).thenReturn("abc");
    when(definition.messageSpace(1)).thenReturn(3);
    when(definition.isValidMessageCode(1, 2)).thenReturn(true);
    when(definition.messageName(1, 2)).thenReturn("Ping");
    final PluginSubProtocol subProtocol = new PluginSubProtocol(definition);

    assertThat(subProtocol.getName()).isEqualTo("abc");
    assertThat(subProtocol.messageSpace(1)).isEqualTo(3);
    assertThat(subProtocol.isValidMessageCode(1, 2)).isTrue();
    assertThat(subProtocol.isValidMessageCode(1, 0)).isFalse();
    assertThat(subProtocol.messageName(1, 2)).isEqualTo("Ping");
  }

  @Test
  void peersSharingThePluginCapabilityExchangeItsMessages() {
    stubAbcVersion1();
    final List<SubProtocol> subProtocols =
        List.of(EthProtocol.get(), new PluginSubProtocol(definition));
    final List<Capability> capabilities = List.of(EthProtocol.LATEST, ABC_1);
    final CapabilityMultiplexer local =
        new CapabilityMultiplexer(subProtocols, capabilities, capabilities);
    final CapabilityMultiplexer remote =
        new CapabilityMultiplexer(subProtocols, capabilities, capabilities);

    final MessageData sent = local.multiplex(ABC_1, new RawMessage(2, Bytes.of(1)));
    final ProtocolMessage received = remote.demultiplex(sent);

    assertThat(received.getCapability()).isEqualTo(ABC_1);
    assertThat(received.getMessage().getCode()).isEqualTo(2);
  }

  @Test
  void peerWithoutThePluginCapabilityKeepsTheSameEthCodes() {
    stubAbcVersion1();
    final List<Capability> withPlugin = List.of(EthProtocol.LATEST, ABC_1);
    final List<Capability> withoutPlugin = List.of(EthProtocol.LATEST);
    final CapabilityMultiplexer local =
        new CapabilityMultiplexer(
            List.of(EthProtocol.get(), new PluginSubProtocol(definition)),
            withPlugin,
            withoutPlugin);
    final CapabilityMultiplexer remote =
        new CapabilityMultiplexer(List.of(EthProtocol.get()), withoutPlugin, withPlugin);

    final MessageData sent =
        local.multiplex(
            EthProtocol.LATEST, new RawMessage(EthProtocolMessages.GET_BLOCK_HEADERS, Bytes.EMPTY));
    final ProtocolMessage received = remote.demultiplex(sent);

    assertThat(local.getAgreedCapabilities()).containsExactly(EthProtocol.LATEST);
    assertThat(received.getCapability()).isEqualTo(EthProtocol.LATEST);
    assertThat(received.getMessage().getCode()).isEqualTo(EthProtocolMessages.GET_BLOCK_HEADERS);
  }

  private void stubAbcVersion1() {
    when(definition.getName()).thenReturn("abc");
    when(definition.messageSpace(1)).thenReturn(3);
  }
}
