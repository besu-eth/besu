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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.plugin.RegistrationClosedException;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

import java.util.Optional;

import org.junit.jupiter.api.Test;

class SubProtocolServiceImplTest {

  private boolean registrationOpen = true;
  private String registrant = "first";
  private final SubProtocolServiceImpl service =
      new SubProtocolServiceImpl(() -> registrationOpen, () -> Optional.of(registrant));

  @Test
  void returnsRegisteredSubProtocolsSortedByName() {
    final SubProtocolDefinition xyz = definition("xyz");
    final SubProtocolDefinition abc = definition("abc");

    service.registerSubProtocol(xyz);
    service.registerSubProtocol(abc);

    assertThat(service.getSubProtocols()).containsExactly(abc, xyz);
  }

  @Test
  void rejectsRegistrationOnceTheWindowIsClosed() {
    registrationOpen = false;

    assertThatThrownBy(() -> service.registerSubProtocol(definition("abc")))
        .isInstanceOf(RegistrationClosedException.class);
    assertThat(service.getSubProtocols()).isEmpty();
  }

  @Test
  void rejectsANameAnotherPluginRegisteredIgnoringCase() {
    final SubProtocolDefinition first = definition("ABC");
    service.registerSubProtocol(first);
    registrant = "second";

    assertThatThrownBy(() -> service.registerSubProtocol(definition("abc")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("plugin first already registered it");
    assertThat(service.getSubProtocols()).containsExactly(first);
  }

  @Test
  void samePluginRegisteringAgainReplacesItsEntry() {
    service.registerSubProtocol(definition("abc"));
    final SubProtocolDefinition again = definition("abc");

    // what an Ephemery restart does
    service.registerSubProtocol(again);

    assertThat(service.getSubProtocols()).containsExactly(again);
  }

  private static SubProtocolDefinition definition(final String name) {
    final SubProtocolDefinition definition = mock(SubProtocolDefinition.class);
    when(definition.getName()).thenReturn(name);
    return definition;
  }
}
