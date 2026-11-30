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

import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;

import org.junit.jupiter.api.Test;

class SubProtocolServiceImplTest {

  @Test
  void returnsRegisteredSubProtocolsInRegistrationOrder() {
    final SubProtocolServiceImpl service = new SubProtocolServiceImpl();
    final SubProtocolDefinition first = mock(SubProtocolDefinition.class);
    final SubProtocolDefinition second = mock(SubProtocolDefinition.class);

    service.registerSubProtocol(first);
    service.registerSubProtocol(second);

    assertThat(service.getSubProtocols()).containsExactly(first, second);
  }
}
