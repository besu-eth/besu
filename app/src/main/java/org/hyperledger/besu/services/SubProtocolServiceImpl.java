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

import org.hyperledger.besu.plugin.RegistrationClosedException;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolDefinition;
import org.hyperledger.besu.plugin.services.p2p.SubProtocolService;
import org.hyperledger.besu.util.KeyedRegistrations;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Collects the sub-protocols registered by plugins, one per name. */
public class SubProtocolServiceImpl implements SubProtocolService {

  private final BooleanSupplier registrationOpen;
  private final KeyedRegistrations<SubProtocolDefinition> subProtocols;

  /**
   * Creates the service.
   *
   * @param registrationOpen whether plugin registration is currently open; registrations made while
   *     it is closed are rejected
   * @param currentRegistrant the id of the plugin whose register() is running, empty when Besu
   *     itself is registering
   */
  public SubProtocolServiceImpl(
      final BooleanSupplier registrationOpen, final Supplier<Optional<String>> currentRegistrant) {
    this.registrationOpen = registrationOpen;
    // ignoring case, as the check against the built-in sub-protocols does
    this.subProtocols =
        new KeyedRegistrations<>(
            "sub-protocol", currentRegistrant, name -> name.toLowerCase(Locale.ROOT));
  }

  @Override
  public void registerSubProtocol(final SubProtocolDefinition subProtocol) {
    if (!registrationOpen.getAsBoolean()) {
      throw new RegistrationClosedException("SubProtocolService", "registerSubProtocol");
    }
    subProtocols.register(subProtocol.getName(), subProtocol);
  }

  /**
   * Returns the registered sub-protocols.
   *
   * @return the sub-protocols, sorted by name
   */
  public List<SubProtocolDefinition> getSubProtocols() {
    return subProtocols.byName().entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .map(Map.Entry::getValue)
        .toList();
  }
}
