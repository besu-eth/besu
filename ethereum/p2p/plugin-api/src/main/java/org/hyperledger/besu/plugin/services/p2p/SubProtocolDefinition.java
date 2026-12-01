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
package org.hyperledger.besu.plugin.services.p2p;

import org.hyperledger.besu.plugin.Unstable;

import java.util.List;

/** An RLPx sub-protocol a plugin adds to the node, advertised to peers next to eth and snap. */
@Unstable
public interface SubProtocolDefinition {

  /**
   * Returns the capability name advertised to peers.
   *
   * @return the sub-protocol name
   */
  String getName();

  /**
   * Returns the versions advertised to peers.
   *
   * @return the supported versions
   */
  List<Integer> getVersions();

  /**
   * Returns how many message codes the given version reserves.
   *
   * @param version the sub-protocol version
   * @return the number of reserved message codes
   */
  int messageSpace(int version);

  /**
   * Returns whether the given version accepts the given message code.
   *
   * @param version the sub-protocol version
   * @param code the message code, relative to this sub-protocol
   * @return true if the code is valid for this version
   */
  boolean isValidMessageCode(int version, int code);

  /**
   * Returns a readable name for the message code, used in metrics and logs.
   *
   * @param version the sub-protocol version
   * @param code the message code, relative to this sub-protocol
   * @return the message name
   */
  String messageName(int version, int code);
}
