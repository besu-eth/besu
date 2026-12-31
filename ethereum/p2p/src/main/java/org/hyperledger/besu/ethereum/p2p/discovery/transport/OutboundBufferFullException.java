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
package org.hyperledger.besu.ethereum.p2p.discovery.transport;

/**
 * Fails the write of a discovery packet that {@link OutboundDatagramLimiter} dropped because the
 * channel's outbound buffer was full. The drop is expected under overload and already counted, so
 * callers should not log it above trace. Carries no stack trace, as one instance is reused.
 */
public final class OutboundBufferFullException extends Exception {
  private static final long serialVersionUID = 1L;

  /** Creates the exception. */
  public OutboundBufferFullException() {
    super("Discovery packet dropped: outbound buffer full", null, false, false);
  }
}
