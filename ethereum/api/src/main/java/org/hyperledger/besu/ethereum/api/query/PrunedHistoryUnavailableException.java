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
package org.hyperledger.besu.ethereum.api.query;

import org.hyperledger.besu.datatypes.Hash;

/**
 * Raised when a block's header is known but its body or receipts are not stored, because they were
 * pruned or have not been downloaded yet.
 */
public final class PrunedHistoryUnavailableException extends RuntimeException {

  /**
   * Creates the exception for the given block.
   *
   * @param blockHash the hash of the block whose body or receipts are missing
   */
  public PrunedHistoryUnavailableException(final Hash blockHash) {
    super("Body or receipts unavailable for block " + blockHash);
  }
}
