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
package org.hyperledger.besu.ethereum.mainnet.inclusionlist;

/** The EIP-7805 inclusion list constants of the Bogota engine API. */
public final class InclusionListLimits {

  /** The number of inclusion lists every {@code inclusionLists} parameter carries. */
  public static final int INCLUSION_LIST_COMMITTEE_SIZE = 16;

  /** The maximum total byte length of the transactions of one inclusion list. */
  public static final int MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST = 8192;

  /** The maximum number of omission claims of a payload. */
  public static final int MAX_OMISSION_CLAIMS = 4096;

  /** The VERIFY gas budget of one inclusion list (EIP-8141 frame transactions). */
  public static final long MAX_VERIFY_GAS_PER_IL = 1_048_576L;

  /** The VERIFY gas budget of one inclusion list transaction (EIP-8141 frame transactions). */
  public static final long MAX_VERIFY_GAS_PER_TX = 262_144L;

  private InclusionListLimits() {}
}
