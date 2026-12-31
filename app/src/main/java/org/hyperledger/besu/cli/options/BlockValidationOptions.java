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
package org.hyperledger.besu.cli.options;

import picocli.CommandLine;

/** The block validation CLI options. */
public class BlockValidationOptions {

  /** The constant PARALLEL_BLOCK_ROOTS_ENABLED. */
  public static final String PARALLEL_BLOCK_ROOTS_ENABLED = "--Xparallel-block-roots-enabled";

  @CommandLine.Option(
      hidden = true,
      names = {PARALLEL_BLOCK_ROOTS_ENABLED},
      description =
          "Hash the transactions, receipts and withdrawals roots of a large block in parallel "
              + "(default: ${DEFAULT-VALUE})",
      arity = "1")
  private final Boolean parallelBlockRootsEnabled = Boolean.TRUE;

  /** Default constructor. */
  BlockValidationOptions() {}

  /**
   * Create block validation options.
   *
   * @return the block validation options
   */
  public static BlockValidationOptions create() {
    return new BlockValidationOptions();
  }

  /**
   * Whether the roots of a large block are hashed in parallel.
   *
   * @return true if enabled, false otherwise.
   */
  public Boolean getParallelBlockRootsEnabled() {
    return parallelBlockRootsEnabled;
  }
}
