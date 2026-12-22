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
package org.hyperledger.besu.evmtool;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class EngineTestExceptionMapperTest {

  private static final String BLOCK_PREFIX = "Block processing error: transaction invalid ";
  private static final String BLOCK_SUFFIX =
      ". Block 0x8987677b0ce049d93a9b6bc69ebec44ef593775a236840a474ff43a66d960110"
          + " Transaction 0xe5006beae6a7ea0d4e94e438d766dfd1d57f65e58ee1702a5eff8a311601825e";

  // EIP-8141 PROOF frame rejections, as Besu reports them for tests-hegota-devnet@v0.0.0
  // test_proof_frames.py fixtures.
  @ParameterizedTest
  @CsvSource({
    "TransactionException.TYPE_6_INVALID_FRAME_EXECUTION, the claim of PROOF frame 1 does not hold",
    "TransactionException.TYPE_6_INVALID_FRAME_FORMAT, proof frame 3 does not lead the frames",
    "TransactionException.TYPE_6_INVALID_FRAME_FORMAT, proof frame 1 has a state gas limit",
    "TransactionException.TYPE_6_INVALID_FRAME_FORMAT, proof frame 1 has no claim or a zero key"
  })
  void mapsProofFrameRejections(final String expected, final String reason) {
    assertThat(EngineTestExceptionMapper.mismatch(expected, BLOCK_PREFIX + reason + BLOCK_SUFFIX))
        .isNull();
  }

  @ParameterizedTest
  @CsvSource({
    "TransactionException.GASPRICE_OVERFLOW, max fee must be less than 2^128",
    "TransactionException.PRIORITY_OVERFLOW, max priority fee per gas must be less than 2^128"
  })
  void mapsFrameFeeBounds(final String expected, final String reason) {
    assertThat(EngineTestExceptionMapper.mismatch(expected, BLOCK_PREFIX + reason + BLOCK_SUFFIX))
        .isNull();
  }

  @ParameterizedTest
  @CsvSource({
    "TransactionException.TYPE_6_INVALID_FRAME_FORMAT, the claim of PROOF frame 1 does not hold",
    "TransactionException.TYPE_6_INVALID_FRAME_EXECUTION, proof frame 3 does not lead the frames",
    "TransactionException.TYPE_6_INVALID_FRAME_EXECUTION, proof frame 1 has a state gas limit",
    "TransactionException.TYPE_6_INVALID_FRAME_EXECUTION, proof frame 1 has no claim or a zero key"
  })
  void rejectsProofFrameRejectionsUnderTheOtherCategory(
      final String expected, final String reason) {
    assertThat(EngineTestExceptionMapper.mismatch(expected, BLOCK_PREFIX + reason + BLOCK_SUFFIX))
        .isNotNull();
  }
}
