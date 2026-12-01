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
package org.hyperledger.besu.evm.frame;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

/** EIP-8141: what frame data introspection may read once proof frames lead the frames. */
class FrameTransactionContextProofTest {

  private static final Address ADDRESS = Address.fromHexString("0xc0de");

  private static FrameTransactionContext.FrameInfo frame(final int mode, final int flags) {
    return new FrameTransactionContext.FrameInfo(
        mode, flags, ADDRESS, 1_000L, 0L, Wei.ZERO, Bytes.repeat((byte) 1, 65));
  }

  // A proof frame, a readable proof frame, a VERIFY frame and a DEFAULT frame.
  private final FrameTransactionContext context =
      new FrameTransactionContext(
          List.of(
              frame(FrameTransactionContext.MODE_PROOF, 0),
              frame(FrameTransactionContext.MODE_PROOF, FrameTransactionContext.PROOF_READ_FLAG),
              frame(FrameTransactionContext.MODE_VERIFY, 0),
              frame(FrameTransactionContext.MODE_DEFAULT, 0)),
          ADDRESS,
          Bytes32.ZERO,
          0L,
          List.of(),
          0L,
          Wei.ZERO,
          Wei.ZERO,
          Wei.ZERO);

  @Test
  void proofCountIsTheNumberOfLeadingProofFrames() {
    assertThat(context.proofCount()).isEqualTo(2);
  }

  @Test
  void aVerifyFrameReadsOnlyReadableProofs() {
    context.setCurrentFrameIndex(2);

    assertThat(context.canReadFrameData(0)).isFalse();
    assertThat(context.canReadFrameData(1)).isTrue();
    assertThat(context.canReadFrameData(3)).isTrue();
  }

  @Test
  void anotherFrameReadsNoProof() {
    context.setCurrentFrameIndex(3);

    assertThat(context.canReadFrameData(1)).isFalse();
    assertThat(context.canReadFrameData(2)).isTrue();
  }

  @Test
  void aProofFrameReadsNothing() {
    context.setCurrentFrameIndex(1);

    assertThat(context.isCurrentFrameProof()).isTrue();
    assertThat(context.canReadFrameData(1)).isFalse();
    assertThat(context.canReadFrameData(3)).isFalse();
  }
}
