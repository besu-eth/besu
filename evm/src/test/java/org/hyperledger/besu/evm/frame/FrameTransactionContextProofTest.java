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

/** EIP-8141: the claims HASCLAIM tests, and what frame data introspection may read. */
class FrameTransactionContextProofTest {

  private static final Address ADDRESS = Address.fromHexString("0xc0de");
  private static final Address VERIFIER = Address.fromHexString("0x81a1");
  private static final Bytes32 VERIFIER_WORD = Bytes32.leftPad(VERIFIER.getBytes());
  private static final Bytes32 KEY = Bytes32.fromHexString("0x" + "0b".repeat(32));
  private static final Bytes32 MSG = Bytes32.fromHexString("0x" + "5e".repeat(32));
  private static final Bytes32 SIGNATURE_HASH = Bytes32.fromHexString("0x" + "51".repeat(32));

  private static FrameTransactionContext.FrameInfo proof(final Bytes32 msg) {
    return new FrameTransactionContext.FrameInfo(
        FrameTransactionContext.MODE_PROOF,
        0,
        VERIFIER,
        1_000L,
        0L,
        Wei.ZERO,
        Bytes.concatenate(KEY, msg, Bytes.of(1)));
  }

  private static FrameTransactionContext.FrameInfo frame(final int mode) {
    return new FrameTransactionContext.FrameInfo(
        mode, 0, ADDRESS, 1_000L, 0L, Wei.ZERO, Bytes.repeat((byte) 1, 65));
  }

  // A proof frame over an explicit msg, one over the signature hash, a VERIFY and a DEFAULT frame.
  private final FrameTransactionContext context =
      new FrameTransactionContext(
          List.of(
              proof(MSG),
              proof(Bytes32.ZERO),
              frame(FrameTransactionContext.MODE_VERIFY),
              frame(FrameTransactionContext.MODE_DEFAULT)),
          ADDRESS,
          SIGNATURE_HASH,
          0L,
          List.of(),
          0L,
          Wei.ZERO,
          Wei.ZERO,
          Wei.ZERO);

  @Test
  void hasClaimMatchesTheClaimOfEachProofFrame() {
    assertThat(context.hasClaim(VERIFIER_WORD, KEY, MSG)).isTrue();
    // A zero msg stands for the signature hash, which is what the verifier checked.
    assertThat(context.hasClaim(VERIFIER_WORD, KEY, SIGNATURE_HASH)).isTrue();
    assertThat(context.hasClaim(VERIFIER_WORD, KEY, Bytes32.ZERO)).isFalse();
  }

  @Test
  void hasClaimComparesWholeWords() {
    final Bytes32 dirtyVerifier =
        Bytes32.wrap(Bytes.concatenate(Bytes.of(1), VERIFIER_WORD.slice(1)));

    assertThat(context.hasClaim(dirtyVerifier, KEY, MSG)).isFalse();
    assertThat(context.hasClaim(VERIFIER_WORD, MSG, KEY)).isFalse();
    assertThat(context.hasClaim(Bytes32.leftPad(ADDRESS.getBytes()), KEY, MSG)).isFalse();
  }

  @Test
  void noFrameReadsAProof() {
    context.setCurrentFrameIndex(2);
    assertThat(context.canReadFrameData(0)).isFalse();
    assertThat(context.canReadFrameData(3)).isTrue();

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
