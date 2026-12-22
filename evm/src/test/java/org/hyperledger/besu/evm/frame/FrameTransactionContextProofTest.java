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
  private static final Bytes MSG = Bytes32.fromHexString("0x" + "5e".repeat(32));
  private static final Bytes SIGNATURE_HASH = Bytes.fromHexString("0x" + "51".repeat(40));

  private static FrameTransactionContext.FrameInfo proof(final Bytes data) {
    return new FrameTransactionContext.FrameInfo(
        FrameTransactionContext.MODE_PROOF, 0, VERIFIER, 1_000L, 0L, Wei.ZERO, data);
  }

  private static FrameTransactionContext.FrameInfo proof(final Bytes key, final Bytes msg) {
    return proof(Bytes.concatenate(ProofClaim.encode(key, msg), Bytes.of(1)));
  }

  private static FrameTransactionContext.FrameInfo frame(final int mode) {
    return new FrameTransactionContext.FrameInfo(
        mode, 0, ADDRESS, 1_000L, 0L, Wei.ZERO, Bytes.repeat((byte) 1, 65));
  }

  private static Bytes zeros(final int size) {
    return Bytes.wrap(new byte[size]);
  }

  // Proof frames over an explicit msg, over both signature hashes and over a 33-byte zero msg, a
  // proof frame without a claim, then a VERIFY and a DEFAULT frame.
  private final FrameTransactionContext context =
      new FrameTransactionContext(
          List.of(
              proof(KEY, MSG),
              proof(KEY, zeros(32)),
              proof(KEY, zeros(40)),
              proof(KEY, zeros(33)),
              proof(Bytes.of(31, 32)),
              frame(FrameTransactionContext.MODE_VERIFY),
              frame(FrameTransactionContext.MODE_DEFAULT)),
          ADDRESS,
          SIGNATURE_HASH,
          0L,
          Wei.ZERO,
          Wei.ZERO,
          Wei.ZERO);

  @Test
  void hasClaimMatchesTheResolvedClaimOfEachProofFrame() {
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, MSG))).isTrue();
    // A zero msg of 32 or 40 bytes stands for the signature hash of that length.
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, SIGNATURE_HASH.slice(0, 32))))
        .isTrue();
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, SIGNATURE_HASH))).isTrue();
    // So does a zero msg of 32 or 40 bytes in the claim tested.
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(32)))).isTrue();
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(40)))).isTrue();
    // A zero msg of any other length is literal.
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(33)))).isTrue();
    assertThat(context.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(34)))).isFalse();
  }

  @Test
  void aZeroMessageOfOneLengthDoesNotStandForTheOther() {
    final FrameTransactionContext wideOnly =
        new FrameTransactionContext(
            List.of(proof(KEY, zeros(40))),
            ADDRESS,
            SIGNATURE_HASH,
            0L,
            Wei.ZERO,
            Wei.ZERO,
            Wei.ZERO);

    assertThat(wideOnly.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(40)))).isTrue();
    assertThat(wideOnly.hasClaim(VERIFIER_WORD, ProofClaim.encode(KEY, zeros(32)))).isFalse();
  }

  @Test
  void hasClaimRejectsAMalformedClaim() {
    // A zero key, and lengths outside 32 to 64.
    assertThat(context.hasClaim(VERIFIER_WORD, Bytes.concatenate(Bytes.of(32, 32), zeros(64))))
        .isFalse();
    assertThat(context.hasClaim(VERIFIER_WORD, Bytes.concatenate(Bytes.of(31, 32), KEY, zeros(32))))
        .isFalse();
  }

  @Test
  void hasClaimComparesTheVerifierWordAndTheLengths() {
    final Bytes32 dirtyVerifier =
        Bytes32.wrap(Bytes.concatenate(Bytes.of(1), VERIFIER_WORD.slice(1)));
    final Bytes claim = ProofClaim.encode(KEY, MSG);
    // The bytes of the 33-byte zero msg claim, split into a 33-byte key and a 32-byte message.
    final Bytes otherSplit = Bytes.concatenate(Bytes.of(33, 32), KEY, zeros(33));

    assertThat(context.hasClaim(dirtyVerifier, claim)).isFalse();
    assertThat(context.hasClaim(Bytes32.leftPad(ADDRESS.getBytes()), claim)).isFalse();
    assertThat(context.hasClaim(VERIFIER_WORD, otherSplit)).isFalse();
    assertThat(context.hasClaim(VERIFIER_WORD, Bytes.concatenate(claim, Bytes.of(1)))).isFalse();
  }

  @Test
  void noFrameReadsAProof() {
    assertThat(context.canReadFrameData(0)).isFalse();
    assertThat(context.canReadFrameData(4)).isFalse();
    assertThat(context.canReadFrameData(5)).isTrue();
    assertThat(context.canReadFrameData(6)).isTrue();
  }
}
