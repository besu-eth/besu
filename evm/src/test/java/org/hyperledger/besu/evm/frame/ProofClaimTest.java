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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.OptionalInt;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** EIP-8141 {@code claim_length} and {@code resolve_claim}. */
class ProofClaimTest {

  private static final Bytes SIGNATURE_HASH = Bytes.fromHexString("0x" + "51".repeat(40));
  private static final Bytes PROOF = Bytes.fromHexString("0xabcd");

  private static Bytes claim(final int keySize, final int msgSize, final byte msgByte) {
    return ProofClaim.encode(Bytes.repeat((byte) 0x0b, keySize), Bytes.repeat(msgByte, msgSize));
  }

  @ParameterizedTest
  @CsvSource({"32, 32", "32, 40", "40, 40", "64, 64", "33, 63"})
  void lengthCoversBothLengthBytesTheKeyAndTheMessage(final int keySize, final int msgSize) {
    final Bytes data = Bytes.concatenate(claim(keySize, msgSize, (byte) 0x5e), PROOF);

    assertThat(ProofClaim.length(data)).isEqualTo(OptionalInt.of(2 + keySize + msgSize));
  }

  @ParameterizedTest
  @CsvSource({
    // lengths outside 32 to 64
    "0x1f20, 63",
    "0x2041, 97",
    "0x4120, 97",
    // too short for the key and the message
    "0x2020, 63",
    // no length bytes
    "0x, 0",
    "0x20, 0"
  })
  void lengthRejectsMalformedClaims(final String lengths, final int bodySize) {
    final Bytes data =
        Bytes.concatenate(Bytes.fromHexString(lengths), Bytes.repeat((byte) 1, bodySize));

    assertThat(ProofClaim.length(data)).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"32", "40", "64"})
  void lengthRejectsAZeroKey(final int keySize) {
    final Bytes data =
        Bytes.concatenate(
            ProofClaim.encode(Bytes.wrap(new byte[keySize]), Bytes.repeat((byte) 1, 32)), PROOF);

    assertThat(ProofClaim.length(data)).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"32", "40"})
  void aZeroMessageOf32Or40BytesResolvesToTheSignatureHashOfThatLength(final int msgSize) {
    final Bytes data = Bytes.concatenate(claim(40, msgSize, (byte) 0), PROOF);

    assertThat(ProofClaim.resolve(data, SIGNATURE_HASH))
        .isEqualTo(
            ProofClaim.encode(Bytes.repeat((byte) 0x0b, 40), SIGNATURE_HASH.slice(0, msgSize)));
  }

  @ParameterizedTest
  @CsvSource({"33, 0", "39, 0", "64, 0", "32, 1", "40, 1"})
  void anyOtherMessageIsLiteral(final int msgSize, final byte msgByte) {
    final Bytes claim = claim(32, msgSize, msgByte);

    assertThat(ProofClaim.resolve(Bytes.concatenate(claim, PROOF), SIGNATURE_HASH))
        .isEqualTo(claim);
  }

  @ParameterizedTest
  @CsvSource({"31", "65"})
  void encodeRejectsFieldsOutside32To64Bytes(final int size) {
    assertThatThrownBy(
            () -> ProofClaim.encode(Bytes.repeat((byte) 1, size), Bytes.repeat((byte) 1, 32)))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
