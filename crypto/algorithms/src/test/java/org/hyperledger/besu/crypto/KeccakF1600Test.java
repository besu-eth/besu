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
package org.hyperledger.besu.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.bouncycastle.crypto.digests.KeccakDigest;
import org.bouncycastle.crypto.digests.SHA3Digest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Keccak-f[1600] against the EIP-8563 test vectors and against BouncyCastle's sponges. */
class KeccakF1600Test {

  // The outputs of the EIP-8563 test cases (ethereum/EIPs#12961 at 038afec4 and ecefb18d).
  private static final String ZERO_OUT =
      "0x"
          + "e7dde140798f25f18a47c033f9ccd584eea95aa61e2698d54d49806f304715bd"
          + "57d05362054e288bd46f8e7f2da497ffc44746a4a0e5fe90762e19d60cda5b8c"
          + "9c05191bf7a630ad64fc8fd0b75a933035d617233fa95aeb0321710d26e6a6a9"
          + "5f55cfdb167ca58126c84703cd31b8439f56a5111a2ff20161aed9215a63e505"
          + "f270c98cf2febe641166c47b95703661cb0ed04f555a7cb8c832cf1c8ae83e8c"
          + "14263aae22790c94e409c5a224f94118c26504e72635f5163ba1307fe944f675"
          + "49a2ec5c7bfff1ea";

  private static final String KECCAK_256_BLOCK_OUT =
      "0x"
          + "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
          + "3dbb9a2cd87ca974b9a2b0ec61119bcb5cedf9c0c411221f6141a25f17c60d82"
          + "d24680abbcbfba815b762b24b751d5b1e85325ba5e6df23c10725bfe986ace3b"
          + "a2d24535a79f7dbabb153bb0d33c0dfa09cec712ebd7fe3b49a9194e859c82eb"
          + "ff11a645651a5d1b726be100f44641069fab7164e13487fe3609bbeebd88309c"
          + "baacb2a7ecb8e8de2145cf1db7623b16916d7210991b576bbe182362cf22fab7"
          + "d7af9f77f71afea3";

  private static final String SHA3_256_BLOCK_OUT =
      "0x"
          + "a7ffc6f8bf1ed76651c14756a061d662f580ff4de43b49fa82d80a4b80f8434a"
          + "5266beb7346bf3e26695ccca215987ff89bab376577bd9803b316afc55bdde28"
          + "cc8ee4f1193dac03e934e4c1ec3a1978791ee8af23a987c2331f6001e34a6821"
          + "5fe7099e467e2e28b8b682c2d21e7dd14e43afadd2e050f0b089a96afbf67553"
          + "1ef1fa3260b9c6c2b2a155f0d34d6863b2c28e988b3908d926d30b3e90103f91"
          + "1798474d6634fc3358de8f071a5c712b79973651927c0b145eebbdaaa7437385"
          + "e5707bfb0e6e1392";

  private static final String CHAINED_OUT =
      "0x"
          + "3ccb6ef94d955c2d6db55770d02c336a6c6bd770128d3d0994d06955b2d9208a"
          + "56f1e7e5994f9c4f38fb65daa2b957f90daf7512ae3d7785f710d8c347f2f4fa"
          + "59879af7e69e1b1f25b498ee0fccfee4a168ceb9b661ce684f978fbac466eade"
          + "f5b1af6e833dc433d9db1927045406e065128309f0a9f87c434717bfa64954fd"
          + "404b99d833addd9774e70b5dfcd5ea483cb0b755eec8b8e3e9429e646e22a091"
          + "7bddbae729310e90e8cca3fac59e2a20b63d1c4e4602345b59104ca4624e9f60"
          + "5cbf8f6ad26cd020";

  private static final int KECCAK_256_RATE = 136;

  static Stream<Arguments> vectors() {
    return Stream.of(
        Arguments.of("all-zero state", new byte[KeccakF1600.STATE_SIZE], ZERO_OUT),
        Arguments.of("padded empty Keccak-256 block", paddedEmptyBlock(0x01), KECCAK_256_BLOCK_OUT),
        Arguments.of("padded empty SHA3-256 block", paddedEmptyBlock(0x06), SHA3_256_BLOCK_OUT),
        Arguments.of("dense state", Bytes.fromHexString(ZERO_OUT).toArray(), CHAINED_OUT));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("vectors")
  void permutesTheEipVectors(final String name, final byte[] state, final String expected) {
    KeccakF1600.permute(state, 0);

    assertThat(Bytes.wrap(state)).isEqualTo(Bytes.fromHexString(expected));
  }

  @Test
  void leavesTheBytesAroundAnUnalignedStateUnchanged() {
    final byte[] memory = new byte[256];
    Arrays.fill(memory, (byte) 0xff);
    System.arraycopy(Bytes.fromHexString(ZERO_OUT).toArrayUnsafe(), 0, memory, 25, 200);

    KeccakF1600.permute(memory, 25);

    assertThat(Bytes.wrap(memory, 25, 200)).isEqualTo(Bytes.fromHexString(CHAINED_OUT));
    assertThat(Bytes.wrap(memory, 0, 25)).isEqualTo(Bytes.repeat((byte) 0xff, 25));
    assertThat(Bytes.wrap(memory, 225, 31)).isEqualTo(Bytes.repeat((byte) 0xff, 31));
  }

  @Test
  void firstWordsAreTheEmptyHashes() {
    assertThat(Bytes.fromHexString(KECCAK_256_BLOCK_OUT).slice(0, 32))
        .isEqualTo(Bytes.wrap(digest(new KeccakDigest(256), new byte[0])));
    assertThat(Bytes.fromHexString(SHA3_256_BLOCK_OUT).slice(0, 32))
        .isEqualTo(Bytes.wrap(digest(new SHA3Digest(256), new byte[0])));
  }

  static IntStream messageLengths() {
    // Every length across the first three rate blocks, so that each padding position is hit
    return IntStream.rangeClosed(0, 3 * KECCAK_256_RATE);
  }

  @ParameterizedTest
  @MethodSource("messageLengths")
  void keccak256SpongeMatchesBouncyCastle(final int length) {
    final byte[] message = new byte[length];
    new Random(length).nextBytes(message);

    assertThat(Bytes.wrap(keccak256(message)))
        .isEqualTo(Bytes.wrap(digest(new KeccakDigest(256), message)));
  }

  @Test
  void rejectsAStateThatDoesNotFit() {
    assertThatThrownBy(() -> KeccakF1600.permute(new byte[KeccakF1600.STATE_SIZE - 1], 0))
        .isInstanceOf(IndexOutOfBoundsException.class);
    assertThatThrownBy(() -> KeccakF1600.permute(new byte[KeccakF1600.STATE_SIZE], 1))
        .isInstanceOf(IndexOutOfBoundsException.class);
    assertThatThrownBy(() -> KeccakF1600.permute(new byte[KeccakF1600.STATE_SIZE], -1))
        .isInstanceOf(IndexOutOfBoundsException.class);
  }

  private static byte[] paddedEmptyBlock(final int domain) {
    final byte[] state = new byte[KeccakF1600.STATE_SIZE];
    state[0] = (byte) domain;
    state[KECCAK_256_RATE - 1] = (byte) 0x80;
    return state;
  }

  // Keccak-256 as a sponge over the permutation: rate 136, pad10*1 with the 0x01 domain byte.
  private static byte[] keccak256(final byte[] message) {
    final byte[] state = new byte[KeccakF1600.STATE_SIZE];
    int offset = 0;
    for (; message.length - offset >= KECCAK_256_RATE; offset += KECCAK_256_RATE) {
      xorInto(state, message, offset, KECCAK_256_RATE);
      KeccakF1600.permute(state, 0);
    }
    xorInto(state, message, offset, message.length - offset);
    state[message.length - offset] ^= 0x01;
    state[KECCAK_256_RATE - 1] ^= (byte) 0x80;
    KeccakF1600.permute(state, 0);
    return Arrays.copyOf(state, 32);
  }

  private static void xorInto(
      final byte[] state, final byte[] message, final int offset, final int length) {
    for (int i = 0; i < length; i++) {
      state[i] ^= message[offset + i];
    }
  }

  private static byte[] digest(final KeccakDigest digest, final byte[] message) {
    digest.update(message, 0, message.length);
    final byte[] out = new byte[digest.getDigestSize()];
    digest.doFinal(out, 0);
    return out;
  }
}
