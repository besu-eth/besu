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
package org.hyperledger.besu.ethereum.core;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;

import java.math.BigInteger;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

/**
 * EIP-8141: frame transactions have no outer signature, so equality must not rest on the fields
 * that a signature would commit to.
 */
class FrameTransactionEqualityTest {

  private static final Address SENDER_A = Address.fromHexString("0xa11ce");
  private static final Address SENDER_B = Address.fromHexString("0xb0b");
  private static final Address TARGET = Address.fromHexString("0x70ce");

  private static Frame call(final Bytes data) {
    return new Frame(Frame.MODE_SENDER, 0, Optional.of(TARGET), 100_000L, 0L, Wei.ZERO, data);
  }

  private static Transaction transaction(final Address sender, final List<Frame> frames) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(7)
        .sender(sender)
        .frames(frames)
        .maxPriorityFeePerGas(Wei.ONE)
        .maxFee(Wei.of(1_000_000))
        .build();
  }

  @Test
  void transactionsFromDifferentSendersAreNotEqual() {
    final List<Frame> frames =
        List.of(
            new Frame(Frame.MODE_VERIFY, 3, Optional.empty(), 30_000L, 0L, Wei.ZERO, Bytes.EMPTY),
            call(Bytes.fromHexString("0x01")));
    final Transaction fromA = transaction(SENDER_A, frames);
    final Transaction fromB = transaction(SENDER_B, frames);

    assertThat(fromA).isNotEqualTo(fromB);
    assertThat(fromA.hashCode()).isNotEqualTo(fromB.hashCode());
    final Set<Transaction> sendQueue = new HashSet<>(List.of(fromA, fromB));
    assertThat(sendQueue).hasSize(2);
  }

  @Test
  void transactionsWithDifferentFramesAreNotEqual() {
    final Transaction one = transaction(SENDER_A, List.of(call(Bytes.fromHexString("0x01"))));
    final Transaction two = transaction(SENDER_A, List.of(call(Bytes.fromHexString("0x02"))));

    assertThat(one).isNotEqualTo(two);
  }

  @Test
  void transactionsWithDifferentProofsAreNotEqual() {
    final Transaction unsigned =
        transaction(
            SENDER_A, List.of(ProofFrames.secp256k1(SENDER_A), call(Bytes.fromHexString("0x01"))));
    final byte[] proof = new byte[ProofFrames.SECP256K1_PROOF_SIZE];
    proof[0] = 1;
    final Transaction withProof = ProofFrames.withProof(unsigned, 0, Bytes.wrap(proof));

    assertThat(withProof.getFrameSignatureHash()).isEqualTo(unsigned.getFrameSignatureHash());
    assertThat(withProof).isNotEqualTo(unsigned);
  }

  @Test
  void aDecodedCopyIsEqual() {
    final Transaction transaction =
        transaction(
            SENDER_A, List.of(ProofFrames.secp256k1(SENDER_A), call(Bytes.fromHexString("0x01"))));
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(
            TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY),
            EncodingContext.BLOCK_BODY);

    assertThat(decoded).isNotSameAs(transaction).isEqualTo(transaction);
    assertThat(decoded.hashCode()).isEqualTo(transaction.hashCode());
  }
}
