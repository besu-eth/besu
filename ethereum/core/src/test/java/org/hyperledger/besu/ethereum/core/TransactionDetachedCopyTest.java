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

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPInput;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLPInput;

import java.math.BigInteger;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.MutableBytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TransactionDetachedCopyTest {
  private static final KeyPair KEY_PAIR = SignatureAlgorithmFactory.getInstance().generateKeyPair();
  private static final Bytes PAYLOAD = Bytes.fromHexString("0x0102000304");

  @ParameterizedTest
  @EnumSource(
      value = TransactionType.class,
      names = {"FRONTIER", "EIP1559"})
  void detachedCopyDoesNotShareThePayloadWithTheDecodedMessage(final TransactionType type) {
    final Transaction transaction =
        new TransactionTestFixture()
            .type(type)
            .chainId(Optional.of(BigInteger.ONE))
            .payload(PAYLOAD)
            .createTransaction(KEY_PAIR);

    // A transaction inside a Transactions message, decoded from a buffer we can overwrite later.
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    transaction.writeTo(out);
    out.endList();
    final MutableBytes message = out.encoded().mutableCopy();
    final RLPInput input = new BytesValueRLPInput(message, false);
    input.enterList();
    final Transaction decoded = Transaction.readFrom(input);

    final Transaction detached = decoded.detachedCopy();
    final long zeroBytes = decoded.getPayloadZeroBytes();
    message.fill((byte) 0);

    // The decoder reads the payload as a slice of the message, so the decoded transaction sees
    // the overwrite; the detached copy must have its own bytes.
    assertThat(decoded.getPayload()).isNotEqualTo(PAYLOAD);
    assertThat(detached.getPayload()).isEqualTo(PAYLOAD);
    assertThat(detached.getPayloadZeroBytes()).isEqualTo(zeroBytes).isEqualTo(1);
  }
}
