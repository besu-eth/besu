/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.api.util;

import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcRequestException;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class DomainObjectDecodeUtilsTest {

  static final BlockDataGenerator gen = new BlockDataGenerator();
  private static final SECPSignature signature =
      SignatureAlgorithmFactory.getInstance()
          .createSignature(BigInteger.ONE, BigInteger.TEN, (byte) 1);
  private static final Address sender =
      Address.fromHexString("0x0000000000000000000000000000000000000003");

  // The "no-proofs" vector of EIP-8141 (ethereum/EIPs#12845 at f3d69cfa,
  // assets/eip-8141/transaction-hash-vectors.json): 0x06 || serialize(tx), and its hash.
  private static final String FRAME_TRANSACTION =
      "0x06080000003601000001010000000000000000000000000000000000000000000000000000000000"
          + "00008800000007000000000000001111111111111111111111111111111111111111880000000000"
          + "64a7b3b6e00d00000000000000000000000000000000000000000000000000ca9a3b000000000000"
          + "000000000000000000000000000000000000000000002d0100000800000057000000010103000000"
          + "00000000000000000000000000000000008038010000000000000000000000000000000000000000"
          + "000000000000000000000000000000000000000000000000004a0000001234567801020033333333"
          + "33333333333333333333333333333333307500000000000000000000000000000000000000000000"
          + "0000000000000000000000000000000000000000000000004a0000000080ff";
  private static final Hash FRAME_TRANSACTION_HASH =
      Hash.fromHexString("0x08a3f63e94cf90f051b9d311968c8fb764e2212642cc9cb8aa2b43a0be756e71");

  private static final Transaction accessListTxn =
      Transaction.builder()
          .chainId(BigInteger.valueOf(2018))
          .accessList(List.of(new AccessListEntry(gen.address(), List.of(gen.bytes32()))))
          .nonce(1)
          .gasPrice(Wei.of(12))
          .gasLimit(43)
          .payload(Bytes.EMPTY)
          .value(Wei.ZERO)
          .signature(signature)
          .sender(sender)
          .guessType()
          .build();

  @Test
  public void testAccessListRLPSerDes() {
    final BytesValueRLPOutput encoded = new BytesValueRLPOutput();
    TransactionEncoder.encodeRLP(accessListTxn, encoded, EncodingContext.POOLED_TRANSACTION);
    Transaction decoded =
        DomainObjectDecodeUtils.decodeRawTransaction(encoded.encoded().toHexString());
    Assertions.assertThat(decoded.getAccessList().isPresent()).isTrue();
    Assertions.assertThat(decoded.getAccessList().map(List::size).get()).isEqualTo(1);
  }

  @Test
  public void testAccessList2718OpaqueSerDes() {
    final Bytes encoded =
        TransactionEncoder.encodeOpaqueBytes(accessListTxn, EncodingContext.POOLED_TRANSACTION);
    Transaction decoded = DomainObjectDecodeUtils.decodeRawTransaction(encoded.toString());
    Assertions.assertThat(decoded.getAccessList().isPresent()).isTrue();
    Assertions.assertThat(decoded.getAccessList().map(List::size).get()).isEqualTo(1);
  }

  @Test
  public void testFrameTransactionSszDecoding() {
    final Transaction decoded = DomainObjectDecodeUtils.decodeRawTransaction(FRAME_TRANSACTION);
    Assertions.assertThat(decoded.getType()).isEqualTo(TransactionType.FRAME);
    Assertions.assertThat(decoded.getHash()).isEqualTo(FRAME_TRANSACTION_HASH);
  }

  @ParameterizedTest
  @MethodSource("nonCanonicalFrameTransactions")
  public void testNonCanonicalFrameTransactionIsRejected(final String rawTransaction) {
    Assertions.assertThatThrownBy(
            () -> DomainObjectDecodeUtils.decodeRawTransaction(rawTransaction))
        .isInstanceOfSatisfying(
            InvalidJsonRpcRequestException.class,
            e ->
                Assertions.assertThat(e.getRpcErrorType())
                    .isEqualTo(RpcErrorType.INVALID_TRANSACTION_PARAMS))
        .hasCauseInstanceOf(RLPException.class);
  }

  // The non-canonical forms of the EIP-8141 SSZ form tests (tests.py at f3d69cfa): a trailing
  // byte, and a byte between the fixed part and the first field that its offset skips.
  static Stream<String> nonCanonicalFrameTransactions() {
    final Bytes canonical = Bytes.fromHexString(FRAME_TRANSACTION);
    return Stream.of(
            Bytes.concatenate(canonical, Bytes.of(0)),
            Bytes.concatenate(
                canonical.slice(0, 1),
                Bytes.fromHexString("0x09000000"),
                canonical.slice(5, 4),
                Bytes.of(0),
                canonical.slice(9)))
        .map(Bytes::toHexString);
  }
}
