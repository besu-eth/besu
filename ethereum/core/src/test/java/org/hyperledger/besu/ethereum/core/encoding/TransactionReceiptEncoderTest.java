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
package org.hyperledger.besu.ethereum.core.encoding;

import static org.hyperledger.besu.datatypes.TransactionType.ACCESS_LIST;
import static org.hyperledger.besu.datatypes.TransactionType.EIP1559;
import static org.hyperledger.besu.datatypes.TransactionType.FRONTIER;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptDecoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class TransactionReceiptEncoderTest {
  @Test
  public void encodesSingleStateRootReceiptAsList() {
    Hash stateRoot = Hash.fromHexStringLenient("01");
    final long cumulativeGasUsed = 2;
    final List<Log> logs =
        List.of(
            new Log(
                Address.fromHexString("03"),
                Bytes.fromHexStringLenient("04"),
                List.of(LogTopic.fromHexString("05"))));
    final Optional<Bytes> revertReason = Optional.of(Bytes.fromHexString("06"));
    TransactionReceipt transactionReceipt =
        new TransactionReceipt(stateRoot, cumulativeGasUsed, logs, revertReason);

    TransactionReceiptEncoder transactionReceiptRlpEncoder = new TransactionReceiptEncoder();
    Bytes actualRlp =
        transactionReceiptRlpEncoder.encode(
            List.of(transactionReceipt), TransactionReceiptEncodingConfiguration.DEFAULT);

    String expectedRlpHex =
        "0xf90164f90161a0000000000000000000000000000000000000000000000000000000000000000102b9010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000010800000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000020f83af838940000000000000000000000000000000000000003e1a0000000000000000000000000000000000000000000000000000000000000000504";
    Assertions.assertEquals(expectedRlpHex, actualRlp.toHexString());
  }

  static Stream<List<TransactionType>> receiptTypes() {
    return Stream.of(
        List.of(),
        List.of(FRONTIER),
        List.of(EIP1559),
        List.of(FRONTIER, FRONTIER),
        List.of(FRONTIER, EIP1559),
        List.of(EIP1559, FRONTIER),
        List.of(ACCESS_LIST, EIP1559));
  }

  @ParameterizedTest
  @MethodSource("receiptTypes")
  void roundTripsReceiptList(final List<TransactionType> types) {
    final List<TransactionReceipt> receipts = new ArrayList<>();
    long cumulativeGasUsed = 0;
    for (final TransactionType type : types) {
      cumulativeGasUsed += 21000;
      receipts.add(new TransactionReceipt(type, 1, cumulativeGasUsed, List.of(), Optional.empty()));
    }

    final Bytes encoded =
        new TransactionReceiptEncoder()
            .encode(receipts, TransactionReceiptEncodingConfiguration.DEFAULT);
    final List<TransactionReceipt> decoded =
        RLP.input(encoded).readList(in -> TransactionReceiptDecoder.readFrom(in, false));

    Assertions.assertEquals(receipts, decoded);
    // TransactionReceipt.equals does not compare the transaction type.
    Assertions.assertEquals(
        types, decoded.stream().map(TransactionReceipt::getTransactionType).toList());
  }
}
