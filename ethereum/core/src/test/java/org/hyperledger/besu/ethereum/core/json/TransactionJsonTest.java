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
package org.hyperledger.besu.ethereum.core.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.hyperledger.besu.ethereum.core.json.TransactionJson.BlockBodyListDeserializer.MIN_HEX_DIGITS_TO_DECODE_IN_PARALLEL;
import static org.hyperledger.besu.ethereum.core.json.TransactionJson.BlockBodyListDeserializer.decodeAll;
import static org.hyperledger.besu.ethereum.core.json.TransactionJson.BlockBodyListDeserializer.decodeInParallel;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonMappingException.Reference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TransactionJsonTest {

  private static final int TRANSACTIONS = 200;

  private final ObjectMapper mapper = new ObjectMapper().registerModule(new BesuJsonModule());
  private final BlockDataGenerator gen = new BlockDataGenerator();

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void decodesInOrder(final boolean inParallel) throws Exception {
    final List<Transaction> transactions = transactions(TRANSACTIONS);

    final List<Transaction> decoded = decodeAll(encoded(transactions), inParallel);

    assertThat(decoded)
        .isInstanceOf(ArrayList.class)
        .extracting(Transaction::getHash)
        .containsExactlyElementsOf(hashes(transactions));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void reportsTheFirstUndecodableTransaction(final boolean inParallel) {
    final String[] encoded = encoded(transactions(TRANSACTIONS));
    encoded[180] = "0xDEAD";
    encoded[120] = "0x";

    assertDecodingFails(
        () -> decodeAll(encoded, inParallel), "Empty opaque bytes", tuple(null, 120));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectsANullTransaction(final boolean inParallel) {
    final String[] encoded = encoded(transactions(TRANSACTIONS));
    encoded[140] = null;

    assertDecodingFails(() -> decodeAll(encoded, inParallel), "Null transaction", tuple(null, 140));
  }

  @Test
  void deserializerDecodesTheTransactionsInOrder() throws Exception {
    final List<Transaction> transactions = transactions(TRANSACTIONS);
    final String json = "{\"transactions\":" + mapper.writeValueAsString(transactions) + "}";

    final Holder holder = mapper.readValue(json, Holder.class);

    assertThat(holder.transactions)
        .extracting(Transaction::getHash)
        .containsExactlyElementsOf(hashes(transactions));
  }

  @Test
  void deserializerReportsTheFailureOnTheTransactionsProperty() throws Exception {
    final String[] encoded = encoded(transactions(TRANSACTIONS));
    encoded[120] = "0x";
    final String json = "{\"transactions\":" + mapper.writeValueAsString(encoded) + "}";

    assertDecodingFails(
        () -> mapper.readValue(json, Holder.class),
        "Empty opaque bytes",
        tuple("transactions", -1),
        tuple(null, 120));
  }

  @Test
  void decodesInParallelFromTheMinimumEncodedLength() {
    assertThat(decodeInParallel(hexDigits(MIN_HEX_DIGITS_TO_DECODE_IN_PARALLEL - 1))).isFalse();
    assertThat(decodeInParallel(hexDigits(MIN_HEX_DIGITS_TO_DECODE_IN_PARALLEL))).isTrue();
  }

  private static String[] hexDigits(final long total) {
    final int half = (int) (total / 2);
    return new String[] {"a".repeat(half), null, "a".repeat((int) total - half)};
  }

  private static void assertDecodingFails(
      final ThrowingCallable decoding, final String message, final Tuple... path) {
    assertThatThrownBy(decoding)
        .isInstanceOfSatisfying(
            JsonMappingException.class,
            e -> {
              assertThat(e.getPath())
                  .extracting(Reference::getFieldName, Reference::getIndex)
                  .containsExactly(path);
              assertThat(e.getOriginalMessage()).isEqualTo(message);
              assertThat(e.getCause())
                  .isInstanceOf(IllegalArgumentException.class)
                  .hasMessage(message)
                  .hasNoCause();
            });
  }

  private static String[] encoded(final List<Transaction> transactions) {
    return transactions.stream()
        .map(
            transaction ->
                TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY)
                    .toHexString())
        .toArray(String[]::new);
  }

  private static List<Hash> hashes(final List<Transaction> transactions) {
    return transactions.stream().map(Transaction::getHash).toList();
  }

  private List<Transaction> transactions(final int count) {
    return IntStream.range(0, count).mapToObj(i -> gen.transaction()).toList();
  }

  static class Holder {
    @JsonDeserialize(using = TransactionJson.BlockBodyListDeserializer.class)
    public List<Transaction> transactions;
  }
}
