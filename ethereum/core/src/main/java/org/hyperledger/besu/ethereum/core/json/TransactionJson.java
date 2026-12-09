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

import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.util.HexUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.bytes.Bytes;

public final class TransactionJson {

  private TransactionJson() {}

  public static class BlockBodySerializer extends StdSerializer<Transaction> {

    public BlockBodySerializer() {
      super(Transaction.class);
    }

    @Override
    public void serialize(
        final Transaction value, final JsonGenerator gen, final SerializerProvider provider)
        throws IOException {
      gen.writeString(
          HexUtils.toFastHex(
              TransactionEncoder.encodeOpaqueBytes(value, EncodingContext.BLOCK_BODY), true));
    }
  }

  public static class BlockBodyDeserializer extends StdDeserializer<Transaction> {

    public BlockBodyDeserializer() {
      this(null);
    }

    public BlockBodyDeserializer(final Class<?> vc) {
      super(vc);
    }

    @Override
    public Transaction deserialize(
        final JsonParser jsonParser, final DeserializationContext context) throws IOException {
      return decode(jsonParser.getCodec().readValue(jsonParser, String.class));
    }
  }

  /**
   * Deserializes a list of transactions, each block-body encoded, decoding a long list in parallel.
   */
  public static class BlockBodyListDeserializer extends StdDeserializer<List<Transaction>> {

    @VisibleForTesting static final int MIN_TRANSACTIONS_TO_DECODE_IN_PARALLEL = 64;

    public BlockBodyListDeserializer() {
      super(List.class);
    }

    @Override
    public List<Transaction> deserialize(
        final JsonParser jsonParser, final DeserializationContext context) throws IOException {
      final String[] encoded = context.readValue(jsonParser, String[].class);
      final Transaction[] decoded = new Transaction[encoded.length];
      final RuntimeException[] errors = new RuntimeException[encoded.length];
      final IntStream indexes = IntStream.range(0, encoded.length);

      (encoded.length >= MIN_TRANSACTIONS_TO_DECODE_IN_PARALLEL ? indexes.parallel() : indexes)
          .forEach(
              i -> {
                try {
                  decoded[i] = decode(encoded[i]);
                } catch (final RuntimeException e) {
                  errors[i] = e;
                }
              });

      for (int i = 0; i < errors.length; i++) {
        if (errors[i] != null) {
          throw JsonMappingException.wrapWithPath(errors[i], List.class, i);
        }
      }

      return new ArrayList<>(Arrays.asList(decoded));
    }
  }

  private static Transaction decode(final String encoded) {
    if (encoded == null) {
      throw new IllegalArgumentException("Null transaction");
    }

    return TransactionDecoder.decodeOpaqueBytes(
        Bytes.fromHexString(encoded), EncodingContext.BLOCK_BODY);
  }
}
