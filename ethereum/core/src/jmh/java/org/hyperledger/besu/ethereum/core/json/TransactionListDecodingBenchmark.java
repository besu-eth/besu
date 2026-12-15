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

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import com.fasterxml.jackson.databind.JsonMappingException;
import org.apache.tuweni.bytes.Bytes;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Decodes a payload's transaction list one at a time and in parallel, to find the crossover. */
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class TransactionListDecodingBenchmark {

  @Param({"2", "4", "8", "16", "32", "64", "128", "256"})
  public int transactions;

  @Param({"0", "1024", "16384"})
  public int calldataBytes;

  @Param({"false", "true"})
  public boolean inParallel;

  // A pause lets the pool's workers park, as they do between two payloads.
  @Param({"0", "1000"})
  public long pauseMicros;

  private String[] encoded;

  @Setup(Level.Trial)
  public void encodeTransactions() {
    final KeyPair keyPair = SignatureAlgorithmFactory.getInstance().generateKeyPair();
    final Random random = new Random(1);
    encoded = new String[transactions];

    for (int i = 0; i < transactions; i++) {
      final byte[] calldata = new byte[calldataBytes];
      random.nextBytes(calldata);
      final Transaction transaction =
          new TransactionTestFixture()
              .type(TransactionType.EIP1559)
              .chainId(Optional.of(BigInteger.ONE))
              .nonce(i)
              .gasLimit(21_000L + 16L * calldataBytes)
              .to(Optional.of(Address.fromHexString("0x00000000000000000000000000000000000000aa")))
              .payload(Bytes.wrap(calldata))
              .createTransaction(keyPair);
      encoded[i] =
          TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY)
              .toHexString();
    }
  }

  @Setup(Level.Invocation)
  public void pause() {
    if (pauseMicros > 0) {
      LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(pauseMicros));
    }
  }

  @Benchmark
  public List<Transaction> decode() throws JsonMappingException {
    return TransactionJson.BlockBodyListDeserializer.decodeAll(encoded, inParallel);
  }
}
