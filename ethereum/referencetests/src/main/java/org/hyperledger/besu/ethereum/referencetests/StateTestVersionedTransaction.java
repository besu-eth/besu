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
package org.hyperledger.besu.ethereum.referencetests;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Transaction;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;

/**
 * Represents the "transaction" part of the JSON of a general state tests.
 *
 * <p>This contains information for a transaction, indirectly versioned by milestone. More
 * precisely, this there is 2 steps to transform this class (which again, represent what is in the
 * JSON) to an actual transaction to test:
 *
 * <ul>
 *   <li>in the state test json, gas, value and data for the transaction are arrays. This is how
 *       state tests deal with milestone versioning: for a given milestone, the actual value to use
 *       is defined by the indexes of the "post" section of the json. Those indexes are passed to
 *       this class in {@link #get(GeneralStateTestCaseSpec.Indexes)}.
 *   <li>the signature of the transaction is not provided in the json directly. Instead, the private
 *       key of the sender is provided, and the transaction must thus be signed (also in {@link
 *       #get(GeneralStateTestCaseSpec.Indexes)}) through {@link
 *       Transaction.Builder#signAndBuild(KeyPair)}.
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class StateTestVersionedTransaction {

  private final long nonce;

  /**
   * Set when a scalar field held hex its type cannot represent. Fixtures deliberately carry values
   * such as a 33-byte {@code maxFeePerGas} to check that they are rejected, so this is recorded
   * rather than thrown during deserialization, which would take the whole fixture file down with
   * it. Such a transaction cannot be signed into existence, so {@link #isSignable} sends it down
   * the raw-bytes path, where Besu's own decoder has to reject it.
   */
  private final boolean outOfBoundsScalar;

  @Nullable private final BigInteger chainId;
  @Nullable private final Wei maxFeePerGas;
  @Nullable private final Wei maxPriorityFeePerGas;
  @Nullable private final Wei gasPrice;
  @Nullable private final Address to;

  @Nullable private final KeyPair keys;

  @Nullable private final List<@Nullable Long> gasLimits;
  @Nullable private final List<@Nullable Wei> values;
  @Nullable private final List<@Nullable Bytes> payloads;
  private final Optional<List<List<AccessListEntry>>> maybeAccessLists;
  @Nullable private final Wei maxFeePerBlobGas;
  // String instead of VersionedHash because reference tests intentionally use bad hashes.
  private final List<String> blobVersionedHashes;

  @JsonDeserialize(contentAs = org.hyperledger.besu.ethereum.core.CodeDelegation.class)
  private final List<org.hyperledger.besu.datatypes.CodeDelegation> authorizationList;

  /**
   * Constructor for populating a mock transaction with json data.
   *
   * @param nonce Nonce of the mock transaction.
   * @param chainId Chain id the mock transaction is meant for. Can be null, in which case only
   *     transaction types that require one are given a chain id.
   * @param gasPrice Gas price of the mock transaction, if not 1559 transaction.
   * @param maxFeePerGas Wei fee cap of the mock transaction, if a 1559 transaction.
   * @param maxPriorityFeePerGas Wei tip cap of the mock transaction, if a 1559 transaction.
   * @param gasLimit Gas Limit of the mock transaction.
   * @param to Recipient account of the mock transaction.
   * @param value Amount of ether transferred in the mock transaction.
   * @param secretKey Secret Key of the mock transaction. Can be null when the fixture describes a
   *     transaction that cannot be produced by signing, in which case the raw transaction bytes of
   *     the post section are used instead.
   * @param data Call data of the mock transaction.
   * @param maybeAccessLists List of access lists of the mock transaction. Can be null.
   */
  @JsonCreator
  public StateTestVersionedTransaction(
      @JsonProperty("nonce") final String nonce,
      @JsonProperty("chainId") final String chainId,
      @JsonProperty("gasPrice") final String gasPrice,
      @JsonProperty("maxFeePerGas") final String maxFeePerGas,
      @JsonProperty("maxPriorityFeePerGas") final String maxPriorityFeePerGas,
      @JsonProperty("gasLimit") final String[] gasLimit,
      @JsonProperty("to") final String to,
      @JsonProperty("value") final String[] value,
      @JsonProperty("secretKey") final String secretKey,
      @JsonProperty("data") final String[] data,
      @JsonDeserialize(using = StateTestAccessListDeserializer.class) @JsonProperty("accessLists")
          final List<List<AccessListEntry>> maybeAccessLists,
      @JsonProperty("maxFeePerBlobGas") final String maxFeePerBlobGas,
      @JsonProperty("blobVersionedHashes") final List<String> blobVersionedHashes,
      @JsonProperty("authorizationList")
          final List<org.hyperledger.besu.datatypes.CodeDelegation> authorizationList) {

    final BoundsViolation violation = new BoundsViolation();

    if (nonce == null) {
      // Not a bounds test: a fixture without a nonce is broken, and defaulting it to 0 would let
      // the case run against a transaction the fixture never described.
      throw new IllegalArgumentException("transaction has no nonce");
    }
    final Long parsedNonce =
        parseScalar(nonce, s -> Bytes.fromHexStringLenient(s).toLong(), violation);
    this.nonce = parsedNonce == null ? 0L : parsedNonce;
    this.chainId =
        parseScalar(chainId, id -> Bytes.fromHexStringLenient(id).toBigInteger(), violation);
    this.gasPrice = parseScalar(gasPrice, Wei::fromHexString, violation);
    this.maxFeePerGas = parseScalar(maxFeePerGas, Wei::fromHexString, violation);
    this.maxPriorityFeePerGas = parseScalar(maxPriorityFeePerGas, Wei::fromHexString, violation);
    this.to =
        (to == null || to.isEmpty()) ? null : parseScalar(to, Address::fromHexString, violation);

    SignatureAlgorithm signatureAlgorithm = SignatureAlgorithmFactory.getInstance();
    this.keys =
        secretKey == null
            ? null
            : signatureAlgorithm.createKeyPair(
                signatureAlgorithm.createPrivateKey(Bytes32.fromHexString(secretKey)));

    this.gasLimits = parseArray(gasLimit, s -> UInt256.fromHexString(s).toLong());
    this.values = parseArray(value, Wei::fromHexString);
    this.payloads = parseArray(data, Bytes::fromHexString);
    this.maybeAccessLists = Optional.ofNullable(maybeAccessLists);
    this.maxFeePerBlobGas = parseScalar(maxFeePerBlobGas, Wei::fromHexString, violation);
    this.blobVersionedHashes = blobVersionedHashes;
    this.authorizationList = authorizationList;
    this.outOfBoundsScalar = violation.occurred;
  }

  /** Mutable flag, so the parse helper can report back from inside the constructor. */
  private static final class BoundsViolation {
    private boolean occurred;
  }

  /**
   * Parses a scalar field, treating well-formed hex the type cannot represent as a bounds violation
   * rather than an error. This is the single-value counterpart of {@link #parseArray}.
   *
   * <p>Only well-formed hex counts: anything else is a malformed fixture, and is rethrown so the
   * file is reported as unreadable rather than run as a deliberately invalid transaction.
   */
  @Nullable
  private static <T> T parseScalar(
      @Nullable final String value,
      final Function<String, T> parseFct,
      final BoundsViolation violation) {
    if (value == null) {
      return null;
    }
    try {
      return parseFct.apply(value);
    } catch (RuntimeException re) {
      if (!isHex(value)) {
        throw re;
      }
      violation.occurred = true;
      return null;
    }
  }

  /** Whether {@code value} is hex digits, with or without a {@code 0x} prefix. */
  private static boolean isHex(final String value) {
    final String digits =
        value.startsWith("0x") || value.startsWith("0X") ? value.substring(2) : value;
    for (int i = 0; i < digits.length(); i++) {
      final char c = digits.charAt(i);
      if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
        return false;
      }
    }
    return true;
  }

  private static <T> @Nullable List<@Nullable T> parseArray(
      @Nullable final String[] array, final Function<String, T> parseFct) {
    if (array == null) {
      return null;
    }

    final List<@Nullable T> res = new ArrayList<>(array.length);
    for (final String str : array) {
      try {
        res.add(parseFct.apply(str));
      } catch (RuntimeException re) {
        // the reference tests may be testing a boundary violation
        res.add(null);
      }
    }
    return res;
  }

  /**
   * Whether this transaction can be assembled by signing. Fixtures for intentionally malformed
   * signatures omit the sender's secret key, because no signing key produces the signature they
   * describe; the raw transaction bytes of the post section have to be used for those. The same
   * goes for a field too wide for its type: no builder can hold it, so only decoding the raw bytes
   * tests whether Besu rejects it.
   *
   * @return true if the fixture provides the sender's secret key and every field is representable
   */
  public boolean isSignable() {
    return keys != null && !outOfBoundsScalar;
  }

  public @Nullable Transaction get(final GeneralStateTestCaseSpec.Indexes indexes) {
    if (keys == null || outOfBoundsScalar) {
      return null;
    }
    Long gasLimit = Objects.requireNonNull(gasLimits).get(indexes.gas);
    Wei value = Objects.requireNonNull(values).get(indexes.value);
    Bytes data = Objects.requireNonNull(payloads).get(indexes.data);
    if (value == null || gasLimit == null) {
      // this means one of the params is an out-of-bounds value. Don't generate the transaction.
      return null;
    }

    final Transaction.Builder transactionBuilder =
        Transaction.builder().nonce(nonce).gasLimit(gasLimit).to(to).value(value).payload(data);

    Optional.ofNullable(gasPrice).ifPresent(transactionBuilder::gasPrice);
    Optional.ofNullable(maxFeePerGas).ifPresent(transactionBuilder::maxFeePerGas);
    Optional.ofNullable(maxPriorityFeePerGas).ifPresent(transactionBuilder::maxPriorityFeePerGas);
    maybeAccessLists.ifPresent(
        accessLists -> transactionBuilder.accessList(accessLists.get(indexes.data)));
    Optional.ofNullable(maxFeePerBlobGas).ifPresent(transactionBuilder::maxFeePerBlobGas);
    try {
      transactionBuilder.versionedHashes(
          blobVersionedHashes == null
              ? null
              : blobVersionedHashes.stream().map(VersionedHash::fromHexString).toList());
    } catch (IllegalArgumentException iae) {
      // versioned hash string was bad, so this is an invalid transaction
      return null;
    }
    Optional.ofNullable(authorizationList).ifPresent(transactionBuilder::codeDelegations);

    transactionBuilder.guessType();
    if (chainId != null) {
      transactionBuilder.chainId(chainId);
    } else if (transactionBuilder.getTransactionType().requiresChainId()) {
      transactionBuilder.chainId(BigInteger.ONE);
    }

    return transactionBuilder.signAndBuild(keys);
  }
}
