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

import static com.google.common.base.Preconditions.checkArgument;

import java.util.OptionalInt;

import org.apache.tuweni.bytes.Bytes;

/**
 * The claim of an EIP-8141 proof frame, {@code k (1 byte) || m (1 byte) || key (k bytes) || msg (m
 * bytes)}, at the start of the frame's data. The proof is the rest of the data.
 */
public final class ProofClaim {

  /** The smallest length of the key and of the message. */
  public static final int MIN_FIELD_SIZE = 32;

  /** The largest length of the key and of the message. */
  public static final int MAX_FIELD_SIZE = 64;

  /** The size of the shortest claim. */
  public static final int MIN_SIZE = 2 + 2 * MIN_FIELD_SIZE;

  /** The size of the longest claim. */
  public static final int MAX_SIZE = 2 + 2 * MAX_FIELD_SIZE;

  /** The size of the signature hash that a zero message of 32 or 40 bytes stands for. */
  public static final int SIGNATURE_HASH_SIZE = 40;

  private static final int SHORT_SIGNATURE_HASH_SIZE = 32;

  private ProofClaim() {}

  /**
   * The length of the claim at the start of a proof frame's data, EIP-8141 {@code claim_length}.
   *
   * @param data the proof frame's data
   * @return the claim's length, or empty if the data does not start with a claim: both lengths must
   *     be 32 to 64, the data must hold the key and the message, and the key must not be all zero
   */
  public static OptionalInt length(final Bytes data) {
    if (data.size() < 2) {
      return OptionalInt.empty();
    }
    final int keySize = Byte.toUnsignedInt(data.get(0));
    final int msgSize = Byte.toUnsignedInt(data.get(1));
    if (!isFieldSize(keySize) || !isFieldSize(msgSize)) {
      return OptionalInt.empty();
    }
    final int length = 2 + keySize + msgSize;
    if (data.size() < length || data.slice(2, keySize).isZero()) {
      return OptionalInt.empty();
    }
    return OptionalInt.of(length);
  }

  /**
   * The resolved claim, EIP-8141 {@code resolve_claim}: the claim, with a message of exactly 32 or
   * 40 zero bytes replaced by the signature hash of the same length.
   *
   * @param data the proof frame's data, which must start with a claim
   * @param signatureHash the 40-byte signature hash
   * @return the resolved claim, both length bytes included
   */
  public static Bytes resolve(final Bytes data, final Bytes signatureHash) {
    checkArgument(signatureHash.size() == SIGNATURE_HASH_SIZE, "signature hash must be 40 bytes");
    final int end = length(data).orElseThrow(() -> new IllegalArgumentException("no claim"));
    final int msgStart = 2 + Byte.toUnsignedInt(data.get(0));
    final int msgSize = end - msgStart;
    if ((msgSize == SHORT_SIGNATURE_HASH_SIZE || msgSize == SIGNATURE_HASH_SIZE)
        && data.slice(msgStart, msgSize).isZero()) {
      return Bytes.concatenate(data.slice(0, msgStart), signatureHash.slice(0, msgSize));
    }
    return data.slice(0, end);
  }

  /**
   * Encodes the claim {@code k || m || key || msg}.
   *
   * @param key the key, 32 to 64 bytes
   * @param msg the message, 32 to 64 bytes
   * @return the encoded claim
   */
  public static Bytes encode(final Bytes key, final Bytes msg) {
    checkArgument(
        isFieldSize(key.size()) && isFieldSize(msg.size()),
        "key and message must have 32 to 64 bytes");
    return Bytes.concatenate(Bytes.of(key.size(), msg.size()), key, msg);
  }

  private static boolean isFieldSize(final int size) {
    return size >= MIN_FIELD_SIZE && size <= MAX_FIELD_SIZE;
  }
}
