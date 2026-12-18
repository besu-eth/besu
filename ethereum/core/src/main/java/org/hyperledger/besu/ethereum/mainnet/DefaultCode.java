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
package org.hyperledger.besu.ethereum.mainnet;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * The accounts that run the EIP-8141 default code through a delegation, and the storage layout of a
 * keyed account's key.
 */
public final class DefaultCode {

  /**
   * EIP-8141 {@code DEFAULT_ACCOUNT}, the address a delegation to the default code designates. It
   * holds no code; provisional.
   */
  public static final Address DEFAULT_ACCOUNT =
      Address.fromHexStringStrict("0x0000000000000000000000000000000000008141");

  /**
   * EIP-8141 {@code KEY_SLOT}, the first storage slot of a keyed account's key: the ERC-7201
   * location of the namespace {@code eip8141.key}.
   */
  public static final UInt256 KEY_SLOT =
      UInt256.fromHexString("0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c500");

  /**
   * EIP-8141 {@code SET_KEY_SELECTOR}, the first four bytes of keccak256("setKey(address,bytes)").
   */
  static final Bytes SET_KEY_SELECTOR = Bytes.fromHexString("0x327ef592");

  /** The largest key that two words hold next to the verifier and the length byte. */
  private static final int MAX_TWO_WORD_KEY_SIZE = 2 * Bytes32.SIZE - Address.SIZE - 1;

  private static final Bytes ECDSA_ENABLED_DELEGATION =
      Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, DEFAULT_ACCOUNT.getBytes());

  private static final Bytes KEYED_ACCOUNT_CODE =
      Bytes.concatenate(
          CodeDelegationHelper.ECDSA_DISABLED_CODE_DELEGATION_PREFIX, DEFAULT_ACCOUNT.getBytes());

  /**
   * A verifier together with the key of a claim under it.
   *
   * @param verifier the verifier
   * @param key the key, 32 to 64 bytes
   */
  record AccountKey(Address verifier, Bytes key) {}

  private DefaultCode() {}

  /**
   * Whether the code is a delegation indicator that designates {@link #DEFAULT_ACCOUNT}, with
   * either prefix. A frame whose target holds it runs the default code, unless it is a proof frame.
   *
   * @param code the account's code, possibly null
   * @return true for {@code 0xef0100 || DEFAULT_ACCOUNT} and {@code 0xef0101 || DEFAULT_ACCOUNT}
   */
  public static boolean isDelegatedToDefaultCode(final Bytes code) {
    return ECDSA_ENABLED_DELEGATION.equals(code) || KEYED_ACCOUNT_CODE.equals(code);
  }

  /**
   * Whether the code makes the account a keyed account, which the default code authenticates
   * against the key in its storage instead of its address.
   *
   * @param code the account's code, possibly null
   * @return true for {@code 0xef0101 || DEFAULT_ACCOUNT}
   */
  public static boolean isKeyedAccount(final Bytes code) {
    return KEYED_ACCOUNT_CODE.equals(code);
  }

  /**
   * The code that makes an account a keyed account.
   *
   * @return {@code 0xef0101 || DEFAULT_ACCOUNT}
   */
  static Bytes keyedAccountCode() {
    return KEYED_ACCOUNT_CODE;
  }

  /**
   * How many words a key of this size takes in storage.
   *
   * @param keySize the key's size in bytes
   * @return two for a key of up to 43 bytes, three for a longer one
   */
  static int keyWords(final int keySize) {
    return keySize <= MAX_TWO_WORD_KEY_SIZE ? 2 : 3;
  }

  /**
   * The key size that the first word of a stored key gives, as EIP-8141 {@code account_key} reads
   * it.
   *
   * @param firstWord the word at {@link #KEY_SLOT}, which holds the size after the verifier
   * @return the size, or empty if it is not 32 to 64
   */
  static OptionalInt storedKeySize(final Bytes32 firstWord) {
    final int keySize = Byte.toUnsignedInt(firstWord.get(Address.SIZE));
    return keySize < ProofClaim.MIN_FIELD_SIZE || keySize > ProofClaim.MAX_FIELD_SIZE
        ? OptionalInt.empty()
        : OptionalInt.of(keySize);
  }

  /**
   * Decodes a stored key from the words read at {@link #KEY_SLOT} onward.
   *
   * @param words the {@link #keyWords} words of a key whose size {@link #storedKeySize} accepted
   * @return the verifier and the key
   */
  static AccountKey decodeKey(final List<Bytes32> words) {
    final Bytes data = Bytes.concatenate(words.toArray(Bytes[]::new));
    final int keySize = Byte.toUnsignedInt(data.get(Address.SIZE));
    return new AccountKey(
        Address.wrap(data.slice(0, Address.SIZE)), data.slice(Address.SIZE + 1, keySize));
  }

  /**
   * Encodes a key as the words to store at {@link #KEY_SLOT} onward: {@code verifier || len(key) ||
   * key}, right-padded with zero bytes.
   *
   * @param verifier the verifier
   * @param key the key, 32 to 64 bytes
   * @return the {@link #keyWords} words, in slot order
   */
  static List<UInt256> encodeKey(final Address verifier, final Bytes key) {
    final int words = keyWords(key.size());
    final MutableBytes data = MutableBytes.create(words * Bytes32.SIZE);
    verifier.getBytes().copyTo(data, 0);
    data.set(Address.SIZE, (byte) key.size());
    key.copyTo(data, Address.SIZE + 1);
    final List<UInt256> encoded = new ArrayList<>(words);
    for (int i = 0; i < words; i++) {
      encoded.add(UInt256.fromBytes(data.slice(i * Bytes32.SIZE, Bytes32.SIZE)));
    }
    return encoded;
  }
}
