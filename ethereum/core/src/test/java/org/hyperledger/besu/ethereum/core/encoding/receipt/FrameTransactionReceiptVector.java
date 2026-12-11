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
package org.hyperledger.besu.ethereum.core.encoding.receipt;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.ethereum.core.FrameReceipt;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The receipt of the EIP-8141 {@code test_receipts} vector ({@code assets/eip-8141/tests.py}), with
 * the serialization and hash_tree_root that test expects, and the encodings that follow from them.
 */
public final class FrameTransactionReceiptVector {

  private static final Log LOG =
      new Log(
          Address.fromHexString("0x2222222222222222222222222222222222222222"),
          Bytes.fromHexString("0x0080ff"),
          List.of(
              LogTopic.wrap(Bytes32.fromHexStringLenient("0x01")),
              LogTopic.wrap(Bytes32.fromHexStringLenient("0x02"))));

  /** The receipt: a frame with each status, and one with two logs. */
  public static final TransactionReceipt RECEIPT =
      new TransactionReceipt(
          Address.fromHexString("0x1111111111111111111111111111111111111111"),
          121_000L,
          List.of(
              new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 8_000L, 0L, List.of()),
              new FrameReceipt(FrameReceipt.STATUS_SUCCESS, 41_000L, 32_000L, List.of(LOG, LOG)),
              new FrameReceipt(FrameReceipt.STATUS_FAILURE, 30_000L, 0L, List.of()),
              new FrameReceipt(FrameReceipt.STATUS_SKIPPED, 0L, 0L, List.of())));

  /** {@code serialize(receipt)}, the EIP-2718 ReceiptPayload: 335 bytes. */
  public static final Bytes PAYLOAD =
      Bytes.fromHexString(
          "0x01a8d801000000000011111111111111111111111111111111111111112000000010000000260000"
              + "0002010000180100000101401f000000000000000000000000000015000000010128a00000000000"
              + "00007d00000000000015000000080000006700000022222222222222222222222222222222222222"
              + "221c0000005c00000000000000000000000000000000000000000000000000000000000000000000"
              + "0100000000000000000000000000000000000000000000000000000000000000020080ff22222222"
              + "222222222222222222222222222222221c0000005c00000000000000000000000000000000000000"
              + "00000000000000000000000000000001000000000000000000000000000000000000000000000000"
              + "00000000000000020080ff0100307500000000000000000000000000001500000001020000000000"
              + "000000000000000000000015000000");

  /** {@code hash_tree_root(receipt)}. */
  public static final Bytes32 HASH_TREE_ROOT =
      Bytes32.fromHexString("0x3f3e7983830488e65ac01775115047df92b1d644a089de428c2235f4124ea779");

  /** The EIP-2718 encoding, {@code 0x06 || serialize(receipt)}. */
  public static final Bytes TYPED = Bytes.concatenate(Bytes.of(0x06), PAYLOAD);

  /** The receipts trie value, {@code 0x06 || hash_tree_root(receipt)}. */
  public static final Bytes TRIE_VALUE = Bytes.concatenate(Bytes.of(0x06), HASH_TREE_ROOT);

  /**
   * The eth/69 entry, {@code [0x06, serialize(receipt)]}: a list ({@code f9 0153}, 339 bytes) of
   * the type and a string ({@code b9 014f}, 335 bytes) holding the payload.
   */
  public static final Bytes ETH69_ENTRY =
      Bytes.concatenate(Bytes.fromHexString("0xf9015306b9014f"), PAYLOAD);

  /**
   * The eth/68 entry, and the stored form: a string ({@code b9 0150}, 336 bytes) holding the
   * EIP-2718 encoding.
   */
  public static final Bytes ETH68_ENTRY = Bytes.concatenate(Bytes.fromHexString("0xb90150"), TYPED);

  private FrameTransactionReceiptVector() {}
}
