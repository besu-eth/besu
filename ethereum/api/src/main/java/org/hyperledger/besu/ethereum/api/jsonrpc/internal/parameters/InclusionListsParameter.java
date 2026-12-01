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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters;

import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;

import java.util.ArrayList;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads an {@code inclusionLists} value of the Bogota engine API (EIP-7805): exactly {@code
 * INCLUSION_LIST_COMMITTEE_SIZE} inclusion lists, each one empty or a list of nonempty {@code DATA}
 * entries of at most {@code MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST} bytes in total, rejected
 * with an {@link IllegalArgumentException} otherwise. A structurally valid entry that does not
 * decode to a transaction is tolerated and skipped, as EIP-7805 requires: it cannot make the whole
 * value invalid.
 */
public final class InclusionListsParameter {

  private static final Logger LOG = LoggerFactory.getLogger(InclusionListsParameter.class);

  private InclusionListsParameter() {}

  /**
   * Reads the transactions of the given raw {@code inclusionLists} value, one list per committee
   * position.
   *
   * @param rawInclusionLists the raw JSON value of the parameter, a list of inclusion lists
   * @return the transactions of each inclusion list that decode, in order, with duplicates
   * @throws IllegalArgumentException if the value does not have the structure of {@code
   *     inclusionLists}
   */
  public static List<List<Transaction>> readInclusionLists(final List<?> rawInclusionLists) {
    if (rawInclusionLists.size() != InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE) {
      throw new IllegalArgumentException(
          "expected "
              + InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE
              + " inclusion lists, got "
              + rawInclusionLists.size());
    }
    final List<List<Transaction>> inclusionLists = new ArrayList<>();
    for (int i = 0; i < rawInclusionLists.size(); i++) {
      if (!(rawInclusionLists.get(i) instanceof List<?> rawInclusionList)) {
        throw new IllegalArgumentException("inclusion list " + i + " is not a list");
      }
      final List<Transaction> transactions = new ArrayList<>();
      inclusionLists.add(transactions);
      long inclusionListBytes = 0;
      for (final Object rawTransaction : rawInclusionList) {
        if (!(rawTransaction instanceof String hexTransaction)) {
          throw new IllegalArgumentException(
              "inclusion list " + i + " has an entry that is not a DATA value");
        }
        final Bytes transactionBytes;
        try {
          transactionBytes = Bytes.fromHexString(hexTransaction);
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              "inclusion list " + i + " has an entry that is not a DATA value", e);
        }
        if (transactionBytes.isEmpty()) {
          throw new IllegalArgumentException("inclusion list " + i + " has an empty entry");
        }
        inclusionListBytes += transactionBytes.size();
        if (inclusionListBytes > InclusionListLimits.MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST) {
          throw new IllegalArgumentException(
              "inclusion list "
                  + i
                  + " exceeds "
                  + InclusionListLimits.MAX_TRANSACTIONS_BYTES_PER_INCLUSION_LIST
                  + " bytes");
        }
        try {
          transactions.add(
              TransactionDecoder.decodeOpaqueBytes(transactionBytes, EncodingContext.BLOCK_BODY));
        } catch (final RuntimeException e) {
          // an inclusion list transaction that cannot be decoded is tolerated and skipped: it
          // cannot make the whole parameter, or the payload, invalid
          LOG.atTrace()
              .setMessage("Skipping inclusion list transaction that cannot be decoded: {}")
              .addArgument(e::getMessage)
              .log();
        }
      }
    }
    return inclusionLists;
  }
}
