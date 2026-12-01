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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters.JsonRpcParameter.Configuration.FAIL_ON_UNKNOWN_BUT_NULL;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListLimits;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** Deserializes the payload attributes the same way engine_forkchoiceUpdatedV5 does. */
class PayloadAttributesV5Test {

  private static final KeyPair KEY_PAIR = SignatureAlgorithmFactory.getInstance().generateKeyPair();

  private final JsonRpcParameter parameterAccessor = new JsonRpcParameter();

  @Test
  void inclusionListsAreNullWhenAbsent() throws Exception {
    assertThat(deserialize(null).getInclusionLists()).isNull();
  }

  @Test
  void readsTheTransactionsOfTheInclusionLists() throws Exception {
    final Transaction tx1 = new TransactionTestFixture().nonce(0).createTransaction(KEY_PAIR);
    final Transaction tx2 = new TransactionTestFixture().nonce(1).createTransaction(KEY_PAIR);
    final List<List<String>> inclusionLists = committeeInclusionLists();
    inclusionLists.set(0, List.of(encode(tx1)));
    // an entry that does not decode to a transaction is tolerated and skipped
    inclusionLists.set(5, List.of(encode(tx2), "0x0102"));

    final PayloadAttributesV5 attributes = deserialize(inclusionLists);

    assertThat(flatten(InclusionListsParameter.readInclusionLists(attributes.getInclusionLists())))
        .extracting(Transaction::getHash)
        .containsExactly(tx1.getHash(), tx2.getHash());
  }

  @Test
  void rejectsInclusionListsWithoutTheCommitteeSize() throws Exception {
    final PayloadAttributesV5 attributes = deserialize(List.of(List.of()));

    assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                flatten(InclusionListsParameter.readInclusionLists(attributes.getInclusionLists())))
        .withMessage("expected 16 inclusion lists, got 1");
  }

  @Test
  void rejectsAnInclusionListThatIsNotAList() throws Exception {
    final List<Object> inclusionLists = new ArrayList<>(committeeInclusionLists());
    inclusionLists.set(2, "0x01");
    final PayloadAttributesV5 attributes = deserialize(inclusionLists);

    assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                flatten(InclusionListsParameter.readInclusionLists(attributes.getInclusionLists())))
        .withMessage("inclusion list 2 is not a list");
  }

  @Test
  void rejectsAnInclusionListWithAnEmptyEntry() throws Exception {
    final List<List<String>> inclusionLists = committeeInclusionLists();
    inclusionLists.set(0, List.of("0x"));
    final PayloadAttributesV5 attributes = deserialize(inclusionLists);

    assertThatIllegalArgumentException()
        .isThrownBy(
            () ->
                flatten(InclusionListsParameter.readInclusionLists(attributes.getInclusionLists())))
        .withMessage("inclusion list 0 has an empty entry");
  }

  private static List<Transaction> flatten(final List<List<Transaction>> inclusionLists) {
    return inclusionLists.stream().flatMap(List::stream).toList();
  }

  private static List<List<String>> committeeInclusionLists() {
    final List<List<String>> inclusionLists = new ArrayList<>();
    while (inclusionLists.size() < InclusionListLimits.INCLUSION_LIST_COMMITTEE_SIZE) {
      inclusionLists.add(List.of());
    }
    return inclusionLists;
  }

  private PayloadAttributesV5 deserialize(final Object inclusionLists) throws Exception {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("timestamp", "0x1");
    attributes.put(
        "prevRandao", "0x0000000000000000000000000000000000000000000000000000000000000000");
    attributes.put("suggestedFeeRecipient", "0x0000000000000000000000000000000000000000");
    attributes.put("withdrawals", List.of());
    attributes.put(
        "parentBeaconBlockRoot",
        "0x0000000000000000000000000000000000000000000000000000000000000000");
    attributes.put("slotNumber", "0x1");
    attributes.put("targetGasLimit", "0x1c9c380");
    if (inclusionLists != null) {
      attributes.put("inclusionLists", inclusionLists);
    }
    return parameterAccessor
        .optional(new Object[] {attributes}, 0, PayloadAttributesV5.class, FAIL_ON_UNKNOWN_BUT_NULL)
        .orElseThrow();
  }

  private static String encode(final Transaction transaction) {
    return TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.BLOCK_BODY)
        .toHexString();
  }
}
