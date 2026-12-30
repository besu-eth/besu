/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.consensus.merge.blockcreation;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.mainnet.inclusionlist.InclusionListTransactions;

import java.math.BigInteger;
import java.util.List;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt64;
import org.junit.jupiter.api.Test;

public class PayloadIdentifierTest {

  private static final BlockHeader PARENT = new BlockHeaderTestFixture().buildHeader();
  private static final KeyPair KEY_PAIR = SignatureAlgorithmFactory.getInstance().generateKeyPair();

  private Transaction createTx(final long nonce) {
    return new TransactionTestFixture().nonce(nonce).createTransaction(KEY_PAIR);
  }

  @Test
  public void serializesToEvenHexRepresentation() {
    for (String id :
        List.of(
            "0x0000000000000000",
            "0x0000000000000001",
            "0x7fffffffffffffff",
            "0x8000000000000000",
            "0xffffffffffffffff")) {
      final var parsed = new PayloadIdentifier(id);
      assertThat(parsed.getAsBigInteger()).isEqualTo(new BigInteger(id.substring(2), 16));
      assertThat(parsed.toHexString()).isEqualTo(id);
      assertThat(parsed.serialize()).isEqualTo(id);
      assertThat(new PayloadIdentifier(parsed.serialize())).isEqualTo(parsed);
    }
    assertThat(new PayloadIdentifier("0xABCDEF0123456789"))
        .isEqualTo(new PayloadIdentifier("0xabcdef0123456789"));
  }

  @Test
  public void rejectsNonCanonicalPayloadIdentifiers() {
    for (String id :
        List.of(
            "0x",
            "0x1",
            "0x01",
            "0x123456789abcdef",
            "0x123456789abcdef01",
            "0x" + "f".repeat(64),
            "1",
            "-0x1",
            "+0x1",
            "0X0000000000000001",
            "0x000000000000000g",
            "0x0000000000000001 ",
            " 0x0000000000000001",
            "0x000000000000000１")) {
      assertThatThrownBy(() -> new PayloadIdentifier(id))
          .as(id)
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> new PayloadIdentifier((String) null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void conversionCoverage() {
    var idTest =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(Bytes32.random())
                .feeRecipient(Address.fromHexString("0x42"))
                .build());
    assertThat(new PayloadIdentifier(idTest.getAsBigInteger().longValue())).isEqualTo(idTest);
  }

  @Test
  public void differentWithdrawalAmountsYieldDifferentHash() {
    final List<Withdrawal> withdrawals1 =
        List.of(
            new Withdrawal(
                UInt64.valueOf(100),
                UInt64.valueOf(1000),
                Address.fromHexString("0x1"),
                GWei.of(1)),
            new Withdrawal(
                UInt64.valueOf(200),
                UInt64.valueOf(2000),
                Address.fromHexString("0x2"),
                GWei.of(2)));
    final List<Withdrawal> withdrawals2 =
        List.of(
            new Withdrawal(
                UInt64.valueOf(100),
                UInt64.valueOf(1000),
                Address.fromHexString("0x1"),
                GWei.of(3)),
            new Withdrawal(
                UInt64.valueOf(200),
                UInt64.valueOf(2000),
                Address.fromHexString("0x2"),
                GWei.of(4)));
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .withdrawals(withdrawals1)
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .withdrawals(withdrawals2)
                .build());
    assertThat(idForWithdrawals1).isNotEqualTo(idForWithdrawals2);
  }

  @Test
  public void differentOrderedWithdrawalsYieldSameHash() {
    final List<Withdrawal> withdrawals1 =
        List.of(
            new Withdrawal(
                UInt64.valueOf(100),
                UInt64.valueOf(1000),
                Address.fromHexString("0x1"),
                GWei.of(1)),
            new Withdrawal(
                UInt64.valueOf(200),
                UInt64.valueOf(2000),
                Address.fromHexString("0x2"),
                GWei.of(2)));
    final List<Withdrawal> withdrawals2 =
        List.of(
            new Withdrawal(
                UInt64.valueOf(200),
                UInt64.valueOf(2000),
                Address.fromHexString("0x2"),
                GWei.of(2)),
            new Withdrawal(
                UInt64.valueOf(100),
                UInt64.valueOf(1000),
                Address.fromHexString("0x1"),
                GWei.of(1)));
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .withdrawals(withdrawals1)
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .withdrawals(withdrawals2)
                .build());
    assertThat(idForWithdrawals1).isEqualTo(idForWithdrawals2);
  }

  @Test
  public void emptyOptionalAndEmptyListWithdrawalsYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .withdrawals(emptyList())
                .build());
    assertThat(idForWithdrawals1).isNotEqualTo(idForWithdrawals2);
  }

  @Test
  public void emptyOptionalAndNonEmptyParentBeaconBlockRootYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.ZERO)
                .build());
    assertThat(idForWithdrawals1).isNotEqualTo(idForWithdrawals2);
  }

  @Test
  public void differentParentBeaconBlockRootYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.ZERO)
                .build());
    assertThat(idForWithdrawals1).isNotEqualTo(idForWithdrawals2);
  }

  @Test
  public void differentSlotNumberYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idForWithdrawals1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(100L)
                .build());
    var idForWithdrawals2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(101L)
                .build());
    assertThat(idForWithdrawals1).isNotEqualTo(idForWithdrawals2);
  }

  @Test
  public void differentTargetGasLimitYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var id1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(100L)
                .targetGasLimit(30_000_000L)
                .build());
    var id2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(100L)
                .targetGasLimit(60_000_000L)
                .build());
    assertThat(id1).isNotEqualTo(id2);
  }

  @Test
  public void emptyOptionalAndNonEmptyTargetGasLimitYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idAbsent =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(100L)
                .build());
    var idPresent =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .parentBeaconBlockRoot(Bytes32.fromHexStringLenient("0x1"))
                .slotNumber(100L)
                .targetGasLimit(30_000_000L)
                .build());
    assertThat(idAbsent).isNotEqualTo(idPresent);
  }

  @Test
  public void differentInclusionListTransactionsYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    final Transaction tx1 = createTx(0);
    final Transaction tx2 = createTx(1);
    var idForList1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(new InclusionListTransactions(Set.of(tx1)))
                .build());
    var idForList2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(new InclusionListTransactions(Set.of(tx2)))
                .build());
    assertThat(idForList1).isNotEqualTo(idForList2);
  }

  @Test
  public void differentOrderedInclusionListTransactionsYieldSameHash() {
    final Bytes32 prevRandao = Bytes32.random();
    final Transaction tx1 = createTx(0);
    final Transaction tx2 = createTx(1);
    var idForList1 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(new InclusionListTransactions(List.of(tx1, tx2)))
                .build());
    var idForList2 =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(new InclusionListTransactions(List.of(tx2, tx1)))
                .build());
    assertThat(idForList1).isEqualTo(idForList2);
  }

  @Test
  public void emptyAndNonEmptyInclusionListTransactionsYieldDifferentHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idEmptyList =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .build());
    var idNonEmptyList =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(new InclusionListTransactions(Set.of(createTx(0))))
                .build());
    assertThat(idEmptyList).isNotEqualTo(idNonEmptyList);
  }

  @Test
  public void absentAndEmptyInclusionListTransactionsYieldSameHash() {
    final Bytes32 prevRandao = Bytes32.random();
    var idAbsent =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .build());
    var idEmptyList =
        PayloadIdentifier.forPayloadParams(
            new PreparePayloadArgsBuilder()
                .parentHeader(PARENT)
                .timestamp(1337L)
                .prevRandao(prevRandao)
                .feeRecipient(Address.fromHexString("0x42"))
                .inclusionListTransactions(InclusionListTransactions.EMPTY)
                .build());
    assertThat(idAbsent).isEqualTo(idEmptyList);
  }
}
