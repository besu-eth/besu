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
package org.hyperledger.besu.evm.gascalculator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.MessageFrame;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
class AmsterdamGasCalculatorTest {

  private static final Address SENDER =
      Address.fromHexString("0x00000000000000000000000000000000000000a1");
  private static final Address RECIPIENT =
      Address.fromHexString("0x00000000000000000000000000000000000000b2");

  private final AmsterdamGasCalculator amsterdamGasCalculator = new AmsterdamGasCalculator();

  @Test
  void refundAllowanceExcludesUnspentStateGasAndPrecedesTheCalldataFloor() {
    final Transaction transaction = callWith(Bytes.repeat((byte) 1, 256), List.of());
    when(transaction.getGasLimit()).thenReturn(100000L);
    final MessageFrame frame = mock(MessageFrame.class);
    when(frame.getRemainingGas()).thenReturn(55000L);
    when(frame.getStateGasReservoir()).thenReturn(10000L);
    when(frame.getGasRefund()).thenReturn(6000L);

    final GasCalculator.GasRefund refund =
        amsterdamGasCalculator.calculateGasRefundDetails(transaction, frame, 2000L);

    assertThat(refund.refundAllowance()).isEqualTo(7000L);
    assertThat(refund.refundedGas()).isEqualTo(100000L - 31384L);
  }

  @Test
  void transactionFloorCostShouldBeAtLeastTransactionBaseCost() {
    // EIP-3120: the floor is anchored on the decomposed EIP-2780 execution base, which for a
    // zero-value simple call is TX_BASE (12000) + COLD_ACCOUNT_ACCESS (3000) = 15000.
    assertThat(amsterdamGasCalculator.transactionFloorCost(callWith(Bytes.EMPTY, List.of())))
        .isEqualTo(15000L);

    // EIP-7976: floor cost = 15000 + 256 * 64 (uniform per-byte floor) = 31384
    assertThat(
            amsterdamGasCalculator.transactionFloorCost(
                callWith(Bytes.repeat((byte) 0x0, 256), List.of())))
        .isEqualTo(31384L);

    // EIP-7976: non-zero bytes priced identically to zero bytes for the floor
    assertThat(
            amsterdamGasCalculator.transactionFloorCost(
                callWith(Bytes.repeat((byte) 0x1, 256), List.of())))
        .isEqualTo(31384L);

    // 11-byte mixed payload: 15000 + 11 * 64 = 15704
    assertThat(
            amsterdamGasCalculator.transactionFloorCost(
                callWith(Bytes.fromHexString("0x0001000100010001000101"), List.of())))
        .isEqualTo(15704L);
  }

  @Test
  void accessListGasCostIncludesDataFloor() {
    // EIP-8038: per-address access cost is COLD_ACCOUNT_ACCESS (3,000) - WARM_ACCESS (100) =
    // 2,900; per-key access cost is COLD_STORAGE_ACCESS (2,100) - WARM_ACCESS (100) = 2,000, so a
    // prepaid entry is gas-neutral with a cold access.
    // EIP-7981 data floor: +1280/address + 2048/key.
    // One address + zero keys  = 2900 + 1280 = 4180
    assertThat(amsterdamGasCalculator.accessListGasCost(1, 0)).isEqualTo(4180L);
    // One address + one key    = 4180 + 2000 + 2048 = 8228
    assertThat(amsterdamGasCalculator.accessListGasCost(1, 1)).isEqualTo(8228L);
    // Three addresses + five keys = 3*4180 + 5*(2000+2048) = 12540 + 20240 = 32780
    assertThat(amsterdamGasCalculator.accessListGasCost(3, 5)).isEqualTo(32780L);
  }

  @Test
  void eip8038CreateAccessGasCost() {
    // EIP-8038: CREATE/CREATE2 execution-gas cost = CREATE_ACCESS = ACCOUNT_WRITE (9,000)
    // + COLD_ACCOUNT_ACCESS (3,000) = 12,000.
    assertThat(amsterdamGasCalculator.txCreateCost()).isEqualTo(12_000L);
  }

  @Test
  void eip8038StateAccessGasRepricing() {
    // EIP-8038: cold account access is 3,000 (was 2,600); cold storage access is 2,100 (was
    // 3,000, briefly repriced up before this revision brought it back to the pre-8038 value).
    assertThat(amsterdamGasCalculator.getColdAccountAccessCost()).isEqualTo(3_000L);
    assertThat(amsterdamGasCalculator.getColdSloadCost()).isEqualTo(2_100L);
    // SSTORE cold surcharge excludes the warm base (100) folded into slotAccessCost:
    // COLD_STORAGE_ACCESS 2,100 - WARM_ACCESS 100 = 2,000.
    assertThat(amsterdamGasCalculator.getSStoreColdAccessGasCost()).isEqualTo(2_000L);
    // CALL value cost = ACCOUNT_WRITE (9,000) + CALL_STIPEND (2,300) = 11,300.
    assertThat(amsterdamGasCalculator.callValueTransferGasCost()).isEqualTo(11_300L);
    // EXTCODESIZE base = extra WARM_ACCESS "code reading cost" (100).
    assertThat(amsterdamGasCalculator.getExtCodeSizeOperationGasCost()).isEqualTo(100L);
  }

  @Test
  void eip8038SStoreFlatWriteCost() {
    final Supplier<UInt256> zero = () -> UInt256.ZERO;
    final Supplier<UInt256> nonZero = () -> UInt256.valueOf(42);
    // No change: warm access base only (100).
    assertThat(amsterdamGasCalculator.slotAccessCost(UInt256.valueOf(42), nonZero, nonZero))
        .isEqualTo(100L);
    // First change (0 -> nonzero): warm base (100) + flat STORAGE_WRITE (10,000) = 10,100.
    assertThat(amsterdamGasCalculator.slotAccessCost(UInt256.valueOf(42), zero, zero))
        .isEqualTo(10_100L);
  }

  /**
   * The "Transaction reference cases" table of EIP-2780, intrinsic (execution) column. Rows that
   * differ only in their runtime charges collapse to the same intrinsic cost — they are listed
   * separately anyway so the table can be read against the EIP row by row.
   */
  static Stream<Arguments> eip2780ReferenceCases() {
    return Stream.of(
        // description, to, value, expected intrinsic execution gas
        Arguments.of("self-transfer", SENDER, Wei.ONE, 12_000L),
        Arguments.of("no-transfer to EOA", RECIPIENT, Wei.ZERO, 15_000L),
        Arguments.of("no-transfer to contract", RECIPIENT, Wei.ZERO, 15_000L),
        Arguments.of("ETH to existing EOA", RECIPIENT, Wei.ONE, 21_000L),
        Arguments.of("ETH to contract", RECIPIENT, Wei.ONE, 21_000L),
        Arguments.of("no-transfer to delegated account", RECIPIENT, Wei.ZERO, 15_000L),
        Arguments.of("ETH to delegated account", RECIPIENT, Wei.ONE, 21_000L),
        Arguments.of("self-transfer, sender delegated", SENDER, Wei.ONE, 12_000L),
        Arguments.of("ETH creating a new account", RECIPIENT, Wei.ONE, 21_000L),
        // to == null: contract creation. CREATE_ACCESS covers the recipient balance write and the
        // EIP-7708 transfer log is folded into TX_VALUE_COST, so value makes no difference.
        Arguments.of("create, value = 0", null, Wei.ZERO, 24_000L),
        Arguments.of("create, value > 0", null, Wei.ONE, 24_000L),
        Arguments.of("create, target pre-exists", null, Wei.ZERO, 24_000L));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("eip2780ReferenceCases")
  void eip2780IntrinsicGasMatchesReferenceCases(
      final String description, final Address to, final Wei value, final long expected) {
    final Transaction tx = transactionWith(to, value, Bytes.EMPTY, 0);
    assertThat(amsterdamGasCalculator.transactionIntrinsicExecutionGas(tx)).isEqualTo(expected);
  }

  @Test
  void eip2780IntrinsicGasChargesCalldataTokens() {
    // data_cost = (zeroBytes * 1 + nonZeroBytes * 4) * 4. Payload of 3 zero + 2 non-zero bytes:
    // (3 + 8) * 4 = 44, on top of the 15,000 for a zero-value call to another account.
    final Transaction tx =
        transactionWith(RECIPIENT, Wei.ZERO, Bytes.fromHexString("0x0000000102"), 0);
    assertThat(amsterdamGasCalculator.transactionIntrinsicExecutionGas(tx)).isEqualTo(15_044L);
  }

  @Test
  void eip2780IntrinsicGasChargesInitCodeWords() {
    // Creation of a 33-byte init code: 24,000 + CODE_INIT_PER_WORD (2) * ceil(33/32) = 24,004.
    // All non-zero bytes, so data_cost = 33 * 4 * 4 = 528.
    final Transaction tx = transactionWith(null, Wei.ZERO, Bytes.repeat((byte) 0x1, 33), 0);
    assertThat(amsterdamGasCalculator.transactionIntrinsicExecutionGas(tx)).isEqualTo(24_532L);
  }

  @Test
  void eip2780AuthorizationIntrinsicChargesOnlyTheStateIndependentBase() {
    // EIP-2780: the intrinsic charges only EXECUTION_PER_AUTH_BASE_COST (7,816) per authorization;
    // ACCOUNT_WRITE is charged at the top frame on the authority's pre-state.
    assertThat(amsterdamGasCalculator.delegateCodeGasCost(1)).isEqualTo(7_816L);
    assertThat(amsterdamGasCalculator.delegateCodeGasCost(3)).isEqualTo(23_448L);

    // A zero-value 7702 transaction with one authorization: 15,000 + 7,816 = 22,816.
    final Transaction tx = transactionWith(RECIPIENT, Wei.ZERO, Bytes.EMPTY, 1);
    assertThat(amsterdamGasCalculator.transactionIntrinsicExecutionGas(tx)).isEqualTo(22_816L);
  }

  @Test
  void eip2780AccountWriteGasCostIsExposedForTheTopFrameAuthorizationCharge() {
    assertThat(amsterdamGasCalculator.getAccountWriteGasCost()).isEqualTo(9_000L);
  }

  private Transaction transactionWith(
      final Address to, final Wei value, final Bytes payload, final int codeDelegations) {
    return transactionWith(to, value, payload, codeDelegations, List.of());
  }

  /** A zero-value call to {@link #RECIPIENT} carrying {@code payload} and an access list. */
  private Transaction callWith(final Bytes payload, final List<AccessListEntry> accessList) {
    return transactionWith(RECIPIENT, Wei.ZERO, payload, 0, accessList);
  }

  private Transaction transactionWith(
      final Address to,
      final Wei value,
      final Bytes payload,
      final int codeDelegations,
      final List<AccessListEntry> accessList) {
    long zeroBytes = 0L;
    for (int i = 0; i < payload.size(); i++) {
      if (payload.get(i) == (byte) 0x0) {
        zeroBytes++;
      }
    }
    final Transaction tx = mock(Transaction.class, withSettings().strictness(Strictness.LENIENT));
    when(tx.getSender()).thenReturn(SENDER);
    doReturn(Optional.ofNullable(to)).when(tx).getTo();
    when(tx.isContractCreation()).thenReturn(to == null);
    when(tx.getValue()).thenReturn(value);
    when(tx.getPayload()).thenReturn(payload);
    when(tx.getPayloadZeroBytes()).thenReturn(zeroBytes);
    when(tx.getAccessList())
        .thenReturn(accessList.isEmpty() ? Optional.empty() : Optional.of(accessList));
    when(tx.codeDelegationListSize()).thenReturn(codeDelegations);
    return tx;
  }

  @Test
  void transactionFloorCostIncludesAccessListBytes() {
    // 10 calldata bytes + 1 address (20 bytes) + 2 keys (2*32 = 64 bytes) = 94 bytes
    // EIP-3120: anchor = 12000 + 3000 = 15000; 15000 + 94 * 64 = 15000 + 6016 = 21016
    final AccessListEntry entry =
        new AccessListEntry(
            Address.fromHexString("0x00000000000000000000000000000000000000aa"),
            List.of(Bytes32.ZERO, Bytes32.ZERO));

    assertThat(
            amsterdamGasCalculator.transactionFloorCost(
                callWith(Bytes.repeat((byte) 0x1, 10), List.of(entry))))
        .isEqualTo(21016L);
  }

  @Test
  void transactionFloorCostAggregatesMultipleAccessListEntries() {
    // 4 calldata bytes
    // entry A: 20 address bytes + 0 keys                = 20 bytes
    // entry B: 20 address bytes + 1 key  (1*32 = 32)    = 52 bytes
    // entry C: 20 address bytes + 3 keys (3*32 = 96)    = 116 bytes
    // total bytes = 4 + 20 + 52 + 116 = 192
    // EIP-3120: floor = (12000 + 3000) + 192 * 64 = 15000 + 12288 = 27288
    final AccessListEntry entryA =
        new AccessListEntry(
            Address.fromHexString("0x00000000000000000000000000000000000000aa"), List.of());
    final AccessListEntry entryB =
        new AccessListEntry(
            Address.fromHexString("0x00000000000000000000000000000000000000bb"),
            List.of(Bytes32.ZERO));
    final AccessListEntry entryC =
        new AccessListEntry(
            Address.fromHexString("0x00000000000000000000000000000000000000cc"),
            List.of(Bytes32.ZERO, Bytes32.ZERO, Bytes32.ZERO));
    assertThat(
            amsterdamGasCalculator.transactionFloorCost(
                callWith(Bytes.repeat((byte) 0x1, 4), List.of(entryA, entryB, entryC))))
        .isEqualTo(27288L);
  }

  @Test
  void eip8246SelfDestructBalancePreserved() {
    // EIP-8246: Amsterdam preserves the originator's balance on SELFDESTRUCT instead of burning it.
    assertThat(amsterdamGasCalculator.isSelfDestructBalancePreserved()).isTrue();
  }

  @Test
  void eip8246SelfDestructOperationGasCost() {
    // EIP-8038/EIP-8246: static SELFDESTRUCT cost is 5,000; sending a positive balance to a new
    // (non-existent or empty) beneficiary adds ACCOUNT_WRITE (9,000) => 14,000. The cold-access
    // surcharge and NEW_ACCOUNT state gas are charged elsewhere (in SelfDestructOperation).

    // null beneficiary + positive balance => 5,000 + 9,000 = 14,000
    assertThat(amsterdamGasCalculator.selfDestructOperationGasCost(null, Wei.ONE))
        .isEqualTo(14_000L);

    // empty beneficiary + positive balance => 5,000 + 9,000 = 14,000
    final Account emptyBeneficiary = mock(Account.class);
    when(emptyBeneficiary.isEmpty()).thenReturn(true);
    assertThat(amsterdamGasCalculator.selfDestructOperationGasCost(emptyBeneficiary, Wei.ONE))
        .isEqualTo(14_000L);

    // existing (non-empty) beneficiary + positive balance => static 5,000 only
    final Account aliveBeneficiary = mock(Account.class);
    when(aliveBeneficiary.isEmpty()).thenReturn(false);
    assertThat(amsterdamGasCalculator.selfDestructOperationGasCost(aliveBeneficiary, Wei.ONE))
        .isEqualTo(5_000L);

    // null beneficiary + zero balance (nothing sent) => static 5,000 only
    assertThat(amsterdamGasCalculator.selfDestructOperationGasCost(null, Wei.ZERO))
        .isEqualTo(5_000L);
  }
}
