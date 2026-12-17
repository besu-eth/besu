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
package org.hyperledger.besu.ethereum.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.datatypes.HardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.GasLimitCalculator;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockAccessListValidator;
import org.hyperledger.besu.ethereum.mainnet.BlockGasAccountingStrategy;
import org.hyperledger.besu.ethereum.mainnet.BlockGasUsedValidator;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.DefaultProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.feemarket.FeeMarket;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.StateRootCommitterFactory;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPInput;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.MutableBytes;
import org.apache.tuweni.units.bigints.UInt64;
import org.bouncycastle.jcajce.provider.digest.Keccak;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class SyncBlockBodyTest {

  // the "no-proofs" vector of EIP-8141's transaction-hash-vectors.json
  private static final Bytes FRAME_TRANSACTION =
      Bytes.fromHexString(
          "0x06080000003601000001010000000000000000000000000000000000000000000000000000000000"
              + "00008800000007000000000000001111111111111111111111111111111111111111880000000000"
              + "64a7b3b6e00d00000000000000000000000000000000000000000000000000ca9a3b000000000000"
              + "000000000000000000000000000000000000000000002d0100000800000057000000010103000000"
              + "00000000000000000000000000000000008038010000000000000000000000000000000000000000"
              + "000000000000000000000000000000000000000000000000004a0000001234567801020033333333"
              + "33333333333333333333333333333333307500000000000000000000000000000000000000000000"
              + "0000000000000000000000000000000000000000000000004a0000000080ff");
  private static final Hash FRAME_TRANSACTION_HASH =
      Hash.fromHexString("0x08a3f63e94cf90f051b9d311968c8fb764e2212642cc9cb8aa2b43a0be756e71");
  // the selector of the TransactionPayload union, after the type and the two offsets of Transaction
  private static final int PAYLOAD_SELECTOR_INDEX = 9;

  private static final ChainId CHAIN_ID = ChainId.of(1);
  public static final DefaultProtocolSchedule DEFAULT_PROTOCOL_SCHEDULE =
      new DefaultProtocolSchedule(CHAIN_ID);

  @Test
  public void testGetBodyProvider() {
    final DefaultProtocolSchedule protocolSchedule = new DefaultProtocolSchedule(CHAIN_ID);
    protocolSchedule.putBlockNumberMilestone(0, getProtocolSpec());

    final Block block = getBlock();

    final BytesValueRLPOutput bytesValueRLPOutput = new BytesValueRLPOutput();
    block.getBody().writeWrappedBodyTo(bytesValueRLPOutput);
    final Bytes rlpBytes = bytesValueRLPOutput.encoded();

    final SyncBlockBody syncBlockBody =
        SyncBlockBody.readWrappedBodyFrom(
            new BytesValueRLPInput(rlpBytes, false), false, protocolSchedule);
    final BlockBody suppliedBlockBody = syncBlockBody.getBodySupplier().get();

    assertThat(suppliedBlockBody).isEqualTo(block.getBody());
  }

  @Test
  public void testTxRootWdrRootOmmersHash() {
    final Block block = getBlock();
    final BytesValueRLPOutput bytesValueRLPOutput = new BytesValueRLPOutput();
    block.getBody().writeWrappedBodyTo(bytesValueRLPOutput);
    final Bytes rlpBytes = bytesValueRLPOutput.encoded();
    final SyncBlockBody syncBlockBody =
        SyncBlockBody.readWrappedBodyFrom(
            new BytesValueRLPInput(rlpBytes, false), false, DEFAULT_PROTOCOL_SCHEDULE);

    assertThat(syncBlockBody.getTransactionsRoot())
        .isEqualTo(BodyValidation.transactionsRoot(block.getBody().getTransactions()));
    assertThat(syncBlockBody.getTransactionHashes())
        .isEqualTo(block.getBody().getTransactions().stream().map(Transaction::getHash).toList());
    assertThat(syncBlockBody.getWithdrawalsRoot())
        .isEqualTo(BodyValidation.withdrawalsRoot(block.getBody().getWithdrawals().get()));
    assertThat(syncBlockBody.getOmmersHash())
        .isEqualTo(BodyValidation.ommersHash(block.getBody().getOmmers()));
  }

  @Test
  public void frameTransactionIsInTheRootAndHashedByItsTrieValue() {
    final Bytes body = wrappedBodyOf(FRAME_TRANSACTION);
    final SyncBlockBody syncBlockBody =
        SyncBlockBody.readWrappedBodyFrom(
            new BytesValueRLPInput(body, false), false, DEFAULT_PROTOCOL_SCHEDULE);
    final BlockBody decodedBody =
        BlockBody.readWrappedBodyFrom(
            new BytesValueRLPInput(body, false), new MainnetBlockHeaderFunctions());

    assertThat(syncBlockBody.getTransactionsRoot())
        .isEqualTo(BodyValidation.transactionsRoot(decodedBody.getTransactions()));
    assertThat(syncBlockBody.getTransactionHashes()).containsExactly(FRAME_TRANSACTION_HASH);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nonCanonicalFrameTransactions")
  public void rejectsAFrameTransactionNotInItsCanonicalEncoding(
      final String encoding, final Bytes frameTransaction) {
    final Bytes body = wrappedBodyOf(frameTransaction);

    assertThatThrownBy(
            () ->
                SyncBlockBody.readWrappedBodyFrom(
                    new BytesValueRLPInput(body, false), false, DEFAULT_PROTOCOL_SCHEDULE))
        .isInstanceOf(RLPException.class);
    // nor could the body be read back once stored
    assertThatThrownBy(
            () ->
                BlockBody.readWrappedBodyFrom(
                    new BytesValueRLPInput(body, false), new MainnetBlockHeaderFunctions()))
        .isInstanceOf(RLPException.class);
  }

  // the form violations of EIP-8141's test_ssz_form that a decoder catches
  static Stream<Arguments> nonCanonicalFrameTransactions() {
    final Bytes payload = FRAME_TRANSACTION.slice(1);
    return Stream.of(
        Arguments.of("trailing byte", Bytes.concatenate(FRAME_TRANSACTION, Bytes.of(0))),
        Arguments.of(
            "gap after the offsets",
            Bytes.concatenate(
                FRAME_TRANSACTION.slice(0, 1),
                Bytes.fromHexString("0x09000000"),
                payload.slice(4, 4),
                Bytes.of(0),
                payload.slice(8))),
        Arguments.of("payload selector 0", withPayloadSelector(0)),
        Arguments.of("payload selector 2", withPayloadSelector(2)));
  }

  private static Bytes withPayloadSelector(final int selector) {
    final MutableBytes transaction = FRAME_TRANSACTION.mutableCopy();
    transaction.set(PAYLOAD_SELECTOR_INDEX, (byte) selector);
    return transaction;
  }

  // a body holding only this typed transaction
  private static Bytes wrappedBodyOf(final Bytes typedTransaction) {
    final BytesValueRLPOutput output = new BytesValueRLPOutput();
    output.startList();
    output.writeList(List.of(typedTransaction), (transaction, out) -> out.writeBytes(transaction));
    output.writeEmptyList();
    output.endList();
    return output.encoded();
  }

  @Test
  public void testEmptyWithEmptyWithdrawls() {
    final SyncBlockBody syncBlockBody =
        new SyncBlockBody(
            Bytes.EMPTY,
            Collections.emptyList(),
            Bytes.EMPTY,
            Collections.emptyList(),
            DEFAULT_PROTOCOL_SCHEDULE);

    final Keccak.Digest256 keccak = new Keccak.Digest256();

    assertThat(syncBlockBody.getTransactionCount()).isEqualTo(0);
    assertThat(syncBlockBody.getOmmersHash())
        .isEqualTo(Hash.wrap(Bytes32.wrap(keccak.digest(Bytes.EMPTY.toArray()))));
    assertThat(syncBlockBody.getTransactionsRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(syncBlockBody.getWithdrawalsRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(syncBlockBody.getTransactionHashes()).isEqualTo(Collections.emptyList());
  }

  @Test
  public void testEmptyWithNullWithrawalsMethod() {
    final SyncBlockBody emptySBB =
        SyncBlockBody.emptyWithNullWithdrawals(DEFAULT_PROTOCOL_SCHEDULE);

    final Keccak.Digest256 keccak = new Keccak.Digest256();

    assertThat(emptySBB.getTransactionCount()).isEqualTo(0);
    assertThat(emptySBB.getOmmersHash())
        .isEqualTo(Hash.wrap(Bytes32.wrap(keccak.digest(Bytes.EMPTY.toArray()))));
    assertThat(emptySBB.getTransactionsRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(emptySBB.getWithdrawalsRoot()).isNull();
    assertThat(emptySBB.getTransactionHashes()).isEqualTo(Collections.emptyList());
  }

  @Test
  public void testEmptyWithEmptyWithdralsMethod() {
    final SyncBlockBody emptySBB =
        SyncBlockBody.emptyWithEmptyWithdrawals(DEFAULT_PROTOCOL_SCHEDULE);

    final Keccak.Digest256 keccak = new Keccak.Digest256();

    assertThat(emptySBB.getTransactionCount()).isEqualTo(0);
    assertThat(emptySBB.getOmmersHash())
        .isEqualTo(Hash.wrap(Bytes32.wrap(keccak.digest(Bytes.EMPTY.toArray()))));
    assertThat(emptySBB.getTransactionsRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(emptySBB.getWithdrawalsRoot()).isEqualTo(Hash.EMPTY_TRIE_HASH);
    assertThat(emptySBB.getTransactionHashes()).isEqualTo(Collections.emptyList());
  }

  @Test
  public void testEmptyIsSameAsBlockBody() {
    final BlockBody emptyBB = BlockBody.empty();
    final BytesValueRLPOutput bytesValueRLPOutput = new BytesValueRLPOutput();
    emptyBB.writeWrappedBodyTo(bytesValueRLPOutput);
    final Bytes emptyBBBytes = bytesValueRLPOutput.encoded();
    final SyncBlockBody syncBlockBody =
        SyncBlockBody.emptyWithNullWithdrawals(DEFAULT_PROTOCOL_SCHEDULE);
    assertThat(syncBlockBody.getRlp()).isEqualTo(emptyBBBytes);
  }

  @Test
  public void testEmptyIsSameAsBlockBody2() {
    final SyncBlockBody syncBlockBody =
        SyncBlockBody.emptyWithNullWithdrawals(DEFAULT_PROTOCOL_SCHEDULE);
    BytesValueRLPInput bytesValueRLPInput = new BytesValueRLPInput(syncBlockBody.getRlp(), false);
    final BlockBody emptyBB =
        BlockBody.readWrappedBodyFrom(bytesValueRLPInput, new MainnetBlockHeaderFunctions());
    assertThat(emptyBB).isEqualTo(BlockBody.empty());

    bytesValueRLPInput = new BytesValueRLPInput(syncBlockBody.getRlp(), false);
    final SyncBlockBody syncBlockBody2 =
        SyncBlockBody.readWrappedBodyFrom(bytesValueRLPInput, true, DEFAULT_PROTOCOL_SCHEDULE);
    assertThat(syncBlockBody2).isEqualTo(syncBlockBody);
  }

  @Test
  public void testEmptyBlockBodyFailsWhenAllowEmptyIsFalse() {
    final BytesValueRLPInput input =
        new BytesValueRLPInput(Bytes.fromHexString("0xc0"), false, true);
    assertThat(SyncBlockBody.readWrappedBodyFrom(input, true, DEFAULT_PROTOCOL_SCHEDULE))
        .isEqualTo(SyncBlockBody.emptyWithNullWithdrawals(DEFAULT_PROTOCOL_SCHEDULE));
  }

  @Test
  public void rejectsWithdrawalEndingAfterTheWithdrawalsList() {
    final Bytes withdrawals = withdrawalsDeclaringOneByteLess(1);
    assertBodyRejected(list(RLP.EMPTY_LIST, RLP.EMPTY_LIST, withdrawals));
  }

  @Test
  public void rejectsWithdrawalEndingAfterALongFormWithdrawalsList() {
    final Bytes withdrawals = withdrawalsDeclaringOneByteLess(3);
    // 75 bytes of withdrawals need a long-form header.
    assertThat(withdrawals.get(0)).isEqualTo((byte) 0xf8);
    assertBodyRejected(list(RLP.EMPTY_LIST, RLP.EMPTY_LIST, withdrawals));
  }

  @Test
  public void rejectsLegacyTransactionEndingAfterTheTransactionsList() {
    // A legacy transaction is kept as an opaque list, so any list stands for one.
    final Bytes transaction = Bytes.fromHexString("0xc20102");
    final Bytes transactions = listDeclaring(transaction.size() - 1, transaction);
    assertBodyRejected(list(transactions, RLP.EMPTY_LIST, RLP.EMPTY_LIST));
  }

  @Test
  public void rejectsOmmersAfterTheEndOfTheBody() {
    // A pre-Shanghai body whose list declares only its transactions.
    assertBodyRejected(listDeclaring(RLP.EMPTY_LIST.size(), RLP.EMPTY_LIST, RLP.EMPTY_LIST));
  }

  private static void assertBodyRejected(final Bytes body) {
    // Bodies arrive inside the list of a BlockBodies message.
    final RLPInput input = RLP.input(list(body));
    input.enterList();
    assertThatThrownBy(
            () -> SyncBlockBody.readWrappedBodyFrom(input, false, DEFAULT_PROTOCOL_SCHEDULE))
        .isInstanceOf(RLPException.class)
        .hasMessageContaining("too large for enclosing list");
  }

  // The list declares one byte less: the last amount byte 0x01 is left over in the body.
  private static Bytes withdrawalsDeclaringOneByteLess(final int count) {
    final Bytes[] withdrawals = new Bytes[count];
    for (int i = 0; i < count; i++) {
      final Withdrawal withdrawal =
          new Withdrawal(UInt64.valueOf(i), UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE);
      withdrawals[i] = RLP.encode(withdrawal::writeTo);
    }
    return listDeclaring(Bytes.concatenate(withdrawals).size() - 1, withdrawals);
  }

  private static Bytes list(final Bytes... items) {
    return listDeclaring(Bytes.concatenate(items).size(), items);
  }

  private static Bytes listDeclaring(final int payloadSize, final Bytes... items) {
    final Bytes header =
        payloadSize <= 55
            ? Bytes.of(0xc0 + payloadSize)
            : Bytes.concatenate(
                Bytes.of(0xf7 + Bytes.minimalBytes(payloadSize).size()),
                Bytes.minimalBytes(payloadSize));
    return Bytes.concatenate(header, Bytes.concatenate(items));
  }

  private static Block getBlock() {
    BlockDataGenerator generator = new BlockDataGenerator();
    BlockDataGenerator.BlockOptions options = new BlockDataGenerator.BlockOptions();
    final Withdrawal withdrawal =
        new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE);
    options.setWithdrawals(Optional.of(List.of(withdrawal)));
    TransactionTestFixture transactionTestFixture = new TransactionTestFixture();
    final SignatureAlgorithm signatureAlgorithm = SignatureAlgorithmFactory.getInstance();
    options.addTransaction(
        transactionTestFixture.createTransaction(signatureAlgorithm.generateKeyPair()));
    options.addTransaction(
        transactionTestFixture.createTransaction(signatureAlgorithm.generateKeyPair()));
    // its trie value is not its encoding (EIP-8141)
    options.addTransaction(
        TransactionDecoder.decodeOpaqueBytes(FRAME_TRANSACTION, EncodingContext.BLOCK_BODY));
    final Block block = generator.block(options);
    return block;
  }

  private static ProtocolSpec getProtocolSpec() {
    return new ProtocolSpec(
        HardforkId.MainnetHardforkId.CANCUN,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        new MainnetBlockHeaderFunctions(),
        null,
        null,
        null,
        null,
        new PrecompileContractRegistry(),
        null,
        GasLimitCalculator.constant(),
        FeeMarket.legacy(),
        null,
        Optional.empty(),
        null,
        Optional.empty(),
        null,
        true,
        false,
        Duration.ofSeconds(12),
        true,
        Optional.empty(),
        Optional.empty(),
        BlockAccessListValidator.ALWAYS_REJECT_BAL,
        new StateRootCommitterFactory(BalConfiguration.DISABLED),
        BlockGasAccountingStrategy.FRONTIER,
        BlockGasUsedValidator.FRONTIER);
  }
}
