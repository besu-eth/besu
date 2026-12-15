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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.GENESIS_CONFIG;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.PARALLEL_TEST_CONTRACT;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.ImmutableBalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.ProtocolScheduleBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecAdapters;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for {@link HandoffTransactionProcessor}, which processes the blocks the BAL
 * processor does not. The blocks run before Amsterdam, and from Amsterdam on while they build their
 * block access list, on EVM v1 and on EVM v2, and each is checked against sequential processing.
 * The refreshes run either on their worker, whenever it gets to them, or by block processing before
 * each transaction, which runs the refreshes the worker would by then, so that the tests know which
 * results are taken.
 */
class HandoffParallelBlockProcessorIntegrationTest {

  private static final BalConfiguration CONFIG =
      ImmutableBalConfiguration.builder().isPerfectParallelizationEnabled(false).build();

  /**
   * Without call data, takes a payment. With one byte of call data, sets slot 0 to 1 while it has
   * no balance. With two, sets slot 3 to slot 0 plus one. With more, adds its balance plus one to
   * slot 0.
   */
  static final Address BALANCE_GATE =
      Address.fromHexStringStrict("0x000000000000000000000000000000000000c0de");

  private static final String BALANCE_GATE_CODE =
      "0x36801560345780600114602a57600214601f576001476000540101600055005b600054600101600355005b"
          + "4760345760016000555b00";

  /** Funded senders besides the genesis accounts, so that a block can have many senders. */
  static final List<KeyPair> SENDERS = new ArrayList<>();

  static {
    for (int i = 1; i <= 6; i++) {
      SENDERS.add(
          ParallelBlockProcessorTestSupport.generateKeyPair(
              String.format("%064x", BigInteger.valueOf(0x7e57_0000L + i))));
    }
  }

  /**
   * A contract with a pointer in slot 0, at 1 in the genesis. Called with a word, it sets the
   * pointer to it; called without one, it increments the slot the pointer names. Slots 1 and 2 hold
   * 10 and 20.
   */
  static final Address POINTER_CONTRACT =
      Address.fromHexString("0x00000000000000000000000000000000000eeee1");

  // CALLDATASIZE PUSH1 0x0f JUMPI PUSH1 0 SLOAD DUP1 SLOAD PUSH1 1 ADD SWAP1 SSTORE STOP
  // JUMPDEST PUSH1 0 CALLDATALOAD PUSH1 0 SSTORE STOP
  private static final String POINTER_CODE = "0x36600f5760005480546001019055005b60003560005500";

  /** The integration test genesis before Amsterdam, with the extra senders funded. */
  static ExecutionContextTestFixture createOsakaContext(final boolean evmV2) {
    return createContext(false, evmV2);
  }

  /** The integration test genesis, with the extra senders funded. */
  static ExecutionContextTestFixture createContext(final boolean amsterdam, final boolean evmV2) {
    final ObjectNode genesis;
    try (InputStream in =
        HandoffParallelBlockProcessorIntegrationTest.class.getResourceAsStream(GENESIS_CONFIG)) {
      genesis = (ObjectNode) new ObjectMapper().readTree(in);
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }

    if (!amsterdam) {
      ((ObjectNode) genesis.get("config")).remove("amsterdamTime");
    }

    final ObjectNode alloc = (ObjectNode) genesis.get("alloc");
    for (final KeyPair sender : SENDERS) {
      final ObjectNode account =
          alloc.putObject(Util.publicKeyToAddress(sender.getPublicKey()).toHexString());
      account.put("balance", "0x3635c9adc5dea00000");
    }

    alloc
        .putObject(BALANCE_GATE.toHexString())
        .put("balance", "0x0")
        .put("code", BALANCE_GATE_CODE);

    final ObjectNode pointer = alloc.putObject(POINTER_CONTRACT.toHexString());
    pointer.put("balance", "0x0");
    pointer.put("code", POINTER_CODE);
    final ObjectNode storage = pointer.putObject("storage");
    storage.put(slot(0), slot(1));
    storage.put(slot(1), slot(10));
    storage.put(slot(2), slot(20));

    final GenesisConfig genesisConfig = GenesisConfig.fromConfig(genesis);
    final ExecutionContextTestFixture.Builder fixture =
        ExecutionContextTestFixture.builder(genesisConfig)
            .dataStorageFormat(DataStorageFormat.BONSAI);
    if (evmV2) {
      fixture.protocolSchedule(
          new ProtocolScheduleBuilder(
                  genesisConfig.getConfigOptions(),
                  Optional.of(BigInteger.valueOf(42)),
                  ProtocolSpecAdapters.create(0, Function.identity()),
                  false,
                  new EvmConfiguration(
                      32_000L, EvmConfiguration.WorldUpdaterMode.STACKED, true, true),
                  MiningConfiguration.MINING_DISABLED,
                  new BadBlockManager(),
                  false,
                  ImmutableBalConfiguration.builder().build(),
                  new NoOpMetricsSystem())
              .createProtocolSchedule());
    }

    return fixture.build();
  }

  private static String slot(final long value) {
    return Bytes32.leftPad(Bytes.ofUnsignedLong(value)).toHexString();
  }

  private static String variant(final boolean evmV2, final String refreshes) {
    return variant(false, evmV2, refreshes);
  }

  private static String variant(
      final boolean amsterdam, final boolean evmV2, final String refreshes) {
    return "Handoff (EVM "
        + (evmV2 ? "v2" : "v1")
        + (amsterdam ? ", Amsterdam, " : ", before Amsterdam, ")
        + refreshes
        + ")";
  }

  /** A parallel block processor that runs the refreshes before each transaction. */
  static BlockProcessor refreshingInOrder(
      final ExecutionContextTestFixture ctx, final BalConfiguration balConfiguration) {
    final ProtocolSpec spec =
        ctx.getProtocolSchedule()
            .getByBlockHeader(new BlockHeaderTestFixture().number(0L).buildHeader());
    return new NoFallbackParallelBlockProcessor(
        spec.getTransactionProcessor(),
        spec.getTransactionReceiptFactory(),
        BlockHeader::getCoinbase,
        ctx.getProtocolSchedule(),
        balConfiguration,
        Optional.empty());
  }

  @Nested
  @DisplayName("Simple Transfers, refreshed on the worker")
  class SimpleTransfers extends AbstractSimpleTransferTest {
    boolean onEvmV2() {
      return false;
    }

    @Override
    protected String getVariantName() {
      return variant(onEvmV2(), "refreshed on the worker");
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return CONFIG;
    }

    @Override
    protected boolean buildsBlockAccessLists() {
      return false;
    }

    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return createOsakaContext(onEvmV2());
    }
  }

  @Nested
  @DisplayName("Simple Transfers, refreshed on the worker, on EVM v2")
  class SimpleTransfersOnEvmV2 extends SimpleTransfers {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Contract Storage, refreshed on the worker")
  class ContractStorage extends AbstractContractStorageTest {
    boolean onEvmV2() {
      return false;
    }

    @Override
    protected String getVariantName() {
      return variant(onEvmV2(), "refreshed on the worker");
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return CONFIG;
    }

    @Override
    protected boolean buildsBlockAccessLists() {
      return false;
    }

    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return createOsakaContext(onEvmV2());
    }
  }

  @Nested
  @DisplayName("Contract Storage, refreshed on the worker, on EVM v2")
  class ContractStorageOnEvmV2 extends ContractStorage {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Storage Dependency, refreshed on the worker")
  class StorageDependency extends AbstractStorageDependencyTest {
    boolean onEvmV2() {
      return false;
    }

    @Override
    protected String getVariantName() {
      return variant(onEvmV2(), "refreshed on the worker");
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return CONFIG;
    }

    @Override
    protected boolean buildsBlockAccessLists() {
      return false;
    }

    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return createOsakaContext(onEvmV2());
    }
  }

  @Nested
  @DisplayName("Storage Dependency, refreshed on the worker, on EVM v2")
  class StorageDependencyOnEvmV2 extends StorageDependency {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Contract Storage, refreshed before each transaction")
  class ContractStorageRefreshedInOrder extends ContractStorage {
    @Override
    protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
      return refreshingInOrder(ctx, getBalConfiguration());
    }

    @Override
    protected String getVariantName() {
      return variant(onEvmV2(), "refreshed before each transaction");
    }
  }

  @Nested
  @DisplayName("Contract Storage, refreshed before each transaction, on EVM v2")
  class ContractStorageRefreshedInOrderOnEvmV2 extends ContractStorageRefreshedInOrder {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Storage Dependency, refreshed before each transaction")
  class StorageDependencyRefreshedInOrder extends StorageDependency {
    @Override
    protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
      return refreshingInOrder(ctx, getBalConfiguration());
    }

    @Override
    protected String getVariantName() {
      return variant(onEvmV2(), "refreshed before each transaction");
    }
  }

  @Nested
  @DisplayName("Storage Dependency, refreshed before each transaction, on EVM v2")
  class StorageDependencyRefreshedInOrderOnEvmV2 extends StorageDependencyRefreshedInOrder {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Refreshed results")
  class RefreshedResults extends AbstractParallelBlockProcessorIntegrationTest {
    private final Address counter = Address.fromHexStringStrict(PARALLEL_TEST_CONTRACT);

    boolean onEvmV2() {
      return false;
    }

    boolean onAmsterdam() {
      return false;
    }

    @Override
    protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
      return refreshingInOrder(ctx, getBalConfiguration());
    }

    @Override
    protected String getVariantName() {
      return variant(onAmsterdam(), onEvmV2(), "refreshed before each transaction");
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return CONFIG;
    }

    @Override
    protected boolean buildsBlockAccessLists() {
      return onAmsterdam();
    }

    @Override
    protected ExecutionContextTestFixture createFreshContext() {
      return createContext(onAmsterdam(), onEvmV2());
    }

    private Transaction increment(final KeyPair sender) {
      return createContractCallTransaction(0, counter, "incrementSlot1", sender, Optional.empty());
    }

    private Transaction set(final KeyPair sender, final int value) {
      return createContractCallTransaction(0, counter, "setSlot1", sender, Optional.of(value));
    }

    private Transaction pay(final KeyPair from, final KeyPair to, final long tip) {
      return createTransferTransaction(
          0,
          1_000_000_000_000_000_000L,
          21_000L,
          tip,
          5L,
          Util.publicKeyToAddress(to.getPublicKey()).toHexString(),
          from);
    }

    private Transaction callBalanceGate(
        final Bytes payload, final long value, final KeyPair sender) {
      return Transaction.builder()
          .type(TransactionType.EIP1559)
          .nonce(0)
          .maxPriorityFeePerGas(Wei.ZERO)
          .maxFeePerGas(Wei.of(5))
          .gasLimit(1_000_000L)
          .to(BALANCE_GATE)
          .value(Wei.of(value))
          .payload(payload)
          .chainId(BigInteger.valueOf(42))
          .signAndBuild(sender);
    }

    @Test
    @DisplayName("Increments of one slot from different senders are all taken, refreshed in turn")
    void incrementsFromDifferentSendersAreTakenRefreshed() {
      final Transaction[] increments =
          SENDERS.stream().map(this::increment).toArray(Transaction[]::new);

      final ComparisonResult result = executeAndCompare(Wei.of(5), increments);

      assertContractStorageMatches(result.seqWorldState(), result.parWorldState(), counter, 0);
      assertContractStorage(result.parWorldState(), counter, 0, 10 + increments.length);
      // the first runs on the parent state, each later one on what the one before it leaves
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(increments.length);
    }

    @Test
    @DisplayName("A refresh starts from the set right before it, not the increment before that")
    void refreshStartsFromTheSetRightBeforeIt() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              increment(SENDERS.get(0)),
              set(SENDERS.get(1), 500),
              increment(SENDERS.get(2)));

      assertContractStorageMatches(result.seqWorldState(), result.parWorldState(), counter, 0);
      assertContractStorage(result.parWorldState(), counter, 0, 501);
      // tx 1 is refreshed on tx 0's 11 and tx 2 on tx 1's 500
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(3);
    }

    @Test
    @DisplayName("A refresh starts from what an executed transaction before it wrote")
    void refreshStartsFromWhatAnExecutedTransactionWrote() {
      // Tx 1 adds the contract's balance to slot 0. Tx 0 pays the contract, so tx 1 collides on the
      // balance it read and is executed. Tx 3 was refreshed on the 1 tx 1's run wrote, and is
      // refreshed again on the 6 tx 1 writes when executed.
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              callBalanceGate(Bytes.EMPTY, 5L, SENDERS.get(0)),
              callBalanceGate(Bytes.of(1, 2, 3), 0L, SENDERS.get(1)),
              pay(SENDERS.get(2), SENDERS.get(3), 0L),
              callBalanceGate(Bytes.of(1, 2), 0L, SENDERS.get(4)));

      assertContractStorage(result.parWorldState(), BALANCE_GATE, 0, 6);
      assertContractStorage(result.parWorldState(), BALANCE_GATE, 3, 7);
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(3);
    }

    @Test
    @DisplayName("A rejected refresh leaves the run to check, which can still hold")
    void runIsTakenWhenItsRefreshIsRejected() {
      // Tx 1's run sets slot 0, as the contract has no balance at the parent, and tx 2 is refreshed
      // on that write. Tx 0 pays the contract, so tx 1 collides on the balance it read and is
      // executed without setting slot 0, too late for another refresh of tx 2, whose run read slot
      // 0 unset.
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              callBalanceGate(Bytes.EMPTY, 5L, SENDERS.get(0)),
              callBalanceGate(Bytes.of(1), 0L, SENDERS.get(1)),
              callBalanceGate(Bytes.of(1, 2), 0L, SENDERS.get(2)));

      assertContractStorage(result.parWorldState(), BALANCE_GATE, 0, 0);
      assertContractStorage(result.parWorldState(), BALANCE_GATE, 3, 1);
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(2);
    }

    @Test
    @DisplayName("A refresh carries over the balance an earlier transaction paid its sender")
    void refreshCarriesOverTheBalancePaidToItsSender() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              increment(SENDERS.get(0)),
              pay(SENDERS.get(1), SENDERS.get(2), 1L),
              increment(SENDERS.get(2)));

      assertContractStorage(result.parWorldState(), counter, 0, 12);
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(3);
    }

    @Test
    @DisplayName("A refresh of the coinbase's transaction carries over the tip paid before it")
    void refreshOfTheCoinbasesTransactionCarriesOverTheTip() {
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              Util.publicKeyToAddress(SENDERS.get(2).getPublicKey()),
              increment(SENDERS.get(0)),
              pay(SENDERS.get(1), SENDERS.get(3), 1L),
              increment(SENDERS.get(2)));

      assertContractStorage(result.parWorldState(), counter, 0, 12);
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(3);
    }

    @Test
    @DisplayName("Interleaved sets and increments of one slot match sequential execution")
    void interleavedSetsAndIncrementsMatchSequential() {
      final List<Transaction> transactions = new ArrayList<>();
      for (int i = 0; i < SENDERS.size(); i++) {
        transactions.add(i % 2 == 0 ? increment(SENDERS.get(i)) : set(SENDERS.get(i), 100 + i));
      }

      final ComparisonResult result =
          executeAndCompare(Wei.of(5), transactions.toArray(Transaction[]::new));

      assertContractStorageMatches(result.seqWorldState(), result.parWorldState(), counter, 0);
      assertContractStorage(result.parWorldState(), counter, 0, 105);
    }

    private Transaction callPointer(final KeyPair sender, final Bytes payload) {
      return Transaction.builder()
          .type(TransactionType.EIP1559)
          .nonce(0)
          .maxPriorityFeePerGas(Wei.of(0))
          .maxFeePerGas(Wei.of(5))
          .gasLimit(100_000L)
          .to(POINTER_CONTRACT)
          .value(Wei.ZERO)
          .payload(payload)
          .chainId(BigInteger.valueOf(42))
          .signAndBuild(sender);
    }

    @Test
    @DisplayName(
        "A refresh reading a slot beyond its seeds starts from what the block leaves there")
    void refreshReadingBeyondItsSeedsStartsFromThePredictedValue() {
      // the first moves the pointer to slot 2, so the increments' refreshes read slot 2, which
      // their runs on the parent state did not, and the second must start from the first's 21
      final ComparisonResult result =
          executeAndCompare(
              Wei.of(5),
              callPointer(SENDERS.get(0), Bytes32.leftPad(Bytes.of(2))),
              callPointer(SENDERS.get(1), Bytes.EMPTY),
              callPointer(SENDERS.get(2), Bytes.EMPTY));

      assertContractStorageMatches(
          result.seqWorldState(), result.parWorldState(), POINTER_CONTRACT, 2);
      assertContractStorage(result.parWorldState(), POINTER_CONTRACT, 2, 22);
      assertThat(result.parResult().getNbParallelizedTransactions()).hasValue(3);
    }
  }

  @Nested
  @DisplayName("Refreshed results on EVM v2")
  class RefreshedResultsOnEvmV2 extends RefreshedResults {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("Refreshed results on Amsterdam, building the block access list")
  class RefreshedResultsOnAmsterdam extends RefreshedResults {
    @Override
    boolean onAmsterdam() {
      return true;
    }
  }

  @Nested
  @DisplayName("Refreshed results on Amsterdam, building the block access list, on EVM v2")
  class RefreshedResultsOnAmsterdamOnEvmV2 extends RefreshedResultsOnAmsterdam {
    @Override
    boolean onEvmV2() {
      return true;
    }
  }

  @Nested
  @DisplayName("ECDSA-Disabled Sender, refreshed on the worker")
  class EcdsaDisabledSender extends AbstractEcdsaDisabledSenderTest {
    @Override
    protected String getVariantName() {
      return variant(true, false, "refreshed on the worker");
    }

    @Override
    protected BalConfiguration getBalConfiguration() {
      return CONFIG;
    }
  }

  @Nested
  @DisplayName("ECDSA-Disabled Sender, refreshed in order")
  class EcdsaDisabledSenderRefreshedInOrder extends EcdsaDisabledSender {
    @Override
    protected String getVariantName() {
      return variant(true, false, "refreshed in order");
    }

    @Override
    protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
      return refreshingInOrder(ctx, getBalConfiguration());
    }
  }
}
