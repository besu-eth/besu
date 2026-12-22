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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryWorldState;
import static org.hyperledger.besu.ethereum.core.ProtocolScheduleFixture.getGenesisConfigOptions;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcParameters;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.chain.TransactionLocation;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.MainnetProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TraceReplayTransactionTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Address RECIPIENT =
      Address.fromHexString("0x2000000000000000000000000000000000000002");
  private static final Address BENEFICIARY =
      Address.fromHexString("0x3000000000000000000000000000000000000003");
  // Increments storage slot zero, so each transaction depends on the ones before it.
  private static final Bytes COUNTER = Bytes.fromHexString("0x60005460010160005500");

  private static final Address REVERTER =
      Address.fromHexString("0x4000000000000000000000000000000000000004");
  // Stores 0xaa in memory and reverts with that single byte.
  private static final Bytes REVERT_WITH_DATA = Bytes.fromHexString("0x60aa60005360016000fd");

  private static final BigInteger AMSTERDAM_CHAIN_ID = BigInteger.valueOf(3503995874084926L);
  private static final Address EMPTY_RECIPIENT =
      Address.fromHexString("0x00000000000000000000000000000000000dead0");

  private final Blockchain blockchain = mock(Blockchain.class);
  private final WorldStateArchive archive = mock(WorldStateArchive.class);
  private final KeyPair keys = SignatureAlgorithmFactory.getInstance().generateKeyPair();
  private final Address sender = Address.extract(keys.getPublicKey());
  private ProtocolSchedule schedule;
  private BlockchainQueries queries;
  private TraceReplayTransaction method;
  private BlockHeader parent;
  private Block block;

  @BeforeEach
  void setup() {
    schedule =
        MainnetProtocolSchedule.fromConfig(
            getGenesisConfigOptions("/prague_all_milestones_zero.json"),
            MiningConfiguration.newDefault(),
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    queries =
        new BlockchainQueries(schedule, blockchain, archive, MiningConfiguration.newDefault());
    method = new TraceReplayTransaction(schedule, queries);
    parent =
        new BlockHeaderTestFixture()
            .number(0)
            .timestamp(1)
            .gasLimit(30_000_000)
            .baseFeePerGas(Wei.ONE)
            .excessBlobGas(BlobGas.ZERO)
            .blobGasUsed(0L)
            .buildHeader();
    when(blockchain.getBlockHeader(parent.getHash())).thenReturn(Optional.of(parent));
    when(archive.getWorldState(any())).thenAnswer(invocation -> Optional.of(newState()));
    setBlock(List.of(transaction(0), transaction(1), transaction(2)));
  }

  private MutableWorldState newState() {
    final MutableWorldState state = createInMemoryWorldState();
    final WorldUpdater updater = state.updater();
    updater.getOrCreate(sender).setBalance(Wei.of(1_000_000_000));
    updater.getOrCreate(RECIPIENT).setCode(COUNTER);
    updater.getOrCreate(REVERTER).setCode(REVERT_WITH_DATA);
    updater.commit();
    return state;
  }

  private Transaction transaction(final int nonce) {
    return new TransactionTestFixture()
        .sender(sender)
        .nonce(nonce)
        .to(Optional.of(RECIPIENT))
        .gasLimit(100_000)
        .gasPrice(Wei.of(2))
        .value(Wei.of(7))
        .chainId(Optional.of(BigInteger.valueOf(20211)))
        .createTransaction(keys);
  }

  private Transaction transactionTo(final Address to, final Bytes payload) {
    return new TransactionTestFixture()
        .sender(sender)
        .nonce(0)
        .to(Optional.of(to))
        .gasLimit(200_000)
        .gasPrice(Wei.of(2))
        .value(Wei.ZERO)
        .payload(payload)
        .chainId(Optional.of(BigInteger.valueOf(20211)))
        .createTransaction(keys);
  }

  private void setBlock(final List<Transaction> transactions) {
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .parentHash(parent.getHash())
            .number(1)
            .timestamp(2)
            .gasLimit(30_000_000)
            .coinbase(BENEFICIARY)
            .baseFeePerGas(Wei.ONE)
            .parentBeaconBlockRoot(Optional.of(Bytes32.fromHexString("0x1234")))
            .excessBlobGas(BlobGas.ZERO)
            .blobGasUsed(0L)
            .buildHeader();
    block = new Block(header, new BlockBody(transactions, List.of()));
    when(blockchain.getBlockByHash(block.getHash())).thenReturn(Optional.of(block));
    when(blockchain.getBlockByNumber(1)).thenReturn(Optional.of(block));
    for (int i = 0; i < transactions.size(); i++) {
      when(blockchain.getTransactionLocation(transactions.get(i).getHash()))
          .thenReturn(Optional.of(new TransactionLocation(block.getHash(), i)));
    }
  }

  private JsonRpcResponse response(final Object... params) {
    return method.response(
        new JsonRpcRequestContext(new JsonRpcRequest("2.0", method.getName(), params)));
  }

  private JsonNode replay(final int index, final List<String> types) {
    final JsonRpcResponse response =
        response(block.getBody().getTransactions().get(index).getHash(), types);
    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    return MAPPER.valueToTree(((JsonRpcSuccessResponse) response).getResult());
  }

  static Stream<List<String>> selections() {
    return Stream.of(
        List.of(),
        List.of("trace"),
        List.of("stateDiff"),
        List.of("vmTrace"),
        List.of("trace", "stateDiff"),
        List.of("trace", "vmTrace"),
        List.of("stateDiff", "vmTrace"),
        List.of("trace", "stateDiff", "vmTrace"));
  }

  private JsonNode replayBlock(final List<String> types) {
    when(blockchain.getChainHeadBlockNumber()).thenReturn(1L);
    final DeterministicEthScheduler scheduler = new DeterministicEthScheduler();
    try {
      final JsonRpcResponse response =
          new TraceReplayBlockTransactions(schedule, queries, new NoOpMetricsSystem(), scheduler)
              .response(
                  new JsonRpcRequestContext(
                      new JsonRpcRequest(
                          "2.0", "trace_replayBlockTransactions", new Object[] {"0x1", types})));
      assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
      return MAPPER.valueToTree(((JsonRpcSuccessResponse) response).getResult());
    } finally {
      scheduler.stop();
    }
  }

  @ParameterizedTest
  @MethodSource("selections")
  void shouldMatchBlockReplayForEveryTransactionAndSelection(final List<String> types) {
    final JsonNode envelopes = replayBlock(types);
    assertThat(envelopes).hasSize(3);
    for (int i = 0; i < 3; i++) {
      assertThat(replay(i, types)).isEqualTo(envelopes.get(i));
    }
  }

  @Test
  void shouldReplayBlockTransactionsAfterSenderLeavesLocalAllowlist() {
    final List<String> types = List.of("trace", "stateDiff");
    final JsonNode expected = replayBlock(types);
    assertThat(expected.findValues("stateDiff")).hasSize(3).allMatch(diff -> !diff.isEmpty());
    schedule.setPermissionTransactionFilter((transaction, checkLocalPermissions) -> false);
    assertThat(replayBlock(types)).isEqualTo(expected);
  }

  static Stream<Arguments> rejectedPrecompileCalls() {
    return Stream.of(
        Arguments.of("0x0000000000000000000000000000000000000006", 128),
        Arguments.of("0x0000000000000000000000000000000000000007", 96),
        Arguments.of("0x0000000000000000000000000000000000000008", 192),
        Arguments.of("0x000000000000000000000000000000000000000b", 256));
  }

  @ParameterizedTest
  @MethodSource("rejectedPrecompileCalls")
  void shouldNotReportRevertReasonForHaltedPrecompileCall(final String to, final int length) {
    setBlock(
        List.of(
            transactionTo(
                Address.fromHexString(to), Bytes.fromHexString("0x" + "01".repeat(length)))));
    final List<String> types = List.of("trace");

    final JsonNode single = replay(0, types);
    assertThat(single.get("output").asText()).isEqualTo("0x");
    assertThat(single.has("revertReason")).isFalse();
    assertThat(single.at("/trace/0/error").asText()).isEqualTo("Precompile error");
    assertThat(single.at("/trace/0").has("revertReason")).isFalse();

    final JsonNode envelope = replayBlock(types).get(0);
    assertThat(envelope).isEqualTo(single);
  }

  @Test
  void shouldStillReportRevertReasonForRevertedTransaction() {
    setBlock(List.of(transactionTo(REVERTER, Bytes.EMPTY)));
    final List<String> types = List.of("trace");

    final JsonNode single = replay(0, types);
    assertThat(single.get("revertReason").asText()).isEqualTo("0xaa");
    assertThat(single.at("/trace/0/error").asText()).isEqualTo("Reverted");
    assertThat(single.at("/trace/0/revertReason").asText()).isEqualTo("0xaa");
    assertThat(replayBlock(types).get(0)).isEqualTo(single);
  }

  @Test
  void shouldReportStateDiffForTransactionHaltedBeforeTopFrameStarts() {
    useAmsterdam();
    setBlock(List.of(haltingTransfer(0)));
    final List<String> types = List.of("trace", "stateDiff");

    final JsonNode single = replay(0, types);
    assertThat(single.at("/trace/0/error").asText()).isEqualTo("Out of gas");
    final JsonNode diff = single.get("stateDiff");
    final JsonNode senderDiff = diff.get(sender.toHexString());
    assertThat(senderDiff).as("sender in %s", diff).isNotNull();
    assertThat(senderDiff.at("/nonce/*/from").asText()).isEqualTo("0x0");
    assertThat(senderDiff.at("/nonce/*/to").asText()).isEqualTo("0x1");
    // The whole gas limit is paid at the gas price, and the value is not transferred.
    assertThat(senderDiff.at("/balance/*/from").asText()).isEqualTo(hex(1_000_000_000L));
    assertThat(senderDiff.at("/balance/*/to").asText()).isEqualTo(hex(1_000_000_000L - 42_000L));
    // The base fee of 1 wei per gas is burnt, so the coinbase receives the 1 wei per gas tip.
    final JsonNode coinbaseDiff = diff.get(BENEFICIARY.toHexString());
    assertThat(coinbaseDiff).as("coinbase in %s", diff).isNotNull();
    assertThat(coinbaseDiff.at("/balance/+").asText()).isEqualTo(hex(21_000L));
    assertThat(diff.has(EMPTY_RECIPIENT.toHexString())).isFalse();
    assertThat(replayBlock(types).get(0)).isEqualTo(single);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldReportStateDiffForHaltedTransactionNextToNormalOne(final boolean haltedFirst) {
    useAmsterdam();
    setBlock(
        haltedFirst
            ? List.of(haltingTransfer(0), amsterdamCall(1))
            : List.of(amsterdamCall(0), haltingTransfer(1)));
    final int halted = haltedFirst ? 0 : 1;
    final List<String> types = List.of("trace", "stateDiff");

    final JsonNode envelopes = replayBlock(types);
    assertThat(envelopes).hasSize(2);
    for (int i = 0; i < 2; i++) {
      assertThat(replay(i, types)).isEqualTo(envelopes.get(i));
    }
    assertThat(envelopes.at("/" + halted + "/trace/0/error").asText()).isEqualTo("Out of gas");
    assertThat(envelopes.at("/" + (1 - halted) + "/trace/0/error").isMissingNode()).isTrue();

    // Each diff starts from the state the transaction before it left, not from the block start.
    final JsonNode first = envelopes.at("/0/stateDiff/" + sender.toHexString());
    final JsonNode second = envelopes.at("/1/stateDiff/" + sender.toHexString());
    assertThat(first.isMissingNode()).as("sender in %s", envelopes.get(0)).isFalse();
    assertThat(second.isMissingNode()).as("sender in %s", envelopes.get(1)).isFalse();
    assertThat(first.at("/nonce/*/from").asText()).isEqualTo("0x0");
    assertThat(first.at("/nonce/*/to").asText()).isEqualTo("0x1");
    assertThat(second.at("/nonce/*/from").asText()).isEqualTo("0x1");
    assertThat(second.at("/nonce/*/to").asText()).isEqualTo("0x2");
    assertThat(first.at("/balance/*/from").asText()).isEqualTo(hex(1_000_000_000L));
    assertThat(second.at("/balance/*/from").asText()).isEqualTo(first.at("/balance/*/to").asText());
    // The halted transaction pays its whole gas limit at the gas price.
    final JsonNode haltedSender = halted == 0 ? first : second;
    assertThat(Long.decode(haltedSender.at("/balance/*/from").asText()))
        .isEqualTo(Long.decode(haltedSender.at("/balance/*/to").asText()) + 42_000L);
    // The normal transaction runs the counter, so its diff also holds the recipient storage.
    assertThat(
            envelopes.at("/" + (1 - halted) + "/stateDiff/" + RECIPIENT.toHexString() + "/storage"))
        .isNotEmpty();
  }

  private void useAmsterdam() {
    schedule =
        MainnetProtocolSchedule.fromConfig(
            getGenesisConfigOptions(
                "/org/hyperledger/besu/ethereum/api/jsonrpc/trace/signed-transaction/genesis-amsterdam.json"),
            MiningConfiguration.newDefault(),
            new BadBlockManager(),
            false,
            BalConfiguration.DEFAULT,
            new NoOpMetricsSystem());
    queries =
        new BlockchainQueries(schedule, blockchain, archive, MiningConfiguration.newDefault());
    method = new TraceReplayTransaction(schedule, queries);
  }

  /**
   * Amsterdam charges the NEW_ACCOUNT state gas of an empty recipient before the top frame runs, so
   * a 21,000 gas value transfer to it halts without running an opcode or recording a frame.
   */
  private Transaction haltingTransfer(final int nonce) {
    return new TransactionTestFixture()
        .sender(sender)
        .nonce(nonce)
        .to(Optional.of(EMPTY_RECIPIENT))
        .gasLimit(21_000)
        .gasPrice(Wei.of(2))
        .value(Wei.of(7))
        .chainId(Optional.of(AMSTERDAM_CHAIN_ID))
        .createTransaction(keys);
  }

  private Transaction amsterdamCall(final int nonce) {
    return new TransactionTestFixture()
        .sender(sender)
        .nonce(nonce)
        .to(Optional.of(RECIPIENT))
        .gasLimit(500_000)
        .gasPrice(Wei.of(2))
        .value(Wei.of(7))
        .chainId(Optional.of(AMSTERDAM_CHAIN_ID))
        .createTransaction(keys);
  }

  private static String hex(final long value) {
    return "0x" + Long.toHexString(value);
  }

  @Test
  void shouldRejectAnythingButTwoParams() {
    final Hash hash = block.getBody().getTransactions().get(0).getHash();
    for (final Object[] params :
        List.of(new Object[] {hash}, new Object[] {hash, List.of("trace"), "latest"})) {
      final JsonRpcResponse response = response(params);
      assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
      assertThat(((JsonRpcErrorResponse) response).getErrorType())
          .isEqualTo(RpcErrorType.INVALID_PARAM_COUNT);
    }
  }

  @Test
  void shouldExecuteOnTopOfPrecedingTransactions() {
    final JsonNode diff = replay(2, List.of("stateDiff")).get("stateDiff");
    assertThat(diff.get(sender.toHexString()).at("/nonce/*/from").asText()).isEqualTo("0x2");
    assertThat(diff.get(sender.toHexString()).at("/nonce/*/to").asText()).isEqualTo("0x3");
    final JsonNode slot =
        diff.get(RECIPIENT.toHexString()).get("storage").get(Bytes32.ZERO.toHexString());
    assertThat(Bytes32.fromHexString(slot.at("/*/from").asText()).toUnsignedBigInteger())
        .isEqualTo(BigInteger.TWO);
    assertThat(Bytes32.fromHexString(slot.at("/*/to").asText()).toUnsignedBigInteger())
        .isEqualTo(BigInteger.valueOf(3));
  }

  @Test
  void shouldReplayAfterSenderLeavesLocalAllowlist() {
    final List<String> types = List.of("trace", "stateDiff");
    final List<JsonNode> expected = IntStream.range(0, 3).mapToObj(i -> replay(i, types)).toList();
    schedule.setPermissionTransactionFilter((transaction, checkLocalPermissions) -> false);
    for (int i = 0; i < 3; i++) {
      assertThat(replay(i, types)).isEqualTo(expected.get(i));
    }
    shouldMatchBlockReplayForEveryTransactionAndSelection(types);
  }

  @Test
  void shouldReturnNullForUnknownTransaction() {
    final JsonRpcResponse response = response(Hash.ZERO, List.of("trace"));
    assertThat(response).isInstanceOf(JsonRpcSuccessResponse.class);
    assertThat(((JsonRpcSuccessResponse) response).getResult()).isNull();
  }

  @Test
  void shouldErrorWhenParentStateIsUnavailable() {
    when(archive.getWorldState(any())).thenReturn(Optional.empty());
    assertError(
        response(block.getBody().getTransactions().get(1).getHash(), List.of("trace")),
        RpcErrorType.PRUNED_HISTORY_UNAVAILABLE);
  }

  @Test
  void shouldErrorWhenBlockBodyIsUnavailable() {
    when(blockchain.getBlockByHash(block.getHash())).thenReturn(Optional.empty());
    assertError(
        response(block.getBody().getTransactions().get(1).getHash(), List.of("trace")),
        RpcErrorType.PRUNED_HISTORY_UNAVAILABLE);
  }

  @Test
  void shouldErrorWhenTrieNodesAreMissing() {
    when(archive.getWorldState(any()))
        .thenAnswer(
            invocation -> {
              final MutableWorldState state = spy(newState());
              doThrow(new MerkleTrieException("missing node")).when(state).updater();
              return Optional.of(state);
            });
    assertError(
        response(block.getBody().getTransactions().get(1).getHash(), List.of("trace")),
        RpcErrorType.PRUNED_HISTORY_UNAVAILABLE);
  }

  @Test
  void shouldReportReplayFailureAsInternalError() {
    final Hash hash = block.getBody().getTransactions().get(1).getHash();
    when(blockchain.getTransactionLocation(hash))
        .thenReturn(Optional.of(new TransactionLocation(block.getHash(), 5)));
    assertError(response(hash, List.of("trace")), RpcErrorType.INTERNAL_ERROR);
  }

  @Test
  void shouldReportInvalidPrecedingTransactionAsInternalError() {
    setBlock(List.of(transaction(0), transaction(5), transaction(1)));
    assertError(
        response(block.getBody().getTransactions().get(2).getHash(), List.of()),
        RpcErrorType.INTERNAL_ERROR);
  }

  @Test
  void shouldReportInvalidTargetTransactionAsInternalError() {
    setBlock(List.of(transaction(0), transaction(5)));
    assertError(
        response(block.getBody().getTransactions().get(1).getHash(), List.of()),
        RpcErrorType.INTERNAL_ERROR);
  }

  @Test
  void shouldRejectInvalidParameters() {
    assertThatThrownBy(() -> response("0x1234", List.of("trace")))
        .isInstanceOfSatisfying(
            InvalidJsonRpcParameters.class,
            e ->
                assertThat(e.getRpcErrorType())
                    .isEqualTo(RpcErrorType.INVALID_TRANSACTION_HASH_PARAMS));
    assertThatThrownBy(() -> response(Hash.ZERO, List.of("bla")))
        .isInstanceOfSatisfying(
            InvalidJsonRpcParameters.class,
            e -> assertThat(e.getRpcErrorType()).isEqualTo(RpcErrorType.INVALID_TRACE_TYPE_PARAMS));
  }

  private void assertError(final JsonRpcResponse response, final RpcErrorType expected) {
    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) response).getErrorType()).isEqualTo(expected);
  }
}
