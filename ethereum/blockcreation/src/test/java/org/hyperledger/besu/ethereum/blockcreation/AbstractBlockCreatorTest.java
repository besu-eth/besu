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
package org.hyperledger.besu.ethereum.blockcreation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.CANCUN;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.OSAKA;
import static org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId.PRAGUE;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead;
import static org.hyperledger.besu.plugin.data.TransactionSelectionResult.SELECTED;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.config.GenesisAccount;
import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPPrivateKey;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.datatypes.HardforkId.MainnetHardforkId;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Log;
import org.hyperledger.besu.datatypes.LogTopic;
import org.hyperledger.besu.datatypes.RequestType;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.blockcreation.BlockCreator.BlockCreationResult;
import org.hyperledger.besu.ethereum.blockcreation.pluginadapter.TransactionSelectionServiceImpl;
import org.hyperledger.besu.ethereum.blockcreation.txselection.TransactionSelectionResults;
import org.hyperledger.besu.ethereum.chain.BadBlockManager;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.BlobTestFixture;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderBuilder;
import org.hyperledger.besu.ethereum.core.Difficulty;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration.MutableInitValues;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProofFrames;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.core.SealableBlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.EthContext;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.ethereum.eth.sync.state.SyncState;
import org.hyperledger.besu.ethereum.eth.transactions.BlobCache;
import org.hyperledger.besu.ethereum.eth.transactions.ImmutableTransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionBroadcaster;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionEventNotifier;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolFactory;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolMetrics;
import org.hyperledger.besu.ethereum.eth.transactions.sorter.AbstractPendingTransactionsSorter;
import org.hyperledger.besu.ethereum.eth.transactions.sorter.GasPricePendingTransactionsSorter;
import org.hyperledger.besu.ethereum.mainnet.BlockExecutionContext;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.HeaderValidationMode;
import org.hyperledger.besu.ethereum.mainnet.ImmutableBalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.ProtocolScheduleBuilder;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpecAdapters;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidatorFactory;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.WithdrawalsProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.AccountChanges;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListFactory;
import org.hyperledger.besu.ethereum.mainnet.requests.DepositRequestProcessor;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestContractAddresses;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessingContext;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestProcessorCoordinator;
import org.hyperledger.besu.ethereum.mainnet.requests.SystemCallRequestProcessor;
import org.hyperledger.besu.ethereum.mainnet.systemcall.BlockProcessingContext;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.BonsaiWorldStateKeyValueStorage;
import org.hyperledger.besu.ethereum.util.TrustedSetupClassLoaderExtension;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.data.TransactionProcessingResult;
import org.hyperledger.besu.plugin.data.TransactionSelectionResult;
import org.hyperledger.besu.plugin.services.TransactionSelectionService;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelector;
import org.hyperledger.besu.plugin.services.txselection.PluginTransactionSelectorFactory;
import org.hyperledger.besu.plugin.services.txselection.SelectorsStateManager;
import org.hyperledger.besu.plugin.services.txselection.TransactionEvaluationContext;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;
import org.hyperledger.besu.util.number.PositiveNumber;

import java.math.BigInteger;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Suppliers;
import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt64;
import org.ethereum.leanpq.SphincsSecretKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith({MockitoExtension.class})
class AbstractBlockCreatorTest extends TrustedSetupClassLoaderExtension {
  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();
  private static final SECPPrivateKey PRIVATE_KEY1 =
      SIGNATURE_ALGORITHM.createPrivateKey(
          Bytes32.fromHexString(
              "8f2a55949038a9610f50fb23b5883af3b4ecb3c3bb792cbcefbd1542c692be63"));
  private static final KeyPair KEYS1 =
      new KeyPair(PRIVATE_KEY1, SIGNATURE_ALGORITHM.createPublicKey(PRIVATE_KEY1));

  @Mock private WithdrawalsProcessor withdrawalsProcessor;
  protected EthScheduler ethScheduler = new DeterministicEthScheduler();

  public static final Address DEFAULT_DEPOSIT_CONTRACT_ADDRESS =
      Address.fromHexString("0x00000000219ab540356cbb839cbe05303d7705fa");

  protected final GenesisConfig genesisConfig =
      GenesisConfig.fromResource("/block-creation-genesis.json");

  protected final List<GenesisAccount> accounts =
      genesisConfig.streamAllocations().filter(ga -> ga.privateKey() != null).toList();

  @Test
  void findDepositRequestsFromReceipts() {
    BlockDataGenerator blockDataGenerator = new BlockDataGenerator();
    TransactionReceipt receiptWithoutDeposit1 = blockDataGenerator.receipt();
    TransactionReceipt receiptWithoutDeposit2 = blockDataGenerator.receipt();
    final Log depositLog =
        new Log(
            DEFAULT_DEPOSIT_CONTRACT_ADDRESS,
            Bytes.fromHexString(
                "0x00000000000000000000000000000000000000000000000000000000000000a000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000140000000000000000000000000000000000000000000000000000000000000018000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000030b10a4a15bf67b328c9b101d09e5c6ee6672978fdad9ef0d9e2ceffaee99223555d8601f0cb3bcc4ce1af9864779a416e0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000200017a7fcf06faf493d30bbe2632ea7c2383cd86825e12797165de7aa35589483000000000000000000000000000000000000000000000000000000000000000800405973070000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000060a889db8300194050a2636c92a95bc7160515867614b7971a9500cdb62f9c0890217d2901c3241f86fac029428fc106930606154bd9e406d7588934a5f15b837180b17194d6e44bd6de23e43b163dfe12e369dcc75a3852cd997963f158217eb500000000000000000000000000000000000000000000000000000000000000083f3d080000000000000000000000000000000000000000000000000000000000"),
            List.of(
                LogTopic.fromHexString(
                    "0x649bbc62d0e31342afea4e5cd82d4049e7e1ee912fc0889aa790803be39038c5")));
    final TransactionReceipt receiptWithDeposit = blockDataGenerator.receipt(List.of(depositLog));
    List<TransactionReceipt> receipts =
        List.of(receiptWithoutDeposit1, receiptWithDeposit, receiptWithoutDeposit2);

    Request expectedDepositRequest =
        new Request(
            RequestType.DEPOSIT,
            Bytes.fromHexString(
                "0xb10a4a15bf67b328c9b101d09e5c6ee6672978fdad9ef0d9e2ceffaee99223555d8601f0cb3bcc4ce1af9864779a416e0017a7fcf06faf493d30bbe2632ea7c2383cd86825e12797165de7aa355894830040597307000000a889db8300194050a2636c92a95bc7160515867614b7971a9500cdb62f9c0890217d2901c3241f86fac029428fc106930606154bd9e406d7588934a5f15b837180b17194d6e44bd6de23e43b163dfe12e369dcc75a3852cd997963f158217eb53f3d080000000000"));

    var depositRequestsFromReceipts =
        new DepositRequestProcessor(DEFAULT_DEPOSIT_CONTRACT_ADDRESS)
            .process(
                new RequestProcessingContext(
                    new BlockProcessingContext(
                        null, null, null, null, null, Optional.empty(), null, null),
                    receipts),
                Optional.empty());
    assertThat(depositRequestsFromReceipts).isEqualTo(expectedDepositRequest);
  }

  @Test
  void withProcessorAndEmptyWithdrawals_NoWithdrawalsAreProcessed() {
    final CreateOn miningOn = blockCreatorWithWithdrawalsProcessor();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1L,
            false,
            miningOn.parentHeader);
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
    assertThat(blockCreationResult.getBlock().getHeader().getWithdrawalsRoot()).isEmpty();
    assertThat(blockCreationResult.getBlock().getBody().getWithdrawals()).isEmpty();
  }

  @Test
  void withNoProcessorAndEmptyWithdrawals_NoWithdrawalsAreNotProcessed() {
    final CreateOn miningOn = blockCreatorWithoutWithdrawalsProcessor();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1L,
            false,
            miningOn.parentHeader);
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
    assertThat(blockCreationResult.getBlock().getHeader().getWithdrawalsRoot()).isEmpty();
    assertThat(blockCreationResult.getBlock().getBody().getWithdrawals()).isEmpty();
  }

  @Test
  void withProcessorAndWithdrawals_WithdrawalsAreProcessed() {
    final CreateOn miningOn = blockCreatorWithWithdrawalsProcessor();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final List<Withdrawal> withdrawals =
        List.of(new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE));
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.empty(),
            Optional.empty(),
            Optional.of(withdrawals),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1L,
            false,
            miningOn.parentHeader);

    final Hash withdrawalsRoot = BodyValidation.withdrawalsRoot(withdrawals);
    verify(withdrawalsProcessor).processWithdrawals(eq(withdrawals), any(), any(), any());
    assertThat(blockCreationResult.getBlock().getHeader().getWithdrawalsRoot())
        .hasValue(withdrawalsRoot);
    assertThat(blockCreationResult.getBlock().getBody().getWithdrawals()).hasValue(withdrawals);
  }

  @Test
  void withNoProcessorAndWithdrawals_WithdrawalsAreNotProcessed() {
    final CreateOn miningOn = blockCreatorWithoutWithdrawalsProcessor();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final List<Withdrawal> withdrawals =
        List.of(new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE));
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.empty(),
            Optional.empty(),
            Optional.of(withdrawals),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1L,
            false,
            miningOn.parentHeader);
    verify(withdrawalsProcessor, never()).processWithdrawals(any(), any(), any(), any());
    assertThat(blockCreationResult.getBlock().getHeader().getWithdrawalsRoot()).isEmpty();
    assertThat(blockCreationResult.getBlock().getBody().getWithdrawals()).isEmpty();
  }

  @Test
  public void computesGasUsageFromIncludedTransactions() {
    final CreateOn miningOn = blockCreatorWithBlobGasSupport();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    BlobTestFixture blobTestFixture = new BlobTestFixture();
    BlobsWithCommitments bwc = blobTestFixture.createBlobsWithCommitments(6);
    TransactionTestFixture ttf = new TransactionTestFixture();
    Transaction fullOfBlobs =
        ttf.to(Optional.of(Address.ZERO))
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.valueOf(42)))
            .gasLimit(21000)
            .maxFeePerGas(Optional.of(Wei.of(15)))
            .maxFeePerBlobGas(Optional.of(Wei.of(128)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(1)))
            .versionedHashes(Optional.of(bwc.getVersionedHashes()))
            .blobsWithCommitments(Optional.of(bwc))
            .createTransaction(KEYS1);

    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.of(List.of(fullOfBlobs)),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1L,
            false,
            miningOn.parentHeader);
    long blobGasUsage = blockCreationResult.getBlock().getHeader().getGasUsed();
    assertThat(blobGasUsage).isNotZero();
    BlobGas excessBlobGas = blockCreationResult.getBlock().getHeader().getExcessBlobGas().get();
    assertThat(excessBlobGas).isNotNull();
  }

  @Test
  public void blobGasUsedCountsTheBlobsOfFrameTransactions() {
    // The genesis deploys no request contracts, so the block skips EIP-7685 request processing.
    final CreateOn miningOn =
        createBlockCreator(
            GenesisConfig.fromResource("/block-creation-bogota-genesis.json"),
            ProtocolSpecAdapters.create(
                0, specBuilder -> specBuilder.requestProcessorCoordinator(null)));
    final Transaction frameTransaction =
        signedFrameTransaction(
            KEYS1,
            List.of(selfVerifyFrame(100_000L)),
            new BlobTestFixture().createBlobsWithCommitments(2).getVersionedHashes());

    final BlockCreationResult blockCreationResult =
        miningOn.blockCreator.createBlock(
            Optional.of(List.of(frameTransaction)), Optional.empty(), 1L, miningOn.parentHeader);

    assertThat(blockCreationResult.getBlock().getBody().getTransactions())
        .containsExactly(frameTransaction);
    // EIP-4844: each blob uses 2^17 blob gas
    assertThat(blockCreationResult.getBlock().getHeader().getBlobGasUsed()).contains(2 * 131_072L);
  }

  @Test
  public void selectsPooledDirectlyEvaluableFrameTransaction() throws Exception {
    final CreateOn miningOn =
        createBlockCreator(
            GenesisConfig.fromResource("/block-creation-bogota-genesis.json"),
            ProtocolSpecAdapters.create(
                0, specBuilder -> specBuilder.requestProcessorCoordinator(null)),
            AbstractBlockCreatorTest::layeredTransactionPool);
    final Transaction frameTransaction =
        signedFrameTransaction(
            KEYS1,
            List.of(
                selfVerifyFrame(5_000L),
                new Frame(
                    Frame.MODE_SENDER,
                    0,
                    Optional.of(
                        Address.fromHexString("0x2000000000000000000000000000000000000002")),
                    50_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.EMPTY)),
            List.of());
    assertThat(miningOn.transactionPool.addTransactionViaApi(frameTransaction))
        .isEqualTo(ValidationResult.valid());

    final BlockCreationResult blockCreationResult =
        miningOn.blockCreator.createBlock(
            Optional.empty(), Optional.empty(), 1L, miningOn.parentHeader);

    assertThat(blockCreationResult.getBlock().getBody().getTransactions())
        .containsExactly(frameTransaction);
    assertThat(blockCreationResult.getTransactionSelectionResults().getSelectedTransactions())
        .containsExactly(frameTransaction);
    assertRootsAreTheOnesAValidatorComputes(miningOn, blockCreationResult.getBlock());
  }

  static Stream<Arguments> proofsNotMatchingTheProofFrame() {
    return Stream.of(
        proofsOf("a proof one byte short", signature -> List.of(signature.slice(1))),
        proofsOf(
            "a proof one byte long",
            signature -> List.of(Bytes.concatenate(signature, Bytes.of(0)))),
        proofsOf("no proof", signature -> List.of()),
        proofsOf("an extra proof", signature -> List.of(signature, Bytes.EMPTY)));
  }

  private static Arguments proofsOf(
      final String name, final Function<Bytes, List<Bytes>> proofsOfSignature) {
    return Arguments.of(name, proofsOfSignature);
  }

  /**
   * EIP-8141 static validity: a transaction has one proof per proof frame, of the length the frame
   * declares. The transaction validator rejects a transaction with other proofs, in the pool and in
   * a block.
   */
  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("proofsNotMatchingTheProofFrame")
  public void rejectsFrameTransactionWhoseProofsDoNotMatchItsProofFrames(
      final String name, final Function<Bytes, List<Bytes>> proofsOfSignature) {
    final CreateOn miningOn =
        createBlockCreator(
            GenesisConfig.fromResource("/block-creation-bogota-genesis.json"),
            ProtocolSpecAdapters.create(
                0, specBuilder -> specBuilder.requestProcessorCoordinator(null)),
            AbstractBlockCreatorTest::layeredTransactionPool);
    final Transaction signed =
        signedFrameTransaction(KEYS1, List.of(selfVerifyFrame(5_000L)), List.of());
    final Transaction frameTransaction =
        Transaction.builder()
            .copiedFrom(signed)
            .proofs(proofsOfSignature.apply(signed.getProofs().orElseThrow().getFirst()))
            .build();

    assertThat(miningOn.transactionPool.addTransactionViaApi(frameTransaction).getInvalidReason())
        .isEqualTo(TransactionInvalidReason.INVALID_FRAMES);
    final TransactionSelectionResults selectionResults =
        miningOn
            .blockCreator
            .createBlock(
                Optional.of(List.of(frameTransaction)), Optional.empty(), 1L, miningOn.parentHeader)
            .getTransactionSelectionResults();
    assertThat(selectionResults.getSelectedTransactions()).isEmpty();
    assertThat(selectionResults.getNotSelectedTransactions())
        .containsOnly(
            entry(
                frameTransaction,
                TransactionSelectionResult.invalid(
                    TransactionInvalidReason.INVALID_FRAMES.name())));
  }

  /**
   * A leanSPHINCS account, whose code approves a leanSPHINCS proof by its key over the signature
   * hash: the pool simulates its validation prefix, and the block executes the transaction.
   */
  @Test
  public void selectsPooledFrameTransactionOfALeanSphincsAccount() {
    try (SphincsSecretKey key = ProofFrames.leanSphincsKey()) {
      final Bytes publicKey = Bytes.wrap(key.publicKey());
      final CreateOn miningOn =
          createBlockCreator(
              bogotaGenesisWith(LEANSPHINCS_ACCOUNT, ProofFrames.leanSphincsAccountCode(publicKey)),
              ProtocolSpecAdapters.create(
                  0, specBuilder -> specBuilder.requestProcessorCoordinator(null)),
              AbstractBlockCreatorTest::layeredTransactionPool);
      final List<Frame> frames =
          List.of(
              ProofFrames.leanSphincs(publicKey),
              selfVerifyFrame(5_000L),
              new Frame(
                  Frame.MODE_SENDER,
                  0,
                  Optional.of(Address.fromHexString("0x2000000000000000000000000000000000000002")),
                  50_000L,
                  0L,
                  Wei.ONE,
                  Bytes.EMPTY));
      final Transaction unsigned =
          Transaction.builder()
              .type(TransactionType.FRAME)
              .chainId(BigInteger.valueOf(42))
              .nonce(0)
              .sender(LEANSPHINCS_ACCOUNT)
              .frames(frames)
              .proofs(ProofFrames.placeholderProofs(frames))
              .maxPriorityFeePerGas(Wei.ONE)
              .maxFee(Wei.fromEth(1))
              .build();
      final Transaction frameTransaction = ProofFrames.signLeanSphincs(unsigned, 0, key);

      assertThat(miningOn.transactionPool.addTransactionViaApi(frameTransaction))
          .isEqualTo(ValidationResult.valid());
      final BlockCreationResult blockCreationResult =
          miningOn.blockCreator.createBlock(
              Optional.empty(), Optional.empty(), 1L, miningOn.parentHeader);

      assertThat(blockCreationResult.getBlock().getBody().getTransactions())
          .containsExactly(frameTransaction);
    }
  }

  /**
   * EIP-8483: the system calls to the sys-asm registration contracts dequeue the registration
   * queued in each one's genesis storage as a validator (0x05) and a builder (0x06) request.
   */
  @Test
  public void collectsTheQueuedPqRegistrationsAsRequests() {
    // Only the two EIP-8483 predeploys are deployed, so the other request contracts are left out.
    final RequestProcessorCoordinator pqRegistrations =
        new RequestProcessorCoordinator.Builder()
            .addProcessor(
                RequestType.PQ_VALIDATOR_REGISTRATION,
                new SystemCallRequestProcessor(
                    "VALIDATOR_PQ_REGISTRATION_REQUEST_PREDEPLOY_ADDRESS",
                    RequestContractAddresses
                        .DEFAULT_PQ_VALIDATOR_REGISTRATION_REQUEST_CONTRACT_ADDRESS,
                    RequestType.PQ_VALIDATOR_REGISTRATION))
            .addProcessor(
                RequestType.PQ_BUILDER_REGISTRATION,
                new SystemCallRequestProcessor(
                    "BUILDER_PQ_REGISTRATION_REQUEST_PREDEPLOY_ADDRESS",
                    RequestContractAddresses
                        .DEFAULT_PQ_BUILDER_REGISTRATION_REQUEST_CONTRACT_ADDRESS,
                    RequestType.PQ_BUILDER_REGISTRATION))
            .build();
    final CreateOn miningOn =
        createBlockCreator(
            GenesisConfig.fromResource("/block-creation-bogota-pq-registrations-genesis.json"),
            ProtocolSpecAdapters.create(
                0, specBuilder -> specBuilder.requestProcessorCoordinator(pqRegistrations)));

    final BlockCreationResult blockCreationResult =
        miningOn.blockCreator.createBlock(
            Optional.of(List.of()), Optional.empty(), 1L, miningOn.parentHeader);

    // source_address ++ validator_pubkey ++ pq_data, and source_address ++ builder_pubkey ++
    // pq_data, as queued in the genesis storage
    assertThat(blockCreationResult.getRequests())
        .contains(
            List.of(
                new Request(
                    RequestType.PQ_VALIDATOR_REGISTRATION,
                    Bytes.fromHexString(
                        "0x8483000000000000000000000000000000000a11"
                            + "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"
                            + "2122232425262728292a2b2c2d2e2f30"
                            + "3132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f50"
                            + "5152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f70"
                            + "7172737475767778")),
                new Request(
                    RequestType.PQ_BUILDER_REGISTRATION,
                    Bytes.fromHexString(
                        "0x8483000000000000000000000000000000000b11"
                            + "8182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0"
                            + "a1a2a3a4a5a6a7a8a9aaabacadaeafb0"
                            + "b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0"
                            + "d1d2d3d4"))));
  }

  private static final Address LEANSPHINCS_ACCOUNT =
      Address.fromHexString("0x8141000000000000000000000000000000000014");

  /** The Bogota genesis with a funded account holding the given code. */
  private static GenesisConfig bogotaGenesisWith(final Address account, final Bytes code) {
    final ObjectNode genesis =
        JsonUtil.objectNodeFromURL(
            AbstractBlockCreatorTest.class.getResource("/block-creation-bogota-genesis.json"),
            false);
    final ObjectNode allocation = ((ObjectNode) genesis.get("alloc")).putObject(account.toString());
    allocation.put("balance", "0xad78ebc5ac6200000");
    allocation.put("code", code.toHexString());
    return GenesisConfig.fromConfig(genesis);
  }

  private static Frame selfVerifyFrame(final long executionGasLimit) {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        executionGasLimit,
        0L,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  /**
   * Builds a frame transaction whose first frame proves the secp256k1 signature of {@code keys}.
   */
  private static Transaction signedFrameTransaction(
      final KeyPair keys, final List<Frame> frames, final List<VersionedHash> versionedHashes) {
    final Address sender = Address.extract(keys.getPublicKey());
    final List<Frame> withProof = new ArrayList<>();
    withProof.add(ProofFrames.secp256k1(sender));
    withProof.addAll(frames);
    final Transaction unsigned =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.valueOf(42))
            .nonce(0)
            .sender(sender)
            .frames(withProof)
            .proofs(ProofFrames.placeholderProofs(withProof))
            .maxPriorityFeePerGas(Wei.ONE)
            .maxFee(Wei.fromEth(1))
            .versionedHashes(versionedHashes)
            .build();
    return ProofFrames.sign(unsigned, 0, keys);
  }

  /**
   * Asserts that the roots of a created block are the ones a validator recomputes with {@link
   * BodyValidation}: over the block's transactions as it decodes them from the block body, and over
   * the receipts of processing the block on its parent's state.
   */
  private static void assertRootsAreTheOnesAValidatorComputes(
      final CreateOn miningOn, final Block block) throws Exception {
    final ProtocolContext protocolContext = miningOn.blockCreator.protocolContext;
    final BlockProcessingResult processingResult;
    try (MutableWorldState worldState =
        protocolContext
            .getWorldStateArchive()
            .getWorldState(withBlockHeaderAndNoUpdateNodeHead(miningOn.parentHeader))
            .orElseThrow()) {
      processingResult =
          miningOn
              .blockCreator
              .protocolSchedule
              .getByBlockHeader(block.getHeader())
              .getBlockProcessor()
              .processBlock(
                  BlockExecutionContext.builder()
                      .protocolContext(protocolContext)
                      .worldState(worldState)
                      .block(block)
                      .blockAccessList(Optional.empty())
                      .build());
    }
    assertThat(processingResult.isSuccessful()).isTrue();
    final List<Transaction> decodedTransactions =
        block.getBody().getTransactions().stream()
            .map(
                transaction ->
                    TransactionDecoder.decodeOpaqueBytes(
                        TransactionEncoder.encodeOpaqueBytes(
                            transaction, EncodingContext.BLOCK_BODY),
                        EncodingContext.BLOCK_BODY))
            .toList();
    assertThat(block.getHeader().getTransactionsRoot())
        .isEqualTo(BodyValidation.transactionsRoot(decodedTransactions));
    assertThat(block.getHeader().getReceiptsRoot())
        .isEqualTo(BodyValidation.receiptsRoot(processingResult.getReceipts()));
  }

  private CreateOn blockCreatorWithBlobGasSupport() {
    return blockCreatorWithBlobGasSupport(false);
  }

  private CreateOn blockCreatorWithBlobGasSupport(final boolean saveTrieLog) {
    final var alwaysValidTransactionValidatorFactory = mock(TransactionValidatorFactory.class);
    when(alwaysValidTransactionValidatorFactory.get())
        .thenReturn(new AlwaysValidTransactionValidator());
    final ProtocolSpecAdapters protocolSpecAdapters =
        ProtocolSpecAdapters.create(
            0,
            specBuilder -> {
              specBuilder.isReplayProtectionSupported(true);
              specBuilder.withdrawalsProcessor(withdrawalsProcessor);
              specBuilder.transactionValidatorFactoryBuilder(
                  (evm, gasLimitCalculator, feeMarket) -> alwaysValidTransactionValidatorFactory);
              return specBuilder;
            });
    return createBlockCreator(protocolSpecAdapters, saveTrieLog);
  }

  private CreateOn blockCreatorWithBalSupport() {
    final var alwaysValidTransactionValidatorFactory = mock(TransactionValidatorFactory.class);
    when(alwaysValidTransactionValidatorFactory.get())
        .thenReturn(new AlwaysValidTransactionValidator());
    final ProtocolSpecAdapters protocolSpecAdapters =
        ProtocolSpecAdapters.create(
            0,
            specBuilder -> {
              specBuilder.isReplayProtectionSupported(true);
              specBuilder.withdrawalsProcessor(withdrawalsProcessor);
              specBuilder.blockAccessListFactory(new BlockAccessListFactory());
              specBuilder.transactionValidatorFactoryBuilder(
                  (evm, gasLimitCalculator, feeMarket) -> alwaysValidTransactionValidatorFactory);
              return specBuilder;
            });
    return createBlockCreator(protocolSpecAdapters);
  }

  @Test
  public void blockAccessListIncludesAccountChanges() {
    final CreateOn miningOn = blockCreatorWithBalSupport();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final GenesisAccount sender = accounts.get(1);
    final GenesisAccount recipient = accounts.get(2);
    final Address coinbase = Address.fromHexString(genesisConfig.getCoinbase().get());
    final KeyPair keyPair =
        SIGNATURE_ALGORITHM.createKeyPair(SECPPrivateKey.create(sender.privateKey(), "ECDSA"));
    final BigInteger delta = Wei.fromEth(1).toBigInteger();
    final Transaction txn =
        new TransactionTestFixture()
            .sender(sender.address())
            .to(Optional.of(recipient.address()))
            .value(Wei.of(delta))
            .gasLimit(21_000L)
            .nonce(sender.nonce())
            .createTransaction(keyPair);
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.of(List.of(txn)),
            Optional.empty(),
            System.currentTimeMillis(),
            miningOn.parentHeader);
    final Optional<BlockAccessList> maybeBlockAccessList = blockCreationResult.getBlockAccessList();
    assertThat(maybeBlockAccessList).isNotEmpty();
    final BlockAccessList blockAccessList = maybeBlockAccessList.get();
    // The EIP-2935 history contract is not deployed in this genesis, but the pre-execution system
    // call still reads it, so it appears in the access list with no changes of its own.
    final List<AccountChanges> accountChanges =
        blockAccessList.accountChanges().stream()
            .filter(change -> !change.balanceChanges().isEmpty())
            .toList();
    assertThat(accountChanges.size()).isEqualTo(3);
    for (final AccountChanges accountChange : accountChanges) {
      assertThat(accountChange.address()).isIn(sender.address(), recipient.address(), coinbase);
      assertThat(accountChange.balanceChanges().size()).isEqualTo(1);
      assertThat(accountChange.balanceChanges().get(0).postBalance()).isNotEqualTo(Bytes.of(0));
      assertThat(accountChange.balanceChanges().get(0).txIndex()).isGreaterThanOrEqualTo(0);
    }
  }

  @Test
  public void blockAccessListShouldNotIncludesAccountWithoutBalSupport() {
    final CreateOn miningOn = blockCreatorWithBlobGasSupport();
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;
    final GenesisAccount sender = accounts.get(1);
    final GenesisAccount recipient = accounts.get(2);
    final KeyPair keyPair =
        SIGNATURE_ALGORITHM.createKeyPair(SECPPrivateKey.create(sender.privateKey(), "ECDSA"));
    final BigInteger delta = Wei.fromEth(1).toBigInteger();
    final Transaction txn =
        new TransactionTestFixture()
            .sender(sender.address())
            .to(Optional.of(recipient.address()))
            .value(Wei.of(delta))
            .gasLimit(21_000L)
            .nonce(sender.nonce())
            .createTransaction(keyPair);
    final BlockCreationResult blockCreationResult =
        blockCreator.createBlock(
            Optional.of(List.of(txn)),
            Optional.empty(),
            System.currentTimeMillis(),
            miningOn.parentHeader);
    final Optional<BlockAccessList> maybeBlockAccessList = blockCreationResult.getBlockAccessList();
    assertThat(maybeBlockAccessList).isEmpty();
  }

  @Test
  void savedTrieLogMovesHeadWorldStateToCreatedBlock() {
    final CreateOn miningOn = blockCreatorWithBlobGasSupport(true);
    final ProtocolContext protocolContext = miningOn.blockCreator.protocolContext;
    final PathBasedWorldStateProvider worldStateArchive =
        (PathBasedWorldStateProvider) protocolContext.getWorldStateArchive();
    final Hash headStateRoot = worldStateArchive.getWorldState().rootHash();

    final BlockCreationResult blockCreationResult =
        miningOn.blockCreator.createBlock(
            Optional.of(List.of(transferTransaction())),
            Optional.empty(),
            System.currentTimeMillis(),
            miningOn.parentHeader);
    final Block block = blockCreationResult.getBlock();

    assertThat(block.getBody().getTransactions()).hasSize(1);
    assertThat(block.getHeader().getStateRoot()).isNotEqualTo(headStateRoot);
    assertThat(worldStateArchive.getTrieLogManager().getTrieLogLayer(block.getHash())).isPresent();
    assertThat(worldStateArchive.getWorldState().rootHash()).isEqualTo(headStateRoot);

    protocolContext
        .getBlockchain()
        .appendBlock(block, blockCreationResult.getTransactionSelectionResults().getReceipts());
    assertThat(
            worldStateArchive
                .getWorldState(withBlockHeaderAndUpdateNodeHead(block.getHeader()))
                .map(MutableWorldState::rootHash))
        .contains(block.getHeader().getStateRoot());
  }

  @Test
  void trieLogFromBlockCreationEqualsTrieLogFromBlockProcessing() throws Exception {
    final CreateOn miningOn = blockCreatorWithBlobGasSupport(true);
    final ProtocolContext protocolContext = miningOn.blockCreator.protocolContext;
    final PathBasedWorldStateProvider worldStateArchive =
        (PathBasedWorldStateProvider) protocolContext.getWorldStateArchive();
    final BonsaiWorldStateKeyValueStorage storage =
        worldStateArchive.getWorldStateKeyValueStorage();
    final GenesisAccount sender = accounts.get(1);
    final KeyPair keyPair =
        SIGNATURE_ALGORITHM.createKeyPair(SECPPrivateKey.create(sender.privateKey(), "ECDSA"));
    // PUSH1 1 PUSH1 0 SSTORE: the new contract stores 1 in slot 0
    final Transaction storageWrite =
        new TransactionTestFixture()
            .sender(sender.address())
            .to(Optional.empty())
            .payload(Bytes.fromHexString("0x6001600055"))
            .gasLimit(100_000L)
            .nonce(sender.nonce() + 1)
            .createTransaction(keyPair);

    final Block block =
        miningOn
            .blockCreator
            .createBlock(
                Optional.of(List.of(transferTransaction(), storageWrite)),
                Optional.empty(),
                System.currentTimeMillis(),
                miningOn.parentHeader)
            .getBlock();
    assertThat(block.getBody().getTransactions()).hasSize(2);
    final byte[] savedAtCreation = storage.getTrieLog(block.getHash()).orElseThrow();

    // remove it, then process the block like a validator, which saves the trie log again
    final BonsaiWorldStateKeyValueStorage.Updater updater = storage.updater();
    updater.getTrieLogStorageTransaction().remove(block.getHash().getBytes().toArrayUnsafe());
    updater.commitTrieLogOnly();
    assertThat(storage.getTrieLog(block.getHash())).isEmpty();
    try (MutableWorldState worldState =
        worldStateArchive
            .getWorldState(withBlockHeaderAndNoUpdateNodeHead(miningOn.parentHeader))
            .orElseThrow()) {
      assertThat(
              miningOn
                  .blockCreator
                  .protocolSchedule
                  .getByBlockHeader(block.getHeader())
                  .getBlockProcessor()
                  .processBlock(
                      BlockExecutionContext.builder()
                          .protocolContext(protocolContext)
                          .worldState(worldState)
                          .block(block)
                          .blockAccessList(Optional.empty())
                          .build())
                  .isSuccessful())
          .isTrue();
    }

    assertThat(storage.getTrieLog(block.getHash())).hasValue(savedAtCreation);
  }

  @Test
  void doesNotSaveTrieLogOfCreatedBlockByDefault() {
    final CreateOn miningOn = blockCreatorWithBlobGasSupport();
    final PathBasedWorldStateProvider worldStateArchive =
        (PathBasedWorldStateProvider) miningOn.blockCreator.protocolContext.getWorldStateArchive();

    final Block block =
        miningOn
            .blockCreator
            .createBlock(
                Optional.of(List.of(transferTransaction())),
                Optional.empty(),
                System.currentTimeMillis(),
                miningOn.parentHeader)
            .getBlock();

    assertThat(block.getBody().getTransactions()).hasSize(1);
    assertThat(worldStateArchive.getTrieLogManager().getTrieLogLayer(block.getHash())).isEmpty();
  }

  @Test
  void doesNotSaveTrieLogOfCreatedBlockWithoutTransactions() {
    final CreateOn miningOn =
        createBlockCreator(ProtocolSpecAdapters.create(0, specBuilder -> specBuilder), true);
    final PathBasedWorldStateProvider worldStateArchive =
        (PathBasedWorldStateProvider) miningOn.blockCreator.protocolContext.getWorldStateArchive();

    final Block block =
        miningOn
            .blockCreator
            .createBlock(
                Optional.of(List.of()),
                Optional.empty(),
                System.currentTimeMillis(),
                miningOn.parentHeader)
            .getBlock();

    assertThat(block.getBody().getTransactions()).isEmpty();
    assertThat(worldStateArchive.getTrieLogManager().getTrieLogLayer(block.getHash())).isEmpty();
  }

  static Stream<Arguments> forksWithFixedOrZeroBaseFee() {
    return Stream.of(CANCUN, PRAGUE, OSAKA)
        .flatMap(fork -> Stream.of("fixedBaseFee", "zeroBaseFee").map(o -> Arguments.of(fork, o)));
  }

  // zeroBaseFee is the control. The empty withdrawals list makes the blob gas fields, and from
  // Prague requestsHash, part of the encoded header.
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("forksWithFixedOrZeroBaseFee")
  void createsValidBlockWithFixedOrZeroBaseFee(
      final MainnetHardforkId fork, final String baseFeeOption) {
    final GenesisConfig genesis =
        switch (fork) {
          case CANCUN ->
              GenesisConfig.fromResource("/block-creation-genesis.json")
                  .withOverrides(Map.of(baseFeeOption, "true"));
          case PRAGUE ->
              GenesisConfig.fromResource("/block-creation-prague-genesis.json")
                  .withOverrides(Map.of(baseFeeOption, "true"));
          default ->
              GenesisConfig.fromResource("/block-creation-prague-genesis.json")
                  .withOverrides(Map.of(baseFeeOption, "true", "osakaTime", "0"));
        };
    final CreateOn miningOn =
        createBlockCreator(
            genesis, ProtocolSpecAdapters.create(0, specBuilder -> specBuilder), false);
    final AbstractBlockCreator blockCreator = miningOn.blockCreator;

    final BlockHeader header =
        blockCreator
            .createBlock(
                Optional.of(List.of()),
                Optional.empty(),
                Optional.of(List.of()),
                1L,
                miningOn.parentHeader)
            .getBlock()
            .getHeader();
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    header.writeTo(rlp);
    final BlockHeader decoded =
        BlockHeader.readFrom(RLP.input(rlp.encoded()), new MainnetBlockHeaderFunctions());

    final ProtocolSpec protocolSpec = blockCreator.protocolSchedule.getByBlockHeader(decoded);
    assertThat(protocolSpec.getHardforkId()).isEqualTo(fork);
    assertThat(
            protocolSpec
                .getBlockHeaderValidator()
                .validateHeader(
                    decoded,
                    miningOn.parentHeader,
                    blockCreator.protocolContext,
                    HeaderValidationMode.DETACHED_ONLY))
        .isTrue();
    assertThat(decoded.getBlobGasUsed()).isPresent();
    assertThat(decoded.getExcessBlobGas()).isPresent();
    if (fork == CANCUN) {
      assertThat(decoded.getRequestsHash()).isEmpty();
    } else {
      assertThat(decoded.getRequestsHash()).isPresent().isEqualTo(header.getRequestsHash());
    }
    // The blob base fee stays 0, as it was for fixedBaseFee chains before blob gas fields
    assertThat(protocolSpec.getFeeMarket().blobGasPricePerGas(decoded.getExcessBlobGas().get()))
        .isEqualTo(Wei.ZERO);
  }

  private Transaction transferTransaction() {
    final GenesisAccount sender = accounts.get(1);
    final KeyPair keyPair =
        SIGNATURE_ALGORITHM.createKeyPair(SECPPrivateKey.create(sender.privateKey(), "ECDSA"));
    return new TransactionTestFixture()
        .sender(sender.address())
        .to(Optional.of(accounts.get(2).address()))
        .value(Wei.fromEth(1))
        .gasLimit(21_000L)
        .nonce(sender.nonce())
        .createTransaction(keyPair);
  }

  @Test
  public void worldStateIsClosedOnlyOnceTimedOutSelectionStops() throws Exception {
    final CountDownLatch txEvaluationStarted = new CountDownLatch(1);
    final CountDownLatch releaseTxEvaluation = new CountDownLatch(1);
    final TransactionSelectionService transactionSelectionService =
        new TransactionSelectionServiceImpl();
    transactionSelectionService.registerPluginTransactionSelectorFactory(
        new PluginTransactionSelectorFactory() {
          @Override
          public PluginTransactionSelector create(
              final org.hyperledger.besu.plugin.data.ProcessableBlockHeader pendingBlockHeader,
              final SelectorsStateManager selectorsStateManager) {
            return new PluginTransactionSelector() {
              @Override
              public TransactionSelectionResult evaluateTransactionPreProcessing(
                  final TransactionEvaluationContext evaluationContext) {
                txEvaluationStarted.countDown();
                // keeps running past the selection timeout and ignores the interrupt
                Uninterruptibles.awaitUninterruptibly(releaseTxEvaluation);
                return SELECTED;
              }

              @Override
              public TransactionSelectionResult evaluateTransactionPostProcessing(
                  final TransactionEvaluationContext evaluationContext,
                  final TransactionProcessingResult processingResult) {
                return SELECTED;
              }
            };
          }
        });
    final MiningConfiguration miningConfiguration =
        ImmutableMiningConfiguration.builder()
            .mutableInitValues(
                MutableInitValues.builder()
                    .minTransactionGasPrice(Wei.ONE)
                    .coinbase(Address.ZERO)
                    .build())
            .transactionSelectionService(transactionSelectionService)
            .posBlockTxsSelectionMaxTime(PositiveNumber.fromInt(100))
            .build();

    final AtomicReference<MutableWorldState> blockWorldState = new AtomicReference<>();
    final EthScheduler asyncEthScheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    try {
      final CreateOn miningOn =
          createBlockCreator(
              genesisConfig,
              ProtocolSpecAdapters.create(0, specBuilder -> specBuilder),
              miningConfiguration,
              asyncEthScheduler,
              protocolContext -> spyBlockWorldState(protocolContext, blockWorldState),
              false);

      final GenesisAccount sender = accounts.get(1);
      final Transaction tx =
          new TransactionTestFixture()
              .sender(sender.address())
              .to(Optional.of(accounts.get(2).address()))
              .gasLimit(21_000L)
              .gasPrice(Wei.of(100))
              .chainId(Optional.of(BigInteger.valueOf(42)))
              .nonce(sender.nonce())
              .createTransaction(
                  SIGNATURE_ALGORITHM.createKeyPair(
                      SECPPrivateKey.create(sender.privateKey(), "ECDSA")));
      assertThat(miningOn.transactionPool.addTransactionViaApi(tx).isValid()).isTrue();

      final BlockCreationResult result =
          miningOn.blockCreator.createBlock(
              Optional.empty(), Optional.empty(), 1L, miningOn.parentHeader);

      assertThat(txEvaluationStarted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(result.getBlock().getBody().getTransactions()).isEmpty();
      verify(blockWorldState.get(), never()).close();

      releaseTxEvaluation.countDown();
      verify(blockWorldState.get(), timeout(5_000)).close();
    } finally {
      releaseTxEvaluation.countDown();
      asyncEthScheduler.stop();
      asyncEthScheduler.awaitStop();
    }
  }

  @SuppressWarnings("unchecked")
  private static ProtocolContext spyBlockWorldState(
      final ProtocolContext protocolContext,
      final AtomicReference<MutableWorldState> blockWorldState) {
    final ProtocolContext spiedContext = spy(protocolContext);
    final WorldStateArchive spiedArchive = spy(protocolContext.getWorldStateArchive());
    doReturn(spiedArchive).when(spiedContext).getWorldStateArchive();
    doAnswer(
            invocation ->
                ((Optional<MutableWorldState>) invocation.callRealMethod())
                    .map(
                        worldState -> {
                          blockWorldState.set(spy(worldState));
                          return blockWorldState.get();
                        }))
        .when(spiedArchive)
        .getWorldState(any(WorldStateQueryParams.class));
    return spiedContext;
  }

  private CreateOn blockCreatorWithWithdrawalsProcessor() {
    final ProtocolSpecAdapters protocolSpecAdapters =
        ProtocolSpecAdapters.create(
            0, specBuilder -> specBuilder.withdrawalsProcessor(withdrawalsProcessor));
    return createBlockCreator(protocolSpecAdapters);
  }

  private CreateOn blockCreatorWithoutWithdrawalsProcessor() {
    final ProtocolSpecAdapters protocolSpecAdapters =
        ProtocolSpecAdapters.create(0, specBuilder -> specBuilder.withdrawalsProcessor(null));
    return createBlockCreator(protocolSpecAdapters);
  }

  record CreateOn(
      AbstractBlockCreator blockCreator,
      BlockHeader parentHeader,
      TransactionPool transactionPool) {}

  private CreateOn createBlockCreator(final ProtocolSpecAdapters protocolSpecAdapters) {
    return createBlockCreator(protocolSpecAdapters, false);
  }

  private CreateOn createBlockCreator(
      final ProtocolSpecAdapters protocolSpecAdapters, final boolean saveTrieLog) {
    return createBlockCreator(genesisConfig, protocolSpecAdapters, saveTrieLog);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis, final ProtocolSpecAdapters protocolSpecAdapters) {
    return createBlockCreator(genesis, protocolSpecAdapters, false);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis,
      final ProtocolSpecAdapters protocolSpecAdapters,
      final boolean saveTrieLog) {
    return createBlockCreator(
        genesis,
        protocolSpecAdapters,
        saveTrieLog,
        AbstractBlockCreatorTest::sequencedTransactionPool);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis,
      final ProtocolSpecAdapters protocolSpecAdapters,
      final BiFunction<ExecutionContextTestFixture, EthScheduler, TransactionPool>
          transactionPoolFactory) {
    return createBlockCreator(genesis, protocolSpecAdapters, false, transactionPoolFactory);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis,
      final ProtocolSpecAdapters protocolSpecAdapters,
      final boolean saveTrieLog,
      final BiFunction<ExecutionContextTestFixture, EthScheduler, TransactionPool>
          transactionPoolFactory) {
    final MiningConfiguration miningConfiguration =
        ImmutableMiningConfiguration.builder()
            .mutableInitValues(
                MutableInitValues.builder()
                    .extraData(Bytes.fromHexString("deadbeef"))
                    .minTransactionGasPrice(Wei.ONE)
                    .coinbase(Address.ZERO)
                    .build())
            .build();
    return createBlockCreator(
        genesis,
        protocolSpecAdapters,
        miningConfiguration,
        ethScheduler,
        UnaryOperator.identity(),
        saveTrieLog,
        transactionPoolFactory);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis,
      final ProtocolSpecAdapters protocolSpecAdapters,
      final MiningConfiguration miningConfiguration,
      final EthScheduler ethScheduler,
      final UnaryOperator<ProtocolContext> protocolContextDecorator,
      final boolean saveTrieLog) {
    return createBlockCreator(
        genesis,
        protocolSpecAdapters,
        miningConfiguration,
        ethScheduler,
        protocolContextDecorator,
        saveTrieLog,
        AbstractBlockCreatorTest::sequencedTransactionPool);
  }

  private CreateOn createBlockCreator(
      final GenesisConfig genesis,
      final ProtocolSpecAdapters protocolSpecAdapters,
      final MiningConfiguration miningConfiguration,
      final EthScheduler ethScheduler,
      final UnaryOperator<ProtocolContext> protocolContextDecorator,
      final boolean saveTrieLog,
      final BiFunction<ExecutionContextTestFixture, EthScheduler, TransactionPool>
          transactionPoolFactory) {

    final ExecutionContextTestFixture executionContextTestFixture =
        ExecutionContextTestFixture.builder(genesis)
            .protocolSchedule(
                new ProtocolScheduleBuilder(
                        genesis.getConfigOptions(),
                        Optional.of(BigInteger.valueOf(42)),
                        protocolSpecAdapters,
                        false,
                        EvmConfiguration.DEFAULT,
                        MiningConfiguration.MINING_DISABLED,
                        new BadBlockManager(),
                        false,
                        ImmutableBalConfiguration.builder().build(),
                        new NoOpMetricsSystem())
                    .createProtocolSchedule())
            .dataStorageFormat(DataStorageFormat.BONSAI)
            .build();

    final BlockHeader parentHeader =
        executionContextTestFixture.getBlockchain().getChainHeadHeader();
    final TransactionPool transactionPool =
        transactionPoolFactory.apply(executionContextTestFixture, ethScheduler);

    return new CreateOn(
        new TestBlockCreator(
            miningConfiguration,
            (__, ___) -> Address.ZERO,
            __ -> Bytes.fromHexString("deadbeef"),
            transactionPool,
            protocolContextDecorator.apply(executionContextTestFixture.getProtocolContext()),
            executionContextTestFixture.getProtocolSchedule(),
            ethScheduler,
            saveTrieLog),
        parentHeader,
        transactionPool);
  }

  private static TransactionPool sequencedTransactionPool(
      final ExecutionContextTestFixture executionContextTestFixture,
      final EthScheduler ethScheduler) {
    final MutableBlockchain blockchain = executionContextTestFixture.getBlockchain();
    BlockHeader parentHeader = blockchain.getChainHeadHeader();
    final TransactionPoolConfiguration poolConf =
        ImmutableTransactionPoolConfiguration.builder().txPoolMaxSize(100).build();
    final TransactionEventNotifier transactionEventNotifier =
        new TransactionEventNotifier(new DeterministicEthScheduler());
    final AbstractPendingTransactionsSorter sorter =
        new GasPricePendingTransactionsSorter(
            poolConf,
            Clock.systemUTC(),
            new NoOpMetricsSystem(),
            Suppliers.ofInstance(parentHeader),
            transactionEventNotifier.newEmitter(),
            new DeterministicEthScheduler());

    final EthContext ethContext = mock(EthContext.class, RETURNS_DEEP_STUBS);
    when(ethContext.getEthPeers().subscribeConnect(any())).thenReturn(1L);

    final TransactionPool transactionPool =
        new TransactionPool(
            () -> sorter,
            executionContextTestFixture.getProtocolSchedule(),
            executionContextTestFixture.getProtocolContext(),
            mock(TransactionBroadcaster.class),
            ethContext,
            new TransactionPoolMetrics(new NoOpMetricsSystem()),
            poolConf,
            new BlobCache(),
            transactionEventNotifier);
    transactionPool.setEnabled();
    return transactionPool;
  }

  /** The layered pool as the node wires it, which is the only pool that admits frame txs. */
  private static TransactionPool layeredTransactionPool(
      final ExecutionContextTestFixture executionContextTestFixture,
      final EthScheduler ethScheduler) {
    final EthContext ethContext = mock(EthContext.class, RETURNS_DEEP_STUBS);
    when(ethContext.getScheduler()).thenReturn(ethScheduler);
    final TransactionPool transactionPool =
        TransactionPoolFactory.createTransactionPool(
            executionContextTestFixture.getProtocolSchedule(),
            executionContextTestFixture.getProtocolContext(),
            ethContext,
            Clock.systemUTC(),
            new NoOpMetricsSystem(),
            mock(SyncState.class),
            ImmutableTransactionPoolConfiguration.builder().build(),
            EthProtocolConfiguration.DEFAULT,
            new BlobCache(),
            MiningConfiguration.newDefault());
    transactionPool.setEnabled();
    return transactionPool;
  }

  static class TestBlockCreator extends AbstractBlockCreator {

    private final boolean saveTrieLog;

    protected TestBlockCreator(
        final MiningConfiguration miningConfiguration,
        final MiningBeneficiaryCalculator miningBeneficiaryCalculator,
        final ExtraDataCalculator extraDataCalculator,
        final TransactionPool transactionPool,
        final ProtocolContext protocolContext,
        final ProtocolSchedule protocolSchedule,
        final EthScheduler ethScheduler,
        final boolean saveTrieLog) {
      super(
          miningConfiguration,
          miningBeneficiaryCalculator,
          extraDataCalculator,
          transactionPool,
          protocolContext,
          protocolSchedule,
          ethScheduler);
      this.saveTrieLog = saveTrieLog;
    }

    @Override
    protected boolean savesTrieLogOfCreatedBlocks() {
      return saveTrieLog;
    }

    @Override
    protected BlockHeader createFinalBlockHeader(final SealableBlockHeader sealableBlockHeader) {
      return BlockHeaderBuilder.create()
          .difficulty(Difficulty.ZERO)
          .populateFrom(sealableBlockHeader)
          .mixHash(Hash.EMPTY)
          .nonce(0L)
          .blockHeaderFunctions(blockHeaderFunctions)
          .buildBlockHeader();
    }
  }

  static class AlwaysValidTransactionValidator implements TransactionValidator {

    @Override
    public ValidationResult<TransactionInvalidReason> validate(
        final Transaction transaction,
        final Optional<Wei> baseFee,
        final Optional<Wei> blobBaseFee,
        final TransactionValidationParams transactionValidationParams) {
      return ValidationResult.valid();
    }

    @Override
    public ValidationResult<TransactionInvalidReason> validateForSender(
        final Transaction transaction,
        final Account sender,
        final TransactionValidationParams validationParams) {
      return ValidationResult.valid();
    }
  }
}
