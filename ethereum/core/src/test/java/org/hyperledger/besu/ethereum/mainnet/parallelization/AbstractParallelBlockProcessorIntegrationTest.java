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
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.GENESIS_CONFIG;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.MINING_BENEFICIARY;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.AccountValue;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingOutputs;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.BlockExecutionContext;
import org.hyperledger.besu.ethereum.mainnet.BlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.BodyValidation;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BalanceChange;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.web3j.abi.FunctionEncoder;
import org.web3j.abi.datatypes.Function;
import org.web3j.abi.datatypes.Type;
import org.web3j.abi.datatypes.generated.Uint256;

/**
 * Abstract base class for parallel block processor integration tests. Provides common utilities for
 * block construction, state root discovery, and sequential vs parallel comparison. Subclasses
 * provide the BAL configuration for their parallel variant (BAL or Optimistic).
 */
@SuppressWarnings("rawtypes")
public abstract class AbstractParallelBlockProcessorIntegrationTest {

  protected static final BalConfiguration SEQUENTIAL_CONFIG = BalConfiguration.DEFAULT;

  protected abstract String getVariantName();

  protected BalConfiguration getBalConfiguration() {
    return BalConfiguration.DEFAULT;
  }

  // ==================== Context Creation ====================

  /** Whether the genesis activates Amsterdam, so that blocks build a block access list. */
  protected boolean buildsBlockAccessLists() {
    return true;
  }

  protected ExecutionContextTestFixture createFreshContext() {
    return ExecutionContextTestFixture.builder(GenesisConfig.fromResource(GENESIS_CONFIG))
        .dataStorageFormat(DataStorageFormat.BONSAI)
        .build();
  }

  protected BlockProcessor createSequentialProcessor(final ExecutionContextTestFixture ctx) {
    final ProtocolSpec spec =
        ctx.getProtocolSchedule()
            .getByBlockHeader(new BlockHeaderTestFixture().number(0L).buildHeader());
    return new MainnetBlockProcessor(
        spec.getTransactionProcessor(),
        spec.getTransactionReceiptFactory(),
        BlockHeader::getCoinbase,
        ctx.getProtocolSchedule(),
        SEQUENTIAL_CONFIG);
  }

  /**
   * Parallel execution on the calling thread, without block-level fallback: when parallel
   * processing fails, the failure is returned rather than silently falling back to sequential.
   */
  protected BlockProcessor createParallelProcessor(final ExecutionContextTestFixture ctx) {
    final ProtocolSpec spec =
        ctx.getProtocolSchedule()
            .getByBlockHeader(new BlockHeaderTestFixture().number(0L).buildHeader());
    return new NoFallbackParallelBlockProcessor(
        spec.getTransactionProcessor(),
        spec.getTransactionReceiptFactory(),
        BlockHeader::getCoinbase,
        ctx.getProtocolSchedule(),
        getBalConfiguration());
  }

  // ==================== Block Construction ====================

  protected Block createBlock(
      final ExecutionContextTestFixture ctx,
      final Hash stateRoot,
      final Wei baseFee,
      final Transaction... txs) {
    return createBlock(ctx, stateRoot, baseFee, MINING_BENEFICIARY, txs);
  }

  protected Block createBlock(
      final ExecutionContextTestFixture ctx,
      final Hash stateRoot,
      final Wei baseFee,
      final Address coinbase,
      final Transaction... txs) {
    return createBlock(
        ctx, ctx.getBlockchain().getChainHeadHeader(), stateRoot, baseFee, coinbase, txs);
  }

  /**
   * Builds a block whose parent is {@code parentHeader} (not necessarily the chain head). Block
   * number is {@code parentHeader.getNumber() + 1}.
   */
  protected Block createBlock(
      final ExecutionContextTestFixture ctx,
      final BlockHeader parentHeader,
      final Hash stateRoot,
      final Wei baseFee,
      final Address coinbase,
      final Transaction... txs) {
    final BlockHeader blockHeader =
        new BlockHeaderTestFixture()
            .number(parentHeader.getNumber() + 1L)
            .parentHash(parentHeader.getHash())
            .coinbase(coinbase)
            .stateRoot(stateRoot)
            .gasLimit(30_000_000L)
            .baseFeePerGas(baseFee)
            // Prague is active at genesis here, so the mandatory requestsHash field must be
            // present. The withdrawal request queued in the genesis is dequeued by the first block,
            // later blocks carry no requests (none of the test transactions enqueue new requests).
            .requestsHash(
                parentHeader.getNumber() == 0L
                    ? Hash.fromHexString(
                        "0x5f7606bf4b9eb2a8414aaa53f4c84062ec8789d24c604453563dc26e4ae65837")
                    : Hash.EMPTY_REQUESTS_HASH)
            .buildHeader();
    final BlockBody blockBody =
        new BlockBody(Arrays.asList(txs), Collections.emptyList(), Optional.empty());
    return new Block(blockHeader, blockBody);
  }

  // ==================== State Root Discovery ====================

  protected Hash discoverStateRoot(final Wei baseFee, final Transaction... txs) {
    return discoverStateRoot(baseFee, MINING_BENEFICIARY, txs);
  }

  protected Hash discoverStateRoot(
      final Wei baseFee, final Address coinbase, final Transaction... txs) {
    final ExecutionContextTestFixture ctx = createFreshContext();
    return discoverStateRootAtParent(
        ctx, ctx.getBlockchain().getChainHeadHeader(), baseFee, coinbase, txs);
  }

  /**
   * Discovers the post-execution state root for {@code txs} when the block's parent is {@code
   * parentHeader}, using a mutable world state layered on that parent's state (same basis as block
   * import).
   */
  protected Hash discoverStateRootAtParent(
      final ExecutionContextTestFixture ctx,
      final BlockHeader parentHeader,
      final Wei baseFee,
      final Address coinbase,
      final Transaction... txs) {
    final MutableWorldState ws =
        ctx.getStateArchive()
            .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(parentHeader))
            .orElseThrow();
    final Block block = createBlock(ctx, parentHeader, Hash.ZERO, baseFee, coinbase, txs);
    final BlockProcessor processor = createSequentialProcessor(ctx);
    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(ctx.getProtocolContext())
                .worldState(ws)
                .block(block)
                .blockAccessList(Optional.empty())
                .build());

    if (result.isSuccessful()) {
      return ws.rootHash();
    }

    final String msg =
        result.errorMessage.orElseThrow(
            () -> new AssertionError("Discovery processing failed without error message"));
    final String marker = "calculated ";
    final int idx = msg.indexOf(marker);
    if (idx < 0) {
      throw new AssertionError("Unexpected error message format: " + msg);
    }
    return Hash.fromHexString(msg.substring(idx + marker.length()));
  }

  /** Header of the parent of the current chain head (i.e. chain head number minus one). */
  protected BlockHeader parentOfChainHead(final ExecutionContextTestFixture ctx) {
    final BlockHeader head = ctx.getBlockchain().getChainHeadHeader();
    return ctx.getBlockchain()
        .getBlockHeader(head.getParentHash())
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Chain head has no recorded parent; advance the chain by one block first"));
  }

  /**
   * Appends one empty canonical block on top of the current head (same rules as normal import:
   * sequential process then {@link
   * org.hyperledger.besu.ethereum.chain.MutableBlockchain#appendBlock}).
   */
  protected void advanceCanonicalChainWithOneEmptyBlock(
      final ExecutionContextTestFixture ctx, final Wei baseFee) {
    final BlockHeader parent = ctx.getBlockchain().getChainHeadHeader();
    final Hash stateRoot = discoverStateRootAtParent(ctx, parent, baseFee, MINING_BENEFICIARY);
    final MutableWorldState ws =
        ctx.getStateArchive()
            .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(parent))
            .orElseThrow();
    final Block block = createBlock(ctx, parent, stateRoot, baseFee, MINING_BENEFICIARY);
    final BlockProcessor processor = createSequentialProcessor(ctx);
    final BlockProcessingResult result =
        processor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(ctx.getProtocolContext())
                .worldState(ws)
                .block(block)
                .blockAccessList(Optional.empty())
                .build());
    assertTrue(
        result.isSuccessful(),
        "Empty block advance failed: " + result.errorMessage.orElse("(no message)"));
    ctx.getBlockchain()
        .appendBlock(
            block, result.getYield().orElseThrow().getReceipts(), getBlockAccessList(result));
  }

  /**
   * Like {@link #executeAndCompare(Wei, Transaction...)} but the transaction block is built on the
   * <em>parent of the chain head</em> (head minus one): the chain is advanced by one empty block
   * first, then transfers are executed as a sibling at the same height as that empty block, with
   * world state loaded from that parent (mirroring {@link
   * org.hyperledger.besu.ethereum.MainnetBlockValidator}).
   */
  protected ComparisonResult executeAndCompareParentOfChainHead(
      final Wei baseFee, final Transaction... txs) {
    final ExecutionContextTestFixture discoveryCtx = createFreshContext();
    advanceCanonicalChainWithOneEmptyBlock(discoveryCtx, baseFee);
    final Hash stateRoot =
        discoverStateRootAtParent(
            discoveryCtx, parentOfChainHead(discoveryCtx), baseFee, MINING_BENEFICIARY, txs);

    final ExecutionContextTestFixture seqCtx = createFreshContext();
    advanceCanonicalChainWithOneEmptyBlock(seqCtx, baseFee);
    final BlockHeader seqTxParent = parentOfChainHead(seqCtx);
    final MutableWorldState seqWs =
        seqCtx
            .getStateArchive()
            .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(seqTxParent))
            .orElseThrow();
    final Block seqBlock =
        createBlock(seqCtx, seqTxParent, stateRoot, baseFee, MINING_BENEFICIARY, txs);
    final BlockProcessor seqProcessor = createSequentialProcessor(seqCtx);
    final BlockProcessingResult seqResult =
        seqProcessor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(seqCtx.getProtocolContext())
                .worldState(seqWs)
                .block(seqBlock)
                .blockAccessList(Optional.empty())
                .build());
    assertTrue(
        seqResult.isSuccessful(),
        "Sequential processing failed: " + seqResult.errorMessage.orElse("(no message)"));

    final ExecutionContextTestFixture parCtx = createFreshContext();
    advanceCanonicalChainWithOneEmptyBlock(parCtx, baseFee);
    final BlockHeader parTxParent = parentOfChainHead(parCtx);
    final MutableWorldState parWs =
        parCtx
            .getStateArchive()
            .getWorldState(WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(parTxParent))
            .orElseThrow();
    final Block parBlock =
        createBlock(parCtx, parTxParent, stateRoot, baseFee, MINING_BENEFICIARY, txs);
    final BlockProcessor parProcessor = createParallelProcessor(parCtx);
    final BlockProcessingResult parResult =
        parProcessor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(parCtx.getProtocolContext())
                .worldState(parWs)
                .block(parBlock)
                .blockAccessList(Optional.empty())
                .build());
    assertTrue(
        parResult.isSuccessful(),
        getVariantName()
            + " parallel processing failed: "
            + parResult.errorMessage.orElse("(no message)"));
    assertParallelizationRecordedInResults(seqResult, parResult, txs.length);

    assertThat(parWs.rootHash())
        .as(getVariantName() + " parallel state root must match sequential")
        .isEqualTo(seqWs.rootHash());
    assertThat(trieLogChanges(parCtx, parBlock))
        .as(getVariantName() + " parallel trie log must match sequential")
        .isEqualTo(trieLogChanges(seqCtx, seqBlock));

    final Optional<BlockAccessList> seqBal = getBlockAccessList(seqResult);
    final Optional<BlockAccessList> parBal = getBlockAccessList(parResult);
    if (buildsBlockAccessLists()) {
      assertThat(seqBal).as("Sequential BAL should be present").isPresent();
      assertThat(parBal).as(getVariantName() + " parallel BAL should be present").isPresent();
      assertThat(BodyValidation.balHash(parBal.get()))
          .as(getVariantName() + " parallel BAL hash must match sequential")
          .isEqualTo(BodyValidation.balHash(seqBal.get()));
    } else {
      assertThat(seqBal).as("Sequential BAL should be absent").isEmpty();
      assertThat(parBal).as(getVariantName() + " parallel BAL should be absent").isEmpty();
    }

    return new ComparisonResult(
        seqWs.rootHash(), parWs.rootHash(), seqResult, parResult, seqWs, parWs);
  }

  // ==================== Core Comparison ====================

  /**
   * {@link BlockProcessingResult#getNbParallelizedTransactions()} is populated by {@link
   * org.hyperledger.besu.ethereum.mainnet.AbstractBlockProcessor} when at least one transaction was
   * applied via the parallel path ({@code isProcessedInParallel} on the tx result).
   *
   * <p>With perfect parallelization (BAL), the parallel processor must report this for non-empty
   * blocks. With optimistic collision handling, {@link
   * org.hyperledger.besu.ethereum.mainnet.parallelization.MainnetParallelBlockProcessor} may fall
   * back to fully sequential processing for the whole block, in which case the field stays empty;
   * we then only assert that any reported count is positive.
   */
  protected void assertParallelizationRecordedInResults(
      final BlockProcessingResult sequentialResult,
      final BlockProcessingResult parallelResult,
      final int transactionCount) {
    if (transactionCount < 1) {
      return;
    }
    assertThat(sequentialResult.getNbParallelizedTransactions())
        .as("Sequential MainnetBlockProcessor must not report parallelized transaction metrics")
        .isEmpty();
    final Optional<Integer> nbParallel = parallelResult.getNbParallelizedTransactions();
    if (getBalConfiguration().isPerfectParallelizationEnabled()) {
      assertThat(nbParallel)
          .as(
              getVariantName()
                  + " parallel run must report nbParallelizedTransactions (parallel path was used)")
          .isPresent()
          .hasValueSatisfying(n -> assertThat(n).isEqualTo(transactionCount));
    } else {
      nbParallel.ifPresent(
          n ->
              assertThat(n)
                  .as(
                      getVariantName()
                          + " when parallel metrics are present, count must be positive")
                  .isPositive());
    }
  }

  protected ComparisonResult executeAndCompare(final Wei baseFee, final Transaction... txs) {
    return executeAndCompare(baseFee, MINING_BENEFICIARY, txs);
  }

  protected ComparisonResult executeAndCompare(
      final Wei baseFee, final Address coinbase, final Transaction... txs) {
    final Hash stateRoot = discoverStateRoot(baseFee, coinbase, txs);

    // Sequential processing
    final ExecutionContextTestFixture seqCtx = createFreshContext();
    final MutableWorldState seqWs = seqCtx.getStateArchive().getWorldState();
    final Block block = createBlock(seqCtx, stateRoot, baseFee, coinbase, txs);
    final BlockProcessor seqProcessor = createSequentialProcessor(seqCtx);
    final BlockProcessingResult seqResult =
        seqProcessor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(seqCtx.getProtocolContext())
                .worldState(seqWs)
                .block(block)
                .blockAccessList(Optional.empty())
                .build());
    assertTrue(
        seqResult.isSuccessful(),
        "Sequential processing failed: " + seqResult.errorMessage.orElse("(no message)"));

    // Parallel processing
    final ExecutionContextTestFixture parCtx = createFreshContext();
    final MutableWorldState parWs = parCtx.getStateArchive().getWorldState();
    final Block parBlock = createBlock(parCtx, stateRoot, baseFee, coinbase, txs);
    final BlockProcessor parProcessor = createParallelProcessor(parCtx);
    final BlockProcessingResult parResult =
        parProcessor.processBlock(
            BlockExecutionContext.builder()
                .protocolContext(parCtx.getProtocolContext())
                .worldState(parWs)
                .block(parBlock)
                .blockAccessList(Optional.empty())
                .build());
    assertTrue(
        parResult.isSuccessful(),
        getVariantName()
            + " parallel processing failed: "
            + parResult.errorMessage.orElse("(no message)"));
    assertParallelizationRecordedInResults(seqResult, parResult, txs.length);

    // State root comparison
    assertThat(parWs.rootHash())
        .as(getVariantName() + " parallel state root must match sequential")
        .isEqualTo(seqWs.rootHash());

    // Trie log comparison
    assertThat(trieLogChanges(parCtx, parBlock))
        .as(getVariantName() + " parallel trie log must match sequential")
        .isEqualTo(trieLogChanges(seqCtx, block));

    // BAL hash comparison
    final Optional<BlockAccessList> seqBal = getBlockAccessList(seqResult);
    final Optional<BlockAccessList> parBal = getBlockAccessList(parResult);
    if (buildsBlockAccessLists()) {
      assertThat(seqBal).as("Sequential BAL should be present").isPresent();
      assertThat(parBal).as(getVariantName() + " parallel BAL should be present").isPresent();
      assertThat(BodyValidation.balHash(parBal.get()))
          .as(getVariantName() + " parallel BAL hash must match sequential")
          .isEqualTo(BodyValidation.balHash(seqBal.get()));
    } else {
      assertThat(seqBal).as("Sequential BAL should be absent").isEmpty();
      assertThat(parBal).as(getVariantName() + " parallel BAL should be absent").isEmpty();
    }

    return new ComparisonResult(
        seqWs.rootHash(), parWs.rootHash(), seqResult, parResult, seqWs, parWs);
  }

  // The changes the block's trie log records, which a reorg rolls back to their priors. Values the
  // block only read are left out: the parallel processors also keep what their runs read.
  private static Map<String, String> trieLogChanges(
      final ExecutionContextTestFixture ctx, final Block block) {
    final TrieLog trieLog =
        ((PathBasedWorldStateProvider) ctx.getStateArchive())
            .getTrieLogManager()
            .getTrieLogLayer(block.getHash())
            .orElseThrow();
    final Map<String, String> changes = new TreeMap<>();

    final Map<Address, TrieLog.LogTuple<AccountValue>> accounts = trieLog.getAccountChanges();
    accounts.forEach(
        (address, change) -> {
          if (!change.isUnchanged()) {
            changes.put(
                "account " + address,
                encoded(change.getPrior()) + " -> " + encoded(change.getUpdated()));
          }
        });

    final Map<Address, TrieLog.LogTuple<Bytes>> code = trieLog.getCodeChanges();
    code.forEach(
        (address, change) -> {
          if (!change.isUnchanged()) {
            changes.put("code " + address, change.getPrior() + " -> " + change.getUpdated());
          }
        });

    final Map<Address, Map<StorageSlotKey, TrieLog.LogTuple<UInt256>>> storage =
        trieLog.getStorageChanges();
    storage.forEach(
        (address, slots) ->
            slots.forEach(
                (slot, change) -> {
                  if (!change.isUnchanged()) {
                    changes.put(
                        "storage " + address + " " + slot.getSlotHash(),
                        change.getPrior() + " -> " + change.getUpdated());
                  }
                }));

    return changes;
  }

  private static String encoded(final AccountValue account) {
    return account == null ? "null" : RLP.encode(account::writeTo).toHexString();
  }

  // ==================== Transaction Builders ====================

  protected Transaction createTransferTransaction(
      final long nonce,
      final long value,
      final long gasLimit,
      final long maxPriorityFeePerGas,
      final long maxFeePerGas,
      final String toAddress,
      final KeyPair keyPair) {
    return Transaction.builder()
        .type(TransactionType.EIP1559)
        .nonce(nonce)
        .maxPriorityFeePerGas(Wei.of(maxPriorityFeePerGas))
        .maxFeePerGas(Wei.of(maxFeePerGas))
        .gasLimit(gasLimit)
        .to(Address.fromHexStringStrict(toAddress))
        .value(Wei.of(value))
        .payload(Bytes.EMPTY)
        .chainId(BigInteger.valueOf(42))
        .signAndBuild(keyPair);
  }

  protected Transaction createContractCallTransaction(
      final int nonce,
      final Address contractAddress,
      final String methodName,
      final KeyPair keyPair,
      final Optional<Integer> value) {
    final Bytes payload = encodeFunctionCall(methodName, value);
    return Transaction.builder()
        .type(TransactionType.EIP1559)
        .nonce(nonce)
        .maxPriorityFeePerGas(Wei.of(0))
        .maxFeePerGas(Wei.of(5))
        .gasLimit(3_000_000L)
        .to(contractAddress)
        .value(Wei.ZERO)
        .payload(payload)
        .chainId(BigInteger.valueOf(42))
        .signAndBuild(keyPair);
  }

  @SuppressWarnings("SameParameterValue")
  protected Transaction createContractSendEthTransaction(
      final int nonce,
      final Address contractAddress,
      final String methodName,
      final KeyPair keyPair,
      final String toAddress,
      final long value) {
    final List<Type> inputParameters =
        Arrays.asList(new org.web3j.abi.datatypes.Address(toAddress), new Uint256(value));
    final Function function = new Function(methodName, inputParameters, List.of());
    final Bytes payload = Bytes.fromHexString(FunctionEncoder.encode(function));
    return Transaction.builder()
        .type(TransactionType.EIP1559)
        .nonce(nonce)
        .maxPriorityFeePerGas(Wei.of(0))
        .maxFeePerGas(Wei.of(5))
        .gasLimit(3_000_000L)
        .to(contractAddress)
        .value(Wei.ZERO)
        .payload(payload)
        .chainId(BigInteger.valueOf(42))
        .signAndBuild(keyPair);
  }

  @SuppressWarnings({"OptionalUsedAsFieldOrParameterType", "OptionalIsPresent"})
  private Bytes encodeFunctionCall(final String methodName, final Optional<Integer> value) {
    final List<Type> inputParameters =
        value.isPresent() ? Arrays.<Type>asList(new Uint256(value.get())) : List.of();
    final Function function = new Function(methodName, inputParameters, List.of());
    return Bytes.fromHexString(FunctionEncoder.encode(function));
  }

  // ==================== Assertions ====================

  protected void assertAccountsMatch(
      final MutableWorldState seqWs, final MutableWorldState parWs, final Address address) {
    final BonsaiAccount seqAccount = (BonsaiAccount) seqWs.get(address);
    final BonsaiAccount parAccount = (BonsaiAccount) parWs.get(address);

    if (seqAccount == null) {
      assertThat(parAccount).as("Account " + address + " should be null in both").isNull();
      return;
    }
    assertThat(parAccount).as("Account " + address + " should exist in parallel").isNotNull();
    assertThat(parAccount.getBalance())
        .as("Balance mismatch for " + address)
        .isEqualTo(seqAccount.getBalance());
    assertThat(parAccount.getNonce())
        .as("Nonce mismatch for " + address)
        .isEqualTo(seqAccount.getNonce());
  }

  protected void assertContractStorageMatches(
      final MutableWorldState seqWs,
      final MutableWorldState parWs,
      final Address contractAddress,
      final int slot) {
    final BonsaiAccount seqAccount = (BonsaiAccount) seqWs.get(contractAddress);
    final BonsaiAccount parAccount = (BonsaiAccount) parWs.get(contractAddress);
    assertThat(parAccount.getStorageValue(UInt256.valueOf(slot)))
        .as("Storage slot " + slot + " mismatch for " + contractAddress)
        .isEqualTo(seqAccount.getStorageValue(UInt256.valueOf(slot)));
  }

  protected void assertContractStorage(
      final MutableWorldState worldState,
      final Address contractAddress,
      final int slot,
      final int expectedValue) {
    final BonsaiAccount account = (BonsaiAccount) worldState.get(contractAddress);
    assertThat(account).as("Contract account should exist: " + contractAddress).isNotNull();
    assertThat(account.getStorageValue(UInt256.valueOf(slot)))
        .as("Storage slot " + slot + " value")
        .isEqualTo(UInt256.valueOf(expectedValue));
  }

  protected Optional<BlockAccessList> getBlockAccessList(final BlockProcessingResult result) {
    return result.getYield().flatMap(BlockProcessingOutputs::getBlockAccessList);
  }

  protected List<BalanceChange> getBalanceChangesFor(
      final BlockAccessList bal, final Address address) {
    return bal.accountChanges().stream()
        .filter(ac -> ac.address().equals(address))
        .flatMap(ac -> ac.balanceChanges().stream())
        .toList();
  }

  // ==================== Result Record ====================

  protected record ComparisonResult(
      Hash seqStateRoot,
      Hash parStateRoot,
      BlockProcessingResult seqResult,
      BlockProcessingResult parResult,
      MutableWorldState seqWorldState,
      MutableWorldState parWorldState) {}
}
