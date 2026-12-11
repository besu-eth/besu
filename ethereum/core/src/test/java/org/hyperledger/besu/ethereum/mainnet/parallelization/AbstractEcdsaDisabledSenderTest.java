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
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_2;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_1_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.ACCOUNT_GENESIS_2_KEYPAIR;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.GENESIS_CONFIG;
import static org.hyperledger.besu.ethereum.mainnet.parallelization.ParallelBlockProcessorTestSupport.generateKeyPair;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BlockExecutionContext;
import org.hyperledger.besu.ethereum.mainnet.BlockProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.requests.RequestContractAddresses;
import org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.Optional;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * EIP-7851: a transaction that disables an account's ECDSA key makes a later transaction from that
 * account in the same block invalid, under every block processor. The later transaction does not
 * read the account's nonce or balance from the first one unless the account sent both, so only its
 * code links the two.
 */
public abstract class AbstractEcdsaDisabledSenderTest
    extends AbstractParallelBlockProcessorIntegrationTest {

  private static final Wei BASE_FEE = Wei.of(1);
  private static final KeyPair AUTHORITY_KEYPAIR =
      generateKeyPair("6c1f9a2b3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8");
  private static final Address AUTHORITY = Address.extract(AUTHORITY_KEYPAIR.getPublicKey());
  private static final Address WALLET =
      Address.fromHexStringStrict("0x0000000000000000000000000000000000785100");
  private static final Address NEW_DELEGATE =
      Address.fromHexStringStrict("0x0000000000000000000000000000000000785101");
  private static final Bytes DISABLED =
      Bytes.concatenate(Bytes.fromHexString("0xef0101"), NEW_DELEGATE.getBytes());

  /**
   * Bogota from genesis. The authority holds an EIP-7702 delegation to a wallet that runs PUSH20
   * NEW_DELEGATE SETSELFDELEGATE. The EIP-8483 predeploys hold code that returns no requests, since
   * Bogota's end-of-block system calls reject an address without code.
   */
  @Override
  protected ExecutionContextTestFixture createFreshContext() {
    final ObjectNode genesis =
        JsonUtil.objectNodeFromURL(GenesisConfig.class.getResource(GENESIS_CONFIG), false);
    ((ObjectNode) genesis.get("config")).put("bogotaTime", 0);
    final ObjectNode alloc = (ObjectNode) genesis.get("alloc");
    alloc
        .putObject(AUTHORITY.toHexString())
        .put("balance", "0x3635c9adc5dea00000")
        .put(
            "code",
            Bytes.concatenate(Bytes.fromHexString("0xef0100"), WALLET.getBytes()).toHexString());
    alloc
        .putObject(WALLET.toHexString())
        .put(
            "code",
            Bytes.concatenate(Bytes.of(0x73), NEW_DELEGATE.getBytes(), Bytes.of(0xa7))
                .toHexString());
    for (final Address predeploy :
        new Address[] {
          RequestContractAddresses.DEFAULT_PQ_VALIDATOR_REGISTRATION_REQUEST_CONTRACT_ADDRESS,
          RequestContractAddresses.DEFAULT_PQ_BUILDER_REGISTRATION_REQUEST_CONTRACT_ADDRESS
        }) {
      // PUSH0 PUSH0 RETURN: no queued registrations.
      alloc.putObject(predeploy.toHexString()).put("code", "0x5f5ff3");
    }
    return ExecutionContextTestFixture.builder(GenesisConfig.fromConfig(genesis))
        .dataStorageFormat(DataStorageFormat.BONSAI)
        .build();
  }

  /**
   * The parallel processor for a block. The BAL variant overrides it to supply the block access
   * list that sequential execution of {@code balSource} produces.
   *
   * @param ctx the context the block is imported into
   * @param balSource the transactions whose block access list a BAL variant uses
   * @return the parallel processor
   */
  protected BlockProcessor parallelProcessor(
      final ExecutionContextTestFixture ctx, final Transaction... balSource) {
    return createParallelProcessor(ctx);
  }

  @Test
  @DisplayName("The disabling transaction alone is valid and disables the key")
  void theDisablingTransactionAloneIsValid() {
    final Transaction disable = disableFrom(false);
    final Hash stateRoot = discoverStateRoot(BASE_FEE, disable);

    final ExecutionContextTestFixture seqCtx = createFreshContext();
    final ExecutionContextTestFixture parCtx = createFreshContext();
    final MutableWorldState sequential =
        assertImported(seqCtx, createSequentialProcessor(seqCtx), stateRoot, disable);
    final MutableWorldState parallel =
        assertImported(parCtx, parallelProcessor(parCtx, disable), stateRoot, disable);

    assertThat(sequential.get(AUTHORITY).getCode()).isEqualTo(DISABLED);
    assertThat(parallel.get(AUTHORITY).getCode()).isEqualTo(DISABLED);
  }

  @ParameterizedTest(name = "the authority sends the disabling transaction: {0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("A transaction from the account disabled earlier in the block is invalid")
  void aTransactionFromTheDisabledAccountIsInvalid(final boolean authoritySendsBoth) {
    final Transaction disable = disableFrom(authoritySendsBoth);
    final Transaction spend =
        createTransferTransaction(
            authoritySendsBoth ? 1 : 0, 1L, 100_000L, 1L, 10L, ACCOUNT_2, AUTHORITY_KEYPAIR);
    // Stands in for the spend in the block access list: an unrelated sender at the same index.
    final Transaction filler =
        createTransferTransaction(0, 1L, 100_000L, 1L, 10L, ACCOUNT_2, ACCOUNT_GENESIS_2_KEYPAIR);

    final ExecutionContextTestFixture seqCtx = createFreshContext();
    final ExecutionContextTestFixture parCtx = createFreshContext();
    assertSpendRejected(seqCtx, createSequentialProcessor(seqCtx), disable, spend);
    assertSpendRejected(parCtx, parallelProcessor(parCtx, disable, filler), disable, spend);
  }

  /**
   * Returns the block access list that sequential execution of {@code txs} produces.
   *
   * @param txs the transactions of the block
   * @return the block access list
   */
  protected BlockAccessList sequentialBlockAccessList(final Transaction... txs) {
    final Hash stateRoot = discoverStateRoot(BASE_FEE, txs);
    final ExecutionContextTestFixture ctx = createFreshContext();
    final BlockProcessingResult result =
        process(
            ctx,
            createSequentialProcessor(ctx),
            parentWorldState(ctx),
            createBlock(ctx, stateRoot, BASE_FEE, txs));
    assertThat(result.isSuccessful()).isTrue();
    return getBlockAccessList(result).orElseThrow();
  }

  /** A call to the authority, which runs its wallet. */
  private Transaction disableFrom(final boolean authority) {
    return createTransferTransaction(
        0,
        0L,
        100_000L,
        1L,
        10L,
        AUTHORITY.toHexString(),
        authority ? AUTHORITY_KEYPAIR : ACCOUNT_GENESIS_1_KEYPAIR);
  }

  private MutableWorldState assertImported(
      final ExecutionContextTestFixture ctx,
      final BlockProcessor processor,
      final Hash stateRoot,
      final Transaction... txs) {
    final MutableWorldState worldState = parentWorldState(ctx);
    final BlockProcessingResult result =
        process(ctx, processor, worldState, createBlock(ctx, stateRoot, BASE_FEE, txs));
    assertThat(result.isSuccessful()).as("%s", result.errorMessage.orElse("(no message)")).isTrue();
    return worldState;
  }

  private void assertSpendRejected(
      final ExecutionContextTestFixture ctx,
      final BlockProcessor processor,
      final Transaction disable,
      final Transaction spend) {
    final BlockProcessingResult result =
        process(
            ctx,
            processor,
            parentWorldState(ctx),
            createBlock(ctx, Hash.ZERO, BASE_FEE, disable, spend));
    assertThat(result.isSuccessful()).isFalse();
    assertThat(result.errorMessage)
        .hasValueSatisfying(
            message ->
                assertThat(message)
                    .contains("Sender " + AUTHORITY)
                    .contains("is not authorized to send transactions")
                    .contains("Transaction " + spend.getHash().getBytes().toHexString()));
  }

  private static MutableWorldState parentWorldState(final ExecutionContextTestFixture ctx) {
    return ctx.getStateArchive()
        .getWorldState(
            WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead(
                ctx.getBlockchain().getChainHeadHeader()))
        .orElseThrow();
  }

  private static BlockProcessingResult process(
      final ExecutionContextTestFixture ctx,
      final BlockProcessor processor,
      final MutableWorldState worldState,
      final Block block) {
    return processor.processBlock(
        BlockExecutionContext.builder()
            .protocolContext(ctx.getProtocolContext())
            .worldState(worldState)
            .block(block)
            .blockAccessList(Optional.empty())
            .build());
  }
}
