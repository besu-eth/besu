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
package org.hyperledger.besu.tests.acceptance.bft.qbft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import org.hyperledger.besu.tests.acceptance.dsl.AcceptanceTestBase;
import org.hyperledger.besu.tests.acceptance.dsl.account.Account;
import org.hyperledger.besu.tests.acceptance.dsl.account.Accounts;
import org.hyperledger.besu.tests.acceptance.dsl.node.BesuNode;
import org.hyperledger.besu.tests.acceptance.dsl.transaction.eth.EthCallTransaction;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.web3j.crypto.Credentials;
import org.web3j.crypto.RawTransaction;
import org.web3j.crypto.TransactionEncoder;
import org.web3j.utils.Numeric;

public class QbftTransactionGasLimitAcceptanceTest extends AcceptanceTestBase {

  private static final long OSAKA_DEFAULT_TX_GAS_LIMIT = 16_777_216L; // 2^24
  private static final long HIGH_GAS_LIMIT = OSAKA_DEFAULT_TX_GAS_LIMIT + 1_000_000L;

  @Test
  public void ethCallCanExceedTheQbftGasLimitWhileTheTransactionRunsOutOfGas() throws Exception {
    final long perTxGasLimit = 500_000L;
    final List<BesuNode> validators = createValidators(OptionalLong.of(perTxGasLimit));
    cluster.start(validators.toArray(new BesuNode[0]));
    final BesuNode node = validators.get(0);
    cluster.verify(blockchain.reachesHeight(node, 1, 85));

    // Returning one byte at offset 0x80000 costs more than 500,000 gas for memory expansion alone.
    final String initCode = "0x600162080000f3";
    final BigInteger callGas = BigInteger.valueOf(1_000_000);
    final var call = node.execute(new EthCallTransaction(null, initCode, callGas));
    assertThat(call.getValue()).isEqualTo("0x00");

    final String overLimit = signCreation(node, initCode, callGas);
    assertThatThrownBy(() -> node.execute(ethTransactions.sendRawTransaction(overLimit)))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Transaction gas limit cap exceeded");

    final String signed = signCreation(node, initCode, BigInteger.valueOf(perTxGasLimit));
    final String hash = node.execute(ethTransactions.sendRawTransaction(signed));
    final var receipt =
        await()
            .atMost(Duration.ofSeconds(85))
            .until(
                () -> node.execute(ethTransactions.getTransactionReceipt(hash)),
                Optional::isPresent)
            .orElseThrow();
    assertThat(receipt.isStatusOK()).isFalse();
    assertThat(receipt.getGasUsed()).isEqualTo(BigInteger.valueOf(perTxGasLimit));
  }

  @Test
  public void transactionGasLimitZeroKeepsOsakaDefaultCap() throws Exception {
    final List<BesuNode> validators = createValidators(OptionalLong.of(0L));
    cluster.start(validators.toArray(new BesuNode[0]));

    cluster.verify(blockchain.reachesHeight(validators.get(0), 1, 85));

    final Account sender = accounts.createAccount("account1");
    validators.get(0).execute(accountTransactions.createTransfer(sender, 50));
    cluster.verify(sender.balanceEquals(50));

    // pertxgaslimit=0 means no BFT override; Osaka's 2^24 cap still applies
    assertThatThrownBy(
            () ->
                validators
                    .get(1)
                    .execute(
                        accountTransactions.createTransferWithGasLimit(sender, 1, HIGH_GAS_LIMIT)))
        .isInstanceOf(RuntimeException.class);
  }

  @Test
  public void absentGasLimitRejectsTransactionAboveDefaultCap() throws Exception {
    final List<BesuNode> validators = createValidators(OptionalLong.empty());
    cluster.start(validators.toArray(new BesuNode[0]));

    cluster.verify(blockchain.reachesHeight(validators.get(0), 1, 85));

    final Account sender = accounts.createAccount("account1");
    validators.get(0).execute(accountTransactions.createTransfer(sender, 50));
    cluster.verify(sender.balanceEquals(50));

    // With no pertxgaslimit, the Osaka default cap (2^24) applies; a tx with gas above it
    // must be rejected
    assertThatThrownBy(
            () ->
                validators
                    .get(1)
                    .execute(
                        accountTransactions.createTransferWithGasLimit(sender, 1, HIGH_GAS_LIMIT)))
        .isInstanceOf(RuntimeException.class);
  }

  private String signCreation(
      final BesuNode node, final String initCode, final BigInteger gasLimit) {
    final Credentials sender = Credentials.create(Accounts.GENESIS_ACCOUNT_ONE_PRIVATE_KEY);
    final RawTransaction tx =
        RawTransaction.createContractTransaction(
            node.execute(ethTransactions.getTransactionCount(sender.getAddress())),
            BigInteger.valueOf(10_000_000_000L),
            gasLimit,
            BigInteger.ZERO,
            initCode);
    return Numeric.toHexString(TransactionEncoder.signMessage(tx, sender));
  }

  private List<BesuNode> createValidators(final OptionalLong transactionGasLimit)
      throws IOException {
    final String[] validatorNames = {"validator1", "validator2", "validator3", "validator4"};

    // Phase 1: create nodes using the standard factory (handles JSON-RPC, WebSocket, key pair,
    // and genesis config provider correctly)
    final BesuNode node1 =
        besu.createQbftNodeWithContractBasedValidators("validator1", validatorNames);
    final BesuNode node2 =
        besu.createQbftNodeWithContractBasedValidators("validator2", validatorNames);
    final BesuNode node3 =
        besu.createQbftNodeWithContractBasedValidators("validator3", validatorNames);
    final BesuNode node4 =
        besu.createQbftNodeWithContractBasedValidators("validator4", validatorNames);

    final List<BesuNode> allNodes = List.of(node1, node2, node3, node4);

    // Phase 2: generate shared genesis with all 4 validators by calling the provider that was
    // configured by the factory.  The genesisConfigProvider was set up with
    // createQbftValidatorContractGenesisConfig and will generate a genesis containing all 4
    // validator addresses in the contract.
    final String sharedGenesis =
        node1
            .getGenesisConfigProvider()
            .create(allNodes)
            .orElseThrow(() -> new RuntimeException("Failed to create genesis config"));

    // Phase 3: modify the genesis to add pertxgaslimit and activate Osaka
    final String modifiedGenesis = modifyGenesis(sharedGenesis, transactionGasLimit);

    // Phase 4: set the modified shared genesis on all nodes
    // When Cluster.start() runs, it will check getGenesisConfig().isEmpty() and skip calling
    // the provider, using our custom genesis instead
    allNodes.forEach(node -> node.setGenesisConfig(modifiedGenesis));

    return allNodes;
  }

  @SuppressWarnings("unchecked")
  private static String modifyGenesis(
      final String genesisJson, final OptionalLong transactionGasLimit) {
    try {
      final ObjectMapper objectMapper = new ObjectMapper();
      final var genesisMap =
          objectMapper.readValue(
              genesisJson, new TypeReference<java.util.Map<String, Object>>() {});

      final var configMap = (java.util.Map<String, Object>) genesisMap.get("config");
      final var qbftMap = (java.util.Map<String, Object>) configMap.get("qbft");

      // Complete fork ladder from Constantinople to London (block-based), then time-based forks
      // London is required so EIP-1559 baseFeePerGas is available in the genesis block header,
      // otherwise TransactionPriceCalculator.eip1559 throws NoSuchElementException
      configMap.put("constantinopleBlock", 0);
      configMap.put("petersburgBlock", 0);
      configMap.put("istanbulBlock", 0);
      configMap.put("berlinBlock", 0);
      configMap.put("londonBlock", 0);
      configMap.put("shanghaiTime", 0);
      configMap.put("cancunTime", 0);
      configMap.put("pragueTime", 0);
      configMap.put("osakaTime", 0);

      // Provide initial base fee for EIP-1559 (required when London+ is active at genesis)
      genesisMap.put("baseFeePerGas", "0x7");

      transactionGasLimit.ifPresent(cap -> qbftMap.put("pertxgaslimit", cap));

      return objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(genesisMap);
    } catch (final JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }
}
