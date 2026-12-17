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
package org.hyperledger.besu.tests.acceptance.plugins;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.ethereum.core.plugins.PluginConfiguration;
import org.hyperledger.besu.tests.acceptance.dsl.AcceptanceTestBase;
import org.hyperledger.besu.tests.acceptance.dsl.account.Account;
import org.hyperledger.besu.tests.acceptance.dsl.blockchain.Amount;
import org.hyperledger.besu.tests.acceptance.dsl.node.BesuNode;
import org.hyperledger.besu.tests.acceptance.dsl.node.configuration.genesis.GenesisConfigurationFactory;
import org.hyperledger.besu.tests.acceptance.dsl.transaction.account.TransferTransaction;
import org.hyperledger.besu.tests.acceptance.dsl.transaction.account.TransferTransactionBuilder;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Covers the per-listener queues and the ordering groups of the {@code TransactionPoolService}
 * subscriptions, through the test plugin that subscribes a held added listener, and a dropped
 * listener that joins its ordering group, next to a listener with a queue of its own.
 */
public class TransactionPoolOrderingGroupPluginTest extends AcceptanceTestBase {
  private static final BigInteger GAS_PRICE = BigInteger.valueOf(10_000_000_000L);
  // a nonce gap keeps the transactions in the pool, so a replacement is not raced by mining
  private static final BigInteger FUTURE_NONCE = BigInteger.TEN;

  private BesuNode pluginNode;
  private Path pluginsDir;
  private Account recipient;

  @BeforeEach
  public void setUp() throws Exception {
    final BesuNode minerNode =
        besu.createQbftNode(
            "minerNode",
            b ->
                b.genesisConfigProvider(
                    GenesisConfigurationFactory::createQbftLondonGenesisConfig));
    pluginNode =
        besu.createQbftPluginsNode(
            "node1",
            Collections.singletonList("testPlugins"),
            PluginConfiguration.DEFAULT,
            List.of("--plugin-tx-pool-subscription-test-ordering-group-enabled"));
    cluster.start(pluginNode, minerNode);

    minerNode.awaitPeerDiscovery(net.awaitPeerCount(1));
    pluginNode.awaitPeerDiscovery(net.awaitPeerCount(1));

    pluginsDir = pluginNode.homeDirectory().resolve("plugins");
    recipient = accounts.createAccount("recipient");
  }

  @Test
  public void heldListenerDoesNotDelayTheOtherListenerOfThePlugin() throws IOException {
    final Hash txHash =
        pluginNode.execute(transferBuilder().gasPrice(Amount.wei(GAS_PRICE)).build());

    waitForFile(pluginsDir.resolve("subscribedTx.1"));
    assertThat(Files.readAllLines(pluginsDir.resolve("subscribedTx.1")))
        .containsExactly(txHash.toHexString());
    // the held listener has not handled its first event yet
    assertThat(pluginsDir.resolve("orderedEvents")).doesNotExist();

    releaseOrderedListeners();
    awaitOrderedEvents(1);
    assertThat(readOrderedEvents().getFirst()).isEqualTo("added " + txHash.toHexString());
  }

  @Test
  public void listenersOfAnOrderingGroupReceiveTheEventsInPoolOrder() throws IOException {
    final Hash replacedTxHash = pluginNode.execute(futureNonceTransfer(GAS_PRICE));
    final Hash replacementTxHash = pluginNode.execute(futureNonceTransfer(GAS_PRICE.shiftLeft(1)));

    // the listener with a queue of its own has received both added events
    waitForFile(pluginsDir.resolve("subscribedTx.2"));
    // the dropped event of the replaced transaction is queued behind the held added listener
    assertThat(pluginsDir.resolve("orderedEvents")).doesNotExist();

    releaseOrderedListeners();
    awaitOrderedEvents(3);
    assertThat(readOrderedEvents())
        .containsExactly(
            "added " + replacedTxHash.toHexString(),
            "dropped " + replacedTxHash.toHexString() + " replaced",
            "added " + replacementTxHash.toHexString());

    final List<String> orderingGroups = Files.readAllLines(pluginsDir.resolve("orderingGroups"));
    final String orderedGroupId = groupId(orderingGroups, "orderedAdded");
    assertThat(groupId(orderingGroups, "orderedDropped")).isEqualTo(orderedGroupId);
    assertThat(groupId(orderingGroups, "transactionAdded")).isNotEqualTo(orderedGroupId);
  }

  private TransferTransactionBuilder transferBuilder() {
    return new TransferTransactionBuilder()
        .sender(accounts.getPrimaryBenefactor())
        .recipient(recipient)
        .amount(Amount.wei(BigInteger.ONE))
        .transactionType(TransactionType.FRONTIER);
  }

  private TransferTransaction futureNonceTransfer(final BigInteger gasPrice) {
    return transferBuilder().nonce(FUTURE_NONCE).gasPrice(Amount.wei(gasPrice)).build();
  }

  private void releaseOrderedListeners() throws IOException {
    Files.createFile(pluginsDir.resolve("releaseOrderedListeners"));
  }

  private void awaitOrderedEvents(final int count) {
    Awaitility.waitAtMost(30, TimeUnit.SECONDS)
        .until(
            () ->
                Files.exists(pluginsDir.resolve("orderedEvents"))
                    && readOrderedEvents().size() >= count);
  }

  private List<String> readOrderedEvents() throws IOException {
    return Files.readAllLines(pluginsDir.resolve("orderedEvents"));
  }

  private static String groupId(final List<String> orderingGroups, final String listener) {
    return orderingGroups.stream()
        .filter(line -> line.startsWith(listener + "="))
        .map(line -> line.substring(listener.length() + 1))
        .findFirst()
        .orElseThrow();
  }
}
