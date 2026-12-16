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
package org.hyperledger.besu.tests.acceptance.bft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.tests.acceptance.dsl.account.Account;
import org.hyperledger.besu.tests.acceptance.dsl.blockchain.Amount;
import org.hyperledger.besu.tests.acceptance.dsl.node.BesuNode;
import org.hyperledger.besu.tests.acceptance.dsl.node.configuration.genesis.GenesisConfigurationFactory;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.web3j.protocol.core.DefaultBlockParameter;
import org.web3j.protocol.core.methods.response.EthBlock.Block;

public class BftAmsterdamRewardAcceptanceTest extends ParameterizedBftTestBase {
  private static final String BENEFICIARY = "0x1234567890123456789012345678901234567890";

  @ParameterizedTest(name = "{0}")
  @MethodSource("factoryFunctions")
  public void validatorsImportRewardedBlocksFromAmsterdamBlockOne(
      final String consensus, final BftAcceptanceTestParameterization factory) throws Exception {
    final BesuNode first = factory.createBonsaiNode(besu, "transition1");
    final BesuNode second = factory.createBonsaiNode(besu, "transition2");
    final BesuNode third = factory.createBonsaiNode(besu, "transition3");
    final BesuNode fourth = factory.createBonsaiNode(besu, "transition4");
    final List<BesuNode> validators = List.of(first, second, third, fourth);
    final long forkTime = configureGenesis(consensus, validators, OptionalLong.empty());
    cluster.start(first, second, third, fourth);

    final long targetHeight = 5;
    awaitHeight(validators, targetHeight);
    final Block genesis = blockAt(first, 0);
    final Block firstRewardedBlock = blockAt(first, 1);
    assertThat(genesis.getTimestamp().longValueExact()).isLessThan(forkTime);
    assertThat(firstRewardedBlock.getTimestamp().longValueExact()).isGreaterThanOrEqualTo(forkTime);
    assertAgreementAndRewards(validators, targetHeight);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("factoryFunctions")
  public void liveValidatorsContinueThroughScheduledAmsterdam(
      final String consensus, final BftAcceptanceTestParameterization factory) throws Exception {
    final List<BesuNode> validators =
        List.of(
            factory.createBonsaiNode(besu, "live1"),
            factory.createBonsaiNode(besu, "live2"),
            factory.createBonsaiNode(besu, "live3"),
            factory.createBonsaiNode(besu, "live4"));
    final BesuNode first = validators.getFirst();
    // Allow for validator process startup and peer discovery before the scheduled fork.
    final long forkTime =
        configureGenesis(
            consensus,
            validators,
            OptionalLong.of(Instant.now().plusSeconds(120).getEpochSecond()));
    cluster.start(validators.toArray(BesuNode[]::new));

    awaitHeight(validators, 1);
    assertThat(blockAt(first, 1).getTimestamp().longValueExact())
        .as("block 1 must have been produced before the scheduled Amsterdam activation")
        .isLessThan(forkTime);
    assertAgreementAndRewards(validators, 1);

    await()
        .atMost(Duration.ofMinutes(3))
        .untilAsserted(
            () ->
                assertThat(first.execute(ethTransactions.block()).getTimestamp().longValueExact())
                    .isGreaterThanOrEqualTo(forkTime));
    final long targetHeight =
        first.execute(ethTransactions.block()).getNumber().longValueExact() + 4;
    awaitHeight(validators, targetHeight);
    assertAgreementAndRewards(validators, targetHeight);
  }

  private void awaitHeight(final List<BesuNode> validators, final long targetHeight) {
    for (final BesuNode node : validators) {
      await()
          .atMost(Duration.ofSeconds(85))
          .untilAsserted(
              () ->
                  assertThat(node.execute(ethTransactions.blockNumber()))
                      .isGreaterThanOrEqualTo(BigInteger.valueOf(targetHeight)));
    }
  }

  private Block blockAt(final BesuNode node, final long height) {
    return node.execute(
        ethTransactions.block(DefaultBlockParameter.valueOf(BigInteger.valueOf(height))));
  }

  private void assertAgreementAndRewards(final List<BesuNode> validators, final long targetHeight) {
    final String hash = blockAt(validators.getFirst(), targetHeight).getHash();
    for (final BesuNode node : validators) {
      assertThat(blockAt(node, targetHeight).getHash()).isEqualTo(hash);
    }
    final Account beneficiary = Account.create(ethTransactions, Address.fromHexString(BENEFICIARY));
    cluster.verify(
        beneficiary.balanceAtBlockEquals(
            Amount.ether(5 * targetHeight), BigInteger.valueOf(targetHeight)));
  }

  private long configureGenesis(
      final String consensus,
      final List<BesuNode> validators,
      final OptionalLong scheduledForkTime) {
    final ObjectNode genesis =
        JsonUtil.objectNodeFromString(
            validators.getFirst().getGenesisConfigProvider().create(validators).orElseThrow());
    final ObjectNode amsterdam =
        JsonUtil.objectNodeFromString(
            GenesisConfigurationFactory.readGenesisFile("/dev/dev_amsterdam.json"));
    final ObjectNode config = (ObjectNode) genesis.get("config");
    final ObjectNode forkConfig = ((ObjectNode) amsterdam.get("config")).deepCopy();
    forkConfig.remove(List.of("chainId", "terminalTotalDifficulty"));
    final long forkTime =
        scheduledForkTime.orElseGet(() -> Long.decode(genesis.get("timestamp").asText()) + 1);
    forkConfig.put("amsterdamTime", forkTime);
    config.setAll(forkConfig);
    final ObjectNode bftConfig = (ObjectNode) config.get(consensus);
    bftConfig.put("miningbeneficiary", BENEFICIARY);
    ((ObjectNode) genesis.get("alloc")).setAll((ObjectNode) amsterdam.get("alloc"));
    validators.forEach(node -> node.setGenesisConfig(genesis.toString()));
    return forkTime;
  }
}
