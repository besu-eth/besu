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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.tests.acceptance.dsl.transaction.bft.BftTransactions.LATEST;
import static org.hyperledger.besu.tests.acceptance.dsl.transaction.bft.ConsensusType.QBFT;

import org.hyperledger.besu.consensus.common.bft.BftExtraData;
import org.hyperledger.besu.consensus.common.bft.BftExtraDataCodec;
import org.hyperledger.besu.consensus.ibft.IbftExtraDataCodec;
import org.hyperledger.besu.consensus.qbft.QbftExtraDataCodec;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.tests.acceptance.dsl.AcceptanceTestBase;
import org.hyperledger.besu.tests.acceptance.dsl.account.Account;
import org.hyperledger.besu.tests.acceptance.dsl.condition.bft.ExpectValidators;
import org.hyperledger.besu.tests.acceptance.dsl.node.BesuNode;

import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.web3j.protocol.core.DefaultBlockParameter;

/**
 * Runs a live IBFT2 network across the QBFT transition configured in
 * qbft/migration-ibft2/ibft2-to-qbft.json.
 */
public class Ibft2ToQbftMigrationAcceptanceTest extends AcceptanceTestBase {

  // Must match qbft.startBlock in the genesis file
  private static final long QBFT_START_BLOCK = 10;

  private final BftExtraDataCodec ibft2Codec = new IbftExtraDataCodec();
  private final BftExtraDataCodec qbftCodec = new QbftExtraDataCodec();

  @Test
  public void shouldTransitionFromIbft2ToQbft() throws Exception {
    final BesuNode validator1 =
        besu.createIbft2ToQbftMigrationNode("validator1", DataStorageFormat.BONSAI);
    final BesuNode validator2 =
        besu.createIbft2ToQbftMigrationNode("validator2", DataStorageFormat.BONSAI);
    final BesuNode validator3 =
        besu.createIbft2ToQbftMigrationNode("validator3", DataStorageFormat.FOREST);
    final BesuNode validator4 =
        besu.createIbft2ToQbftMigrationNode("validator4", DataStorageFormat.FOREST);
    final BesuNode[] validators = {validator1, validator2, validator3, validator4};

    cluster.start(validators);

    cluster.verify(blockchain.minimumHeight(QBFT_START_BLOCK + 5, 120));

    final List<Address> expectedValidators =
        Stream.of(validators).map(BesuNode::getAddress).toList();
    for (final BesuNode validator : validators) {
      verifyIbft2Block(validator, QBFT_START_BLOCK - 1, expectedValidators);
      verifyQbftBlock(validator, QBFT_START_BLOCK, expectedValidators);
      verifyQbftBlock(validator, QBFT_START_BLOCK + 1, expectedValidators);
    }

    // The ibft_ RPCs are still served after the transition
    cluster.verify(bft.validatorsEqual(validators));

    // Operators of a migrated network move to the qbft_ RPCs, including for IBFT2 history
    cluster.verify(bft.validatorsEqual(QBFT, LATEST, validators));
    cluster.verify(
        bft.validatorsEqual(QBFT, "0x" + Long.toHexString(QBFT_START_BLOCK - 1), validators));

    final Account sender = accounts.createAccount("account1");
    final Account receiver = accounts.createAccount("account2");
    validator1.execute(accountTransactions.createTransfer(sender, 50));
    cluster.verify(sender.balanceEquals(50));
    validator2.execute(accountTransactions.createIncrementalTransfers(sender, receiver, 1));
    cluster.verify(receiver.balanceEquals(1));

    // A new node has to import and validate both IBFT2 and QBFT blocks to catch up
    final BigInteger chainHeight = validator1.execute(ethTransactions.blockNumber());
    final BesuNode lateJoiner =
        besu.createIbft2ToQbftMigrationNode("late-joiner", DataStorageFormat.BONSAI);
    cluster.addNode(lateJoiner);
    cluster.verify(blockchain.minimumHeight(chainHeight.longValueExact(), 120));

    verifyIbft2Block(lateJoiner, QBFT_START_BLOCK - 1, expectedValidators);
    verifyQbftBlock(lateJoiner, QBFT_START_BLOCK, expectedValidators);
    lateJoiner.verify(receiver.balanceEquals(1));

    // The validators started before the migration block, so their RPC methods were created while
    // IBFT2 was running. A vote proposed after the migration block must still reach QBFT.
    final Address newValidator =
        Address.fromHexString("0x00000000000000000000000000000000000a11ce");
    for (final BesuNode validator : validators) {
      assertThat(validator.execute(bftTransactions.createAddProposal(newValidator, QBFT))).isTrue();
    }
    final Address[] validatorsWithNewOne =
        Stream.concat(expectedValidators.stream(), Stream.of(newValidator))
            .sorted()
            .toArray(Address[]::new);
    cluster.verify(
        new ExpectValidators(
            bftTransactions.createGetValidators(LATEST, QBFT), validatorsWithNewOne));
  }

  private void verifyIbft2Block(
      final BesuNode node, final long blockNumber, final List<Address> expectedValidators) {
    final Bytes extraData = extraData(node, blockNumber);
    assertThat(ibft2Codec.decodeRaw(extraData).getValidators())
        .containsExactlyInAnyOrderElementsOf(expectedValidators);
    assertThatThrownBy(() -> qbftCodec.decodeRaw(extraData))
        .as("block %d should not be QBFT encoded", blockNumber)
        .isInstanceOf(RuntimeException.class);
  }

  private void verifyQbftBlock(
      final BesuNode node, final long blockNumber, final List<Address> expectedValidators) {
    final Bytes extraData = extraData(node, blockNumber);
    final BftExtraData qbftExtraData = qbftCodec.decodeRaw(extraData);
    assertThat(qbftExtraData.getValidators())
        .containsExactlyInAnyOrderElementsOf(expectedValidators);
    assertThat(qbftExtraData.getSeals()).isNotEmpty();
    assertThatThrownBy(() -> ibft2Codec.decodeRaw(extraData))
        .as("block %d should not be IBFT2 encoded", blockNumber)
        .isInstanceOf(RuntimeException.class);
  }

  private Bytes extraData(final BesuNode node, final long blockNumber) {
    final var block =
        node.execute(
            ethTransactions.block(DefaultBlockParameter.valueOf(BigInteger.valueOf(blockNumber))));
    return Bytes.fromHexString(block.getExtraData());
  }
}
