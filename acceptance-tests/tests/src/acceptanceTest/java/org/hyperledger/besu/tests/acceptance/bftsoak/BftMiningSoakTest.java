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
package org.hyperledger.besu.tests.acceptance.bftsoak;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECP256K1;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.tests.acceptance.bft.BftAcceptanceTestParameterization;
import org.hyperledger.besu.tests.acceptance.bft.ParameterizedBftTestBase;
import org.hyperledger.besu.tests.acceptance.dsl.WaitUtils;
import org.hyperledger.besu.tests.acceptance.dsl.account.Account;
import org.hyperledger.besu.tests.acceptance.dsl.node.BesuNode;
import org.hyperledger.besu.tests.web3j.generated.HighGasTxnsContract;
import org.hyperledger.besu.tests.web3j.generated.SimpleStorage;
import org.hyperledger.besu.tests.web3j.generated.SimpleStorageOsaka;
import org.hyperledger.besu.tests.web3j.generated.SimpleStorageShanghai;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.web3j.abi.FunctionEncoder;
import org.web3j.abi.datatypes.Function;
import org.web3j.abi.datatypes.generated.Uint256;
import org.web3j.protocol.core.DefaultBlockParameter;
import org.web3j.protocol.core.methods.response.TransactionReceipt;
import org.web3j.tx.exceptions.ContractCallException;

public class BftMiningSoakTest extends ParameterizedBftTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(BftMiningSoakTest.class);

  private final int NUM_STEPS = 5;

  private final int MIN_TEST_TIME_MINS = 70;

  private static final long ONE_MINUTE = Duration.of(1, ChronoUnit.MINUTES).toMillis();

  private static final long THREE_MINUTES = Duration.of(3, ChronoUnit.MINUTES).toMillis();

  private static final long TEN_SECONDS = Duration.of(10, ChronoUnit.SECONDS).toMillis();

  // Block gas limit for the soak test chain, applied at genesis. It must be large enough for the
  // post-Osaka large-transaction test below
  private static final long SOAK_BLOCK_GAS_LIMIT = 50_000_000L;

  // Osaka activates the EIP-7825 per-transaction gas limit cap (16,777,216 gas). The BFT
  // pertxgaslimit genesis option overrides that cap
  private static final long OSAKA_PER_TX_GAS_LIMIT_OVERRIDE = 40_000_000L;

  // Above the EIP-7825 default cap, below the pertxgaslimit override and the block gas limit.
  private static final long LARGE_TX_GAS_LIMIT = 30_000_000L;

  // EIP-8037 (Amsterdam) caps execution gas per transaction at 2^24. The BFT pertxgaslimit override
  // must override it, if set, to support > 2^24 gas on execution
  private static final long TX_MAX_EXECUTION_GAS_LIMIT = 16_777_216L; // 2^24

  // Leave ample execution gas after the burn loop for the trailing SSTORE/return.
  private static final BigInteger BURN_RESERVE_GAS = BigInteger.valueOf(1_000_000L);

  // Comfortably above 2^24 and below the 40M override: distinguishes "execution capped at 2^24"
  // (before the execution cap is overridden) from "execution allowed up to pertxgaslimit" (after).
  private static final BigInteger EXECUTION_ABOVE_CAP_THRESHOLD = BigInteger.valueOf(25_000_000L);

  static int getTestDurationMins() {
    // Use a default soak time of 70 mins
    return Integer.getInteger("acctests.soakTimeMins", 70);
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("factoryFunctions")
  public void shouldBeStableDuringLongTest(
      final String testName, final BftAcceptanceTestParameterization nodeFactory) throws Exception {
    setUp(testName, nodeFactory);

    // There is a minimum amount of time the test can be run for, due to hard coded delays
    // in between certain steps. There should be no upper-limit to how long the test is run for
    assertThat(getTestDurationMins()).isGreaterThanOrEqualTo(MIN_TEST_TIME_MINS);

    // Create a mix of Bonsai and Forest DB nodes. Use fixed ports so that nodes reliably re-peer
    // after restarts
    final BesuNode minerNode1 = nodeFactory.createBonsaiNodeFixedPort(besu, "miner1");
    final BesuNode minerNode2 = nodeFactory.createBonsaiArchiveNodeFixedPort(besu, "miner2");
    final BesuNode minerNode3 = nodeFactory.createBonsaiNodeFixedPort(besu, "miner3");
    final BesuNode minerNode4 = nodeFactory.createForestNodeFixedPort(besu, "miner4");

    // Each step should be given a minimum of 3 minutes to complete successfully. If the time
    // give to run the soak test results in a time-per-step lower than this then the time
    // needs to be increased.
    assertThat(getTestDurationMins() / NUM_STEPS).isGreaterThanOrEqualTo(3);

    // Pre-generate each node's genesis (the cluster only generates it for nodes that don't
    // already have one) and raise the block gas limit so the post-Osaka large-transaction test
    // has room in a block.
    final List<BesuNode> allNodes = List.of(minerNode1, minerNode2, minerNode3, minerNode4);
    for (final BesuNode node : allNodes) {
      raiseGenesisBlockGasLimit(node, allNodes);
    }

    cluster.start(minerNode1, minerNode2, minerNode3, minerNode4);

    cluster.verify(blockchain.reachesHeight(minerNode1, 1, 85));

    // Setup
    //    Deploy a contract that we'll invoke periodically to ensure state
    //    is correct during the test, especially after stopping nodes and
    //    applying new forks.
    SimpleStorage simpleStorageContract =
        minerNode1.execute(contractTransactions.createSmartContract(SimpleStorage.class));

    // Capture this early deploy transaction (in a low block number) so we can later verify a
    // late-joining snap-sync node can resolve it by hash.
    final String earlyContractDeployTxHash =
        simpleStorageContract.getTransactionReceipt().orElseThrow().getTransactionHash();

    // Create another instance of the contract referencing the same contract address but on the
    // archive node. This contract instance should be able to query state from the beginning of
    // the test
    SimpleStorage simpleStorageArchive =
        minerNode2.execute(contractTransactions.createSmartContract(SimpleStorage.class));
    simpleStorageArchive.setContractAddress(simpleStorageContract.getContractAddress());

    // Check the contract address is as expected for this sender & nonce
    contractVerifier
        .validTransactionReceipt("0x42699a7612a82f1d9c36148af9c77354759b210b")
        .verify(simpleStorageContract);

    // Pre-EVM-upgrade tests
    // Note we don't test every single fork, partly to keep the test from being to long, and partly
    // to exercise a few real-world upgrade paths that enterprises might follow

    // Before upgrading to shanghai, try creating a shanghai-evm contract and check that
    // the transaction fails
    try {
      minerNode1.execute(contractTransactions.createSmartContract(SimpleStorageShanghai.class));
      Assertions.fail("Shanghai transaction should not be executed on a pre-shanghai chain");
    } catch (RuntimeException e) {
      assertThat(e.getMessage())
          .contains(
              "Revert reason: 'Transaction processing could not be completed due to an exception (Invalid opcode: 0x5f)'");
    }

    // Before upgrading to osaka, try creating an osaka-evm contract and check that it fails
    try {
      minerNode1.execute(contractTransactions.createSmartContract(SimpleStorageOsaka.class));
      Assertions.fail("Osaka transaction should not be executed on a pre-osaka chain");
    } catch (RuntimeException e) {
      assertThat(e.getMessage())
          .contains(
              "Revert reason: 'Transaction processing could not be completed due to an exception (Invalid opcode:");
    }

    // Should initially be set to 0
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(0));

    // Set to something new
    simpleStorageContract.set(BigInteger.valueOf(101)).send();

    // archiveChainHeight will be captured just before set(201) where value is verified 101.
    // Using a block near the London upgrade is more reliable than a very early block because
    // the archive migration is guaranteed to have processed it by the time we query.
    BigInteger archiveChainHeight;

    // Check the state of the contract has updated correctly. We'll set & get this several times
    // during the test
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(101));

    // Step 1
    // Run for the configured time period, periodically checking that
    // the chain is progressing as expected
    BigInteger chainHeight = minerNode1.execute(ethTransactions.blockNumber());
    assertThat(chainHeight.compareTo(BigInteger.ZERO)).isGreaterThanOrEqualTo(1);
    BigInteger lastChainHeight = chainHeight;

    Instant startTime = Instant.now();
    Instant nextStepEndTime = startTime.plus(getTestDurationMins() / NUM_STEPS, ChronoUnit.MINUTES);

    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());

      // With 1-second block period chain height should have moved on by at least 50 blocks
      assertThat(chainHeight.compareTo(lastChainHeight.add(BigInteger.valueOf(50))))
          .isGreaterThanOrEqualTo(1);
      lastChainHeight = chainHeight;
    }
    Instant previousStepEndTime = Instant.now();

    // Step 2
    // Stop one of the nodes, check that the chain continues mining
    // blocks
    LOG.info("Stopping node 4 to check the chain continues mining (albeit more slowly)");
    stopNode(minerNode4);

    nextStepEndTime =
        previousStepEndTime.plus(getTestDurationMins() / NUM_STEPS, ChronoUnit.MINUTES);

    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());

      // Chain height should have moved on by at least 5 blocks
      assertThat(chainHeight.compareTo(lastChainHeight.add(BigInteger.valueOf(20))))
          .isGreaterThanOrEqualTo(1);
      lastChainHeight = chainHeight;
    }
    previousStepEndTime = Instant.now();

    // Step 3
    // Stop another one of the nodes, check that the chain now stops
    // mining blocks
    LOG.info("Stopping node 3 to check that the chain stalls");
    stopNode(minerNode3);

    chainHeight = minerNode1.execute(ethTransactions.blockNumber());
    lastChainHeight = chainHeight;

    // Leave the chain stalled for 1 minute. Check no new blocks are mined. Then
    // resume the other validators.
    nextStepEndTime = previousStepEndTime.plus(1, ChronoUnit.MINUTES);
    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());

      // Chain height should not have moved on
      assertThat(chainHeight.equals(lastChainHeight)).isTrue();
    }

    // Step 4
    // Restart both of the stopped nodes. Check that the chain resumes
    // mining blocks
    LOG.info("Starting node 3 and node 4 to ensure the chain resumes mining new blocks");
    startNode(minerNode3);
    startNode(minerNode4);

    previousStepEndTime = Instant.now();

    // This step gives the stalled chain time to re-sync and agree on the next BFT round
    chainHeight = minerNode1.execute(ethTransactions.blockNumber());
    nextStepEndTime =
        previousStepEndTime.plus((getTestDurationMins() / NUM_STEPS), ChronoUnit.MINUTES);
    lastChainHeight = chainHeight;

    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());
      lastChainHeight = chainHeight;
    }
    previousStepEndTime = Instant.now();

    // By this loop it should be producing blocks again
    nextStepEndTime =
        previousStepEndTime.plus(getTestDurationMins() / NUM_STEPS, ChronoUnit.MINUTES);

    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());

      // Chain height should have moved on by at least 1 block
      assertThat(chainHeight.compareTo(lastChainHeight.add(BigInteger.valueOf(1))))
          .isGreaterThanOrEqualTo(1);
      lastChainHeight = chainHeight;
    }

    LOG.info("Updating the value in the smart contract from 101 to 201");
    // Update our smart contract before upgrading from berlin to london
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(101));
    // Capture archiveChainHeight here: value is verified 101, and this recent block is well
    // within the archive migration window by the time the archive check runs at the end of the test
    archiveChainHeight = minerNode1.execute(ethTransactions.blockNumber());
    simpleStorageContract.set(BigInteger.valueOf(201)).send();
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(201));

    LOG.info(
        "Upgrading the entire chain to the London fork one node at a time. The genesis for each node will be updated to londonBlock = "
            + lastChainHeight.intValue()
            + 120);
    // Upgrade the chain from berlin to london in 120 blocks time
    int londonBlockNumber = lastChainHeight.intValue() + 120;
    upgradeToLondon(minerNode1, minerNode2, minerNode3, minerNode4, londonBlockNumber);

    minerNode4.verify(blockchain.minimumHeight(londonBlockNumber, 180));

    previousStepEndTime = Instant.now();

    chainHeight = minerNode1.execute(ethTransactions.blockNumber());
    nextStepEndTime =
        previousStepEndTime.plus(getTestDurationMins() / NUM_STEPS, ChronoUnit.MINUTES);
    lastChainHeight = chainHeight;

    // Allow the chain to restart mining blocks
    Thread.sleep(THREE_MINUTES);

    while (System.currentTimeMillis() < nextStepEndTime.toEpochMilli()) {
      Thread.sleep(ONE_MINUTE);
      chainHeight = minerNode1.execute(ethTransactions.blockNumber());

      // Chain height should have moved on by at least 50 blocks
      assertThat(chainHeight.compareTo(lastChainHeight.add(BigInteger.valueOf(50))))
          .isGreaterThanOrEqualTo(1);
      lastChainHeight = chainHeight;
    }

    LOG.info(
        "Chain has successfully upgraded to the London fork. Checking the contract state is correct");
    // Check that the state of our smart contract is still correct
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(201));

    // Update it once more to check new transactions are mined OK
    simpleStorageContract.set(BigInteger.valueOf(301)).send();
    assertThat(simpleStorageContract.get().send()).isEqualTo(BigInteger.valueOf(301));

    // Upgrade the chain to shanghai in 120 seconds, then deploy a shanghai-era contract to verify
    Instant shanghaiUpgradeStartTime = Instant.now();
    upgradeToFork(
        "shanghai",
        shanghaiUpgradeStartTime.getEpochSecond() + 120,
        minerNode1,
        minerNode2,
        minerNode3,
        minerNode4);

    cluster.verify(blockchain.reachesHeight(minerNode4, 1, 180));

    // Check if 120 seconds have passed since the shanghai upgrade and wait otherwise
    while (Instant.now().getEpochSecond() < shanghaiUpgradeStartTime.getEpochSecond() + 130) {
      Thread.sleep(TEN_SECONDS);
    }

    LOG.info(
        "Deploying a smart contract that should only work if the chain is running on the shanghai fork");
    SimpleStorageShanghai simpleStorageContractShanghai =
        minerNode1.execute(contractTransactions.createSmartContract(SimpleStorageShanghai.class));

    assertThat(simpleStorageContractShanghai.getContractAddress()).isNotNull();

    // Verify standard storage works under shanghai
    assertThat(simpleStorageContractShanghai.get().send()).isEqualTo(BigInteger.ZERO);
    simpleStorageContractShanghai.set(BigInteger.valueOf(111)).send();
    assertThat(simpleStorageContractShanghai.get().send()).isEqualTo(BigInteger.valueOf(111));

    // Upgrade the chain to osaka in 120 seconds. Then try to deploy osaka-era contracts
    Instant osakaUpgradeStartTime = Instant.now();
    upgradeToFork(
        "osaka",
        node -> updateGenesisConfigToOsaka(node, osakaUpgradeStartTime.getEpochSecond() + 120),
        minerNode1,
        minerNode2,
        minerNode3,
        minerNode4);

    cluster.verify(blockchain.reachesHeight(minerNode4, 1, 180));

    // Check if 120 seconds have passed since the osaka upgrade and wait otherwise
    while (Instant.now().getEpochSecond() < osakaUpgradeStartTime.getEpochSecond() + 130) {
      Thread.sleep(TEN_SECONDS);
    }

    LOG.info(
        "Deploying a smart contract that should only work if the chain is running on the osaka fork");
    SimpleStorageOsaka simpleStorageContractOsaka =
        minerNode1.execute(contractTransactions.createSmartContract(SimpleStorageOsaka.class));

    assertThat(simpleStorageContractOsaka.getContractAddress()).isNotNull();

    // Verify standard storage works under osaka
    assertThat(simpleStorageContractOsaka.get().send()).isEqualTo(BigInteger.ZERO);
    simpleStorageContractOsaka.set(BigInteger.valueOf(123)).send();
    assertThat(simpleStorageContractOsaka.get().send()).isEqualTo(BigInteger.valueOf(123));

    // Verify TSTORE/TLOAD (EIP-1153 transient storage) by sending a transaction and checking
    // it succeeds. testTransientStorage is non-view (uses TSTORE), so send() returns a receipt.
    assertThat(
            simpleStorageContractOsaka
                .testTransientStorage(BigInteger.valueOf(99))
                .send()
                .getStatus())
        .isEqualTo("0x1");

    LOG.info("Testing EIP-7702 type 4 transaction (code delegation) under the osaka fork");
    // richBenefactorTwo is the authorizer; richBenefactorThree sponsors the type-4 transaction.
    // Neither account has been used as a sender in this test, so both have nonce 0.
    final SECP256K1 secp256k1 = new SECP256K1();
    final Bytes authorizerPrivateKey =
        Bytes.fromHexString("c87509a1c067bbde78beb793e6fa76530b6382a4c0241e5e4a9ec0a0f44dc0d3");
    final Bytes sponsorPrivateKey =
        Bytes.fromHexString("ae6ae8e5ccbfb04590405997ee2d52d2b330726137b875053c36d94e974d162f");
    final Address authorizerAddress =
        Address.fromHexString("627306090abaB3A6e1400e9345bC60c78a8BEf57");
    final Address delegationTarget =
        Address.fromHexString(simpleStorageContractOsaka.getContractAddress());

    final CodeDelegation codeDelegation =
        org.hyperledger.besu.ethereum.core.CodeDelegation.builder()
            .chainId(BigInteger.valueOf(4))
            .address(delegationTarget)
            .nonce(0)
            .signAndBuild(
                secp256k1.createKeyPair(
                    secp256k1.createPrivateKey(authorizerPrivateKey.toUnsignedBigInteger())));

    final KeyPair sponsorKeyPair =
        secp256k1.createKeyPair(
            secp256k1.createPrivateKey(sponsorPrivateKey.toUnsignedBigInteger()));

    final Transaction eip7702Tx =
        Transaction.builder()
            .type(TransactionType.DELEGATE_CODE)
            .chainId(BigInteger.valueOf(4))
            .nonce(0)
            .maxPriorityFeePerGas(Wei.of(1_000_000_000))
            .maxFeePerGas(Wei.fromHexString("0x02540BE400"))
            .gasLimit(100_000)
            .to(authorizerAddress)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .accessList(List.of())
            .codeDelegations(List.of(codeDelegation))
            .signAndBuild(sponsorKeyPair);

    final String eip7702TxHash =
        minerNode1.execute(ethTransactions.sendRawTransaction(eip7702Tx.encoded().toHexString()));

    // Wait for the EIP-7702 transaction to be mined
    Optional<TransactionReceipt> eip7702Receipt = Optional.empty();
    final long eip7702WaitStart = System.currentTimeMillis();
    while (eip7702Receipt.isEmpty() && System.currentTimeMillis() - eip7702WaitStart < 30_000) {
      Thread.sleep(TEN_SECONDS);
      eip7702Receipt = minerNode1.execute(ethTransactions.getTransactionReceipt(eip7702TxHash));
    }
    assertThat(eip7702Receipt).isPresent();

    // Verify the authorizer's code is now the delegation designator: ef0100 + target address
    final Account authorizerAccount = accounts.getSecondaryBenefactor();
    final Bytes authorizerCode = minerNode1.execute(ethTransactions.getCode(authorizerAccount));
    final Bytes expectedDelegationCode =
        Bytes.concatenate(Bytes.fromHexString("ef0100"), delegationTarget.getBytes());
    assertThat(authorizerCode).isEqualTo(expectedDelegationCode);

    // Osaka introduced the EIP-7825 per-transaction gas limit cap (16,777,216 gas). The Osaka
    // genesis update set the BFT pertxgaslimit option to raise that cap
    LOG.info(
        "Submitting a {} gas transaction, above the default Osaka per-transaction cap of ~16.7M",
        LARGE_TX_GAS_LIMIT);
    // A plain EOA recipient with no code. Deliberately NOT authorizerAddress: the EIP-7702 step
    // above installed delegated code there, so an empty-calldata value transfer to it would
    // execute the (non-payable) delegate contract and revert (receipt status 0x0) instead of
    // performing a simple transfer. This transaction only needs to be a normal transaction whose
    // gas limit exceeds the Osaka default cap, so a value transfer to an unused account suffices.
    final Address largeTxRecipient =
        Address.fromHexString("0x00000000000000000000000000000000000fa17e");
    final Transaction largeGasTx =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(BigInteger.valueOf(4))
            .nonce(1)
            .maxPriorityFeePerGas(Wei.of(1000))
            .maxFeePerGas(Wei.of(1000))
            .gasLimit(LARGE_TX_GAS_LIMIT)
            .to(largeTxRecipient)
            .value(Wei.of(1))
            .payload(Bytes.EMPTY)
            .accessList(List.of())
            .signAndBuild(sponsorKeyPair);

    final String largeGasTxHash =
        minerNode1.execute(ethTransactions.sendRawTransaction(largeGasTx.encoded().toHexString()));

    Optional<TransactionReceipt> largeGasTxReceipt = Optional.empty();
    final long largeTxWaitStart = System.currentTimeMillis();
    while (largeGasTxReceipt.isEmpty() && System.currentTimeMillis() - largeTxWaitStart < 60_000) {
      Thread.sleep(TEN_SECONDS);
      largeGasTxReceipt = minerNode1.execute(ethTransactions.getTransactionReceipt(largeGasTxHash));
    }
    assertThat(largeGasTxReceipt).isPresent();
    assertThat(largeGasTxReceipt.get().getStatus()).isEqualTo("0x1");

    // The override should raise the cap, not remove it, so a transaction above pertxgaslimit is
    // still rejected.
    LOG.info("Checking a transaction above the overridden per-transaction cap is still rejected");
    final Transaction overCapTx =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(BigInteger.valueOf(4))
            .nonce(2)
            .maxPriorityFeePerGas(Wei.of(1000))
            .maxFeePerGas(Wei.of(1000))
            .gasLimit(OSAKA_PER_TX_GAS_LIMIT_OVERRIDE + 1)
            .to(largeTxRecipient)
            .value(Wei.of(1))
            .payload(Bytes.EMPTY)
            .accessList(List.of())
            .signAndBuild(sponsorKeyPair);
    try {
      minerNode1.execute(ethTransactions.sendRawTransaction(overCapTx.encoded().toHexString()));
      Assertions.fail("Transaction above the pertxgaslimit override should have been rejected");
    } catch (RuntimeException e) {
      assertThat(e.getMessage()).containsIgnoringCase("gas limit");
    }

    // Deploy the high-gas contract on Osaka and confirm a compute-heavy transaction both is
    // admitted (pertxgaslimit raises the EIP-7825 admission cap) and executes to completion above
    // 2^24. Osaka has no EIP-8037 execution cap, so this is a control: it must pass regardless of
    // later forks. The same contract is reused after the Amsterdam upgrade, which also checks it
    // survives the fork.
    final Address sponsorAddress = Address.extract(sponsorKeyPair.getPublicKey());
    final HighGasTxnsContract highGasContract =
        minerNode1.execute(contractTransactions.createSmartContract(HighGasTxnsContract.class));
    assertThat(highGasContract.getContractAddress()).isNotNull();

    LOG.info("Osaka: running a transaction that consumes more than 2^24 gas on execution");
    final TransactionReceipt osakaBurnReceipt =
        sendHighGasBurnTransaction(
            minerNode1, sponsorAddress, sponsorKeyPair, highGasContract.getContractAddress());
    assertThat(osakaBurnReceipt.getStatus()).isEqualTo("0x1");
    assertThat(osakaBurnReceipt.getGasUsed())
        .as(
            "Osaka has no execution cap, so this compute transaction should burn far more than 2^24 (%s)",
            TX_MAX_EXECUTION_GAS_LIMIT)
        .isGreaterThan(EXECUTION_ABOVE_CAP_THRESHOLD);

    // Upgrade the chain to Amsterdam. The pertxgaslimit override set at Osaka persists in the
    // genesis, so it stays in force here and keeps overriding any fork-specific/EIP-specific gas
    // limits. EIP-8037 adds a 2^24 cap on *execution* gas, separate from the admission caps, so
    // re-running the same compute transaction on the same contract confirms the BFT override also
    // reaches that cap.
    final Instant amsterdamUpgradeStartTime = Instant.now();
    upgradeToFork(
        "amsterdam",
        amsterdamUpgradeStartTime.getEpochSecond() + 120,
        minerNode1,
        minerNode2,
        minerNode3,
        minerNode4);

    cluster.verify(blockchain.reachesHeight(minerNode4, 1, 180));

    while (Instant.now().getEpochSecond() < amsterdamUpgradeStartTime.getEpochSecond() + 130) {
      Thread.sleep(TEN_SECONDS);
    }

    LOG.info(
        "Amsterdam: running a transaction that must consume more than the EIP-8037 2^24 "
            + "execution-gas cap");
    final TransactionReceipt amsterdamBurnReceipt =
        sendHighGasBurnTransaction(
            minerNode1, sponsorAddress, sponsorKeyPair, highGasContract.getContractAddress());
    assertThat(amsterdamBurnReceipt.getStatus()).isEqualTo("0x1");

    // Ensure that not only was a large transaction admitted by the node, it was also able to
    // execute and consume the configured max gas limit, not the Amsterdam fork limit
    assertThat(amsterdamBurnReceipt.getGasUsed())
        .as("execution gas used must exceed the EIP-8037 2^24 cap (%s)", TX_MAX_EXECUTION_GAS_LIMIT)
        .isGreaterThan(EXECUTION_ABOVE_CAP_THRESHOLD);

    // Archive node test. Check the state of the contract when it was first updated in the test
    LOG.info(
        "Checking that the archive node shows us the original smart contract value if we set a historic block number");
    // Wait for the archive node to fully sync to the current chain height before querying
    // historical state. The archive was restarted during the Shanghai and Osaka upgrades, so
    // without this wait it may not yet have processed all blocks and could return stale state.
    BigInteger currentChainHeight = minerNode1.execute(ethTransactions.blockNumber());
    minerNode2.verify(blockchain.minimumHeight(currentChainHeight.intValue(), 180));
    simpleStorageArchive.setDefaultBlockParameter(
        DefaultBlockParameter.valueOf(archiveChainHeight));
    assertThat(simpleStorageArchive.get().send()).isEqualTo(BigInteger.valueOf(101));

    try {
      simpleStorageContract.setDefaultBlockParameter(
          DefaultBlockParameter.valueOf(archiveChainHeight));
      // Should throw ContractCallException because a non-archive node can't satisfy this request
      simpleStorageContract.get().send();
      Assertions.fail("Request for historic state from non-archive node should have failed");
    } catch (ContractCallException e) {
      // Ignore
    }

    // Snap-sync regression check: a brand-new node must be able to snap-sync this QBFT/IBFT2 chain
    // and then serve historic block and transaction queries. We deliberately do NOT check historic
    // state (eth_call/getBalance at old blocks) - that needs an archive node.
    verifySnapSyncNodeRetrievesHistoricData(minerNode1, earlyContractDeployTxHash);
  }

  // Sends a compute-heavy transaction to HighGasTxnsContract.burnDownTo with the full pertxgaslimit
  // gas limit, as a raw transaction so the gas limit is controlled explicitly. The nonce is looked
  // up live so the call can be reused across forks without tracking the sponsor's nonce by hand.
  // Returns the mined receipt (its gasUsed reveals whether execution ran above the EIP-8037 2^24
  // cap).
  private TransactionReceipt sendHighGasBurnTransaction(
      final BesuNode node,
      final Address sponsorAddress,
      final KeyPair sponsorKeyPair,
      final String contractAddress)
      throws Exception {
    final BigInteger nonce =
        node.execute(ethTransactions.getTransactionCount(sponsorAddress.toHexString()));
    final Function burnFn =
        new Function("burnDownTo", List.of(new Uint256(BURN_RESERVE_GAS)), List.of());
    final Transaction burnTx =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(BigInteger.valueOf(4))
            .nonce(nonce.longValueExact())
            .maxPriorityFeePerGas(Wei.of(1000))
            .maxFeePerGas(Wei.of(1000))
            .gasLimit(OSAKA_PER_TX_GAS_LIMIT_OVERRIDE) // 40M, the overridden per-transaction cap
            .to(Address.fromHexString(contractAddress))
            .value(Wei.ZERO)
            .payload(Bytes.fromHexString(FunctionEncoder.encode(burnFn)))
            .accessList(List.of())
            .signAndBuild(sponsorKeyPair);

    final String burnTxHash =
        node.execute(ethTransactions.sendRawTransaction(burnTx.encoded().toHexString()));

    Optional<TransactionReceipt> burnReceipt = Optional.empty();
    final long burnWaitStart = System.currentTimeMillis();
    while (burnReceipt.isEmpty() && System.currentTimeMillis() - burnWaitStart < 120_000) {
      Thread.sleep(TEN_SECONDS);
      burnReceipt = node.execute(ethTransactions.getTransactionReceipt(burnTxHash));
    }
    assertThat(burnReceipt).isPresent();
    return burnReceipt.get();
  }

  private void verifySnapSyncNodeRetrievesHistoricData(
      final BesuNode chainSourceNode, final String earlyTxHash) throws Exception {
    LOG.info("Starting a new SNAP-sync node to verify historic block/transaction retrieval");

    // A late-joining Bonsai snap node. It must use the same (fork-updated) genesis as the running
    // chain, so copy it from an existing validator rather than regenerating a fresh one.
    final BesuNode snapNode = besu.createSnapSyncNode("snapNode");
    snapNode.setGenesisConfig(chainSourceNode.getGenesisConfig().orElseThrow());

    cluster.addNode(snapNode);

    // Wait for the snap node to catch up to the chain head reached by the validators.
    final BigInteger head = chainSourceNode.execute(ethTransactions.blockNumber());
    snapNode.verify(blockchain.minimumHeight(head.intValue(), 180));

    // SNAP2 sets the head before it back-fills the older blocks
    WaitUtils.waitFor(
        120,
        () -> {
          assertThat(
                  snapNode.execute(
                      ethTransactions.block(DefaultBlockParameter.valueOf(BigInteger.ONE))))
              .isNotNull();
          assertThat(snapNode.execute(ethTransactions.getTransactionReceipt(earlyTxHash)))
              .isPresent();
        });

    // 1) Historic block retrieval: block 1 must be present and identical to the validator's copy.
    final org.web3j.protocol.core.methods.response.EthBlock.Block snapBlock1 =
        snapNode.execute(ethTransactions.block(DefaultBlockParameter.valueOf(BigInteger.ONE)));
    final org.web3j.protocol.core.methods.response.EthBlock.Block sourceBlock1 =
        chainSourceNode.execute(
            ethTransactions.block(DefaultBlockParameter.valueOf(BigInteger.ONE)));
    assertThat(snapBlock1).isNotNull();
    assertThat(snapBlock1.getHash()).isEqualTo(sourceBlock1.getHash());
    assertThat(snapBlock1.getNumber()).isEqualTo(BigInteger.ONE);

    // 2) Historic transaction retrieval: because the snap node was started with transaction
    // indexing enabled, an early transaction must resolve by hash, via both
    // eth_getTransactionByHash and eth_getTransactionReceipt.
    final Optional<org.web3j.protocol.core.methods.response.Transaction> historicTx =
        snapNode.execute(ethTransactions.getTransactionByHash(earlyTxHash));
    assertThat(historicTx).isPresent();
    assertThat(historicTx.get().getHash()).isEqualTo(earlyTxHash);

    final Optional<TransactionReceipt> historicReceipt =
        snapNode.execute(ethTransactions.getTransactionReceipt(earlyTxHash));
    assertThat(historicReceipt).isPresent();
    assertThat(historicReceipt.get().getTransactionHash()).isEqualTo(earlyTxHash);
  }

  private static void updateGenesisConfigToLondon(
      final BesuNode minerNode, final boolean zeroBaseFeeEnabled, final int blockNumber) {

    if (minerNode.getGenesisConfig().isPresent()) {
      final ObjectNode genesisConfigNode =
          JsonUtil.objectNodeFromString(minerNode.getGenesisConfig().get());
      final ObjectNode config = (ObjectNode) genesisConfigNode.get("config");
      config.put("londonBlock", blockNumber);
      config.put("zeroBaseFee", zeroBaseFeeEnabled);
      minerNode.setGenesisConfig(genesisConfigNode.toString());
    }
  }

  // Activates a timestamp-based fork (everything after London) by setting <forkName>Time in the
  // genesis config. Forks that need no change beyond their activation time (e.g. shanghai,
  // amsterdam) use this directly; a fork with a fork-specific genesis change (osaka) uses its own
  // updater.
  private static void updateGenesisConfigForkTime(
      final BesuNode minerNode, final String forkName, final long forkActivationTime) {

    if (minerNode.getGenesisConfig().isPresent()) {
      final ObjectNode genesisConfigNode =
          JsonUtil.objectNodeFromString(minerNode.getGenesisConfig().get());
      final ObjectNode config = (ObjectNode) genesisConfigNode.get("config");
      config.put(forkName + "Time", forkActivationTime);
      minerNode.setGenesisConfig(genesisConfigNode.toString());
    }
  }

  // Osaka introduces the EIP-7825 per-transaction gas cap (16,777,216 gas); set pertxgaslimit to
  // raise it for the high-gas transaction tests. pertxgaslimit persists in the genesis across later
  // forks, so only the Osaka upgrade (the first fork where a per-transaction cap applies) sets it.
  private static void updateGenesisConfigToOsaka(final BesuNode minerNode, final long osakaTime) {
    if (minerNode.getGenesisConfig().isPresent()) {
      final ObjectNode genesisConfigNode =
          JsonUtil.objectNodeFromString(minerNode.getGenesisConfig().get());
      final ObjectNode config = (ObjectNode) genesisConfigNode.get("config");
      config.put("osakaTime", osakaTime);
      final String bftConfigKey = config.has("qbft") ? "qbft" : "ibft2";
      ((ObjectNode) config.get(bftConfigKey)).put("pertxgaslimit", OSAKA_PER_TX_GAS_LIMIT_OVERRIDE);
      minerNode.setGenesisConfig(genesisConfigNode.toString());
    }
  }

  /** Pre-generates the node's genesis and sets the block gas limit */
  private static void raiseGenesisBlockGasLimit(
      final BesuNode node, final List<BesuNode> allNodes) {
    final Optional<String> genesis = node.getGenesisConfigProvider().create(allNodes);
    assertThat(genesis).isPresent();
    final ObjectNode genesisNode = JsonUtil.objectNodeFromString(genesis.get());
    genesisNode.put("gasLimit", "0x" + Long.toHexString(SOAK_BLOCK_GAS_LIMIT));
    node.setGenesisConfig(genesisNode.toString());
  }

  private void upgradeToLondon(
      final BesuNode minerNode1,
      final BesuNode minerNode2,
      final BesuNode minerNode3,
      final BesuNode minerNode4,
      final int londonBlockNumber)
      throws InterruptedException {
    upgradeToFork(
        "london",
        node -> updateGenesisConfigToLondon(node, true, londonBlockNumber),
        minerNode1,
        minerNode2,
        minerNode3,
        minerNode4);
  }

  // Upgrades to a timestamp-activated fork that needs no change beyond its activation time (e.g.
  // shanghai, amsterdam). Forks with a fork-specific genesis change (osaka) pass their own updater
  // to the Consumer overload below instead.
  private void upgradeToFork(
      final String forkName, final long forkActivationTime, final BesuNode... nodes)
      throws InterruptedException {
    upgradeToFork(
        forkName, node -> updateGenesisConfigForkTime(node, forkName, forkActivationTime), nodes);
  }

  // Upgrades each node to a fork in turn: stop it, apply the fork-specific genesis change, start it
  // again. Nodes are upgraded one at a time, in the order given, as a rolling upgrade.
  private void upgradeToFork(
      final String forkName, final Consumer<BesuNode> genesisUpdater, final BesuNode... nodes)
      throws InterruptedException {
    for (final BesuNode node : nodes) {
      LOG.info("Upgrading {} to {} fork", node.getName(), forkName);
      stopNode(node);
      genesisUpdater.accept(node);
      startNode(node);
    }
  }

  // Start a node with a delay before returning to give it time to start
  private void startNode(final BesuNode node) throws InterruptedException {
    cluster.startNode(node);
    Thread.sleep(TEN_SECONDS);
  }

  // Stop a node with a delay before returning to give it time to stop
  private void stopNode(final BesuNode node) throws InterruptedException {
    cluster.stopNode(node);
    Thread.sleep(TEN_SECONDS);
  }

  @AfterEach
  @Override
  public void tearDownAcceptanceTestBase() {
    cluster.stop();
    super.tearDownAcceptanceTestBase();
  }
}
