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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.JsonUtil;
import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.calltrace.CallTracer;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.prestate.PrestateTracer;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.prestate.PrestateTracerResult;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.ExecutionContextTestFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.debug.TraceOptions;
import org.hyperledger.besu.ethereum.debug.TracerType;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * EIP-8151 {@code ecRecover} under the tracers, on real Bogota execution: the call tracer reports
 * the gas the precompile charges for the recovered account, and the prestate tracer records that
 * account, so replaying the transaction on its prestate alone gives the same result.
 */
class Eip8151TracingTest {

  private static final String GENESIS_RESOURCE =
      "/org/hyperledger/besu/ethereum/mainnet/genesis-bp-it.json";
  private static final BigInteger CHAIN_ID = BigInteger.valueOf(42);
  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();
  private static final KeyPair SENDER =
      keyPair("0x8151000000000000000000000000000000000000000000000000000000000001");
  private static final KeyPair SIGNER_KEY =
      keyPair("0x8151000000000000000000000000000000000000000000000000000000000002");
  private static final Address SIGNER = Address.extract(SIGNER_KEY.getPublicKey());
  private static final Address CALLER =
      Address.fromHexString("0x0000000000000000000000000000000000815100");
  private static final Address DELEGATE =
      Address.fromHexString("0x0000000000000000000000000000000000815101");
  private static final Bytes32 DIGEST = Bytes32.wrap(Hash.hash(Bytes.of(8, 1, 5, 1)).getBytes());

  /**
   * Copies the call data to memory, STATICCALLs ecRecover with it and returns what ecRecover
   * returned: CALLDATASIZE PUSH0 PUSH0 CALLDATACOPY, PUSH1 32 PUSH0 CALLDATASIZE PUSH0 PUSH1 1 GAS
   * STATICCALL POP, RETURNDATASIZE PUSH0 PUSH0 RETURNDATACOPY, RETURNDATASIZE PUSH0 RETURN.
   */
  private static final Bytes CALLER_CODE =
      Bytes.fromHexString("0x365f5f3760205f365f60015afa503d5f5f3e3d5ff3");

  private static final Bytes RUNNABLE_CODE = Bytes.fromHexString("0x60006000f3");

  enum Signer {
    /** Contract code fails the code check, so ecRecover returns empty output. */
    CONTRACT_CODE(RUNNABLE_CODE, false),
    /** EIP-7851's ECDSA-disabled delegation fails the code check too. */
    ECDSA_DISABLED_DELEGATION(
        Bytes.concatenate(Bytes.fromHexString("0xef0101"), DELEGATE.getBytes()), false),
    /** An EIP-7702 delegation passes it. */
    DELEGATION(Bytes.concatenate(Bytes.fromHexString("0xef0100"), DELEGATE.getBytes()), true),
    /** An account with a balance and no code passes it. */
    BALANCE_ONLY(Bytes.EMPTY, true),
    /** An account that does not exist reads as empty code. */
    NO_ACCOUNT(null, true);

    private final Bytes code;
    private final boolean recovered;

    Signer(final Bytes code, final boolean recovered) {
      this.code = code;
      this.recovered = recovered;
    }
  }

  static Stream<Arguments> signers() {
    return Stream.of(Signer.values())
        .flatMap(signer -> Stream.of(Arguments.of(signer, false), Arguments.of(signer, true)));
  }

  /**
   * The signer is read whatever the code check decides. When the check refuses it, the output is
   * empty and names no account, so only the read puts the signer's code in the prestate.
   */
  @ParameterizedTest(name = "{0}, signer in the access list: {1}")
  @MethodSource("signers")
  void tracesTheRecoveredSigner(final Signer signer, final boolean warm) {
    final ExecutionContextTestFixture chain = chain(genesisAlloc(signer));
    final ProtocolSpec spec = spec(chain);
    final Transaction tx = transaction(input(signature()), warm);
    final Bytes expectedOutput =
        signer.recovered ? Bytes32.leftPad(SIGNER.getBytes()) : Bytes.EMPTY;
    final GasCalculator gas = spec.getGasCalculator();
    final long codeCheck =
        (warm ? gas.getWarmStorageReadCost() : gas.getColdAccountAccessCost())
            + gas.getWarmStorageReadCost();

    final TransactionProcessingResult result = process(chain, tx, OperationTracer.NO_TRACING);
    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.getOutput()).isEqualTo(expectedOutput);

    final CallTracerResult ecRecoverCall = ecRecoverCall(chain, tx);
    assertThat(Long.decode(ecRecoverCall.getGasUsed())).isEqualTo(3_000L + codeCheck);
    assertThat(outputOf(ecRecoverCall)).isEqualTo(expectedOutput);

    final Map<String, PrestateTracerResult.Account> prestate = prestate(chain, tx);
    if (signer.code == null) {
      assertThat(prestate).doesNotContainKey(SIGNER.toHexString());
    } else {
      final PrestateTracerResult.Account traced = prestate.get(SIGNER.toHexString());
      assertThat(traced).isNotNull();
      assertThat(traced.code()).isEqualTo(signer.code.isEmpty() ? null : signer.code.toHexString());
    }
    assertReplaysTheSameOnItsPrestate(tx, prestate, result);
  }

  /** A signature that recovers no account reads no account and costs only the base fee. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("signersWithAnAccount")
  void tracesNoSignerForAFailedRecovery(final Signer signer) {
    final ExecutionContextTestFixture chain = chain(genesisAlloc(signer));
    final Bytes badInput =
        Bytes.concatenate(input(signature()).slice(0, 64), Bytes.wrap(new byte[64]));
    final Transaction tx = transaction(badInput, false);

    final TransactionProcessingResult result = process(chain, tx, OperationTracer.NO_TRACING);
    assertThat(result.isSuccessful()).isTrue();
    assertThat(result.getOutput()).isEqualTo(Bytes.EMPTY);

    final CallTracerResult ecRecoverCall = ecRecoverCall(chain, tx);
    assertThat(Long.decode(ecRecoverCall.getGasUsed())).isEqualTo(3_000L);
    assertThat(outputOf(ecRecoverCall)).isEqualTo(Bytes.EMPTY);

    final Map<String, PrestateTracerResult.Account> prestate = prestate(chain, tx);
    assertThat(prestate).doesNotContainKey(SIGNER.toHexString());
    assertReplaysTheSameOnItsPrestate(tx, prestate, result);
  }

  static Stream<Signer> signersWithAnAccount() {
    return Stream.of(Signer.values()).filter(signer -> signer.code != null);
  }

  private static CallTracerResult ecRecoverCall(
      final ExecutionContextTestFixture chain, final Transaction tx) {
    final CallTracer tracer = new CallTracer(false, spec(chain));
    final TransactionProcessingResult result = process(chain, tx, tracer);
    final List<CallTracerResult> calls = tracer.buildResult(tx, result).getCalls();
    assertThat(calls).hasSize(1);
    final CallTracerResult call = calls.getFirst();
    assertThat(call.getType()).isEqualTo("STATICCALL");
    assertThat(Address.fromHexString(call.getTo())).isEqualTo(Address.ECREC);
    return call;
  }

  private static Bytes outputOf(final CallTracerResult call) {
    return call.getOutput() == null ? Bytes.EMPTY : Bytes.fromHexString(call.getOutput());
  }

  private static Map<String, PrestateTracerResult.Account> prestate(
      final ExecutionContextTestFixture chain, final Transaction tx) {
    final PrestateTracer tracer =
        new PrestateTracer(
            new TraceOptions(TracerType.PRESTATE_TRACER, null, Map.of()), spec(chain));
    process(chain, tx, tracer);
    return ((PrestateTracerResult.Prestate) tracer.buildResult()).accounts();
  }

  /** Runs the transaction on a chain whose genesis holds only the traced prestate. */
  private static void assertReplaysTheSameOnItsPrestate(
      final Transaction tx,
      final Map<String, PrestateTracerResult.Account> prestate,
      final TransactionProcessingResult original) {
    final ObjectNode alloc = JsonUtil.createEmptyObjectNode();
    prestate.forEach(
        (address, account) -> {
          final ObjectNode entry = alloc.putObject(address);
          entry.put("balance", account.balance() == null ? "0x0" : account.balance());
          if (account.nonce() != null) {
            entry.put("nonce", "0x" + Long.toHexString(account.nonce()));
          }
          if (account.code() != null) {
            entry.put("code", account.code());
          }
          if (account.storage() != null) {
            final ObjectNode storage = entry.putObject("storage");
            account.storage().forEach(storage::put);
          }
        });

    final TransactionProcessingResult replay =
        process(chain(alloc), tx, OperationTracer.NO_TRACING);

    assertThat(replay.isSuccessful()).isEqualTo(original.isSuccessful());
    assertThat(replay.getOutput()).isEqualTo(original.getOutput());
    assertThat(replay.getEstimateGasUsedByTransaction())
        .isEqualTo(original.getEstimateGasUsedByTransaction());
  }

  private static ObjectNode genesisAlloc(final Signer signer) {
    final ObjectNode alloc = JsonUtil.createEmptyObjectNode();
    alloc
        .putObject(Address.extract(SENDER.getPublicKey()).toHexString())
        .put("balance", "0x3635c9adc5dea00000");
    alloc.putObject(CALLER.toHexString()).put("code", CALLER_CODE.toHexString());
    if (signer.code != null) {
      final ObjectNode signerEntry =
          alloc.putObject(SIGNER.toHexString()).put("balance", "0x1").put("nonce", "0x1");
      if (!signer.code.isEmpty()) {
        signerEntry.put("code", signer.code.toHexString());
      }
    }
    return alloc;
  }

  /** Bogota from genesis, with only the given accounts. */
  private static ExecutionContextTestFixture chain(final ObjectNode alloc) {
    final ObjectNode genesis =
        JsonUtil.objectNodeFromURL(GenesisConfig.class.getResource(GENESIS_RESOURCE), false);
    ((ObjectNode) genesis.get("config")).put("bogotaTime", 0);
    genesis.set("alloc", alloc);
    return ExecutionContextTestFixture.builder(GenesisConfig.fromConfig(genesis))
        .dataStorageFormat(DataStorageFormat.BONSAI)
        .build();
  }

  private static ProtocolSpec spec(final ExecutionContextTestFixture chain) {
    return chain.getProtocolSchedule().getByBlockHeader(chain.getBlockchain().getChainHeadHeader());
  }

  private static TransactionProcessingResult process(
      final ExecutionContextTestFixture chain, final Transaction tx, final OperationTracer tracer) {
    final BlockHeader header = chain.getBlockchain().getChainHeadHeader();
    // A child of the world state's updater that nobody commits, so each run starts at genesis.
    return spec(chain)
        .getTransactionProcessor()
        .processTransaction(
            chain.getStateArchive().getWorldState().updater().updater(),
            header,
            tx,
            header.getCoinbase(),
            tracer,
            (frame, number) -> Hash.ZERO,
            Wei.ZERO);
  }

  private static Transaction transaction(final Bytes input, final boolean signerInAccessList) {
    return new TransactionTestFixture()
        .type(TransactionType.EIP1559)
        .chainId(Optional.of(CHAIN_ID))
        .maxPriorityFeePerGas(Optional.of(Wei.ZERO))
        .maxFeePerGas(Optional.of(Wei.of(1_000_000_000L)))
        .gasLimit(500_000L)
        .to(Optional.of(CALLER))
        .value(Wei.ZERO)
        .payload(input)
        .accessList(
            signerInAccessList ? List.of(new AccessListEntry(SIGNER, List.of())) : List.of())
        .createTransaction(SENDER);
  }

  private static SECPSignature signature() {
    return SIGNATURE_ALGORITHM.sign(DIGEST, SIGNER_KEY);
  }

  /** The ecRecover input: hash, v, r and s, each a 32-byte word. */
  private static Bytes input(final SECPSignature signature) {
    return Bytes.concatenate(
        DIGEST,
        Bytes32.leftPad(Bytes.of(27 + signature.getRecId())),
        UInt256.valueOf(signature.getR()),
        UInt256.valueOf(signature.getS()));
  }

  private static KeyPair keyPair(final String privateKey) {
    return SIGNATURE_ALGORITHM.createKeyPair(
        SIGNATURE_ALGORITHM.createPrivateKey(Bytes32.fromHexString(privateKey)));
  }
}
