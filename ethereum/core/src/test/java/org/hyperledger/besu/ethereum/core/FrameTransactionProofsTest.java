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
package org.hyperledger.besu.ethereum.core;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.crypto.NativeLeanSphincsVerifier;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.precompile.LeanSphincsProtocolVerifier;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;
import org.hyperledger.besu.evm.precompile.Secp256k1ProtocolVerifier;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;

/** EIP-8141: the proofs of a frame transaction are verified once per set of precompiles. */
class FrameTransactionProofsTest {

  private static final Address SENDER = Address.fromHexString("0x5e0d");

  private static final class CountingVerifier extends ProtocolVerifier {
    private final boolean holds;
    private int calls;

    CountingVerifier(final boolean holds) {
      super("COUNTING_VERIFIER", new BogotaGasCalculator(), 0L);
      this.holds = holds;
    }

    @Override
    public boolean verify(final Bytes input) {
      calls++;
      return holds;
    }
  }

  private static PrecompileContractRegistry precompiles(final ProtocolVerifier verifier) {
    final PrecompileContractRegistry precompiles = new PrecompileContractRegistry();
    precompiles.put(Address.SECP256K1_VERIFIER, verifier);
    return precompiles;
  }

  private static Transaction transaction() {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(0)
        .sender(SENDER)
        .frames(
            List.of(
                ProofFrames.secp256k1(SENDER),
                new Frame(
                    Frame.MODE_VERIFY, 0, Optional.empty(), 50_000L, 0L, Wei.ZERO, Bytes.EMPTY)))
        .maxPriorityFeePerGas(Wei.ONE)
        .maxFee(Wei.of(10))
        .build();
  }

  @Test
  void proofsThatHoldAreVerifiedOncePerPrecompiles() {
    final CountingVerifier verifier = new CountingVerifier(true);
    final PrecompileContractRegistry precompiles = precompiles(verifier);
    final Transaction transaction = transaction();

    assertThat(transaction.proofsHoldUnder(precompiles)).isFalse();
    assertThat(transaction.proofsHold()).isFalse();
    assertThat(transaction.verifyProofs(precompiles)).isEmpty();
    assertThat(transaction.verifyProofs(precompiles)).isEmpty();
    assertThat(transaction.proofsHoldUnder(precompiles)).isTrue();
    assertThat(verifier.calls).isEqualTo(1);

    final PrecompileContractRegistry otherPrecompiles = precompiles(verifier);
    assertThat(transaction.proofsHoldUnder(otherPrecompiles)).isFalse();
    assertThat(transaction.proofsHold()).isTrue();
    assertThat(transaction.verifyProofs(otherPrecompiles)).isEmpty();
    assertThat(verifier.calls).isEqualTo(2);
  }

  @Test
  void aProofThatDoesNotHoldIsVerifiedEachTime() {
    final CountingVerifier verifier = new CountingVerifier(false);
    final PrecompileContractRegistry precompiles = precompiles(verifier);
    final Transaction transaction = transaction();

    assertThat(transaction.verifyProofs(precompiles)).hasValue(0);
    assertThat(transaction.verifyProofs(precompiles)).hasValue(0);
    assertThat(transaction.proofsHoldUnder(precompiles)).isFalse();
    assertThat(transaction.proofsHold()).isFalse();
    assertThat(verifier.calls).isEqualTo(2);
  }

  @Test
  void aProofWithoutAProtocolVerifierDoesNotHold() {
    assertThat(transaction().verifyProofs(new PrecompileContractRegistry())).hasValue(0);
  }

  // assets/eip-8141/mixed-signatures.json from ethereum/EIPs at 4f04861db: a secp256k1 proof
  // over the 32-byte signature hash, then a leanSPHINCS proof over the 40-byte one.
  @Test
  void theEipMixedSignatureVectorHoldsEndToEnd() throws IOException {
    final JsonNode vector = readJson("eip8141-mixed-signatures.json");
    final Bytes sigHash = hex(vector, "sigHash");
    final Bytes wideSigHash = hex(vector, "wideSigHash");
    final Transaction transaction = decode(hex(vector, "rawTransaction"));

    assertThat(transaction.getFrameSignatureHash().getBytes()).isEqualTo(sigHash);
    assertThat(transaction.getFrameWideSignatureHash()).isEqualTo(wideSigHash);
    assertThat(transaction.getHash().getBytes()).isEqualTo(hex(vector, "txHash"));
    assertThat(transaction.getPayloadHash().getBytes()).isEqualTo(hex(vector, "payloadHash"));

    final List<Frame> frames = transaction.getFrames().orElseThrow();
    final Frame secp256k1 = frames.get(0);
    final Frame leanSphincs = frames.get(1);
    assertThat(secp256k1.target()).contains(Address.SECP256K1_VERIFIER);
    assertThat(leanSphincs.target()).contains(Address.LEANSPHINCS_VERIFIER);
    final Bytes secp256k1Claim = ProofClaim.resolve(secp256k1.data(), wideSigHash);
    final Bytes leanSphincsClaim = ProofClaim.resolve(leanSphincs.data(), wideSigHash);
    assertThat(List.of(secp256k1Claim, leanSphincsClaim))
        .containsExactlyElementsOf(hexList(vector, "resolvedClaims"));
    assertThat(secp256k1Claim.slice(secp256k1Claim.size() - sigHash.size())).isEqualTo(sigHash);
    assertThat(leanSphincsClaim.slice(leanSphincsClaim.size() - wideSigHash.size()))
        .isEqualTo(wideSigHash);

    assertThat(transaction.verifyProofs(protocolVerifiers())).isEmpty();

    final List<Frame> tampered = new ArrayList<>(frames);
    tampered.set(
        1,
        new Frame(
            leanSphincs.mode(),
            leanSphincs.flags(),
            leanSphincs.target(),
            leanSphincs.executionGasLimit(),
            leanSphincs.stateGasLimit(),
            leanSphincs.value(),
            flipLastByte(leanSphincs.data())));
    assertThat(
            Transaction.builder()
                .copiedFrom(transaction)
                .frames(tampered)
                .build()
                .verifyProofs(protocolVerifiers()))
        .hasValue(1);
  }

  private static PrecompileContractRegistry protocolVerifiers() {
    final BogotaGasCalculator gasCalculator = new BogotaGasCalculator();
    final PrecompileContractRegistry precompiles = new PrecompileContractRegistry();
    precompiles.put(Address.SECP256K1_VERIFIER, new Secp256k1ProtocolVerifier(gasCalculator));
    precompiles.put(
        Address.LEANSPHINCS_VERIFIER,
        new LeanSphincsProtocolVerifier(gasCalculator, new NativeLeanSphincsVerifier()));
    return precompiles;
  }

  private static Transaction decode(final Bytes rawTransaction) {
    return TransactionDecoder.decodeOpaqueBytes(rawTransaction, EncodingContext.BLOCK_BODY);
  }

  private static Bytes flipLastByte(final Bytes bytes) {
    final byte[] flipped = bytes.toArray();
    flipped[flipped.length - 1] ^= 0x01;
    return Bytes.wrap(flipped);
  }

  private static JsonNode readJson(final String resource) throws IOException {
    try (InputStream in = FrameTransactionProofsTest.class.getResourceAsStream(resource)) {
      return new ObjectMapper().readTree(in);
    }
  }

  private static Bytes hex(final JsonNode vector, final String field) {
    return Bytes.fromHexString(vector.get(field).asText());
  }

  private static List<Bytes> hexList(final JsonNode vector, final String field) {
    final List<Bytes> values = new ArrayList<>();
    vector.get(field).forEach(value -> values.add(Bytes.fromHexString(value.asText())));
    return values;
  }
}
