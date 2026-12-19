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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.gascalculator.BogotaGasCalculator;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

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
}
