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
package org.hyperledger.besu.ethereum.mainnet.inclusionlist;

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.FrameSignature;
import org.hyperledger.besu.ethereum.core.FrameTransactionGas;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionValidator;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class Profile2CandidatesTest {

  private static final Address SENDER = Address.fromHexString("0x1234");

  @Test
  void aSelfPaidFrameTransactionIsACandidate() {
    assertThat(Profile2Candidates.isCandidate(frameTransaction(selfVerify(5_000L)))).isTrue();
    assertThat(
            Profile2Candidates.isCandidate(
                frameTransaction(expiryVerify(1_000L), selfVerify(5_000L))))
        .isTrue();
  }

  @Test
  void aPayShapedFrameTransactionIsNotACandidate() {
    final Frame pay =
        new Frame(
            Frame.MODE_VERIFY,
            Frame.APPROVE_SCOPE_MASK,
            Optional.of(Address.fromHexString("0x1000")),
            5_000L,
            0L,
            Wei.ZERO,
            Bytes.EMPTY);

    assertThat(Profile2Candidates.isCandidate(frameTransactionWithSender(SENDER, pay))).isFalse();
  }

  @Test
  void aFrameTransactionThatCarriesBlobsIsNotACandidate() {
    final Transaction withBlobs =
        frameTransactionBuilder(selfVerify(5_000L))
            .versionedHashes(List.of(new VersionedHash((byte) 1, Hash.hash(Bytes.of(1)))))
            .build();

    assertThat(Profile2Candidates.isCandidate(withBlobs)).isFalse();
  }

  @Test
  void aFrameTransactionOverThePerTransactionVerifyCostIsNotACandidate() {
    final long overCap =
        InclusionListLimits.MAX_VERIFY_GAS_PER_TX - FrameTransactionGas.SECP256K1_SIGNATURE_GAS + 1;

    assertThat(Profile2Candidates.isCandidate(frameTransaction(selfVerify(overCap)))).isFalse();
  }

  @Test
  void otherTransactionTypesAreNotCandidates() {
    final Transaction legacy =
        new TransactionTestFixture()
            .to(Optional.of(Address.ZERO))
            .type(TransactionType.FRONTIER)
            .chainId(Optional.of(BigInteger.valueOf(42)))
            .gasPrice(Wei.of(100))
            .gasLimit(21_000)
            .createTransaction(SignatureAlgorithmFactory.getInstance().generateKeyPair());

    assertThat(Profile2Candidates.isCandidate(legacy)).isFalse();
  }

  @Test
  void verifyCostIsTheSignatureGasPlusTheVerifyFrameExecutionLimits() {
    final Transaction tx = frameTransaction(expiryVerify(1_000L), selfVerify(5_000L));

    assertThat(Profile2Candidates.verifyCost(tx))
        .isEqualTo(FrameTransactionGas.SECP256K1_SIGNATURE_GAS + 1_000L + 5_000L);
  }

  @Test
  void aPositionAdmitsCandidatesUpToItsVerifyBudget() {
    // five candidates close to the per-transaction cap: only four fit the per-position budget,
    // whatever the fill order
    final long nearCap =
        InclusionListLimits.MAX_VERIFY_GAS_PER_TX - FrameTransactionGas.SECP256K1_SIGNATURE_GAS;
    final List<Transaction> candidates =
        List.of(
            signedCandidate(0, nearCap),
            signedCandidate(1, nearCap),
            signedCandidate(2, nearCap),
            signedCandidate(3, nearCap),
            signedCandidate(4, nearCap));

    final Set<Hash> admitted =
        Profile2Candidates.admittedCandidates(
            new InclusionListTransactions(List.of(candidates), List.of()));

    assertThat(admitted).hasSize(4);
  }

  @Test
  void aCandidateIsAdmittedWhenSomePositionAdmitsIt() {
    final long nearCap =
        InclusionListLimits.MAX_VERIFY_GAS_PER_TX - FrameTransactionGas.SECP256K1_SIGNATURE_GAS;
    final List<Transaction> candidates =
        List.of(
            signedCandidate(0, nearCap),
            signedCandidate(1, nearCap),
            signedCandidate(2, nearCap),
            signedCandidate(3, nearCap),
            signedCandidate(4, nearCap));

    // over budget together in one position, each is admitted by its own position
    final Set<Hash> admitted =
        Profile2Candidates.admittedCandidates(
            new InclusionListTransactions(
                List.of(
                    candidates,
                    List.of(candidates.get(0)),
                    List.of(candidates.get(1)),
                    List.of(candidates.get(2)),
                    List.of(candidates.get(3)),
                    List.of(candidates.get(4))),
                List.of()));

    assertThat(admitted)
        .containsExactlyInAnyOrderElementsOf(
            candidates.stream().map(Transaction::getHash).toList());
  }

  @Test
  void aCandidateWhoseSignatureDoesNotVerifyIsNotAdmitted() {
    // the signature bytes are not a signature of the canonical hash by the declared sender
    final Transaction invalidSignature = frameTransaction(selfVerify(5_000L));

    assertThat(
            Profile2Candidates.admittedCandidates(
                new InclusionListTransactions(List.of(List.of(invalidSignature)), List.of())))
        .isEmpty();
  }

  @Test
  void aCandidateWithAVerifyingSignatureIsAdmitted() {
    final Transaction signed = signedCandidate(0, 5_000L);

    assertThat(
            Profile2Candidates.admittedCandidates(
                new InclusionListTransactions(List.of(List.of(signed)), List.of())))
        .containsExactly(signed.getHash());
  }

  @Test
  void builderClaimsOnlyOmittedAdmittedCandidates() {
    final Transaction admittedCandidate = signedCandidate(0, 5_000L);
    final Transaction unadmittedCandidate = frameTransaction(1, selfVerify(5_000L));
    final Transaction profile1 =
        new TransactionTestFixture()
            .to(Optional.of(Address.ZERO))
            .type(TransactionType.FRONTIER)
            .chainId(Optional.of(BigInteger.valueOf(42)))
            .gasPrice(Wei.of(100))
            .gasLimit(21_000)
            .createTransaction(SignatureAlgorithmFactory.getInstance().generateKeyPair());

    final List<OmissionClaim> claims =
        Profile2Candidates.omissionClaims(
            new InclusionListTransactions(
                List.of(List.of(admittedCandidate, unadmittedCandidate, profile1)), List.of()),
            // the payload includes the Profile 1 transaction and omits both candidates
            List.of(profile1));

    // the omitted unadmitted candidate and the included Profile 1 transaction are not claimed
    assertThat(claims).containsExactly(new OmissionClaim(admittedCandidate.getHash(), 1));
  }

  @Test
  void builderDoesNotClaimAnIncludedCandidate() {
    final Transaction candidate = signedCandidate(0, 5_000L);

    assertThat(
            Profile2Candidates.omissionClaims(
                new InclusionListTransactions(List.of(List.of(candidate)), List.of()),
                List.of(candidate)))
        .isEmpty();
  }

  /**
   * A self-paid candidate signed by its sender over the canonical signature hash, which depends on
   * the signature lengths rather than the signature bytes: the transaction is built with a
   * placeholder of the same length, signed, and rebuilt with the real signature.
   */
  private static Transaction signedCandidate(final long nonce, final long verifyGasLimit) {
    final KeyPair keyPair = SignatureAlgorithmFactory.getInstance().generateKeyPair();
    final Address sender = Util.publicKeyToAddress(keyPair.getPublicKey());
    final Transaction unsigned =
        frameTransactionBuilder(selfVerify(verifyGasLimit)).sender(sender).nonce(nonce).build();
    final var signature =
        SignatureAlgorithmFactory.getInstance()
            .sign(Bytes32.wrap(unsigned.getFrameSignatureHash().getBytes()), keyPair);
    // the EIP-8141 secp256k1 wire form is v || r || s
    final Bytes signatureBytes =
        Bytes.concatenate(
            Bytes.of(signature.getRecId()),
            Bytes32.leftPad(Bytes.wrap(signature.getR().toByteArray()).trimLeadingZeros()),
            Bytes32.leftPad(Bytes.wrap(signature.getS().toByteArray()).trimLeadingZeros()));
    return frameTransactionBuilder(selfVerify(verifyGasLimit))
        .sender(sender)
        .nonce(nonce)
        .frameSignatures(
            List.of(
                new FrameSignature(
                    FrameSignature.SCHEME_SECP256K1, Bytes.EMPTY, Bytes.EMPTY, signatureBytes)))
        .build();
  }

  private static Transaction frameTransaction(final Frame... frames) {
    return frameTransaction(0, frames);
  }

  private static Transaction frameTransaction(final long nonce, final Frame... frames) {
    return frameTransactionBuilder(frames).nonce(nonce).build();
  }

  private static Transaction frameTransactionWithSender(
      final Address sender, final Frame... frames) {
    return frameTransactionBuilder(frames).sender(sender).build();
  }

  private static Transaction.Builder frameTransactionBuilder(final Frame... frames) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.valueOf(42))
        .sender(SENDER)
        .nonce(0)
        .maxPriorityFeePerGas(Wei.ONE)
        .maxFee(Wei.of(1_000_000))
        .frames(List.of(frames))
        .frameSignatures(
            List.of(
                new FrameSignature(
                    FrameSignature.SCHEME_SECP256K1,
                    // an empty signer resolves to the sender; the canonical signature hash covers
                    // the signer field, so the placeholder must match the real signature's
                    Bytes.EMPTY,
                    Bytes.EMPTY,
                    Bytes.repeat((byte) 0x01, 65))));
  }

  private static Frame selfVerify(final long executionGasLimit) {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        executionGasLimit,
        0L,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  private static Frame expiryVerify(final long executionGasLimit) {
    return new Frame(
        Frame.MODE_VERIFY,
        0,
        Optional.of(MainnetTransactionValidator.EXPIRY_VERIFIER),
        executionGasLimit,
        0L,
        Wei.ZERO,
        Bytes.ofUnsignedLong(Long.MAX_VALUE));
  }
}
