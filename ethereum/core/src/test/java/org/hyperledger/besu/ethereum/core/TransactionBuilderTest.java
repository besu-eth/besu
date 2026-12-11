/*
 * Copyright ConsenSys AG.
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.datatypes.VersionedHash.DEFAULT_VERSIONED_HASH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionHashVectors;
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionHashVectors.Vector;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TransactionBuilderTest {
  private static final SignatureAlgorithm SIGNATURE_ALGORITHM =
      SignatureAlgorithmFactory.getInstance();
  private static final KeyPair senderKeys = SIGNATURE_ALGORITHM.generateKeyPair();

  @Test
  void guessTypeCanGuessAllTypes() {
    final BlockDataGenerator gen = new BlockDataGenerator();
    final List<AccessListEntry> accessList =
        List.of(new AccessListEntry(gen.address(), List.of(gen.bytes32())));

    final Transaction.Builder frontierBuilder = Transaction.builder();
    final Transaction.Builder accessListBuilder = Transaction.builder().accessList(accessList);

    final Transaction.Builder eip1559Builder =
        Transaction.builder().accessList(accessList).maxFeePerGas(Wei.of(5));

    final Transaction.Builder blobBuilder =
        Transaction.builder()
            .accessList(accessList)
            .maxFeePerGas(Wei.of(5))
            .versionedHashes(List.of(DEFAULT_VERSIONED_HASH));

    final CodeDelegation codeDelegation =
        new CodeDelegation(
            BigInteger.ZERO,
            Address.ZERO,
            0,
            new SECPSignature(BigInteger.ZERO, BigInteger.ZERO, (byte) 0));

    final Transaction.Builder delegateCodeBuilder =
        Transaction.builder()
            .accessList(accessList)
            .maxFeePerGas(Wei.of(5))
            .codeDelegations(List.of(codeDelegation));

    final List<TransactionType> guessedTypes =
        Stream.of(
                frontierBuilder,
                accessListBuilder,
                eip1559Builder,
                blobBuilder,
                delegateCodeBuilder)
            .map(transactionBuilder -> transactionBuilder.guessType().getTransactionType())
            .toList();

    assertThat(guessedTypes)
        .containsExactly(
            TransactionType.FRONTIER,
            TransactionType.ACCESS_LIST,
            TransactionType.EIP1559,
            TransactionType.BLOB,
            TransactionType.DELEGATE_CODE);
  }

  @Test
  void zeroBlobTransactionIsInvalid() {
    TransactionTestFixture ttf =
        new TransactionTestFixture()
            .type(TransactionType.BLOB)
            .chainId(Optional.of(BigInteger.ONE))
            .versionedHashes(Optional.of(List.of()))
            .maxFeePerGas(Optional.of(Wei.of(5)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(5)))
            .maxFeePerBlobGas(Optional.of(Wei.of(5)));
    try {
      ttf.createTransaction(senderKeys);
      fail();
    } catch (IllegalArgumentException iea) {
      assertThat(iea).hasMessage("Blob transaction must have at least one versioned hash");
    }
  }

  @Test
  void emptyCodeDelegationListBuilds() {
    // an empty authorization_list is a validity rule, not an encoding one, so building succeeds
    TransactionTestFixture ttf =
        new TransactionTestFixture()
            .type(TransactionType.DELEGATE_CODE)
            .chainId(Optional.of(BigInteger.ONE))
            .maxFeePerGas(Optional.of(Wei.of(5)))
            .maxPriorityFeePerGas(Optional.of(Wei.of(5)))
            .codeDelegations(List.of());

    assertThat(ttf.createTransaction(senderKeys).getCodeDelegationList()).contains(List.of());
  }

  @Test
  void frameTransactionHasNoPublicKey() {
    final Transaction frameTx =
        new TransactionTestFixture().type(TransactionType.FRAME).createTransaction(senderKeys);

    assertThat(frameTx.getPublicKey()).isEmpty();
  }

  @ParameterizedTest(name = "maxFee={0}, gasLimit={1}")
  @CsvSource({"15000, 5000, 3", "15001, 5000, 3", "4999, 5000, 0"})
  void frameTransactionFeeCapsComeFromItsMaxFee(
      final long maxFee, final long gasLimit, final long expectedMaxGasPrice) {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .value(Wei.ZERO)
            .gasLimit(gasLimit)
            .maxFee(Optional.of(Wei.of(maxFee)))
            .createTransaction(senderKeys);

    assertThat(frameTx.getMaxGasPrice()).isEqualTo(Wei.of(expectedMaxGasPrice));
    assertThat(frameTx.getMaxUpfrontGasCost(0L)).isEqualTo(Wei.of(maxFee));
    assertThat(frameTx.getUpfrontCost(0L)).isEqualTo(Wei.of(maxFee));
  }

  @Test
  @SuppressWarnings("ReferenceEquality")
  void copyFromIsIdentical() {
    final TransactionTestFixture fixture = new TransactionTestFixture();
    final Transaction transaction = fixture.createTransaction(senderKeys);
    final Transaction.Builder builder = Transaction.builder();
    final Transaction copy = builder.copiedFrom(transaction).build();
    assertThat(copy).isEqualTo(transaction).isNotSameAs(transaction);
    assertThat(copy.getHash()).isEqualTo(transaction.getHash());
    BytesValueRLPOutput sourceRLP = new BytesValueRLPOutput();
    transaction.writeTo(sourceRLP);
    BytesValueRLPOutput copyRLP = new BytesValueRLPOutput();
    copy.writeTo(copyRLP);
    assertEquals(sourceRLP.encoded(), copyRLP.encoded());
  }

  @Test
  void copyOfAFrameTransactionKeepsItsProofs() {
    final Transaction mixed = decodedVector(FrameTransactionHashVectors.MIXED);

    final Transaction copy = Transaction.builder().copiedFrom(mixed).build();

    assertThat(copy.getProofs()).isEqualTo(mixed.getProofs());
    assertThat(copy.getHash()).isEqualTo(mixed.getHash());
  }

  /** A copy hashes the proofs it is given, not those of the decoded transaction it copies. */
  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "mixed, 0x0001, 0x0002",
    "replace-sighash-proof, 0x0002, 0x0002",
    "replace-explicit-proof, 0x0001, 0x0001"
  })
  void copyOfAFrameTransactionWithOtherProofsHasTheirHashes(
      final String vectorName, final String firstProof, final String secondProof) {
    final Vector vector = FrameTransactionHashVectors.named(vectorName);

    final Transaction copy =
        Transaction.builder()
            .copiedFrom(decodedVector(FrameTransactionHashVectors.MIXED))
            .proofs(List.of(Bytes.fromHexString(firstProof), Bytes.fromHexString(secondProof)))
            .build();

    assertThat(TransactionEncoder.encodeOpaqueBytes(copy, EncodingContext.BLOCK_BODY))
        .isEqualTo(vector.rawTransaction());
    assertThat(copy.getFrameSignatureHash().getBytes()).isEqualTo(vector.sigHash());
    assertThat(copy.getFrameTransactionRoot()).isEqualTo(vector.txRoot());
    assertThat(copy.getHash().getBytes()).isEqualTo(vector.txHash());
  }

  @Test
  void frameTransactionBuiltWithoutProofsHasNone() {
    final Transaction frameTx =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .sender(Address.ZERO)
            .frames(
                List.of(
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK,
                        Optional.empty(),
                        100_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.EMPTY)))
            .maxFee(Wei.fromEth(1))
            .build();

    assertThat(frameTx.getProofs()).contains(List.of());
  }

  @Test
  void transactionNotSupportingFramesRejectsProofs() {
    final Transaction.Builder builder =
        Transaction.builder()
            .type(TransactionType.EIP1559)
            .chainId(BigInteger.ONE)
            .maxPriorityFeePerGas(Wei.of(500))
            .maxFeePerGas(Wei.of(5000))
            .gasLimit(21_000L)
            .to(Address.ZERO)
            .value(Wei.ZERO)
            .payload(Bytes.EMPTY)
            .proofs(List.of(Bytes.EMPTY));

    assertThatThrownBy(() -> builder.signAndBuild(senderKeys))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Must not specify proofs for transaction not supporting frames");
  }

  private static Transaction decodedVector(final String name) {
    return TransactionDecoder.decodeOpaqueBytes(
        FrameTransactionHashVectors.named(name).rawTransaction(), EncodingContext.BLOCK_BODY);
  }
}
