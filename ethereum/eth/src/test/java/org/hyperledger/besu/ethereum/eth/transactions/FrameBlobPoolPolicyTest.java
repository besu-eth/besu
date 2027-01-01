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
package org.hyperledger.besu.ethereum.eth.transactions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.datatypes.BlobType.KZG_CELL_PROOFS;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlobTestFixture;
import org.hyperledger.besu.ethereum.core.Frame;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.core.kzg.BlobProofBundle;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.ethereum.util.TrustedSetupClassLoaderExtension;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Distinguish network decoding support from the devnet's public-pool policy. */
class FrameBlobPoolPolicyTest extends TrustedSetupClassLoaderExtension {
  @ParameterizedTest(name = "{0} blobs in pooled frame transaction")
  @ValueSource(ints = {0, 1, 2})
  void decodedNetworkTransactionReachesTheBlobPolicy(final int blobCount) {
    final var fixture = new BlobTestFixture();
    final List<BlobProofBundle> bundles =
        IntStream.range(0, blobCount)
            .mapToObj(index -> fixture.createBlobProofBundle(KZG_CELL_PROOFS))
            .toList();
    final var builder =
        Transaction.builder()
            .type(TransactionType.FRAME)
            .chainId(BigInteger.ONE)
            .nonce(0)
            .sender(Address.fromHexString("0x1111111111111111111111111111111111111111"))
            .maxPriorityFeePerGas(Wei.ONE)
            .maxFee(Wei.of(1_000_000))
            .frames(
                List.of(
                    new Frame(
                        Frame.MODE_VERIFY,
                        Frame.APPROVE_SCOPE_MASK,
                        Optional.empty(),
                        5_000L,
                        0L,
                        Wei.ZERO,
                        Bytes.EMPTY)))
            .versionedHashes(bundles.stream().map(BlobProofBundle::getVersionedHash).toList());
    if (blobCount > 0) {
      builder.blobsWithCommitments(BlobsWithCommitments.createFromBundles(bundles));
    }
    final Transaction transaction = builder.build();
    final Bytes networkBytes =
        TransactionEncoder.encodeOpaqueBytes(transaction, EncodingContext.POOLED_TRANSACTION);
    final Transaction decoded =
        TransactionDecoder.decodeOpaqueBytes(networkBytes, EncodingContext.POOLED_TRANSACTION);
    assertThat(decoded.getBlobCount()).isEqualTo(blobCount);
    assertThat(decoded.getHash()).isEqualTo(transaction.getHash());
    assertThat(decoded.getBlobsWithCommitments()).isEqualTo(transaction.getBlobsWithCommitments());

    final var result =
        FrameTransactionPoolPolicy.checkStatic(
            decoded,
            TransactionPoolConfiguration.Implementation.LAYERED,
            new AmsterdamGasCalculator(),
            1_000L);
    if (blobCount == 0) {
      assertThat(result.isValid()).isTrue();
    } else {
      assertThat(result.getInvalidReason())
          .isEqualTo(TransactionInvalidReason.FRAME_MEMPOOL_POLICY_VIOLATION);
      assertThat(result.getErrorMessage())
          .isEqualTo("blob-carrying frame transactions are not admitted");
    }
  }
}
