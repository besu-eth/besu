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
package org.hyperledger.besu.ethereum.core;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.hyperledger.besu.crypto.Hash.keccak256;
import static org.hyperledger.besu.crypto.Hash.sha256;
import static org.hyperledger.besu.ethereum.core.kzg.CKZG4844Helper.CELL_PROOFS_PER_BLOB;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SECPPublicKey;
import org.hyperledger.besu.crypto.SECPSignature;
import org.hyperledger.besu.crypto.SignatureAlgorithm;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.AccessListEntry;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobType;
import org.hyperledger.besu.datatypes.BytesHolder;
import org.hyperledger.besu.datatypes.CodeDelegation;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.encoding.AccessListTransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.BlobTransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.CodeDelegationTransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.FrameTransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionDecoder;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.core.kzg.Blob;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.core.kzg.CellsWithMask;
import org.hyperledger.besu.ethereum.core.kzg.KZGCommitment;
import org.hyperledger.besu.ethereum.core.kzg.KZGProof;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.rlp.RLPOutput;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.ProtocolVerifier;

import java.math.BigInteger;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Lists;
import com.google.common.primitives.Longs;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;
import org.apache.tuweni.units.bigints.UInt256s;

/** An operation submitted by an external actor to be applied to the system. */
// implements the deprecated plugin.data.UnsignedPrivateMarkerTransaction until the next breaking
// release
@SuppressWarnings("removal")
public class Transaction
    implements org.hyperledger.besu.datatypes.Transaction,
        org.hyperledger.besu.plugin.data.UnsignedPrivateMarkerTransaction {

  // Used for transactions that are not tied to a specific chain
  // (e.g. does not have a chain id associated with it).
  public static final BigInteger REPLAY_UNPROTECTED_V_BASE = BigInteger.valueOf(27);
  public static final BigInteger REPLAY_UNPROTECTED_V_BASE_PLUS_1 = BigInteger.valueOf(28);

  public static final BigInteger REPLAY_PROTECTED_V_BASE = BigInteger.valueOf(35);

  // The v signature parameter starts at 36 because 1 is the first valid chainId so:
  // chainId > 1 implies that 2 * chainId + V_BASE > 36.
  public static final BigInteger REPLAY_PROTECTED_V_MIN = BigInteger.valueOf(36);

  public static final BigInteger TWO = BigInteger.valueOf(2);

  private static final long REPLAY_UNPROTECTED_V_BASE_LONG = 27L;
  private static final long REPLAY_PROTECTED_V_BASE_LONG = 35L;
  // Largest chain id for which v = 2 * chainId + 35 + recId does not overflow a long
  private static final long MAX_CHAIN_ID_FOR_LONG_V =
      (Long.MAX_VALUE - REPLAY_PROTECTED_V_BASE_LONG - 1) / 2;

  private static final Cache<Hash, Address> senderCache =
      CacheBuilder.newBuilder()
          .concurrencyLevel(Runtime.getRuntime().availableProcessors())
          .maximumSize(100_000L)
          .build();

  private final long nonce;

  private final Optional<Wei> gasPrice;

  private final Optional<Wei> maxPriorityFeePerGas;

  private final Optional<Wei> maxFeePerGas;
  private final Optional<Wei> maxFeePerBlobGas;
  private final Optional<Wei> maxFee;

  private final long gasLimit;

  private final Optional<Address> to;

  private final Wei value;

  private final SECPSignature signature;

  private final Payload payload;

  private final Optional<List<AccessListEntry>> maybeAccessList;

  private final ChainId chainId;

  // Caches a "hash" of a portion of the transaction used for sender recovery.
  // Note that this hash does not include the transaction signature, so it does not
  // fully identify the transaction (use the result of the {@code hash()} for that).
  // It is only used to compute said signature and recover the sender from it.
  private volatile Bytes32 hashNoSignature;

  // Caches the transaction sender.
  private volatile Address sender;

  // Caches the hash used to uniquely identify the transaction.
  private volatile Hash hash;
  // Caches the EIP-8141 canonical signature hash of a frame transaction.
  private volatile Hash frameSignatureHash;
  // Caches the EIP-8141 hash_tree_root of a frame transaction.
  private volatile Bytes32 frameTransactionRoot;
  // The precompiles under which every EIP-8141 proof frame's claim was verified to hold.
  private volatile PrecompileContractRegistry proofsVerifiedUnder;
  // Caches the size in bytes of the encoded transaction.
  private volatile int sizeForAnnouncement = -1;
  private volatile int sizeForEth72Announcement = -1;
  private volatile int sizeForBlockInclusion = -1;
  private final TransactionType transactionType;

  private final SignatureAlgorithm signatureAlgorithm = SignatureAlgorithmFactory.getInstance();
  private final Optional<List<VersionedHash>> versionedHashes;

  private final Optional<BlobsWithCommitments> blobsWithCommitments;
  private final Optional<List<CodeDelegation>> maybeCodeDelegationList;

  private final Optional<List<Frame>> maybeFrames;

  private final Optional<List<Bytes>> maybeProofs;

  // The bytes a decoded transaction came from, after its type byte: RLP, or for an EIP-8141 frame
  // transaction its SSZ TransactionPayload.
  private final Optional<Bytes> rawRlp;

  public static Builder builder() {
    return new Builder();
  }

  public static Transaction readFrom(final Bytes rlpBytes) {
    return readFrom(RLP.input(rlpBytes));
  }

  /**
   * Recreate a transaction from RLP serialized in the block body format
   *
   * @param rlpInput the RLP input in block body format
   * @return the transaction
   */
  public static Transaction readFrom(final RLPInput rlpInput) {
    return readFrom(rlpInput, EncodingContext.BLOCK_BODY);
  }

  /**
   * Recreate a transaction from RLP serialized according to the specified format
   *
   * @param rlpInput the RLP input in block body format
   * @param context specify in which format the RLP was serialized
   * @return the transaction
   */
  public static Transaction readFrom(final RLPInput rlpInput, final EncodingContext context) {
    return TransactionDecoder.decodeRLP(rlpInput, context);
  }

  /**
   * Instantiates a transaction instance.
   *
   * @param forCopy true when using to create a copy of an already validated transaction avoid to
   *     redo the validation
   * @param transactionType the transaction type
   * @param nonce the nonce
   * @param gasPrice the gas price
   * @param maxPriorityFeePerGas the max priority fee per gas
   * @param maxFeePerGas the max fee per gas
   * @param maxFeePerBlobGas the max fee per blob gas
   * @param maxFee the EIP-8141 total fee budget of a frame transaction
   * @param gasLimit the gas limit
   * @param to the transaction recipient
   * @param value the value being transferred to the recipient
   * @param signature the signature
   * @param payload the payload
   * @param maybeAccessList the optional list of addresses/storage slots this transaction intends to
   *     preload
   * @param sender the transaction sender
   * @param chainId the chain id to apply the transaction to
   *     <p>The {@code to} will be an {@code Optional.empty()} for a contract creation transaction;
   *     otherwise it should contain an address.
   *     <p>The {@code chainId} must be greater than 0 to be applied to a specific chain; otherwise
   *     it will default to any chain.
   * @param hash the transaction hash
   * @param sizeForAnnouncement the size of the transaction, used for announcement
   * @param sizeForBlockInclusion the size of the transaction, used for block inclusion
   */
  private Transaction(
      final boolean forCopy,
      final TransactionType transactionType,
      final long nonce,
      final Optional<Wei> gasPrice,
      final Optional<Wei> maxPriorityFeePerGas,
      final Optional<Wei> maxFeePerGas,
      final Optional<Wei> maxFeePerBlobGas,
      final Optional<Wei> maxFee,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final SECPSignature signature,
      final Payload payload,
      final Optional<List<AccessListEntry>> maybeAccessList,
      final Address sender,
      final ChainId chainId,
      final Optional<List<VersionedHash>> versionedHashes,
      final Optional<BlobsWithCommitments> blobsWithCommitments,
      final Optional<List<CodeDelegation>> maybeCodeDelegationList,
      final Optional<List<Frame>> maybeFrames,
      final Optional<List<Bytes>> maybeProofs,
      final Optional<Bytes> rawRlp,
      final Optional<Hash> hash,
      final int sizeForAnnouncement,
      final int sizeForEth72Announcement,
      final int sizeForBlockInclusion) {

    if (!forCopy) {
      if (transactionType.requiresChainId()) {
        checkArgument(
            chainId.isPresent(),
            "Chain id must be present for transaction type %s",
            transactionType);
      }

      if (maybeAccessList.isPresent()) {
        checkArgument(
            transactionType.supportsAccessList(),
            "Must not specify access list for transaction not supporting it");
      }

      if (Objects.equals(transactionType, TransactionType.ACCESS_LIST)) {
        checkArgument(
            maybeAccessList.isPresent(), "Must specify access list for access list transaction");
      }

      if (versionedHashes.isPresent() || maxFeePerBlobGas.isPresent()) {
        checkArgument(
            transactionType.supportsBlob(),
            "Must not specify blob versioned hashes or max fee per blob gas for transaction not supporting it");
      }

      // EIP-8141 frame transactions may carry blobs but are not required to; only the EIP-4844
      // blob transaction type mandates them.
      if (transactionType == TransactionType.BLOB) {
        checkArgument(
            versionedHashes.isPresent(), "Must specify blob versioned hashes for blob transaction");
        checkArgument(
            !versionedHashes.get().isEmpty(),
            "Blob transaction must have at least one versioned hash");
        checkArgument(
            maxFeePerBlobGas.isPresent(), "Must specify max fee per blob gas for blob transaction");
      }

      if (transactionType.supportsDelegateCode()) {
        checkArgument(
            maybeCodeDelegationList.isPresent(),
            "Must specify code delegation authorizations for code delegation transaction");
      }

      if (transactionType.supportsFrames()) {
        checkArgument(sender != null, "Must specify the sender of a frame transaction");
        checkArgument(signature == null, "Must not specify a signature for a frame transaction");
        checkArgument(
            maybeFrames.isPresent() && !maybeFrames.get().isEmpty(),
            "Frame transaction must have at least one frame");
        checkArgument(maybeProofs.isPresent(), "Must specify the proofs of a frame transaction");
        // EIP-8141 caps the total fee, not the price per gas.
        checkArgument(maxFee.isPresent(), "Must specify the max fee of a frame transaction");
        checkArgument(
            gasPrice.isEmpty() && maxFeePerGas.isEmpty() && maxFeePerBlobGas.isEmpty(),
            "Must not specify a per-gas fee cap for a frame transaction");
      } else {
        checkArgument(
            maybeFrames.isEmpty(), "Must not specify frames for transaction not supporting them");
        checkArgument(
            maybeProofs.isEmpty(), "Must not specify proofs for transaction not supporting frames");
        checkArgument(
            maxFee.isEmpty(), "Must not specify a max fee for transaction not supporting frames");
      }
    }

    this.transactionType = transactionType;
    this.nonce = nonce;
    this.gasPrice = gasPrice;
    this.maxPriorityFeePerGas = maxPriorityFeePerGas;
    this.maxFeePerGas = maxFeePerGas;
    this.maxFeePerBlobGas = maxFeePerBlobGas;
    this.maxFee = maxFee;
    this.gasLimit = gasLimit;
    this.to = to;
    this.value = value;
    this.signature = signature;
    this.payload = payload;
    this.maybeAccessList = maybeAccessList;
    this.sender = sender;
    this.chainId = chainId;
    this.versionedHashes = versionedHashes;
    this.blobsWithCommitments = blobsWithCommitments;
    this.maybeCodeDelegationList = maybeCodeDelegationList;
    this.maybeFrames = maybeFrames;
    this.maybeProofs = maybeProofs;
    this.rawRlp = rawRlp;
    hash.ifPresent(h -> this.hash = h);
    this.sizeForAnnouncement = sizeForAnnouncement;
    this.sizeForEth72Announcement = sizeForEth72Announcement;
    this.sizeForBlockInclusion = sizeForBlockInclusion;
  }

  /**
   * Returns the transaction nonce.
   *
   * @return the transaction nonce
   */
  @Override
  public long getNonce() {
    return nonce;
  }

  /**
   * Return the transaction gas price.
   *
   * @return the transaction gas price
   */
  @Override
  public Optional<Wei> getGasPrice() {
    return gasPrice;
  }

  /**
   * Return the transaction max priority per gas.
   *
   * @return the transaction max priority per gas
   */
  @Override
  public Optional<Wei> getMaxPriorityFeePerGas() {
    return maxPriorityFeePerGas;
  }

  /**
   * Return the transaction max fee per gas.
   *
   * @return the transaction max fee per gas
   */
  @Override
  public Optional<Wei> getMaxFeePerGas() {
    return maxFeePerGas;
  }

  /**
   * Return the transaction max fee per blob gas.
   *
   * @return the transaction max fee per blob gas
   */
  @Override
  public Optional<Wei> getMaxFeePerBlobGas() {
    return maxFeePerBlobGas;
  }

  /**
   * Returns the EIP-8141 fee budget of a frame transaction: the most it pays, in wei, for all of
   * its execution, state and blob gas.
   *
   * @return the max fee, or empty for other transaction types
   */
  public Optional<Wei> getMaxFee() {
    return maxFee;
  }

  /**
   * Return the effective priority fee per gas for this transaction.
   *
   * <p>For an EIP-8141 frame transaction this is the tip per gas its fee budget can pay on every
   * unit of its gas limit at the given base fee. It leaves out the blob fee, which needs the blob
   * base fee.
   *
   * @param maybeBaseFee base fee in case of EIP-1559 transaction
   * @return priority fee per gas in wei
   */
  public Wei getEffectivePriorityFeePerGas(final Optional<Wei> maybeBaseFee) {
    return maybeBaseFee
        .map(
            baseFee -> {
              if (getType().supportsFrames()) {
                return FrameTransactionFees.tipPerGas(
                    maxFee.orElseThrow(),
                    maxPriorityFeePerGas.orElseThrow(),
                    gasLimit,
                    baseFee,
                    0L,
                    Wei.ZERO);
              } else if (getType().supports1559FeeMarket()) {
                if (baseFee.greaterOrEqualThan(getMaxFeePerGas().get())) {
                  return Wei.ZERO;
                }
                return UInt256s.min(
                    getMaxPriorityFeePerGas().get(), getMaxFeePerGas().get().subtract(baseFee));
              } else {
                if (baseFee.greaterOrEqualThan(getGasPrice().get())) {
                  return Wei.ZERO;
                }
                return getGasPrice().get().subtract(baseFee);
              }
            })
        .orElseGet(() -> getGasPrice().orElse(Wei.ZERO));
  }

  /**
   * Returns the transaction gas limit.
   *
   * @return the transaction gas limit
   */
  @Override
  public long getGasLimit() {
    return gasLimit;
  }

  /**
   * Returns the number of blobs this transaction has, or 0 if not a blob transaction type
   *
   * @return return the count
   */
  public int getBlobCount() {
    return versionedHashes.map(List::size).orElse(0);
  }

  /**
   * Returns the transaction recipient.
   *
   * <p>The {@code Optional<Address>} will be {@code Optional.empty()} if the transaction is a
   * contract creation; otherwise it will contain the message call transaction recipient.
   *
   * @return the transaction recipient if a message call; otherwise {@code Optional.empty()}
   */
  @Override
  public Optional<Address> getTo() {
    return to;
  }

  /**
   * Returns the value transferred in the transaction.
   *
   * @return the value transferred in the transaction
   */
  @Override
  public Wei getValue() {
    return value;
  }

  /**
   * Returns the signature used to sign the transaction.
   *
   * @return the signature used to sign the transaction
   */
  public SECPSignature getSignature() {
    return signature;
  }

  /**
   * Returns the transaction payload.
   *
   * @return the transaction payload
   */
  @Override
  public Bytes getPayload() {
    return payload.getPayloadBytes();
  }

  @Override
  public long getPayloadZeroBytes() {
    return payload.getZeroBytesCount();
  }

  /**
   * Returns the payload if this is a contract creation transaction.
   *
   * @return if present the init code
   */
  @Override
  public Optional<Bytes> getInit() {
    return getTo().isPresent() ? Optional.empty() : Optional.of(payload.getPayloadBytes());
  }

  /**
   * Returns the payload if this is a message call transaction.
   *
   * @return if present the init code
   */
  @Override
  public Optional<Bytes> getData() {
    return getTo().isPresent() ? Optional.of(payload.getPayloadBytes()) : Optional.empty();
  }

  @Override
  public Optional<List<AccessListEntry>> getAccessList() {
    return maybeAccessList;
  }

  /**
   * Return the transaction chain id (if it exists)
   *
   * <p>The {@code OptionalInt} will be {@code OptionalInt.empty()} if the transaction is not tied
   * to a specific chain.
   *
   * @return the transaction chain id if it exists; otherwise {@code OptionalInt.empty()}
   */
  @Override
  public Optional<BigInteger> getChainId() {
    return chainId.toOptionalBigInteger();
  }

  /**
   * Return the transaction chain id, that is absent if the transaction is not tied to a specific
   * chain.
   *
   * @return the transaction chain id
   */
  @JsonIgnore
  public ChainId getChainIdentifier() {
    return chainId;
  }

  /**
   * Returns the transaction sender.
   *
   * @return the transaction sender
   */
  @Override
  public Address getSender() {
    if (sender == null) {
      // Per-instance lock: stops duplicate signature recovery on this transaction.
      // Two different transactions can still recover their senders in parallel.
      synchronized (this) {
        if (sender == null) {
          final Address cachedSender = senderCache.getIfPresent(getHash());
          sender = cachedSender != null ? cachedSender : computeSender();
        }
      }
    }
    return sender;
  }

  /**
   * The sender when it has already been recovered for this transaction or cached by hash, without
   * running the signature recovery.
   *
   * @return the sender if it is known
   */
  public Optional<Address> getSenderIfKnown() {
    if (sender == null) {
      final Address cached = senderCache.getIfPresent(getHash());
      if (cached == null) {
        return Optional.empty();
      }
      sender = cached;
    }
    return Optional.of(sender);
  }

  private Address computeSender() {
    final SECPPublicKey publicKey =
        signatureAlgorithm
            .recoverPublicKeyFromSignature(getOrComputeSenderRecoveryHash(), signature)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Cannot recover public key from signature for " + this));
    final Address calculatedSender =
        Address.extract(Bytes32.wrap(Hash.hash(publicKey.getEncodedBytes()).getBytes()));
    senderCache.put(getHash(), calculatedSender);
    return calculatedSender;
  }

  /**
   * Returns the public key extracted from the signature.
   *
   * @return the public key, or empty for an EIP-8141 frame transaction, which has no outer
   *     signature
   */
  public Optional<String> getPublicKey() {
    if (signature == null) {
      return Optional.empty();
    }
    return signatureAlgorithm
        .recoverPublicKeyFromSignature(getOrComputeSenderRecoveryHash(), signature)
        .map(SECPPublicKey::toString);
  }

  private Bytes32 getOrComputeSenderRecoveryHash() {
    if (hashNoSignature == null) {
      hashNoSignature =
          computeSenderRecoveryHash(
              transactionType,
              nonce,
              gasPrice.orElse(null),
              maxPriorityFeePerGas.orElse(null),
              maxFeePerGas.orElse(null),
              maxFeePerBlobGas.orElse(null),
              gasLimit,
              to,
              value,
              payload,
              maybeAccessList,
              versionedHashes.orElse(null),
              maybeCodeDelegationList,
              chainId);
    }
    return hashNoSignature;
  }

  /**
   * Writes the transaction to RLP using the block body format
   *
   * @param out the output to write the transaction to
   */
  public void writeTo(final RLPOutput out) {
    writeTo(out, EncodingContext.BLOCK_BODY);
  }

  /**
   * Writes the transaction to RLP using the specified format
   *
   * @param out the output to write the transaction to
   * @param context the serialization format to use
   */
  public void writeTo(final RLPOutput out, final EncodingContext context) {
    TransactionEncoder.encodeRLP(this, out, context);
  }

  @Override
  public Bytes encoded() {
    final BytesValueRLPOutput rplOutput = new BytesValueRLPOutput();
    writeTo(rplOutput);
    return rplOutput.encoded();
  }

  @Override
  public BigInteger getR() {
    return signature == null ? null : signature.getR();
  }

  @Override
  public BigInteger getS() {
    return signature == null ? null : signature.getS();
  }

  @Override
  public BigInteger getV() {
    if (transactionType != null && transactionType != TransactionType.FRONTIER) {
      // EIP-2718 typed transaction, use yParity:
      return null;
    } else {
      final int recId = signature.getRecId();
      if (chainId.isAbsent()) {
        return BigInteger.valueOf(REPLAY_UNPROTECTED_V_BASE_LONG + recId);
      }
      if (chainId.fitsLong() && chainId.toLong() <= MAX_CHAIN_ID_FOR_LONG_V) {
        return BigInteger.valueOf(2 * chainId.toLong() + REPLAY_PROTECTED_V_BASE_LONG + recId);
      }
      return BigInteger.valueOf(recId)
          .add(REPLAY_PROTECTED_V_BASE)
          .add(TWO.multiply(chainId.toBigInteger()));
    }
  }

  @Override
  public BigInteger getYParity() {
    if (transactionType != null
        && transactionType != TransactionType.FRONTIER
        && signature != null) {
      // EIP-2718 typed transaction, return yParity:
      return BigInteger.valueOf(signature.getRecId());
    } else {
      // legacy types and unsigned frame transactions never return yParity
      return null;
    }
  }

  /**
   * Returns the transaction hash.
   *
   * @return the transaction hash
   */
  @Override
  public Hash getHash() {
    if (hash == null) {
      memoizeHashAndSizeForBlockInclusion();
    }
    return hash;
  }

  /**
   * Returns the size in bytes of the encoded transaction.
   *
   * @return the size in bytes of the encoded transaction.
   */
  @Override
  public int getSizeForAnnouncement() {
    if (sizeForAnnouncement == -1) {
      memoizeSizeForAnnouncement();
    }
    return sizeForAnnouncement;
  }

  /**
   * Returns the size in bytes of the encoded transaction for block inclusion.
   *
   * @return the size in bytes of the encoded transaction for block inclusion.
   */
  @Override
  public int getSizeForBlockInclusion() {
    if (sizeForBlockInclusion == -1) {
      memoizeHashAndSizeForBlockInclusion();
    }
    return sizeForBlockInclusion;
  }

  private void memoizeHashAndSizeForBlockInclusion() {
    final Bytes bytes = TransactionEncoder.encodeOpaqueBytes(this, EncodingContext.BLOCK_BODY);
    hash = hashOf(bytes);
    sizeForBlockInclusion = bytes.size();
    if (!transactionType.supportsBlob() || this.getBlobsWithCommitments().isEmpty()) {
      // for transactions not containing blobs the encoding is the same, so we can set this as well:
      sizeForAnnouncement = sizeForBlockInclusion;
    }
  }

  /**
   * Returns the size in bytes announced to eth/72 peers.
   *
   * <p>This is not the same as {@link #getSizeForAnnouncement()}. An eth/72 {@code
   * PooledTransactions} response elides blob payloads, encoding {@code blobs} as the empty list, so
   * the announced size has to describe what {@code GetPooledTransactions} will actually return.
   * Announcing the full pooled size to an eth/72 peer overstates a blob transaction by roughly 128
   * KiB per blob.
   *
   * @return the size in bytes of the encoded transaction with blob payloads elided
   */
  public int getSizeForEth72Announcement() {
    if (sizeForEth72Announcement == -1) {
      memoizeSizeForEth72Announcement();
    }
    return sizeForEth72Announcement;
  }

  private void memoizeSizeForEth72Announcement() {
    if (!transactionType.supportsBlob() || getBlobsWithCommitments().isEmpty()) {
      // Nothing to elide, so the two encodings coincide.
      sizeForEth72Announcement = getSizeForAnnouncement();
      return;
    }
    sizeForEth72Announcement =
        TransactionEncoder.encodeOpaqueBytes(this, EncodingContext.POOLED_TRANSACTION_ETH_72)
            .size();
  }

  private void memoizeSizeForAnnouncement() {
    final Bytes pooledBytes =
        TransactionEncoder.encodeOpaqueBytes(this, EncodingContext.POOLED_TRANSACTION);
    sizeForAnnouncement = pooledBytes.size();
    if (!transactionType.supportsBlob() || this.getBlobsWithCommitments().isEmpty()) {
      // for transactions not containing blobs the encoding is the same, so we can set these as
      // well:
      sizeForBlockInclusion = sizeForAnnouncement;
      if (hash == null) {
        hash = hashOf(pooledBytes);
      }
    }
  }

  private Hash hashOf(final Bytes canonicalBytes) {
    return transactionType.supportsFrames() ? frameTransactionHash() : Hash.hash(canonicalBytes);
  }

  private Hash frameTransactionHash() {
    return Hash.hash(TransactionEncoder.encodeTrieValue(this));
  }

  @Override
  public boolean isContractCreation() {
    // An EIP-8141 frame transaction has no top-level recipient but is not a contract creation.
    return getTo().isEmpty() && !transactionType.supportsFrames();
  }

  /**
   * Calculates the max up-front cost for the gas the transaction can use.
   *
   * <p>For an EIP-8141 frame transaction this is its {@code max_fee}, which caps what it pays for
   * all of its execution, state and blob gas.
   *
   * @return the max up-front cost for the gas the transaction can use.
   */
  public Wei getMaxUpfrontGasCost(final long blobGasPerBlock) {
    if (transactionType.supportsFrames()) {
      return maxFee.orElseThrow();
    }
    return getUpfrontGasCost(
        getMaxGasPrice(), getMaxFeePerBlobGas().orElse(Wei.ZERO), blobGasPerBlock);
  }

  /**
   * Calculates the up-front cost for the gas and blob gas the transaction can use.
   *
   * @param gasPrice the gas price to use
   * @param blobGasPrice the blob gas price to use
   * @return the up-front cost for the gas the transaction can use.
   */
  public Wei getUpfrontGasCost(
      final Wei gasPrice, final Wei blobGasPrice, final long totalBlobGas) {
    if (gasPrice == null) {
      return Wei.ZERO;
    }

    final var cost = calculateUpfrontGasCost(gasPrice, blobGasPrice, totalBlobGas);

    if (cost.bitLength() > 256) {
      return Wei.MAX_WEI;
    } else {
      return Wei.of(cost);
    }
  }

  public BigInteger calculateUpfrontGasCost(
      final Wei gasPrice, final Wei blobGasPrice, final long totalBlobGas) {
    var cost =
        new BigInteger(1, Longs.toByteArray(getGasLimit())).multiply(gasPrice.getAsBigInteger());

    if (transactionType.supportsBlob()) {
      cost = cost.add(blobGasPrice.getAsBigInteger().multiply(BigInteger.valueOf(totalBlobGas)));
    }

    return cost;
  }

  /**
   * Calculates the up-front cost for the transaction.
   *
   * <p>The up-front cost is paid by the sender account before the transaction is executed. The
   * sender must have the amount in its account balance to execute and some of this amount may be
   * refunded after the transaction has executed.
   *
   * @return the up-front gas cost for the transaction
   */
  public Wei getUpfrontCost(final long totalBlobGas) {
    Wei maxUpfrontGasCost = getMaxUpfrontGasCost(totalBlobGas);
    Wei result = maxUpfrontGasCost.add(getValue());
    return (maxUpfrontGasCost.compareTo(result) > 0) ? Wei.MAX_WEI : result;
  }

  /**
   * Return the maximum fee per gas the sender is willing to pay for this transaction.
   *
   * <p>An EIP-8141 frame transaction caps its total fee rather than its fee per gas, so for it this
   * is {@code max_fee} spread over its gas limit, rounded down: the highest base fee its budget
   * covers on every unit of {@code max_gas}, ignoring blob gas.
   *
   * @return max fee per gas in wei
   */
  public Wei getMaxGasPrice() {
    if (transactionType.supportsFrames()) {
      return maxFee.orElseThrow().divide(gasLimit);
    }
    return maxFeePerGas.orElseGet(
        () ->
            gasPrice.orElseThrow(
                () ->
                    new IllegalStateException(
                        "Transaction requires either gasPrice or maxFeePerGas")));
  }

  /**
   * Calculates the effectiveGasPrice of a transaction on the basis of an {@code Optional<Long>}
   * baseFee and handles unwrapping Optional fee parameters. If baseFee is present, effective gas is
   * calculated as:
   *
   * <p>min((baseFeePerGas + maxPriorityFeePerGas), maxFeePerGas)
   *
   * <p>Otherwise, return gasPrice for legacy transactions.
   *
   * @param baseFeePerGas optional baseFee from the block header, if we are post-london
   * @return the effective gas price.
   */
  public final Wei getEffectiveGasPrice(final Optional<Wei> baseFeePerGas) {
    return getEffectivePriorityFeePerGas(baseFeePerGas).addExact(baseFeePerGas.orElse(Wei.ZERO));
  }

  public Optional<Bytes> getRawRlp() {
    return rawRlp;
  }

  @Override
  public TransactionType getType() {
    return this.transactionType;
  }

  @Override
  public Optional<List<VersionedHash>> getVersionedHashes() {
    return versionedHashes;
  }

  @Override
  public Optional<BlobsWithCommitments> getBlobsWithCommitments() {
    return blobsWithCommitments;
  }

  @Override
  public Optional<List<CodeDelegation>> getCodeDelegationList() {
    return maybeCodeDelegationList;
  }

  @Override
  public int codeDelegationListSize() {
    return maybeCodeDelegationList.map(List::size).orElse(0);
  }

  /**
   * Returns the EIP-8141 frames of a frame transaction.
   *
   * @return the frames, or empty for other transaction types
   */
  public Optional<List<Frame>> getFrames() {
    return maybeFrames;
  }

  /**
   * Returns the proofs of an EIP-8141 frame transaction, one per proof frame in frame order.
   *
   * @return the proofs, or empty for other transaction types
   */
  public Optional<List<Bytes>> getProofs() {
    return maybeProofs;
  }

  /**
   * Computes the EIP-8141 canonical signature hash, the SHA-256 hash of the EIP-6493 signing data
   * of the payload. The payload holds the length of each proof, not the proof.
   *
   * @return the canonical frame transaction signature hash
   */
  public Hash getFrameSignatureHash() {
    checkState(
        transactionType.supportsFrames(), "Signature hash only defined for frame transactions");
    if (frameSignatureHash == null) {
      frameSignatureHash = Hash.wrap(sha256(encodedPreimage()));
    }
    return frameSignatureHash;
  }

  /**
   * Computes the EIP-8141 hash_tree_root of a frame transaction, which binds its signature hash to
   * its proofs. The transactions trie holds it after the type byte.
   *
   * @return the hash_tree_root of the frame transaction
   */
  public Bytes32 getFrameTransactionRoot() {
    checkState(
        transactionType.supportsFrames(), "hash_tree_root only defined for frame transactions");
    if (frameTransactionRoot == null) {
      frameTransactionRoot = FrameTransactionEncoder.hashTreeRoot(this);
    }
    return frameTransactionRoot;
  }

  /**
   * Verifies the claim of each EIP-8141 proof frame with its protocol verifier, once per set of
   * precompiles.
   *
   * @param precompiles the precompiles that hold the protocol verifiers
   * @return the index of the first proof frame whose claim does not hold, or empty if all hold
   */
  public OptionalInt verifyProofs(final PrecompileContractRegistry precompiles) {
    if (proofsVerifiedUnder == precompiles) {
      return OptionalInt.empty();
    }
    final Bytes32 signatureHash = Bytes32.wrap(getFrameSignatureHash().getBytes());
    final List<Frame> frames = getFrames().orElseThrow();
    final List<Bytes> proofs = getProofs().orElseThrow();
    for (int i = 0; i < frames.size(); i++) {
      final Frame frame = frames.get(i);
      if (frame.isProof() && !claimHolds(frame, proofs.get(i), precompiles, signatureHash)) {
        return OptionalInt.of(i);
      }
    }
    proofsVerifiedUnder = precompiles;
    return OptionalInt.empty();
  }

  private boolean claimHolds(
      final Frame proofFrame,
      final Bytes proof,
      final PrecompileContractRegistry precompiles,
      final Bytes32 signatureHash) {
    return precompiles.get(proofFrame.resolvedTarget(getSender()))
            instanceof ProtocolVerifier verifier
        && verifier.verify(proofFrame.verifierInput(signatureHash, proof));
  }

  /**
   * Whether {@link #verifyProofs} found every proof frame's claim to hold under these precompiles.
   *
   * @param precompiles the precompiles that hold the protocol verifiers
   * @return true if every claim was verified to hold under these precompiles
   */
  public boolean proofsHoldUnder(final PrecompileContractRegistry precompiles) {
    return proofsVerifiedUnder == precompiles;
  }

  /**
   * Return the list of transaction hashes extracted from the collection of Transaction passed as
   * argument
   *
   * @param transactions a collection of transactions
   * @return the list of transaction hashes
   */
  public static List<Hash> toHashList(final Collection<Transaction> transactions) {
    return transactions.stream().map(Transaction::getHash).toList();
  }

  private static Bytes32 computeSenderRecoveryHash(
      final TransactionType transactionType,
      final long nonce,
      final Wei gasPrice,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final Wei maxFeePerBlobGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Payload payload,
      final Optional<List<AccessListEntry>> accessList,
      final List<VersionedHash> versionedHashes,
      final Optional<List<CodeDelegation>> codeDelegationList,
      final ChainId chainId) {
    if (transactionType.requiresChainId()) {
      checkArgument(chainId.isPresent(), "Transaction type %s requires chainId", transactionType);
    }
    final Bytes preimage =
        getPreimage(
            transactionType,
            nonce,
            gasPrice,
            maxPriorityFeePerGas,
            maxFeePerGas,
            maxFeePerBlobGas,
            gasLimit,
            to,
            value,
            payload.getPayloadBytes(),
            accessList,
            versionedHashes,
            codeDelegationList,
            chainId);
    return keccak256(preimage);
  }

  @Override
  public Bytes encodedPreimage() {
    if (transactionType.supportsFrames()) {
      // EIP-8141: the EIP-6493 signing data, hashed with SHA-256 rather than Keccak-256.
      return FrameTransactionEncoder.signingData(this);
    }
    return getPreimage(
        transactionType,
        nonce,
        gasPrice.orElse(null),
        maxPriorityFeePerGas.orElse(null),
        maxFeePerGas.orElse(null),
        maxFeePerBlobGas.orElse(null),
        gasLimit,
        to,
        value,
        payload.getPayloadBytes(),
        maybeAccessList,
        versionedHashes.orElse(null),
        maybeCodeDelegationList,
        chainId);
  }

  private static Bytes getPreimage(
      final TransactionType transactionType,
      final long nonce,
      final Wei gasPrice,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final Wei maxFeePerBlobGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final Optional<List<AccessListEntry>> accessList,
      final List<VersionedHash> versionedHashes,
      final Optional<List<CodeDelegation>> codeDelegationList,
      final ChainId chainId) {
    final Bytes preimage =
        switch (transactionType) {
          case FRONTIER -> frontierPreimage(nonce, gasPrice, gasLimit, to, value, payload, chainId);
          case EIP1559 ->
              eip1559Preimage(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList);
          case BLOB ->
              blobPreimage(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  maxFeePerBlobGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList,
                  versionedHashes);
          case ACCESS_LIST ->
              accessListPreimage(
                  nonce,
                  gasPrice,
                  gasLimit,
                  to,
                  value,
                  payload,
                  accessList.orElseThrow(
                      () ->
                          new IllegalStateException(
                              "Developer error: the transaction should be guaranteed to have an access list here")),
                  chainId);
          case DELEGATE_CODE ->
              codeDelegationPreimage(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList,
                  codeDelegationList.orElseThrow(
                      () ->
                          new IllegalStateException(
                              "Developer error: the transaction should be guaranteed to have a code delegations here")));
          // EIP-8141 frame transactions have no outer signature; their signing payload is
          // instance-scoped and built directly in encodedPreimage().
          case FRAME ->
              throw new IllegalStateException(
                  "Frame transactions have no sender recovery preimage");
        };
    return preimage;
  }

  private static Bytes frontierPreimage(
      final long nonce,
      final Wei gasPrice,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final ChainId chainId) {
    return RLP.encode(
        rlpOutput -> {
          rlpOutput.startList();
          rlpOutput.writeLongScalar(nonce);
          rlpOutput.writeUInt256Scalar(gasPrice);
          rlpOutput.writeLongScalar(gasLimit);
          rlpOutput.writeBytes(to.map(BytesHolder::getBytes).map(Bytes::copy).orElse(Bytes.EMPTY));
          rlpOutput.writeUInt256Scalar(value);
          rlpOutput.writeBytes(payload);
          if (chainId.isPresent()) {
            chainId.writeTo(rlpOutput);
            rlpOutput.writeUInt256Scalar(UInt256.ZERO);
            rlpOutput.writeUInt256Scalar(UInt256.ZERO);
          }
          rlpOutput.endList();
        });
  }

  private static Bytes eip1559Preimage(
      final long nonce,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final ChainId chainId,
      final Optional<List<AccessListEntry>> accessList) {
    final Bytes encoded =
        RLP.encode(
            rlpOutput -> {
              rlpOutput.startList();
              eip1559PreimageFields(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList,
                  rlpOutput);
              rlpOutput.endList();
            });
    return Bytes.concatenate(Bytes.of(TransactionType.EIP1559.getSerializedType()), encoded);
  }

  private static void eip1559PreimageFields(
      final long nonce,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final ChainId chainId,
      final Optional<List<AccessListEntry>> accessList,
      final RLPOutput rlpOutput) {
    chainId.writeTo(rlpOutput);
    rlpOutput.writeLongScalar(nonce);
    rlpOutput.writeUInt256Scalar(maxPriorityFeePerGas);
    rlpOutput.writeUInt256Scalar(maxFeePerGas);
    rlpOutput.writeLongScalar(gasLimit);
    rlpOutput.writeBytes(to.map(BytesHolder::getBytes).map(Bytes::copy).orElse(Bytes.EMPTY));
    rlpOutput.writeUInt256Scalar(value);
    rlpOutput.writeBytes(payload);
    AccessListTransactionEncoder.writeAccessList(rlpOutput, accessList);
  }

  private static Bytes blobPreimage(
      final long nonce,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final Wei maxFeePerBlobGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final ChainId chainId,
      final Optional<List<AccessListEntry>> accessList,
      final List<VersionedHash> versionedHashes) {

    final Bytes encoded =
        RLP.encode(
            rlpOutput -> {
              rlpOutput.startList();
              eip1559PreimageFields(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList,
                  rlpOutput);
              rlpOutput.writeUInt256Scalar(maxFeePerBlobGas);
              BlobTransactionEncoder.writeBlobVersionedHashes(rlpOutput, versionedHashes);
              rlpOutput.endList();
            });
    return Bytes.concatenate(Bytes.of(TransactionType.BLOB.getSerializedType()), encoded);
  }

  private static Bytes accessListPreimage(
      final long nonce,
      final Wei gasPrice,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final List<AccessListEntry> accessList,
      final ChainId chainId) {
    final Bytes encode =
        RLP.encode(
            rlpOutput -> {
              rlpOutput.startList();
              AccessListTransactionEncoder.encodeAccessListInner(
                  chainId, nonce, gasPrice, gasLimit, to, value, payload, accessList, rlpOutput);
              rlpOutput.endList();
            });
    return Bytes.concatenate(Bytes.of(TransactionType.ACCESS_LIST.getSerializedType()), encode);
  }

  private static Bytes codeDelegationPreimage(
      final long nonce,
      final Wei maxPriorityFeePerGas,
      final Wei maxFeePerGas,
      final long gasLimit,
      final Optional<Address> to,
      final Wei value,
      final Bytes payload,
      final ChainId chainId,
      final Optional<List<AccessListEntry>> accessList,
      final List<CodeDelegation> authorizationList) {
    final Bytes encoded =
        RLP.encode(
            rlpOutput -> {
              rlpOutput.startList();
              eip1559PreimageFields(
                  nonce,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  chainId,
                  accessList,
                  rlpOutput);
              CodeDelegationTransactionEncoder.encodeCodeDelegationInner(
                  authorizationList, rlpOutput);
              rlpOutput.endList();
            });
    return Bytes.concatenate(Bytes.of(TransactionType.DELEGATE_CODE.getSerializedType()), encoded);
  }

  @Override
  public boolean equals(final Object other) {
    if (!(other instanceof Transaction that)) {
      return false;
    }
    return Objects.equals(this.chainId, that.chainId)
        && this.gasLimit == that.gasLimit
        && Objects.equals(this.gasPrice, that.gasPrice)
        && Objects.equals(this.maxPriorityFeePerGas, that.maxPriorityFeePerGas)
        && Objects.equals(this.maxFeePerGas, that.maxFeePerGas)
        && Objects.equals(this.maxFeePerBlobGas, that.maxFeePerBlobGas)
        && Objects.equals(this.maxFee, that.maxFee)
        && this.nonce == that.nonce
        && Objects.equals(this.payload, that.payload)
        && Objects.equals(this.signature, that.signature)
        && Objects.equals(this.to, that.to)
        && Objects.equals(this.value, that.value)
        && Objects.equals(this.getV(), that.getV());
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        nonce,
        gasPrice,
        maxPriorityFeePerGas,
        maxFeePerGas,
        maxFeePerBlobGas,
        maxFee,
        gasLimit,
        to,
        value,
        payload.getPayloadBytes(),
        signature,
        chainId);
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder();
    sb.append(
            transactionType.supportsBlob()
                ? "Blob"
                : isContractCreation() ? "ContractCreation" : "MessageCall")
        .append("{");
    sb.append("type=").append(getType()).append(", ");
    sb.append("nonce=").append(getNonce()).append(", ");
    getGasPrice()
        .ifPresent(gp -> sb.append("gasPrice=").append(gp.toHumanReadableString()).append(", "));
    if (getMaxPriorityFeePerGas().isPresent() && getMaxFeePerGas().isPresent()) {
      sb.append("maxPriorityFeePerGas=")
          .append(getMaxPriorityFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
      sb.append("maxFeePerGas=")
          .append(getMaxFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
      getMaxFeePerBlobGas()
          .ifPresent(
              wei ->
                  sb.append("maxFeePerBlobGas=").append(wei.toHumanReadableString()).append(", "));
    }
    if (getMaxPriorityFeePerGas().isPresent() && getMaxFee().isPresent()) {
      sb.append("maxPriorityFeePerGas=")
          .append(getMaxPriorityFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
      sb.append("maxFee=").append(getMaxFee().map(Wei::toHumanReadableString).get()).append(", ");
    }
    sb.append("gasLimit=").append(getGasLimit()).append(", ");
    if (getTo().isPresent()) sb.append("to=").append(getTo().get()).append(", ");
    sb.append("value=").append(getValue()).append(", ");
    sb.append("sig=").append(getSignature()).append(", ");
    if (chainId.isPresent()) sb.append("chainId=").append(chainId).append(", ");
    if (transactionType.equals(TransactionType.ACCESS_LIST)) {
      sb.append("accessList=").append(maybeAccessList).append(", ");
    }
    if (versionedHashes.isPresent()) {
      final List<VersionedHash> vhs = versionedHashes.get();
      if (!vhs.isEmpty()) {
        sb.append("versionedHashes=[");
        sb.append(
            vhs.get(0)
                .toString()); // can't be empty if present, as this is checked in the constructor
        for (int i = 1; i < vhs.size(); i++) {
          sb.append(", ").append(vhs.get(i).toString());
        }
        sb.append("], ");
      }
    }
    if (transactionType.supportsBlob()) {
      sb.append("numberOfBlobs=")
          // counted from the bundles, since getBlobs() is empty for a sidecar holding cells
          .append(blobsWithCommitments.map(bwc -> bwc.getBlobProofBundles().size()).orElse(-1))
          .append(", ");
      sb.append("cellsHeld=")
          .append(blobsWithCommitments.map(bwc -> bwc.getCellMask().toString()).orElse("{}"))
          .append(", ");
    }
    if (transactionType.supportsDelegateCode()) {
      sb.append("numberOfCodeDelegations=")
          .append(maybeCodeDelegationList.map(List::size).orElse(-1))
          .append(", ");
    }
    sb.append("payload=").append(getPayload());
    return sb.append("}").toString();
  }

  public String toTraceLog() {
    final StringBuilder sb = new StringBuilder();
    sb.append(getHash()).append("={");
    sb.append(
            transactionType.supportsBlob()
                ? "Blob"
                : isContractCreation() ? "ContractCreation" : "MessageCall")
        .append(", ");
    sb.append(getNonce()).append(", ");
    sb.append(senderForLog()).append(", ");
    sb.append(getType()).append(", ");
    getGasPrice()
        .ifPresent(gp -> sb.append("gp: ").append(gp.toHumanReadableString()).append(", "));
    if (getMaxPriorityFeePerGas().isPresent() && getMaxFeePerGas().isPresent()) {
      sb.append("mf: ")
          .append(getMaxFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
      sb.append("pf: ")
          .append(getMaxPriorityFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
      getMaxFeePerBlobGas()
          .ifPresent(wei -> sb.append("df: ").append(wei.toHumanReadableString()).append(", "));
    }
    if (getMaxPriorityFeePerGas().isPresent() && getMaxFee().isPresent()) {
      sb.append("tf: ").append(getMaxFee().map(Wei::toHumanReadableString).get()).append(", ");
      sb.append("pf: ")
          .append(getMaxPriorityFeePerGas().map(Wei::toHumanReadableString).get())
          .append(", ");
    }
    if (transactionType.supportsBlob()) {
      sb.append("b: ")
          // counted from the bundles, since getBlobs() is empty for a sidecar holding cells
          .append(blobsWithCommitments.map(bwc -> bwc.getBlobProofBundles().size()).orElse(-1));
      // only cell proof sidecars have a cell mask, and without a sidecar the -1 above says enough
      blobsWithCommitments
          .filter(bwc -> bwc.getBlobType() != BlobType.KZG_PROOF)
          .ifPresent(bwc -> sb.append(bwc.getCellMask()));
      sb.append(", ");
    }
    if (transactionType.supportsDelegateCode()) {
      sb.append("cd: ").append(maybeCodeDelegationList.map(List::size).orElse(-1)).append(", ");
    }
    sb.append("gl: ").append(getGasLimit()).append(", ");
    sb.append("v: ").append(getValue().toHumanReadableString()).append(", ");
    getTo().ifPresent(t -> sb.append("to: ").append(t));
    return sb.append("}").toString();
  }

  /**
   * The sender to show in logs. Logging a transaction must not fail, also when it has a signature
   * that does not recover a public key, e.g. an inclusion list transaction (EIP-7805) that is
   * logged before being validated.
   */
  private String senderForLog() {
    try {
      return getSender().toString();
    } catch (final IllegalArgumentException | IllegalStateException e) {
      return "<unrecoverable sender>";
    }
  }

  @Override
  public Optional<Address> contractAddress() {
    if (isContractCreation()) {
      return Optional.of(Address.contractAddress(getSender(), getNonce()));
    }
    return Optional.empty();
  }

  /**
   * Creates a copy of this transaction that does not share any underlying byte array.
   *
   * <p>This is useful in case the transaction is built from a block body and fields, like to or
   * payload, are wrapping (and so keeping references) sections of the large RLP encoded block body,
   * and we plan to keep the transaction around for some time, like in the txpool in case of a
   * reorg, and do not want to keep all the block body in memory for a long time, but only the
   * actual transaction.
   *
   * @return a copy of the transaction
   */
  public Transaction detachedCopy() {
    final Optional<Address> detachedTo = to.map(address -> Address.wrap(address.getBytes().copy()));
    final Optional<List<AccessListEntry>> detachedAccessList =
        maybeAccessList.map(
            accessListEntries ->
                accessListEntries.stream().map(this::accessListDetachedCopy).toList());
    final Optional<List<VersionedHash>> detachedVersionedHashes =
        versionedHashes.map(
            hashes ->
                hashes.stream()
                    .map(vh -> new VersionedHash(Bytes32.wrap(vh.getBytes().copy())))
                    .toList());
    final Optional<BlobsWithCommitments> detachedBlobsWithCommitments =
        blobsWithCommitments.map(
            withCommitments -> withCommitments.detachedCopy(detachedVersionedHashes.get()));
    final Optional<List<CodeDelegation>> detachedCodeDelegationList =
        maybeCodeDelegationList.map(
            codeDelegations ->
                codeDelegations.stream().map(this::codeDelegationDetachedCopy).toList());
    final Optional<List<Frame>> detachedFrames =
        maybeFrames.map(frames -> frames.stream().map(this::frameDetachedCopy).toList());
    final Optional<List<Bytes>> detachedProofs =
        maybeProofs.map(proofs -> proofs.stream().map(Bytes::copy).toList());

    final var copiedTx =
        new Transaction(
            true,
            transactionType,
            nonce,
            gasPrice,
            maxPriorityFeePerGas,
            maxFeePerGas,
            maxFeePerBlobGas,
            maxFee,
            gasLimit,
            detachedTo,
            value,
            signature,
            payload.detachedCopy(),
            detachedAccessList,
            sender,
            chainId,
            detachedVersionedHashes,
            detachedBlobsWithCommitments,
            detachedCodeDelegationList,
            detachedFrames,
            detachedProofs,
            Optional.empty(),
            Optional.ofNullable(hash),
            sizeForAnnouncement,
            sizeForEth72Announcement,
            sizeForBlockInclusion);

    // copy also the computed fields, to avoid to recompute them
    copiedTx.sender = this.sender;
    copiedTx.hashNoSignature = this.hashNoSignature;
    copiedTx.frameSignatureHash = this.frameSignatureHash;
    copiedTx.frameTransactionRoot = this.frameTransactionRoot;

    return copiedTx;
  }

  private AccessListEntry accessListDetachedCopy(final AccessListEntry accessListEntry) {
    final Address detachedAddress = Address.wrap(accessListEntry.address().getBytes().copy());
    final var detachedStorage = accessListEntry.storageKeys().stream().map(Bytes32::copy).toList();
    return new AccessListEntry(detachedAddress, detachedStorage);
  }

  private CodeDelegation codeDelegationDetachedCopy(final CodeDelegation codeDelegation) {
    if (codeDelegation instanceof org.hyperledger.besu.ethereum.core.CodeDelegation recoverable) {
      return recoverable.detachedCopy();
    }
    final Address detachedAddress = Address.wrap(codeDelegation.address().getBytes().copy());
    return new org.hyperledger.besu.ethereum.core.CodeDelegation(
        ChainId.fromCodeDelegation(codeDelegation),
        detachedAddress,
        codeDelegation.nonce(),
        codeDelegation.signature());
  }

  private Frame frameDetachedCopy(final Frame frame) {
    return new Frame(
        frame.mode(),
        frame.flags(),
        frame.target().map(address -> Address.wrap(address.getBytes().copy())),
        frame.executionGasLimit(),
        frame.stateGasLimit(),
        frame.value(),
        frame.data().copy());
  }

  public static class Builder {
    private static final Optional<List<AccessListEntry>> EMPTY_ACCESS_LIST = Optional.of(List.of());

    protected TransactionType transactionType;

    protected long nonce = -1L;

    protected Wei gasPrice;

    protected Wei maxPriorityFeePerGas;

    protected Wei maxFeePerGas;
    protected Wei maxFeePerBlobGas;
    protected Wei maxFee;

    protected long gasLimit = -1L;

    protected Optional<Address> to = Optional.empty();

    protected Wei value;

    protected SECPSignature signature;

    protected Payload payload;

    protected Optional<List<AccessListEntry>> accessList = Optional.empty();

    protected Address sender;

    protected ChainId chainId = ChainId.absent();
    protected Optional<BigInteger> v = Optional.empty();
    protected List<VersionedHash> versionedHashes = null;
    private BlobsWithCommitments blobsWithCommitments;
    protected Optional<List<CodeDelegation>> codeDelegationAuthorizations = Optional.empty();
    protected Optional<List<Frame>> frames = Optional.empty();
    protected List<Bytes> proofs = null;
    protected Bytes rawRlp = null;
    private Optional<Hash> hash = Optional.empty();
    private Hash frameSignatureHash = null;
    private Bytes32 frameTransactionRoot = null;
    private int sizeForAnnouncement = -1;
    private int sizeForEth72Announcement = -1;
    private int sizeForBlockInclusion = -1;

    public Builder copiedFrom(final Transaction toCopy) {
      this.transactionType = toCopy.transactionType;
      this.nonce = toCopy.nonce;
      this.gasPrice = toCopy.gasPrice.orElse(null);
      this.maxPriorityFeePerGas = toCopy.maxPriorityFeePerGas.orElse(null);
      this.maxFeePerGas = toCopy.maxFeePerGas.orElse(null);
      this.maxFeePerBlobGas = toCopy.maxFeePerBlobGas.orElse(null);
      this.maxFee = toCopy.maxFee.orElse(null);
      this.gasLimit = toCopy.gasLimit;
      this.to = toCopy.to;
      this.value = toCopy.value;
      this.signature = toCopy.signature;
      this.payload = toCopy.payload;
      this.accessList = toCopy.maybeAccessList;
      this.sender = toCopy.sender;
      this.chainId = toCopy.chainId;
      this.versionedHashes = toCopy.versionedHashes.orElse(null);
      this.blobsWithCommitments = toCopy.blobsWithCommitments.orElse(null);
      this.codeDelegationAuthorizations = toCopy.maybeCodeDelegationList;
      this.frames = toCopy.maybeFrames;
      this.proofs = toCopy.maybeProofs.orElse(null);
      return this;
    }

    public Builder type(final TransactionType transactionType) {
      this.transactionType = transactionType;
      return this;
    }

    public Builder chainId(final BigInteger chainId) {
      this.chainId = ChainId.of(chainId);
      return this;
    }

    public Builder chainId(final ChainId chainId) {
      this.chainId = chainId;
      return this;
    }

    public Builder v(final BigInteger v) {
      this.v = Optional.of(v);
      return this;
    }

    public Builder gasPrice(final Wei gasPrice) {
      this.gasPrice = gasPrice;
      return this;
    }

    public Builder maxPriorityFeePerGas(final Wei maxPriorityFeePerGas) {
      this.maxPriorityFeePerGas = maxPriorityFeePerGas;
      return this;
    }

    public Builder maxFeePerGas(final Wei maxFeePerGas) {
      this.maxFeePerGas = maxFeePerGas;
      return this;
    }

    public Builder maxFeePerBlobGas(final Wei maxFeePerBlobGas) {
      this.maxFeePerBlobGas = maxFeePerBlobGas;
      return this;
    }

    public Builder maxFee(final Wei maxFee) {
      this.maxFee = maxFee;
      return this;
    }

    public Builder gasLimit(final long gasLimit) {
      this.gasLimit = gasLimit;
      return this;
    }

    public Builder nonce(final long nonce) {
      this.nonce = nonce;
      return this;
    }

    public Builder value(final Wei value) {
      this.value = value;
      return this;
    }

    public Builder to(final Address to) {
      this.to = Optional.ofNullable(to);
      return this;
    }

    public Builder payload(final Bytes payload) {
      this.payload = new Payload(payload);
      return this;
    }

    public Builder accessList(final List<AccessListEntry> accessList) {
      this.accessList =
          accessList == null
              ? Optional.empty()
              : accessList.isEmpty() ? EMPTY_ACCESS_LIST : Optional.of(accessList);
      return this;
    }

    public Builder sender(final Address sender) {
      this.sender = sender;
      return this;
    }

    public Builder signature(final SECPSignature signature) {
      this.signature = signature;
      return this;
    }

    public Builder versionedHashes(final List<VersionedHash> versionedHashes) {
      this.versionedHashes = versionedHashes;
      return this;
    }

    public Builder frames(final List<Frame> frames) {
      this.frames = Optional.ofNullable(frames);
      return this;
    }

    /**
     * Sets the proofs of an EIP-8141 frame transaction, one per proof frame in frame order. A frame
     * transaction built without them has none.
     *
     * @param proofs the proofs
     * @return this builder
     */
    public Builder proofs(final List<Bytes> proofs) {
      this.proofs = proofs;
      return this;
    }

    public Builder rawRlp(final Bytes rawRlp) {
      this.rawRlp = rawRlp;
      return this;
    }

    /**
     * Sets the EIP-8141 canonical signature hash, for a decoder that computed it from the same
     * payload.
     *
     * @param frameSignatureHash the canonical signature hash
     * @return this builder
     */
    public Builder frameSignatureHash(final Hash frameSignatureHash) {
      this.frameSignatureHash = frameSignatureHash;
      return this;
    }

    /**
     * Sets the EIP-8141 hash_tree_root of a frame transaction, for a decoder that computed it from
     * the same payload.
     *
     * @param frameTransactionRoot the hash_tree_root of the frame transaction
     * @return this builder
     */
    public Builder frameTransactionRoot(final Bytes32 frameTransactionRoot) {
      this.frameTransactionRoot = frameTransactionRoot;
      return this;
    }

    public Builder hash(final Hash hash) {
      this.hash = Optional.ofNullable(hash);
      return this;
    }

    public Builder sizeForAnnouncement(final int sizeForAnnouncement) {
      this.sizeForAnnouncement = sizeForAnnouncement;
      return this;
    }

    public Builder sizeForEth72Announcement(final int sizeForEth72Announcement) {
      this.sizeForEth72Announcement = sizeForEth72Announcement;
      return this;
    }

    public Builder sizeForBlockInclusion(final int sizeForBlockInclusion) {
      this.sizeForBlockInclusion = sizeForBlockInclusion;
      return this;
    }

    public Builder guessType() {
      if (codeDelegationAuthorizations.isPresent()) {
        transactionType = TransactionType.DELEGATE_CODE;
      } else if (versionedHashes != null && !versionedHashes.isEmpty()) {
        transactionType = TransactionType.BLOB;
      } else if (maxPriorityFeePerGas != null || maxFeePerGas != null) {
        transactionType = TransactionType.EIP1559;
      } else if (accessList.isPresent()) {
        transactionType = TransactionType.ACCESS_LIST;
      } else {
        transactionType = TransactionType.FRONTIER;
      }
      return this;
    }

    public TransactionType getTransactionType() {
      return transactionType;
    }

    public Transaction build() {
      if (transactionType == null) guessType();
      if (transactionType.supportsFrames()) {
        // Frame transactions carry no explicit fields for gas limit, value or payload; the gas
        // limit is derived as the EIP-8141 max_gas the payer can be charged for.
        if (gasLimit == -1L && frames.isPresent() && sender != null) {
          gasLimit = FrameTransactionGas.maxGas(frames.get(), sender);
        }
        if (value == null) {
          value = Wei.ZERO;
        }
        if (payload == null) {
          payload = new Payload(Bytes.EMPTY);
        }
        if (proofs == null) {
          proofs = List.of();
        }
      }
      final Transaction transaction =
          new Transaction(
              false,
              transactionType,
              nonce,
              Optional.ofNullable(gasPrice),
              Optional.ofNullable(maxPriorityFeePerGas),
              Optional.ofNullable(maxFeePerGas),
              Optional.ofNullable(maxFeePerBlobGas),
              Optional.ofNullable(maxFee),
              gasLimit,
              to,
              value,
              signature,
              payload,
              accessList,
              sender,
              chainId,
              Optional.ofNullable(versionedHashes),
              Optional.ofNullable(blobsWithCommitments),
              codeDelegationAuthorizations,
              frames,
              Optional.ofNullable(proofs),
              Optional.ofNullable(rawRlp),
              hash,
              sizeForAnnouncement,
              sizeForEth72Announcement,
              sizeForBlockInclusion);
      transaction.frameSignatureHash = frameSignatureHash;
      transaction.frameTransactionRoot = frameTransactionRoot;
      return transaction;
    }

    public Transaction signAndBuild(final KeyPair keys) {
      checkState(
          signature == null, "The transaction signature has already been provided to this builder");
      signature(computeSignature(keys));
      sender(
          Address.extract(
              Bytes32.wrap(Hash.hash(keys.getPublicKey().getEncodedBytes()).getBytes())));
      return build();
    }

    SECPSignature computeSignature(final KeyPair keys) {
      return SignatureAlgorithmFactory.getInstance()
          .sign(
              computeSenderRecoveryHash(
                  transactionType,
                  nonce,
                  gasPrice,
                  maxPriorityFeePerGas,
                  maxFeePerGas,
                  maxFeePerBlobGas,
                  gasLimit,
                  to,
                  value,
                  payload,
                  accessList,
                  versionedHashes,
                  codeDelegationAuthorizations,
                  chainId),
              keys);
    }

    public Builder kzgBlobs(
        final BlobType blobType,
        final List<KZGCommitment> kzgCommitments,
        final List<Blob> blobs,
        final List<KZGProof> kzgProofs) {
      this.blobsWithCommitments =
          switch (blobType) {
            case KZG_PROOF ->
                BlobsWithCommitments.createFromBlobsType0(
                    kzgCommitments, blobs, kzgProofs, versionedHashes);
            case KZG_CELL_PROOFS ->
                BlobsWithCommitments.createFromBlobsType1(
                    kzgCommitments,
                    blobs,
                    // partition takes the size of each group, not the number of groups
                    Lists.partition(kzgProofs, CELL_PROOFS_PER_BLOB),
                    versionedHashes);
          };
      return this;
    }

    public Builder kzgBlobCells(
        final List<KZGCommitment> kzgCommitments,
        final List<CellsWithMask> cellsWithMaskList,
        final List<KZGProof> kzgProofs) {
      this.blobsWithCommitments =
          BlobsWithCommitments.createFromBlobCells(
              kzgCommitments, cellsWithMaskList, kzgProofs, versionedHashes);
      return this;
    }

    public Builder blobsWithCommitments(final BlobsWithCommitments blobsWithCommitments) {
      this.blobsWithCommitments = blobsWithCommitments;
      return this;
    }

    public Builder codeDelegations(final List<CodeDelegation> codeDelegations) {
      this.codeDelegationAuthorizations = Optional.ofNullable(codeDelegations);
      return this;
    }
  }
}
