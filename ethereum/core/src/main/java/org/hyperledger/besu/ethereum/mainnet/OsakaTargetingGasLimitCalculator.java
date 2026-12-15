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
package org.hyperledger.besu.ethereum.mainnet;

import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.mainnet.feemarket.BaseFeeMarket;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;

import java.math.BigInteger;
import java.util.OptionalInt;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OsakaTargetingGasLimitCalculator extends CancunTargetingGasLimitCalculator {
  private static final Logger LOG = LoggerFactory.getLogger(OsakaTargetingGasLimitCalculator.class);

  /**
   * The EIP-7825 transaction gas limit cap value (2^24). Through Osaka this caps {@code tx.gas}
   * itself; EIP-8037 (Amsterdam) repurposes the same value as the cap on {@code
   * max(intrinsic_execution, calldata_floor)}. See {@link #transactionGasLimitCap()} and {@link
   * #transactionIntrinsicGasLimitCap()}.
   */
  public static final long EIP_7825_TRANSACTION_GAS_LIMIT_CAP = 16_777_216L;

  /** The max number of blobs per transaction defined for Osaka (BLOB_COUNT_LIMIT) */
  private static final int PROTOCOL_MAX_BLOBS_PER_TRANSACTION = 6;

  /** The blob base cost constant for Osaka */
  private static final long BLOB_BASE_COST = 1 << 13; // 2^13

  private final long transactionGasLimitCap;
  private final long transactionBlobGasLimitCap;
  private final long blockBuilderTransactionBlobGasLimit;
  private final long blockBuilderBlobGasLimit;

  public OsakaTargetingGasLimitCalculator(
      final long londonForkBlock,
      final BaseFeeMarket feeMarket,
      final GasCalculator gasCalculator,
      final int maxBlobsPerBlock,
      final int targetBlobsPerBlock,
      final OptionalInt maxBlobsPerTransaction,
      final OptionalInt userMaxBlobsPerBlock) {
    this(
        londonForkBlock,
        feeMarket,
        gasCalculator,
        maxBlobsPerBlock,
        targetBlobsPerBlock,
        maxBlobsPerTransaction,
        userMaxBlobsPerBlock,
        EIP_7825_TRANSACTION_GAS_LIMIT_CAP);
  }

  public OsakaTargetingGasLimitCalculator(
      final long londonForkBlock,
      final BaseFeeMarket feeMarket,
      final GasCalculator gasCalculator,
      final int maxBlobsPerBlock,
      final int targetBlobsPerBlock,
      final OptionalInt maxBlobsPerTransaction,
      final OptionalInt userMaxBlobsPerBlock,
      final long transactionGasLimitCap) {
    super(londonForkBlock, feeMarket, gasCalculator, maxBlobsPerBlock, targetBlobsPerBlock);
    final long blobGasPerBlob = gasCalculator.getBlobGasPerBlob();
    // the protocol limit decides which blocks are valid, so the user option must not change it
    final int protocolMaxBlobsPerTx =
        Math.min(PROTOCOL_MAX_BLOBS_PER_TRANSACTION, maxBlobsPerBlock);
    int builderMaxBlobsPerTx = maxBlobsPerTransaction.orElse(protocolMaxBlobsPerTx);
    if (builderMaxBlobsPerTx > protocolMaxBlobsPerTx) {
      LOG.warn(
          "--max-blobs-per-transaction ({}) exceeds the protocol max blobs per transaction ({}), clamping to {}",
          builderMaxBlobsPerTx,
          protocolMaxBlobsPerTx,
          protocolMaxBlobsPerTx);
      builderMaxBlobsPerTx = protocolMaxBlobsPerTx;
    }
    this.transactionGasLimitCap = transactionGasLimitCap;
    this.transactionBlobGasLimitCap = blobGasPerBlob * protocolMaxBlobsPerTx;
    this.blockBuilderTransactionBlobGasLimit = blobGasPerBlob * builderMaxBlobsPerTx;
    if (userMaxBlobsPerBlock.isPresent()) {
      final int effectiveMax = Math.min(userMaxBlobsPerBlock.getAsInt(), maxBlobsPerBlock);
      this.blockBuilderBlobGasLimit = blobGasPerBlob * effectiveMax;
    } else {
      this.blockBuilderBlobGasLimit = getMaxBlobGasPerBlock();
    }
  }

  @Override
  public long transactionGasLimitCap() {
    return transactionGasLimitCap;
  }

  @Override
  public long computeExcessBlobGas(
      final long parentExcessBlobGas, final long parentBlobGasUsed, final Wei parentBaseFeePerGas) {
    final long currentExcessBlobGas = parentExcessBlobGas + parentBlobGasUsed;

    // First check if we're below the target
    if (currentExcessBlobGas < getTargetBlobGasPerBlock()) {
      return 0L;
    }

    // EIP-7918 https://eips.ethereum.org/EIPS/eip-7918
    Wei blobGasBaseFee = feeMarket.blobGasPricePerGas(BlobGas.of(parentExcessBlobGas));

    // multiplied as BigInteger, since a product of two 256-bit values can wrap as a UInt256
    final BigInteger baseFeeCostPerBlob =
        parentBaseFeePerGas.getAsBigInteger().multiply(BigInteger.valueOf(BLOB_BASE_COST));
    final BigInteger effectiveBlobGasCost =
        blobGasBaseFee.getAsBigInteger().multiply(BigInteger.valueOf(getBlobGasPerBlob()));

    if (baseFeeCostPerBlob.compareTo(effectiveBlobGasCost) > 0) {
      return parentExcessBlobGas
          + parentBlobGasUsed * (maxBlobsPerBlock - targetBlobsPerBlock) / maxBlobsPerBlock;
    } else {
      // same as Cancun
      return currentExcessBlobGas - getTargetBlobGasPerBlock();
    }
  }

  @Override
  public long transactionBlobGasLimitCap() {
    return transactionBlobGasLimitCap;
  }

  @Override
  public long blockBuilderTransactionBlobGasLimit() {
    return blockBuilderTransactionBlobGasLimit;
  }

  @Override
  public long blockBuilderBlobGasLimit() {
    return blockBuilderBlobGasLimit;
  }
}
