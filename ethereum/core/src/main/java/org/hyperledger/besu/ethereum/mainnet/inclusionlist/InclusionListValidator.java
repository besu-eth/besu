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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Request;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.BlockGasAccountingStrategy;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidationParams;
import org.hyperledger.besu.ethereum.mainnet.TransactionValidator;
import org.hyperledger.besu.ethereum.mainnet.ValidationResult;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.transaction.TransactionInvalidReason;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Strict inclusion list validator per EIP-7805. Returns INCLUSION_LIST_UNSATISFIED only if a
 * transaction could have been included but wasn't.
 *
 * <p>A transaction that does not fit in the block is skipped. With the two-dimensional block gas
 * accounting of EIP-8037 there is no single gas_left to compare the transaction gas limit to, so
 * this uses the same worst case check that block processing applies before executing a transaction,
 * see {@link BlockGasAccountingStrategy#hasBlockCapacity}.
 *
 * <p>As specified by EIP-7805, a transaction that fits is validated against the post-execution
 * state by checking the nonce and balance of its sender, without executing it. Executing it would
 * not find more invalid transactions, since transaction processing runs the same validations, and
 * would make every block import pay for the execution of the inclusion list transactions, and
 * record their state and ancestor block accesses as if the block had made them.
 */
public class InclusionListValidator {

  private static final Logger LOG = LoggerFactory.getLogger(InclusionListValidator.class);
  // blob txs are skipped, so the blob fee does not matter
  private static final Optional<Wei> NO_BLOB_FEE = Optional.of(Wei.ZERO);

  /**
   * Validates the inclusion list transactions that are not in the block against the state after the
   * block transactions (EIP-7805).
   *
   * @param protocolSpec the protocol spec of the block
   * @param worldUpdater the world state after the block transactions, before withdrawals
   * @param newBlockHeader the header of the block
   * @param cumulativeExecutionGasUsed the execution gas used by the block transactions
   * @param cumulativeStateGasUsed the state gas used by the block transactions (EIP-8037)
   * @param inclusionListTransactions the inclusion list transactions that are not in the block
   * @param admittedCandidates the Profile 2 candidates admitted by the VERIFY budget fill of some
   *     committee position; the omission of a candidate no position admits is excused
   * @return unsatisfied if one of the transactions could have been included, valid otherwise
   */
  public static InclusionListValidationResult validate(
      final ProtocolSpec protocolSpec,
      final WorldUpdater worldUpdater,
      final BlockHeader newBlockHeader,
      final long cumulativeExecutionGasUsed,
      final long cumulativeStateGasUsed,
      final Collection<Transaction> inclusionListTransactions,
      final Set<Hash> admittedCandidates) {
    return toResult(
        unjustifiedOmissions(
            protocolSpec,
            worldUpdater,
            newBlockHeader,
            cumulativeExecutionGasUsed,
            cumulativeStateGasUsed,
            inclusionListTransactions,
            admittedCandidates));
  }

  /**
   * The result for the given unjustified omissions: unsatisfied naming the first one, valid when
   * there is none.
   *
   * @param unjustifiedOmissions the unjustified omissions of the payload
   * @return the inclusion list validation result
   */
  public static InclusionListValidationResult toResult(
      final List<Transaction> unjustifiedOmissions) {
    if (unjustifiedOmissions.isEmpty()) {
      return InclusionListValidationResult.valid();
    }
    final Transaction tx = unjustifiedOmissions.getFirst();
    return InclusionListValidationResult.unsatisfied(
        String.format(
            "inclusion list tx %s (sender %s, nonce %d) could have been included but was not",
            tx.getHash(), tx.getSender(), tx.getNonce()));
  }

  /**
   * Like {@link #validate}, but returns every transaction whose omission is unjustified at this
   * point of the payload, so that the caller can also apply the excuses that need the complete
   * payload, like its size.
   *
   * @param protocolSpec the protocol spec of the block
   * @param worldUpdater the world state at the evaluation point
   * @param newBlockHeader the header of the block
   * @param cumulativeExecutionGasUsed the execution gas used before the evaluation point
   * @param cumulativeStateGasUsed the state gas used before the evaluation point (EIP-8037)
   * @param inclusionListTransactions the omitted inclusion list transactions to evaluate
   * @param admittedCandidates the Profile 2 candidates admitted by the VERIFY budget fill
   * @return the transactions whose omission is unjustified, possibly empty
   */
  public static List<Transaction> unjustifiedOmissions(
      final ProtocolSpec protocolSpec,
      final WorldUpdater worldUpdater,
      final BlockHeader newBlockHeader,
      final long cumulativeExecutionGasUsed,
      final long cumulativeStateGasUsed,
      final Collection<Transaction> inclusionListTransactions,
      final Set<Hash> admittedCandidates) {

    if (inclusionListTransactions.isEmpty()) {
      return List.of();
    }
    final List<Transaction> unjustifiedOmissions = new ArrayList<>();

    LOG.atDebug()
        .setMessage("Validating {} inclusion list txs not in block {}")
        .addArgument(inclusionListTransactions::size)
        .addArgument(newBlockHeader::toLogString)
        .log();

    final TransactionValidator transactionValidator =
        protocolSpec.getTransactionValidatorFactory().get();
    final BlockGasAccountingStrategy blockGasAccountingStrategy =
        protocolSpec.getBlockGasAccountingStrategy();
    final long transactionExecutionGasLimit =
        protocolSpec.getGasCalculator().stateGasCostCalculator().transactionExecutionGasLimit();

    for (final Transaction tx : inclusionListTransactions) {
      // the omission of a transaction that carries blobs is excused: inclusion lists must not
      // carry them. Tested on the blobs, not the type: an EIP-8141 frame transaction is a
      // blob-capable type, and one without blobs still counts.
      if (tx.getBlobCount() > 0) {
        LOG.atDebug().setMessage("Skipping IL blob tx {}").addArgument(tx::toTraceLog).log();
        continue;
      }

      // EIP-8141 frame transactions count only when they are Profile 2 candidates — self-paid,
      // within the per-transaction VERIFY budget — admitted by the VERIFY budget fill of some
      // committee position. The omission of any other frame transaction is excused, even though
      // it is valid in a block.
      if (tx.getType().supportsFrames() && !admittedCandidates.contains(tx.getHash())) {
        LOG.atDebug()
            .setMessage("Skipping IL frame tx {} that no committee position admits")
            .addArgument(tx::toTraceLog)
            .log();
        continue;
      }

      // the block has no room left for this tx
      if (!blockGasAccountingStrategy.hasBlockCapacity(
          tx.getGasLimit(),
          transactionExecutionGasLimit,
          cumulativeExecutionGasUsed,
          cumulativeStateGasUsed,
          newBlockHeader.getGasLimit())) {
        LOG.atDebug()
            .setMessage(
                "Skipping IL tx {}, the block has no room left for it (execution={}, state={}, limit={})")
            .addArgument(tx::toTraceLog)
            .addArgument(cumulativeExecutionGasUsed)
            .addArgument(cumulativeStateGasUsed)
            .addArgument(newBlockHeader::getGasLimit)
            .log();
        continue;
      }

      final ValidationResult<TransactionInvalidReason> baseValidationResult =
          transactionValidator.validate(
              tx,
              newBlockHeader.getBaseFee(),
              NO_BLOB_FEE,
              TransactionValidationParams.processingBlock());
      if (!baseValidationResult.isValid()) {
        LOG.atDebug()
            .setMessage("Skipping IL tx {}, it is not valid: {}")
            .addArgument(tx::toTraceLog)
            .addArgument(baseValidationResult::getErrorMessage)
            .log();
        continue;
      }
      final Address sender = tx.getSender();
      final ValidationResult<TransactionInvalidReason> senderValidationResult =
          transactionValidator.validateForSender(
              tx, worldUpdater.get(sender), TransactionValidationParams.processingBlock());
      if (!senderValidationResult.isValid()) {
        LOG.atDebug()
            .setMessage("Skipping IL tx {}, it is not valid for its sender: {}")
            .addArgument(tx::toTraceLog)
            .addArgument(senderValidationResult::getErrorMessage)
            .log();
        continue;
      }

      // the tx passed all the checks: it could have been included, but it was not
      LOG.atDebug()
          .setMessage("Block {} does not satisfy its inclusion lists: tx {} was omitted")
          .addArgument(newBlockHeader::toLogString)
          .addArgument(tx::getHash)
          .log();
      unjustifiedOmissions.add(tx);
    }

    return unjustifiedOmissions;
  }

  /**
   * Applies the payload-size excuse to the unjustified omissions (EIP-7805): a transaction whose
   * bytes do not fit the complete payload within {@code IL_PAYLOAD_SIZE_LIMIT} could not have been
   * appended, so its omission is excused. The payload size is the byte length of its transactions
   * with their framing, its block access list and its non-empty requests, the same for every
   * omitted transaction.
   *
   * @param unjustifiedOmissions the transactions whose omission the gas and state checks found
   *     unjustified
   * @param payloadTransactions the transactions of the payload
   * @param blockAccessList the block access list of the complete payload
   * @param requests the requests of the complete payload
   * @return the unjustified omissions that also fit the payload's remaining size capacity
   */
  public static List<Transaction> withoutPayloadSizeExcuse(
      final List<Transaction> unjustifiedOmissions,
      final List<Transaction> payloadTransactions,
      final Optional<BlockAccessList> blockAccessList,
      final Optional<List<Request>> requests) {
    if (unjustifiedOmissions.isEmpty()) {
      return unjustifiedOmissions;
    }
    final long payloadSize =
        payloadTransactions.stream()
                .mapToLong(
                    tx ->
                        tx.getSizeForBlockInclusion() + (long) InclusionListLimits.TX_FRAMING_BYTES)
                .sum()
            + blockAccessList.map(InclusionListValidator::encodedSize).orElse(0L)
            + requests.orElse(List.of()).stream()
                .mapToLong(request -> request.getEncodedRequest().size())
                .sum();
    return unjustifiedOmissions.stream()
        .filter(
            tx -> {
              final boolean fits =
                  payloadSize + tx.getSizeForBlockInclusion() + InclusionListLimits.TX_FRAMING_BYTES
                      <= InclusionListLimits.IL_PAYLOAD_SIZE_LIMIT;
              if (!fits) {
                LOG.atDebug()
                    .setMessage("Omitted IL tx {} does not fit the payload size {}, excused")
                    .addArgument(tx::getHash)
                    .addArgument(payloadSize)
                    .log();
              }
              return fits;
            })
        .toList();
  }

  private static long encodedSize(final BlockAccessList blockAccessList) {
    final BytesValueRLPOutput output = new BytesValueRLPOutput();
    blockAccessList.writeTo(output);
    return output.encodedSize();
  }
}
