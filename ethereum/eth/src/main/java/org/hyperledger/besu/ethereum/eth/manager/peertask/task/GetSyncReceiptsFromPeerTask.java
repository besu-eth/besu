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
package org.hyperledger.besu.ethereum.eth.manager.peertask.task;

import static com.google.common.base.Preconditions.checkArgument;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.SyncBlock;
import org.hyperledger.besu.ethereum.core.SyncTransactionReceipt;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.core.encoding.receipt.SyncTransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.manager.EthPeerImmutableAttributes;
import org.hyperledger.besu.ethereum.eth.manager.peertask.InvalidPeerTaskResponseException;
import org.hyperledger.besu.ethereum.eth.manager.peertask.MalformedRlpFromPeerException;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTask;
import org.hyperledger.besu.ethereum.eth.manager.peertask.PeerTaskValidationResponse;
import org.hyperledger.besu.ethereum.eth.messages.GetPaginatedReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.PaginatedReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.ReceiptsMessage;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.SubProtocol;
import org.hyperledger.besu.ethereum.rlp.RLPException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import com.google.common.annotations.VisibleForTesting;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GetSyncReceiptsFromPeerTask implements PeerTask<GetSyncReceiptsFromPeerTask.Response> {
  private static final Logger LOG = LoggerFactory.getLogger(GetSyncReceiptsFromPeerTask.class);

  private static final int MIN_CONTINUATIONS_PER_BLOCK = 16;
  // EIP-7975 bounds the receipts of a block by its gas limit, since log data costs 8 gas a byte
  private static final long GAS_PER_RECEIPT_BYTE = 8;
  // the eth/70 spec sets no page size; geth, and Besu by default, cut a block only at a 10 MiB
  // message limit
  private static final long SMALLEST_HONEST_PAGE_BYTES = 1024 * 1024;

  /**
   * Returns how many continuations of a cut block are asked of the peer that cut it before the
   * block restarts from its first receipt.
   *
   * <p>The limit grows with the block's gas limit, so that a peer paging the most receipts the
   * block can hold, 1 MiB at a time, stays under it, while a peer that sends a receipt at a time is
   * still blamed.
   *
   * @param cutBlock the header of the block that is cut
   * @return the continuations allowed, at least 16
   */
  public static int maxContinuations(final BlockHeader cutBlock) {
    final long maxReceiptBytes = cutBlock.getGasLimit() / GAS_PER_RECEIPT_BYTE;
    // the page that cuts the block may hold little of it
    final long pages = Math.ceilDiv(maxReceiptBytes, SMALLEST_HONEST_PAGE_BYTES) + 1;
    return Math.clamp(pages, MIN_CONTINUATIONS_PER_BLOCK, Integer.MAX_VALUE);
  }

  private final Request request;
  protected final ProtocolSchedule protocolSchedule;
  private final List<BlockHeader> requestedHeaders;
  private final long requiredBlockchainHeight;
  private final boolean isPoS;
  private final SyncTransactionReceiptEncoder syncTransactionReceiptEncoder;

  public GetSyncReceiptsFromPeerTask(
      final Request request,
      final ProtocolSchedule protocolSchedule,
      final SyncTransactionReceiptEncoder syncTransactionReceiptEncoder) {
    checkArgument(!request.blocks.isEmpty(), "Requested block list must not be empty");
    this.request = request;
    this.protocolSchedule = protocolSchedule;
    this.requestedHeaders = request.blocks.stream().map(SyncBlock::getHeader).toList();

    requiredBlockchainHeight =
        this.requestedHeaders.stream()
            .mapToLong(BlockHeader::getNumber)
            .max()
            .orElse(BlockHeader.GENESIS_BLOCK_NUMBER);

    isPoS = protocolSchedule.anyMatch(ps -> ps.spec().isPoS());
    this.syncTransactionReceiptEncoder = syncTransactionReceiptEncoder;
  }

  @Override
  public SubProtocol getSubProtocol() {
    return EthProtocol.get();
  }

  @Override
  public int getRetriesWithSamePeer() {
    // any failed attempt, timeouts included, moves on to another peer: a peer that sent back
    // no receipts won't have them a second later
    return 0;
  }

  @Override
  public MessageData getRequestMessage(final Set<Capability> agreedCapabilities) {
    final List<Hash> blockHashes = requestedHeaders.stream().map(BlockHeader::getHash).toList();
    return agreedCapabilities.stream().anyMatch(EthProtocol::isEth70Compatible)
        ? GetPaginatedReceiptsMessage.create(blockHashes, request.firstBlockPartialReceipts.size())
        : GetReceiptsMessage.create(blockHashes);
  }

  @Override
  public Response processResponse(
      final MessageData messageData, final Set<Capability> agreedCapabilities)
      throws InvalidPeerTaskResponseException, MalformedRlpFromPeerException {
    if (messageData == null) {
      throw new InvalidPeerTaskResponseException("Null message data");
    }
    if (agreedCapabilities.stream().anyMatch(EthProtocol::isEth70Compatible)) {
      return processPaginatedResponse(messageData);
    }
    return processNotPaginatedResponse(messageData);
  }

  private Response processNotPaginatedResponse(final MessageData messageData)
      throws MalformedRlpFromPeerException {
    final ReceiptsMessage receiptsMessage = ReceiptsMessage.readFrom(messageData);
    try {
      final List<List<SyncTransactionReceipt>> receivedBlocks =
          receiptsMessage.syncReceipts(request.size());
      final Map<SyncBlock, List<SyncTransactionReceipt>> receiptsByBlock =
          HashMap.newHashMap(receivedBlocks.size());
      for (int i = 0; i < receivedBlocks.size(); i++) {
        receiptsByBlock.put(request.blocks.get(i), receivedBlocks.get(i));
      }
      return new Response(receiptsByBlock, List.of());
    } catch (RLPException e) {
      // indicates a malformed or unexpected RLP result from the peer
      throw new MalformedRlpFromPeerException(e, messageData.getData());
    }
  }

  private Response processPaginatedResponse(final MessageData messageData)
      throws InvalidPeerTaskResponseException, MalformedRlpFromPeerException {
    final PaginatedReceiptsMessage paginatedReceiptsMessage =
        PaginatedReceiptsMessage.readFrom(messageData);
    try {
      final List<List<SyncTransactionReceipt>> receivedReceipts =
          paginatedReceiptsMessage.syncReceipts(request.size());

      if (receivedReceipts.isEmpty()) {
        // a cut block with no receipt is wrong, an empty answer means the peer lacks the blocks
        if (paginatedReceiptsMessage.lastBlockIncomplete()) {
          throw new InvalidPeerTaskResponseException("No result returned");
        }
        return new Response(Map.of(), List.of());
      }

      final List<List<SyncTransactionReceipt>> cumulativeReceivedReceipts =
          completeFirstBlock(receivedReceipts);

      final int endIndex;
      final List<SyncTransactionReceipt> lastBlockPartialReceipts;
      if (paginatedReceiptsMessage.lastBlockIncomplete()) {
        endIndex = cumulativeReceivedReceipts.size() - 1;
        lastBlockPartialReceipts = cumulativeReceivedReceipts.getLast();
      } else {
        endIndex = cumulativeReceivedReceipts.size();
        lastBlockPartialReceipts = List.of();
      }

      final Map<SyncBlock, List<SyncTransactionReceipt>> receiptsByBlock =
          HashMap.newHashMap(cumulativeReceivedReceipts.size());

      for (int i = 0; i < endIndex; i++) {
        receiptsByBlock.put(request.blocks.get(i), cumulativeReceivedReceipts.get(i));
      }

      return new Response(receiptsByBlock, lastBlockPartialReceipts);
    } catch (RLPException e) {
      // indicates a malformed or unexpected RLP result from the peer
      throw new MalformedRlpFromPeerException(e, messageData.getData());
    }
  }

  private List<List<SyncTransactionReceipt>> completeFirstBlock(
      final List<List<SyncTransactionReceipt>> receivedReceipts) {
    if (request.firstBlockPartialReceipts.isEmpty()) {
      // nothing to integrate returning as is
      return receivedReceipts;
    }

    // add new receipts to the already present ones
    final List<SyncTransactionReceipt> cumulativeReceiptsForFirstBlock =
        new ArrayList<>(
            request.firstBlockPartialReceipts.size() + receivedReceipts.getFirst().size());
    cumulativeReceiptsForFirstBlock.addAll(request.firstBlockPartialReceipts);
    cumulativeReceiptsForFirstBlock.addAll(receivedReceipts.getFirst());

    // replace first list of receipts with the new cumulative list
    final List<List<SyncTransactionReceipt>> cumulativeReceipts =
        new ArrayList<>(receivedReceipts.size());
    cumulativeReceipts.add(cumulativeReceiptsForFirstBlock);
    cumulativeReceipts.addAll(receivedReceipts.subList(1, receivedReceipts.size()));
    return cumulativeReceipts;
  }

  @Override
  public Predicate<EthPeerImmutableAttributes> getPeerRequirementFilter() {
    // The rest of a cut block is asked only of the peer that sent its first receipts. Those cannot
    // be checked until the block is complete, so a root mismatch is then that one peer's fault, and
    // another peer is never asked to complete, or blamed for, receipts it did not send. A peer that
    // failed to complete the first block is not asked for it again, since peers are chosen by chain
    // height and that peer would otherwise be chosen each time.
    return (ethPeer) ->
        (isPoS || ethPeer.estimatedChainHeight() >= requiredBlockchainHeight)
            && !request.excludedPeers().contains(ethPeer.ethPeer())
            && request
                .firstBlockPartialReceiptsPeer()
                .map(partialReceiptsPeer -> partialReceiptsPeer.equals(ethPeer.ethPeer()))
                .orElse(true);
  }

  // a failed continuation is not retried: the caller asks for the block again from its first
  // receipt, which any peer can serve
  @Override
  public int getRetriesWithOtherPeer() {
    return request.firstBlockPartialReceiptsPeer().isPresent()
        ? 0
        : PeerTask.super.getRetriesWithOtherPeer();
  }

  @Override
  public PeerTaskValidationResponse validateResult(final Response result) {
    // the partial list includes the receipts already received, so it must grow
    if (result.completeCount() == 0
        && result.lastBlockPartialReceipts().size() <= request.firstBlockPartialReceipts().size()) {
      return PeerTaskValidationResponse.NO_RESULTS_RETURNED;
    }

    for (final Map.Entry<SyncBlock, List<SyncTransactionReceipt>> entry :
        result.completeReceiptsByBlock.entrySet()) {
      final SyncBlock requestedBlock = entry.getKey();
      final List<SyncTransactionReceipt> receivedReceiptsForBlock = entry.getValue();

      // verify that the receipts count is within bounds for every received block
      if (receivedReceiptsForBlock.size() > requestedBlock.getBody().getTransactionCount()) {
        return PeerTaskValidationResponse.TOO_MANY_RESULTS_RETURNED;
      }

      // ensure the calculated receipts root matches the one in the requested block header
      if (!receiptsRootMatches(requestedBlock.getHeader(), receivedReceiptsForBlock)) {
        return PeerTaskValidationResponse.RESULTS_DO_NOT_MATCH_QUERY;
      }
    }

    if (!result.lastBlockPartialReceipts().isEmpty()) {
      final PeerTaskValidationResponse tooManyResultsReturned = validatePartialReceiptList(result);
      if (tooManyResultsReturned != null) return tooManyResultsReturned;
    }

    // Only now are the parsed fields no longer needed. The partial receipts carried over from an
    // earlier response belong to the request, so a failed check must leave them untouched.
    result
        .completeReceiptsByBlock
        .values()
        .forEach(receipts -> receipts.forEach(SyncTransactionReceipt::clearSubVariables));
    return PeerTaskValidationResponse.RESULTS_VALID_AND_GOOD;
  }

  private @Nullable PeerTaskValidationResponse validatePartialReceiptList(final Response result) {
    final SyncBlock lastBlockReceived = request.blocks.get(result.completeReceiptsByBlock().size());
    final List<SyncTransactionReceipt> lastBlockPartialReceipts = result.lastBlockPartialReceipts();

    // a block flagged incomplete holds fewer receipts than transactions; all of them would be a
    // complete block, whose receipts root must be checked rather than carried over unchecked
    if (lastBlockPartialReceipts.size() >= lastBlockReceived.getBody().getTransactionCount()) {
      return PeerTaskValidationResponse.TOO_MANY_RESULTS_RETURNED;
    }

    final long txGasLimitUpperBound = calculateTxGasLimitUpperBound(lastBlockReceived);

    // check that each receipt in partial list is within size bounds
    long cumulativeReceiptSize = 0;
    for (int i = 0; i < lastBlockPartialReceipts.size(); i++) {
      final SyncTransactionReceipt receipt = lastBlockPartialReceipts.get(i);
      final long receiptSize = receipt.getRlpBytes().size();
      if (receiptSize > txGasLimitUpperBound / 8) {
        return PeerTaskValidationResponse.INVALID_RECEIPT_RETURNED;
      }
      cumulativeReceiptSize += receiptSize;
      if (cumulativeReceiptSize > lastBlockReceived.getHeader().getGasLimit() / 8) {
        return PeerTaskValidationResponse.INVALID_RECEIPT_RETURNED;
      }
    }
    return null;
  }

  private long calculateTxGasLimitUpperBound(final SyncBlock lastBlockReceived) {
    // to avoid having to deserialize the tx to get the actual gas limit we use an upper bound:
    // no tx can use more gas than its block's gas limit or the protocol's per-tx cap
    return Math.min(
        protocolSchedule
            .getByBlockHeader(lastBlockReceived.getHeader())
            .getGasLimitCalculator()
            .transactionGasLimitCap(),
        lastBlockReceived.getHeader().getGasLimit());
  }

  private boolean receiptsRootMatches(
      final BlockHeader blockHeader, final List<SyncTransactionReceipt> receipts) {
    final Hash calculatedReceiptsRoot =
        Util.getRootFromListOfBytes(
            receipts.stream()
                .map(
                    r ->
                        r.isFormattedForRootCalculation()
                            ? r.getRlpBytes()
                            : syncTransactionReceiptEncoder.encodeForRootCalculation(r))
                .toList());

    final boolean matches = calculatedReceiptsRoot.equals(blockHeader.getReceiptsRoot());
    if (!matches) {
      LOG.debug(
          "Receipts root mismatch for block {} ({}): expected={} calculated={}",
          blockHeader.getNumber(),
          blockHeader.getHash(),
          blockHeader.getReceiptsRoot(),
          calculatedReceiptsRoot);
    }
    return matches;
  }

  @VisibleForTesting
  public List<SyncBlock> getRequestedBlocks() {
    return request.blocks();
  }

  /**
   * The blocks to fetch receipts for.
   *
   * @param blocks the blocks, in order
   * @param firstBlockPartialReceipts the receipts of the first block an earlier response delivered
   * @param firstBlockPartialReceiptsPeer the peer that delivered them, the only one then asked
   * @param excludedPeers the peers that failed to complete the first block, which are not asked
   */
  public record Request(
      List<SyncBlock> blocks,
      List<SyncTransactionReceipt> firstBlockPartialReceipts,
      Optional<EthPeer> firstBlockPartialReceiptsPeer,
      Set<EthPeer> excludedPeers) {

    public Request(
        final List<SyncBlock> blocks,
        final List<SyncTransactionReceipt> firstBlockPartialReceipts) {
      this(blocks, firstBlockPartialReceipts, Optional.empty());
    }

    public Request(
        final List<SyncBlock> blocks,
        final List<SyncTransactionReceipt> firstBlockPartialReceipts,
        final Optional<EthPeer> firstBlockPartialReceiptsPeer) {
      this(blocks, firstBlockPartialReceipts, firstBlockPartialReceiptsPeer, Set.of());
    }

    public boolean isEmpty() {
      return blocks.isEmpty();
    }

    public int size() {
      return blocks.size();
    }
  }

  public record Response(
      Map<SyncBlock, List<SyncTransactionReceipt>> completeReceiptsByBlock,
      List<SyncTransactionReceipt> lastBlockPartialReceipts) {
    public int completeCount() {
      return completeReceiptsByBlock.size();
    }
  }
}
