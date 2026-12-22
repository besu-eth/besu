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
package org.hyperledger.besu.ethereum.eth.manager;

import static org.hyperledger.besu.ethereum.p2p.rlpx.wire.messages.DisconnectMessage.DisconnectReason.INVALID_FIRST_BLOCK_RECEIPT_INDEX;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.TransactionEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.core.kzg.BlobProofBundle;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.core.kzg.Cell;
import org.hyperledger.besu.ethereum.core.kzg.CellMask;
import org.hyperledger.besu.ethereum.core.kzg.CellsWithMask;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.exceptions.ProtocolViolationException;
import org.hyperledger.besu.ethereum.eth.messages.BlockAccessListsMessage;
import org.hyperledger.besu.ethereum.eth.messages.BlockBodiesMessage;
import org.hyperledger.besu.ethereum.eth.messages.BlockHeadersMessage;
import org.hyperledger.besu.ethereum.eth.messages.CellsMessage;
import org.hyperledger.besu.ethereum.eth.messages.EthProtocolMessages;
import org.hyperledger.besu.ethereum.eth.messages.GetBlockAccessListsMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetBlockBodiesMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetBlockHeadersMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetCellsMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetPaginatedReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetPooledTransactionsMessage;
import org.hyperledger.besu.ethereum.eth.messages.GetReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.PaginatedReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.messages.PooledTransactionsMessage;
import org.hyperledger.besu.ethereum.eth.messages.ReceiptsMessage;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPool;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.Capability;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class EthServer {
  private static final Logger LOG = LoggerFactory.getLogger(EthServer.class);

  // Upper bounds for sizing a Cells response. Every RLP item is charged the largest possible
  // prefix, so the estimate only ever overshoots: overshooting drops a transaction or two from a
  // full response, whereas undershooting would emit a message the peer rejects.
  private static final int CELL_RLP_MAX_SIZE = Cell.SIZE + RLP.MAX_PREFIX_SIZE;
  private static final int HASH_RLP_MAX_SIZE = Bytes32.SIZE + RLP.MAX_PREFIX_SIZE;
  // The three top level item headers, the cells bitmap, and the request id envelope that
  // RequestManager prepends.
  private static final int CELLS_RESPONSE_FIXED_OVERHEAD =
      CellMask.BYTE_LENGTH + 5 * RLP.MAX_PREFIX_SIZE;
  private final Blockchain blockchain;
  private final TransactionPool transactionPool;
  private final EthMessages ethMessages;
  private final EthProtocolConfiguration ethereumWireProtocolConfiguration;

  EthServer(
      final Blockchain blockchain,
      final TransactionPool transactionPool,
      final EthMessages ethMessages,
      final EthProtocolConfiguration ethereumWireProtocolConfiguration) {
    this.blockchain = blockchain;
    this.transactionPool = transactionPool;
    this.ethMessages = ethMessages;
    this.ethereumWireProtocolConfiguration = ethereumWireProtocolConfiguration;
    this.registerResponseConstructors();
  }

  private void registerResponseConstructors() {
    final int maxMessageSize = ethereumWireProtocolConfiguration.getMaxMessageSize();

    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_BLOCK_HEADERS,
        (peer, messageData, capability) ->
            constructGetHeadersResponse(
                blockchain,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetBlockHeaders(),
                maxMessageSize));
    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_BLOCK_BODIES,
        (peer, messageData, capability) ->
            constructGetBodiesResponse(
                blockchain,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetBlockBodies(),
                maxMessageSize));
    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_RECEIPTS,
        (peer, messageData, capability) -> {
          if (EthProtocol.isEth70Compatible(capability)) {
            return constructGetPaginatedReceiptsResponse(
                peer,
                blockchain,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetReceipts(),
                maxMessageSize);
          }
          return constructGetReceiptsResponse(
              blockchain,
              messageData,
              ethereumWireProtocolConfiguration.getMaxGetReceipts(),
              maxMessageSize,
              capability);
        });
    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_POOLED_TRANSACTIONS,
        (peer, messageData, capability) ->
            constructGetPooledTransactionsResponse(
                transactionPool,
                peer,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetPooledTransactions(),
                maxMessageSize,
                capability));
    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_BLOCK_ACCESS_LISTS,
        (peer, messageData, capability) ->
            constructGetBlockAccessListsResponse(
                blockchain,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetBlockAccessLists(),
                maxMessageSize));
    ethMessages.registerResponseConstructor(
        EthProtocolMessages.GET_CELLS,
        (peer, messageData, capability) ->
            constructGetCellsResponse(
                transactionPool,
                peer,
                messageData,
                ethereumWireProtocolConfiguration.getMaxGetCellsTransactions(),
                maxMessageSize));
  }

  static MessageData constructGetHeadersResponse(
      final Blockchain blockchain,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize) {
    // Extract parameters from request
    final GetBlockHeadersMessage getHeaders = GetBlockHeadersMessage.readFrom(message);
    final Optional<Hash> hash = getHeaders.hash();
    // Both scalars are unsigned on the wire and decoded into an int, so a value of 2^31 or more
    // arrives as a negative int. Widen them before use.
    final long skip = Integer.toUnsignedLong(getHeaders.skip());
    final int maxHeaders =
        (int) Math.min(requestLimit, Integer.toUnsignedLong(getHeaders.maxHeaders()));
    final boolean reversed = getHeaders.reverse();
    if (maxHeaders == 0) {
      return BlockHeadersMessage.create(Collections.emptyList());
    }
    final BlockHeader firstHeader;
    // Query first header by hash or number depending on request arguments
    if (hash.isPresent()) {
      final Hash startHash = hash.get();
      firstHeader = blockchain.getBlockHeader(startHash).orElse(null);
    } else {
      final long firstNumber = getHeaders.blockNumber().getAsLong();
      firstHeader = blockchain.getBlockHeader(firstNumber).orElse(null);
    }

    // The initial header was not found, nothing to return
    if (firstHeader == null) {
      return BlockHeadersMessage.create(Collections.emptyList());
    }

    // Encode the first header
    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE;
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.startList();
    final Bytes firstEncodedHeader = RLP.encode(firstHeader::writeTo);
    if (responseSizeEstimate + firstEncodedHeader.size() > maxMessageSize) {
      return BlockHeadersMessage.create(Collections.emptyList());
    }
    responseSizeEstimate += firstEncodedHeader.size();
    rlp.writeRaw(firstEncodedHeader);
    // Collect and encode the remaining headers
    final long numberDelta = reversed ? -(skip + 1) : (skip + 1);
    for (int i = 1; i < maxHeaders; i++) {
      final long blockNumber = firstHeader.getNumber() + i * numberDelta;
      if (blockNumber < BlockHeader.GENESIS_BLOCK_NUMBER) {
        break;
      }
      final Optional<BlockHeader> maybeHeader = blockchain.getBlockHeader(blockNumber);
      if (maybeHeader.isEmpty()) {
        break;
      }
      final BytesValueRLPOutput headerRlp = new BytesValueRLPOutput();
      maybeHeader.get().writeTo(headerRlp);
      final int encodedSize = headerRlp.encodedSize();
      if (responseSizeEstimate + encodedSize > maxMessageSize) {
        break;
      }
      responseSizeEstimate += encodedSize;
      rlp.writeRaw(headerRlp.encoded());
    }
    rlp.endList();

    return BlockHeadersMessage.createUnsafe(rlp.encoded());
  }

  static MessageData constructGetBodiesResponse(
      final Blockchain blockchain,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize) {
    final GetBlockBodiesMessage getBlockBodiesMessage = GetBlockBodiesMessage.readFrom(message);
    final Iterable<Hash> hashes = getBlockBodiesMessage.hashes();

    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE;
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.startList();
    int count = 0;
    for (final Hash hash : hashes) {
      if (count >= requestLimit) {
        break;
      }
      count++;
      final Optional<Bytes> maybeBodyRlp = blockchain.getBlockBodyRlp(hash);
      if (maybeBodyRlp.isEmpty()) {
        continue;
      }

      final Bytes bodyRlp = maybeBodyRlp.get();
      final int encodedSize = bodyRlp.size();
      if (responseSizeEstimate + encodedSize > maxMessageSize) {
        break;
      }
      responseSizeEstimate += encodedSize;
      rlp.writeRaw(bodyRlp);
    }
    rlp.endList();
    return BlockBodiesMessage.createUnsafe(rlp.encoded());
  }

  static MessageData constructGetReceiptsResponse(
      final Blockchain blockchain,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize,
      final Capability cap) {
    final GetReceiptsMessage getReceipts = GetReceiptsMessage.readFrom(message);
    final Iterable<Hash> blockHashes = getReceipts.blockHashes();

    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE;
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.startList();
    int count = 0;
    for (final Hash blockHash : blockHashes) {
      if (count >= requestLimit) {
        break;
      }
      count++;
      final Optional<List<TransactionReceipt>> maybeReceipts = blockchain.getTxReceipts(blockHash);
      if (maybeReceipts.isEmpty()) {
        continue;
      }
      final BytesValueRLPOutput encodedReceipts = new BytesValueRLPOutput();
      encodedReceipts.startList();
      TransactionReceiptEncodingConfiguration encodingConfiguration =
          EthProtocol.isEth69Compatible(cap)
              ? TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION
              : TransactionReceiptEncodingConfiguration.DEFAULT_NETWORK_CONFIGURATION;
      maybeReceipts
          .get()
          .forEach(
              r -> TransactionReceiptEncoder.writeTo(r, encodedReceipts, encodingConfiguration));
      encodedReceipts.endList();
      final int encodedSize = encodedReceipts.encodedSize();
      if (responseSizeEstimate + encodedSize > maxMessageSize) {
        break;
      }

      responseSizeEstimate += encodedSize;
      rlp.writeRaw(encodedReceipts.encoded());
    }
    rlp.endList();

    return ReceiptsMessage.createUnsafe(rlp.encoded());
  }

  static MessageData constructGetPaginatedReceiptsResponse(
      final EthPeer peer,
      final Blockchain blockchain,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize) {
    final GetPaginatedReceiptsMessage getPaginatedReceipts =
        GetPaginatedReceiptsMessage.readFrom(message);
    final Iterable<Hash> blockHashes = getPaginatedReceipts.blockHashes();

    final var blockReceiptsRLPs = new ArrayList<BytesValueRLPOutput>(requestLimit);

    // The index is unsigned on the wire and decoded into an int, so a value of 2^31 or more arrives
    // as a negative int. Widen it before use.
    long skipBefore = Integer.toUnsignedLong(getPaginatedReceipts.firstBlockReceiptIndex());
    // Account for the outer list header and the lastBlockIncomplete scalar (max 2 bytes).
    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE + 2;
    boolean lastBlockIncomplete = false;

    int count = 0;
    for (final Hash blockHash : blockHashes) {
      if (count >= requestLimit) {
        break;
      }
      count++;
      final Optional<List<TransactionReceipt>> maybeReceipts = blockchain.getTxReceipts(blockHash);
      if (maybeReceipts.isEmpty()) {
        LOG.debug(
            "Invalid request from peer {}, block {} does not exists, returning", peer, blockHash);
        break;
      }

      final List<TransactionReceipt> blockReceipts = maybeReceipts.get();
      final List<TransactionReceipt> requestedReceipts;

      if (skipBefore > blockReceipts.size()) {
        throw new ProtocolViolationException(
            "Invalid request from peer %s, firstBlockReceiptIndex %d is greater than or equal the receipt count of %d for block %s"
                .formatted(peer, skipBefore, blockReceipts.size(), blockHash),
            INVALID_FIRST_BLOCK_RECEIPT_INDEX);
      }

      if (skipBefore > 0) {
        requestedReceipts = blockReceipts.subList((int) skipBefore, blockReceipts.size());
        skipBefore = 0;
      } else {
        requestedReceipts = blockReceipts;
      }

      // Account for this block's own list header before processing its receipts.
      responseSizeEstimate += RLP.MAX_PREFIX_SIZE;

      final BytesValueRLPOutput encodedBlockReceipts = new BytesValueRLPOutput();
      encodedBlockReceipts.startList();

      for (final TransactionReceipt receipt : requestedReceipts) {
        final BytesValueRLPOutput encodedReceipt = new BytesValueRLPOutput();
        TransactionReceiptEncoder.writeTo(
            receipt,
            encodedReceipt,
            TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION);
        if (responseSizeEstimate + encodedReceipt.encodedSize() + RLP.MAX_PREFIX_SIZE
            > maxMessageSize) {
          lastBlockIncomplete = true;
          break;
        }
        responseSizeEstimate += encodedReceipt.encodedSize();
        encodedBlockReceipts.writeRaw(encodedReceipt.encoded());
      }

      encodedBlockReceipts.endList();
      blockReceiptsRLPs.add(encodedBlockReceipts);
      if (lastBlockIncomplete) {
        break;
      }
    }

    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.writeLongScalar(lastBlockIncomplete ? 1 : 0);
    rlp.startList();
    blockReceiptsRLPs.forEach(r -> rlp.writeRaw(r.encoded()));
    rlp.endList();

    final Bytes encodedResponse = rlp.encoded();
    LOG.trace(
        "Returning paginated receipts for {} blocks, with last block incomplete {}, enconded size {}",
        blockReceiptsRLPs.size(),
        lastBlockIncomplete,
        encodedResponse.size());
    return PaginatedReceiptsMessage.createUnsafe(encodedResponse, lastBlockIncomplete);
  }

  static MessageData constructGetBlockAccessListsResponse(
      final Blockchain blockchain,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize) {
    final GetBlockAccessListsMessage getBlockAccessLists =
        GetBlockAccessListsMessage.readFrom(message);
    final Iterable<Hash> blockHashes = getBlockAccessLists.blockHashes();

    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE;
    final List<Optional<Bytes>> blockAccessLists = new ArrayList<>();
    int count = 0;
    for (final Hash blockHash : blockHashes) {
      if (count >= requestLimit) {
        break;
      }
      count++;

      final Optional<Bytes> maybeBlockAccessListRlp = blockchain.getBlockAccessListRlp(blockHash);
      final BytesValueRLPOutput balOutput = new BytesValueRLPOutput();
      balOutput.writeBytes(maybeBlockAccessListRlp.orElse(Bytes.EMPTY));

      final int encodedSize = balOutput.encodedSize();
      if (responseSizeEstimate + encodedSize > maxMessageSize) {
        break;
      }
      responseSizeEstimate += encodedSize;
      blockAccessLists.add(maybeBlockAccessListRlp);
    }

    return BlockAccessListsMessage.createFromRlp(blockAccessLists);
  }

  static MessageData constructGetPooledTransactionsResponse(
      final TransactionPool transactionPool,
      final EthPeer peer,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize,
      final Capability capability) {
    final GetPooledTransactionsMessage getPooledTransactions =
        GetPooledTransactionsMessage.readFrom(message);
    final Iterable<Hash> hashes = getPooledTransactions.pooledTransactions();
    final EncodingContext encodingContext = EthProtocol.pooledTransactionContext(capability);

    final boolean traceEnabled = LOG.isTraceEnabled();
    final Iterable<Hash> hashesToProcess;
    if (traceEnabled) {
      final List<Hash> requested = new ArrayList<>();
      hashes.forEach(requested::add);
      LOG.atTrace()
          .setMessage(
              "Requested pooled transactions: peer={}, requested hashes={}, encoding context={}")
          .addArgument(peer)
          .addArgument(requested)
          .addArgument(encodingContext)
          .log();
      hashesToProcess = requested;
    } else {
      hashesToProcess = hashes;
    }

    int responseSizeEstimate = RLP.MAX_PREFIX_SIZE;
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.startList();
    final List<Hash> returnedHashes = traceEnabled ? new ArrayList<>() : null;
    int requestedCount = 0;
    int returnedCount = 0;
    for (final Hash hash : hashesToProcess) {
      if (requestedCount >= requestLimit) {
        break;
      }
      requestedCount++;
      final Optional<Transaction> maybeTx = transactionPool.getTransactionByPayloadHash(hash);
      if (maybeTx.isEmpty()) {
        continue;
      }

      if (!encodingContext.canEncode(maybeTx.get())) {
        // Typically a blob transaction this node holds only as cells, which the pre-eth/72 wire
        // form cannot express. Omit it rather than fail: the peer can source it elsewhere.
        LOG.atTrace()
            .setMessage("Skipping pooled transaction {}, not encodable for {}")
            .addArgument(hash)
            .addArgument(encodingContext)
            .log();
        continue;
      }

      final BytesValueRLPOutput txRlp = new BytesValueRLPOutput();
      TransactionEncoder.encodeRLP(maybeTx.get(), txRlp, encodingContext);
      final int encodedSize = txRlp.encodedSize();
      if (responseSizeEstimate + encodedSize > maxMessageSize) {
        break;
      }

      responseSizeEstimate += encodedSize;
      rlp.writeRaw(txRlp.encoded());
      returnedCount++;
      if (returnedHashes != null) {
        returnedHashes.add(hash);
      }
    }
    rlp.endList();

    if (traceEnabled) {
      LOG.atTrace()
          .setMessage("Sending pooled transactions: peer={}, returned hashes={}, notFoundCount={}")
          .addArgument(peer)
          .addArgument(returnedHashes)
          .addArgument(requestedCount - returnedCount)
          .log();
    }

    return PooledTransactionsMessage.createUnsafe(rlp.encoded());
  }

  static MessageData constructGetCellsResponse(
      final TransactionPool transactionPool,
      final EthPeer peer,
      final MessageData message,
      final int requestLimit,
      final int maxMessageSize) {
    final GetCellsMessage getCells = GetCellsMessage.readFrom(message);
    final Iterable<Hash> hashes = getCells.pooledTransactions();
    final CellMask reqCellMask = getCells.cellMask();

    if (reqCellMask.isEmpty()) {
      // A request for no cells would match every blob transaction named, since an empty mask is
      // contained in any held one: answer with the nothing that was asked for, instead of echoing
      // the hashes back with empty cell groups attached.
      return CellsMessage.create(List.of(), List.of(), reqCellMask);
    }

    final boolean traceEnabled = LOG.isTraceEnabled();
    final Iterable<Hash> hashesToProcess;
    if (traceEnabled) {
      final List<Hash> requested = new ArrayList<>();
      hashes.forEach(requested::add);
      LOG.atTrace()
          .setMessage(
              "Requested cells for pooled transactions: peer={}, requested hashes={}, cell mask={}")
          .addArgument(peer)
          .addArgument(requested)
          .addArgument(reqCellMask)
          .log();
      hashesToProcess = requested;
    } else {
      hashesToProcess = hashes;
    }

    int requestedCount = 0;

    // Indexed in parallel: returnedCells.get(i) holds the cells for returnedHashes.get(i).
    final List<Hash> returnedHashes = new ArrayList<>();
    final List<List<Cell>> returnedCells = new ArrayList<>();
    int responseSizeEstimate = CELLS_RESPONSE_FIXED_OVERHEAD;

    for (final Hash hash : hashesToProcess) {
      if (requestedCount >= requestLimit) {
        LOG.atTrace()
            .setMessage("Requested txs (for cells) limit reached: peer={}, requested hashes={}")
            .addArgument(peer)
            .addArgument(hashesToProcess)
            .log();
        break;
      }
      requestedCount++;

      final Optional<Transaction> maybeTx = transactionPool.getTransactionByPayloadHash(hash);
      if (maybeTx.isEmpty()) {
        continue;
      }

      final Transaction tx = maybeTx.get();

      final Optional<BlobsWithCommitments> maybeBlobs = tx.getBlobsWithCommitments();
      if (maybeBlobs.isEmpty()) {
        continue;
      }

      final BlobsWithCommitments bwc = maybeBlobs.get();

      if (!bwc.hasCells()) {
        // A blob type from before cells existed. Its mask reads as full, so this has to be asked
        // before the mask is trusted, or the cells read below would not be there.
        LOG.atTrace()
            .setMessage("Ignoring blob tx {} of a blob type that carries no cells")
            .addArgument(tx::toTraceLog)
            .log();
        continue;
      }

      // All blobs of a transaction share one mask, enforced by BlobsWithCommitments, so a single
      // check covers every bundle read below.
      final CellMask cellMask = bwc.getCellMask();

      if (!cellMask.containsAll(reqCellMask)) {
        LOG.atTrace()
            .setMessage(
                "Ignoring blob tx {} with cell mask {} since it does not contain all requested cells {}")
            .addArgument(tx::toTraceLog)
            .addArgument(cellMask)
            .addArgument(reqCellMask)
            .log();
        continue;
      }

      final List<BlobProofBundle> bundles = bwc.getBlobProofBundles();

      // How many cells this transaction contributes is known before building them, so the budget
      // is checked first and an oversized transaction costs nothing to skip.
      final int cellCount = reqCellMask.cardinality() * bundles.size();
      final int txSizeEstimate =
          HASH_RLP_MAX_SIZE + RLP.MAX_PREFIX_SIZE + cellCount * CELL_RLP_MAX_SIZE;
      if (responseSizeEstimate + txSizeEstimate > maxMessageSize) {
        LOG.atTrace()
            .setMessage("Response size limit reached: peer={}, returned txs={}, estimated size={}")
            .addArgument(peer)
            .addArgument(returnedHashes::size)
            .addArgument(responseSizeEstimate)
            .log();
        break;
      }
      responseSizeEstimate += txSizeEstimate;

      // Serve exactly the requested cells, so the response matches the cell mask it is labelled
      // with. The group is ordered blob major: for each blob in transaction order, its requested
      // cells by ascending index.
      // Safe for every bundle: the mask checked above is shared by all of them.
      final List<Cell> txCells = new ArrayList<>(cellCount);
      for (final BlobProofBundle bundle : bundles) {
        final CellsWithMask cellsWithMask = bundle.getCellsWithMask().orElseThrow();
        reqCellMask.streamIndexes().forEach(index -> txCells.add(cellsWithMask.getCell(index)));
      }
      returnedHashes.add(hash);
      returnedCells.add(txCells);
    }

    LOG.atTrace()
        .setMessage("Sending cells: peer={}, returned hashes={}, cell mask={}")
        .addArgument(peer)
        .addArgument(returnedHashes)
        .addArgument(reqCellMask)
        .log();

    return CellsMessage.create(returnedHashes, returnedCells, reqCellMask);
  }
}
