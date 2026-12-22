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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.kzg.CKZG4844Helper.CELLS_PER_EXT_BLOB;
import static org.hyperledger.besu.ethereum.core.kzg.CKZG4844Helper.CELL_PROOFS_PER_BLOB;
import static org.hyperledger.besu.ethereum.eth.core.Utils.serializeReceiptsList;
import static org.hyperledger.besu.ethereum.eth.core.transactions.DevP2PUtils.createPooledTransactionsMessage;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.VersionedHash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.CellsOnlyBlobTransactionFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.encoding.BlockAccessListEncoder;
import org.hyperledger.besu.ethereum.core.encoding.EncodingContext;
import org.hyperledger.besu.ethereum.core.encoding.receipt.BogotaDevnet1FrameReceipts;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncodingConfiguration;
import org.hyperledger.besu.ethereum.core.kzg.Blob;
import org.hyperledger.besu.ethereum.core.kzg.BlobsWithCommitments;
import org.hyperledger.besu.ethereum.core.kzg.Cell;
import org.hyperledger.besu.ethereum.core.kzg.CellMask;
import org.hyperledger.besu.ethereum.core.kzg.CellsWithMask;
import org.hyperledger.besu.ethereum.core.kzg.KZGCommitment;
import org.hyperledger.besu.ethereum.core.kzg.KZGProof;
import org.hyperledger.besu.ethereum.eth.EthProtocol;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.EthProtocolVersion;
import org.hyperledger.besu.ethereum.eth.ImmutableEthProtocolConfiguration;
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
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.RawMessage;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.bytes.Bytes48;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class EthServerTest {

  private final BlockDataGenerator dataGenerator = new BlockDataGenerator(0);
  private final Blockchain blockchain = mock(Blockchain.class);
  private final TransactionPool transactionPool = mock(TransactionPool.class);
  private final EthPeer ethPeer = mock(EthPeer.class);
  private final EthMessages ethMessages = new EthMessages();

  @Test
  public void shouldLimitBlockHeadersByMessageSize() {
    final List<Block> blocks = setupBlocks(10);
    final List<BlockHeader> expectedHeaders = new ArrayList<>();
    int sizeLimit = RLP.MAX_PREFIX_SIZE;
    for (int i = 0; i < 4; i++) {
      final BlockHeader header = blocks.get(i).getHeader();
      sizeLimit += calculateRlpEncodedSize(header);
      expectedHeaders.add(header);
    }

    final int msgSizeLimit = sizeLimit;
    setupEthServer(b -> b.maxMessageSize(msgSizeLimit));

    // Request all blocks, which will exceed the limit
    final BlockHeader firstHeader = blocks.get(0).getHeader();
    final GetBlockHeadersMessage headersMsg =
        GetBlockHeadersMessage.create(firstHeader.getHash(), blocks.size(), 0, false);
    final EthMessage ethMsg = new EthMessage(ethPeer, headersMsg);

    // Check response
    final BlockHeadersMessage expectedMsg = BlockHeadersMessage.create(expectedHeaders);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitBlockHeadersByCount() {
    final int blockCount = 10;
    final int limit = 6;
    final List<Block> blocks = setupBlocks(blockCount);
    final List<BlockHeader> expectedHeaders =
        blocks.stream().limit(limit).map(Block::getHeader).collect(Collectors.toList());

    setupEthServer(b -> b.maxGetBlockHeaders(limit));

    // Request all blocks, which will exceed the limit
    final BlockHeader firstHeader = blocks.get(0).getHeader();
    final GetBlockHeadersMessage headersMsg =
        GetBlockHeadersMessage.create(firstHeader.getHash(), blocks.size(), 0, false);
    final EthMessage ethMsg = new EthMessage(ethPeer, headersMsg);

    // Check response
    final BlockHeadersMessage expectedMsg = BlockHeadersMessage.create(expectedHeaders);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldReturnNoBlockHeadersWhenLimitIsZero() {
    final List<Block> blocks = setupBlocks(10);
    final long start = blocks.get(3).getHeader().getNumber();
    setupEthServer();

    final BlockHeadersMessage expectedMsg = BlockHeadersMessage.create(Collections.emptyList());
    assertThat(requestBlockHeaders(start, 0, 0, false)).contains(expectedMsg);
    assertThat(requestBlockHeaders(start, 0, 0, true)).contains(expectedMsg);
  }

  @Test
  public void shouldNotRepeatOrReverseBlockHeadersWhenSkipExceedsIntRange() {
    final List<Block> blocks = setupBlocks(10);
    final BlockHeader startHeader = blocks.get(5).getHeader();
    final long start = startHeader.getNumber();
    setupEthServer();

    // No block lies 2^31 or more away from the start, so only the start header can be returned.
    final BlockHeadersMessage expectedMsg = BlockHeadersMessage.create(List.of(startHeader));
    for (final long skip : new long[] {0x7FFFFFFFL, 0x80000000L, 0xFFFFFFFEL, 0xFFFFFFFFL}) {
      assertThat(requestBlockHeaders(start, 5, skip, false)).contains(expectedMsg);
      assertThat(requestBlockHeaders(start, 5, skip, true)).contains(expectedMsg);
    }
  }

  @Test
  public void shouldServeBlockHeadersWhenLimitExceedsIntRange() {
    final List<Block> blocks = setupBlocks(10);
    final List<BlockHeader> allHeaders =
        blocks.stream().map(Block::getHeader).collect(Collectors.toList());
    final long start = allHeaders.get(0).getNumber();
    setupEthServer();

    final BlockHeadersMessage expectedMsg = BlockHeadersMessage.create(allHeaders);
    for (final long limit : new long[] {0x7FFFFFFFL, 0x80000000L, 0xFFFFFFFFL}) {
      assertThat(requestBlockHeaders(start, limit, 0, false)).contains(expectedMsg);
    }
  }

  @Test
  public void shouldLimitBlockBodiesByMessageSize() {
    final List<Block> blocks = setupBlocks(10);
    final List<BlockBody> expectedBodies = new ArrayList<>();
    int sizeLimit = RLP.MAX_PREFIX_SIZE;
    for (int i = 0; i < 4; i++) {
      final BlockBody body = blocks.get(i).getBody();
      sizeLimit += calculateRlpEncodedSize(body);
      expectedBodies.add(body);
    }

    final int msgSizeLimit = sizeLimit;
    setupEthServer(b -> b.maxMessageSize(msgSizeLimit));

    // Request all blocks, which will exceed the limit
    final List<Hash> blockHashes = blocks.stream().map(Block::getHash).collect(Collectors.toList());
    final GetBlockBodiesMessage bodiesMsg = GetBlockBodiesMessage.create(blockHashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, bodiesMsg);

    // Check response
    final BlockBodiesMessage expectedMsg = BlockBodiesMessage.create(expectedBodies);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitBlockBodiesByCount() {
    final int blockCount = 10;
    final int limit = 6;
    final List<Block> blocks = setupBlocks(blockCount);
    final List<BlockBody> expectedBodies =
        blocks.stream().limit(limit).map(Block::getBody).collect(Collectors.toList());

    setupEthServer(b -> b.maxGetBlockBodies(limit));

    // Request all blocks, which will exceed the limit
    final List<Hash> blockHashes = blocks.stream().map(Block::getHash).collect(Collectors.toList());
    final GetBlockBodiesMessage bodiesMsg = GetBlockBodiesMessage.create(blockHashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, bodiesMsg);

    // Check response
    final BlockBodiesMessage expectedMsg = BlockBodiesMessage.create(expectedBodies);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitTxReceiptsByMessageSize() {
    final Map<Hash, List<TransactionReceipt>> receiptsByHash = setupBlockReceipts(10);
    final List<Hash> hashes = new ArrayList<>(receiptsByHash.keySet());
    final List<List<TransactionReceipt>> expectedResults = new ArrayList<>();
    int sizeLimit = RLP.MAX_PREFIX_SIZE;
    for (int i = 0; i < 4; i++) {
      final List<TransactionReceipt> receipts = receiptsByHash.get(hashes.get(i));
      sizeLimit += calculateRlpEncodedSize(receipts);
      expectedResults.add(receipts);
    }

    final int msgSizeLimit = sizeLimit;
    setupEthServer(b -> b.maxMessageSize(msgSizeLimit));

    // Request all records, which will exceed the limit
    final GetReceiptsMessage bodiesMsg = GetReceiptsMessage.create(hashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, bodiesMsg);

    // Check response
    final ReceiptsMessage expectedMsg =
        ReceiptsMessage.createUnsafe(
            serializeReceiptsList(
                expectedResults,
                TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION));
    final Optional<MessageData> result =
        ethMessages.dispatch(ethMsg, EthProtocolVersion.V69.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitTxReceiptsByCount() {
    final int limit = 6;
    final Map<Hash, List<TransactionReceipt>> receiptsByHash = setupBlockReceipts(10);
    final List<Hash> hashes = new ArrayList<>(receiptsByHash.keySet());
    final List<List<TransactionReceipt>> expectedResults =
        receiptsByHash.values().stream().limit(limit).collect(Collectors.toList());

    setupEthServer(b -> b.maxGetReceipts(limit));

    // Request all records, which will exceed the limit
    final GetReceiptsMessage bodiesMsg = GetReceiptsMessage.create(hashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, bodiesMsg);

    // Check response
    final ReceiptsMessage expectedMsg =
        ReceiptsMessage.createUnsafe(
            serializeReceiptsList(
                expectedResults,
                TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION));
    final Optional<MessageData> result =
        ethMessages.dispatch(ethMsg, EthProtocolVersion.V69.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  /** eth/68 sends EIP-8141 frame receipts as typed receipts, in their consensus encoding. */
  @Test
  public void shouldServeFrameReceiptsAsTypedReceiptsOnEth68() {
    final BogotaDevnet1FrameReceipts block = BogotaDevnet1FrameReceipts.BLOCK_0X843A;
    final Hash blockHash = setupFrameReceipts(block);

    final Optional<MessageData> result =
        ethMessages.dispatch(
            new EthMessage(ethPeer, GetReceiptsMessage.create(List.of(blockHash))),
            EthProtocolVersion.V68.getCapability());

    assertThat(result)
        .contains(
            ReceiptsMessage.createUnsafe(
                RLP.encode(
                    out ->
                        out.writeList(
                            List.of(block.typedReceipts()),
                            (receipts, blockOut) ->
                                blockOut.writeList(receipts, (r, rOut) -> rOut.writeBytes(r))))));
  }

  /**
   * eth/69 sends EIP-8141 frame receipts in the form of the EIP-8141 Networking section, {@code
   * [0x06, cumulative_gas_used, payer, frame_receipts]}, byte for byte as geth does.
   */
  @Test
  public void shouldServeFrameReceiptsInTheEip8141NetworkFormOnEth69() {
    final BogotaDevnet1FrameReceipts block = BogotaDevnet1FrameReceipts.BLOCK_0X843A;
    final Hash blockHash = setupFrameReceipts(block);

    final Optional<MessageData> result =
        ethMessages.dispatch(
            new EthMessage(ethPeer, GetReceiptsMessage.create(List.of(blockHash))),
            EthProtocolVersion.V69.getCapability());

    assertThat(result)
        .contains(
            ReceiptsMessage.createUnsafe(
                RLP.encode(
                    out ->
                        out.writeList(
                            List.of(block.eth69Receipts()),
                            (receipts, blockOut) ->
                                blockOut.writeList(receipts, (r, rOut) -> rOut.writeRaw(r))))));
  }

  /** eth/70 and later paginate receipts, which keep the eth/69 form. */
  @ParameterizedTest
  @EnumSource(
      value = EthProtocolVersion.class,
      names = {"V70", "V71"})
  public void shouldServePaginatedFrameReceiptsInTheEip8141NetworkForm(
      final EthProtocolVersion version) {
    final BogotaDevnet1FrameReceipts block = BogotaDevnet1FrameReceipts.BLOCK_0X843A;
    final Hash blockHash = setupFrameReceipts(block);

    final Optional<MessageData> result =
        ethMessages.dispatch(
            new EthMessage(ethPeer, GetPaginatedReceiptsMessage.create(List.of(blockHash), 0)),
            version.getCapability());

    assertThat(result)
        .contains(
            PaginatedReceiptsMessage.createUnsafe(
                RLP.encode(
                    out -> {
                      out.writeLongScalar(0);
                      out.writeList(
                          List.of(block.eth69Receipts()),
                          (receipts, blockOut) ->
                              blockOut.writeList(receipts, (r, rOut) -> rOut.writeRaw(r)));
                    }),
                false));
  }

  @Test
  public void shouldLimitTransactionsByMessageSize() {
    final List<Transaction> transactions = setupTransactions(10);
    final List<Transaction> expectedResult = new ArrayList<>();
    int sizeLimit = RLP.MAX_PREFIX_SIZE;
    for (int i = 0; i < 4; i++) {
      final Transaction tx = transactions.get(i);
      sizeLimit += calculateRlpEncodedSize(tx);
      expectedResult.add(tx);
    }

    final int msgSizeLimit = sizeLimit;
    setupEthServer(b -> b.maxMessageSize(msgSizeLimit));

    // Request all hashes, which will exceed the limit
    final List<Hash> hashes =
        transactions.stream().map(Transaction::getHash).collect(Collectors.toList());
    final GetPooledTransactionsMessage msgData = GetPooledTransactionsMessage.create(hashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, msgData);

    // Check response
    final PooledTransactionsMessage expectedMsg = createPooledTransactionsMessage(expectedResult);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitTransactionsByCount() {
    final int limit = 6;
    final List<Transaction> transactions = setupTransactions(10);
    final List<Transaction> expectedResult =
        transactions.stream().limit(limit).collect(Collectors.toList());

    setupEthServer(b -> b.maxGetPooledTransactions(limit));

    // Request all hashes, which will exceed the limit
    final List<Hash> hashes =
        transactions.stream().map(Transaction::getHash).collect(Collectors.toList());
    final GetPooledTransactionsMessage msgData = GetPooledTransactionsMessage.create(hashes);
    final EthMessage ethMsg = new EthMessage(ethPeer, msgData);

    // Check response
    final PooledTransactionsMessage expectedMsg = createPooledTransactionsMessage(expectedResult);
    final Optional<MessageData> result = ethMessages.dispatch(ethMsg, EthProtocol.LATEST);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldServeTheBlobElidedFormToAnEth72Peer() {
    final Transaction cellsOnly = new CellsOnlyBlobTransactionFixture().create(1, CellMask.FULL);
    when(transactionPool.getTransactionByPayloadHash(cellsOnly.getPayloadHash()))
        .thenReturn(Optional.of(cellsOnly));
    setupEthServer();

    final EthMessage request =
        new EthMessage(
            ethPeer, GetPooledTransactionsMessage.create(List.of(cellsOnly.getPayloadHash())));

    // What an eth/72 peer was announced is the size of the blob-elided form, so that is the form
    // the response has to carry. For this transaction, held only as cells, there is no other.
    assertThat(ethMessages.dispatch(request, EthProtocolVersion.V72.getCapability()))
        .contains(
            createPooledTransactionsMessage(
                List.of(cellsOnly), EncodingContext.POOLED_TRANSACTION_ETH_72));
  }

  @Test
  public void shouldServeAFrameTransactionWithoutBlobsToAPreEth72Peer() {
    final Transaction frameTransaction =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .createTransaction(SignatureAlgorithmFactory.getInstance().generateKeyPair());
    when(transactionPool.getTransactionByPayloadHash(frameTransaction.getPayloadHash()))
        .thenReturn(Optional.of(frameTransaction));
    setupEthServer();

    final EthMessage request =
        new EthMessage(
            ethPeer,
            GetPooledTransactionsMessage.create(List.of(frameTransaction.getPayloadHash())));

    assertThat(ethMessages.dispatch(request, EthProtocolVersion.V68.getCapability()))
        .contains(createPooledTransactionsMessage(List.of(frameTransaction)));
  }

  @Test
  public void shouldOmitATransactionAPreEth72PeerCannotBeServed() {
    final Transaction cellsOnly = new CellsOnlyBlobTransactionFixture().create(1, CellMask.FULL);
    when(transactionPool.getTransactionByPayloadHash(cellsOnly.getPayloadHash()))
        .thenReturn(Optional.of(cellsOnly));
    setupEthServer();

    final EthMessage request =
        new EthMessage(
            ethPeer, GetPooledTransactionsMessage.create(List.of(cellsOnly.getPayloadHash())));

    // The pre-eth/72 pooled form needs the blob payloads this node does not hold. Answering
    // without the transaction is a legitimate response; failing to encode one is not.
    assertThat(ethMessages.dispatch(request, EthProtocolVersion.V71.getCapability()))
        .contains(createPooledTransactionsMessage(List.of()));
  }

  @Test
  public void shouldReturnAllPaginatedReceiptsForKnownBlocks() {
    // Use explicit receipts to guarantee each block has at least 1 receipt: blocks with 0
    // receipts from blockSequence would trigger skipBefore(0) >= size(0) → ProtocolViolation.
    final Hash hash0 = dataGenerator.hash();
    final Hash hash1 = dataGenerator.hash();
    final Hash hash2 = dataGenerator.hash();
    final List<TransactionReceipt> receipts0 = List.of(dataGenerator.receipt());
    final List<TransactionReceipt> receipts1 = List.of(dataGenerator.receipt());
    final List<TransactionReceipt> receipts2 = List.of(dataGenerator.receipt());
    when(blockchain.getTxReceipts(hash0)).thenReturn(Optional.of(receipts0));
    when(blockchain.getTxReceipts(hash1)).thenReturn(Optional.of(receipts1));
    when(blockchain.getTxReceipts(hash2)).thenReturn(Optional.of(receipts2));
    setupEthServer();

    final List<Hash> hashes = List.of(hash0, hash1, hash2);
    final GetPaginatedReceiptsMessage msg = GetPaginatedReceiptsMessage.create(hashes, 0);

    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(List.of(receipts0, receipts1, receipts2), false), false);

    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitPaginatedReceiptsByCount() {
    final int limit = 6;
    final int blockCount = 10;
    // Explicit receipts (1 per block) to avoid 0-receipt blocks from blockSequence.
    final List<Hash> hashes = new ArrayList<>();
    final List<List<TransactionReceipt>> allReceipts = new ArrayList<>();
    for (int i = 0; i < blockCount; i++) {
      final Hash hash = dataGenerator.hash();
      final List<TransactionReceipt> receipts = List.of(dataGenerator.receipt());
      hashes.add(hash);
      allReceipts.add(receipts);
      when(blockchain.getTxReceipts(hash)).thenReturn(Optional.of(receipts));
    }
    setupEthServer(b -> b.maxGetReceipts(limit));

    final GetPaginatedReceiptsMessage msg = GetPaginatedReceiptsMessage.create(hashes, 0);

    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(allReceipts.subList(0, limit), false), false);

    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldLimitPaginatedReceiptsByMessageSize() {
    // Use explicit receipts (not blockSequence) to avoid blocks with 0 transactions, which would
    // be silently included in the response without setting lastBlockIncomplete, causing an
    // extra empty-list block entry and making the expected vs actual sizes diverge.
    final Hash block0Hash = dataGenerator.hash();
    final Hash block1Hash = dataGenerator.hash();
    final TransactionReceipt receipt0 = dataGenerator.receipt();
    final TransactionReceipt receipt1 = dataGenerator.receipt();
    when(blockchain.getTxReceipts(block0Hash)).thenReturn(Optional.of(List.of(receipt0)));
    when(blockchain.getTxReceipts(block1Hash)).thenReturn(Optional.of(List.of(receipt1)));

    // Size limit: exactly fits receipt0 from block 0 but not receipt1 from block 1.
    // The server initialises responseSizeEstimate = MAX_PREFIX + 2 (outer list + scalar), then adds
    // MAX_PREFIX per block (block list header), and checks:
    //   responseSizeEstimate + receiptSize + MAX_PREFIX_SIZE > maxMessageSize.
    // With sizeLimit = 3*MAX_PREFIX + 2 + size(receipt0):
    //   block0 header added → estimate = 2*MAX_PREFIX + 2
    //   receipt0 check: 2*MAX_PREFIX + 2 + size(receipt0) + MAX_PREFIX = sizeLimit → not > → FITS
    //   after receipt0: estimate = 2*MAX_PREFIX + 2 + size(receipt0)
    //   block1 header added → estimate = 3*MAX_PREFIX + 2 + size(receipt0)
    //   receipt1 check: 3*MAX_PREFIX + 2 + size(receipt0) + size(receipt1) + MAX_PREFIX > sizeLimit
    //                 = size(receipt1) + MAX_PREFIX > 0 → always true → lastBlockIncomplete = true
    final int sizeLimit =
        3 * RLP.MAX_PREFIX_SIZE + 2 + calculatePaginatedReceiptEncodedSize(receipt0);
    setupEthServer(b -> b.maxMessageSize(sizeLimit));

    final List<Hash> hashes = List.of(block0Hash, block1Hash);
    final GetPaginatedReceiptsMessage msg = GetPaginatedReceiptsMessage.create(hashes, 0);

    // block 0: receipt0 fits; block 1: starts but receipt1 doesn't fit → empty list
    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(List.of(List.of(receipt0), List.of()), true), true);

    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldPaginateWithFirstBlockReceiptIndex() {
    // Create receipts directly rather than deriving them from blockSequence, which can produce
    // blocks with 0 transactions (and thus 0 receipts), causing subList(firstIndex, 0) to throw.
    final Hash firstBlockHash = dataGenerator.hash();
    final Hash secondBlockHash = dataGenerator.hash();
    final List<TransactionReceipt> firstBlockReceipts =
        List.of(dataGenerator.receipt(), dataGenerator.receipt());
    final List<TransactionReceipt> secondBlockReceipts =
        List.of(dataGenerator.receipt(), dataGenerator.receipt());
    when(blockchain.getTxReceipts(firstBlockHash)).thenReturn(Optional.of(firstBlockReceipts));
    when(blockchain.getTxReceipts(secondBlockHash)).thenReturn(Optional.of(secondBlockReceipts));
    setupEthServer();

    final int firstIndex = 1;
    // Use List.of to guarantee ordering: firstBlockHash is always the block that gets paginated
    final List<Hash> hashes = List.of(firstBlockHash, secondBlockHash);
    final GetPaginatedReceiptsMessage msg = GetPaginatedReceiptsMessage.create(hashes, firstIndex);
    final EthMessage ethMsg = new EthMessage(ethPeer, msg);

    // firstIndex skips the first receipt of the first block only; subsequent blocks are unaffected
    final List<List<TransactionReceipt>> expectedReceipts =
        List.of(
            firstBlockReceipts.subList(firstIndex, firstBlockReceipts.size()), secondBlockReceipts);
    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(expectedReceipts, false), false);

    final Optional<MessageData> result =
        ethMessages.dispatch(ethMsg, EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldReturnCollectedReceiptsUpToUnknownBlockInPaginatedRequest() {
    // Setup one known block followed by an unknown one
    final Hash knownHash = dataGenerator.hash();
    final TransactionReceipt receipt = dataGenerator.receipt();
    when(blockchain.getTxReceipts(knownHash)).thenReturn(Optional.of(List.of(receipt)));
    final Hash unknownHash = dataGenerator.hash();
    when(blockchain.getTxReceipts(unknownHash)).thenReturn(Optional.empty());
    setupEthServer();

    final GetPaginatedReceiptsMessage msg =
        GetPaginatedReceiptsMessage.create(List.of(knownHash, unknownHash), 0);
    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());

    // Server stops at the unknown block and returns what was collected before it
    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(List.of(List.of(receipt)), false), false);
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldThrowProtocolViolationForInvalidFirstBlockReceiptIndex() {
    // Block has 2 receipts; firstBlockReceiptIndex = 3 triggers skipBefore(3) > size(2) → throws
    final Hash blockHash = dataGenerator.hash();
    final List<TransactionReceipt> receipts =
        List.of(dataGenerator.receipt(), dataGenerator.receipt());
    when(blockchain.getTxReceipts(blockHash)).thenReturn(Optional.of(receipts));
    setupEthServer();

    final GetPaginatedReceiptsMessage msg =
        GetPaginatedReceiptsMessage.create(List.of(blockHash), 3);

    assertThatThrownBy(
            () ->
                ethMessages.dispatch(
                    new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability()))
        .isInstanceOf(ProtocolViolationException.class);
  }

  @Test
  public void shouldThrowProtocolViolationWhenFirstBlockReceiptIndexExceedsIntRange() {
    final Hash blockHash = dataGenerator.hash();
    final List<TransactionReceipt> receipts =
        List.of(dataGenerator.receipt(), dataGenerator.receipt());
    when(blockchain.getTxReceipts(blockHash)).thenReturn(Optional.of(receipts));
    setupEthServer();

    for (final long firstIndex : new long[] {0x7FFFFFFFL, 0x80000000L, 0xFFFFFFFFL}) {
      assertThatThrownBy(() -> requestPaginatedReceipts(List.of(blockHash), firstIndex))
          .isInstanceOf(ProtocolViolationException.class)
          .hasMessageContaining("firstBlockReceiptIndex " + firstIndex);
    }
  }

  @Test
  public void shouldTreatFirstBlockReceiptIndexEqualToSizeAsValidAndReturnEmptyFirstBlock() {
    // skipBefore == blockReceipts.size() is valid (condition is strictly >):
    // the first block contributes an empty receipt list and subsequent blocks are returned
    // normally.
    final Hash block0Hash = dataGenerator.hash();
    final Hash block1Hash = dataGenerator.hash();
    final List<TransactionReceipt> block0Receipts =
        List.of(dataGenerator.receipt(), dataGenerator.receipt());
    final List<TransactionReceipt> block1Receipts = List.of(dataGenerator.receipt());
    when(blockchain.getTxReceipts(block0Hash)).thenReturn(Optional.of(block0Receipts));
    when(blockchain.getTxReceipts(block1Hash)).thenReturn(Optional.of(block1Receipts));
    setupEthServer();

    // firstBlockReceiptIndex == size(block0) == 2: skip all receipts → empty list for block0
    final GetPaginatedReceiptsMessage msg =
        GetPaginatedReceiptsMessage.create(List.of(block0Hash, block1Hash), 2);

    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(List.of(List.of(), block1Receipts), false), false);

    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldTruncateResponseWhenFirstBlockIndexAndMessageSizeLimitInteract() {
    // Covers the interaction between firstBlockReceiptIndex > 0 (skipping receipts in block 0)
    // and the message size limit cutting off block 1 mid-way ("double pagination").
    final Hash block0Hash = dataGenerator.hash();
    final Hash block1Hash = dataGenerator.hash();
    final TransactionReceipt r0 = dataGenerator.receipt(); // skipped via firstBlockReceiptIndex
    final TransactionReceipt r1 = dataGenerator.receipt(); // included from block 0
    final TransactionReceipt r2 = dataGenerator.receipt(); // would be from block 1, doesn't fit
    when(blockchain.getTxReceipts(block0Hash)).thenReturn(Optional.of(List.of(r0, r1)));
    when(blockchain.getTxReceipts(block1Hash)).thenReturn(Optional.of(List.of(r2)));

    // Size limit: fits only r1 (from block 0 after skipping r0); r2 from block 1 won't fit.
    // Uses the same accounting as shouldLimitPaginatedReceiptsByMessageSize:
    //   3*MAX_PREFIX + 2 + size(r1) is exactly the boundary where r1 fits but r2 doesn't.
    final int sizeLimit = 3 * RLP.MAX_PREFIX_SIZE + 2 + calculatePaginatedReceiptEncodedSize(r1);
    setupEthServer(b -> b.maxMessageSize(sizeLimit));

    final GetPaginatedReceiptsMessage msg =
        GetPaginatedReceiptsMessage.create(List.of(block0Hash, block1Hash), 1);

    // block 0: r0 skipped, r1 fits; block 1: starts but r2 doesn't fit → empty list
    final PaginatedReceiptsMessage expectedMsg =
        PaginatedReceiptsMessage.createUnsafe(
            serializePaginatedReceiptsList(List.of(List.of(r1), List.of()), true), true);

    final Optional<MessageData> result =
        ethMessages.dispatch(new EthMessage(ethPeer, msg), EthProtocolVersion.V70.getCapability());
    assertThat(result).contains(expectedMsg);
  }

  @Test
  public void shouldIncludeEmptyEntryForUnavailableBlockAccessList() {
    setupEthServer();

    final Hash availableHash = dataGenerator.hash();
    final Hash unavailableHash = dataGenerator.hash();
    final BlockAccessList available = dataGenerator.blockAccessList();

    when(blockchain.getBlockAccessListRlp(availableHash))
        .thenReturn(Optional.of(available.encode()));
    when(blockchain.getBlockAccessListRlp(unavailableHash)).thenReturn(Optional.empty());

    final GetBlockAccessListsMessage request =
        GetBlockAccessListsMessage.create(List.of(availableHash, unavailableHash));

    final BlockAccessListsMessage expected =
        BlockAccessListsMessage.create(List.of(Optional.of(available), Optional.empty()));

    assertThat(ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST))
        .contains(expected);
  }

  @Test
  public void shouldLimitBlockAccessListsByCount() {
    final int count = 10;
    final int limit = 6;
    setupEthServer(b -> b.maxGetBlockAccessLists(limit));

    final List<Hash> hashes = new ArrayList<>(count);
    final List<BlockAccessList> accessLists = new ArrayList<>(count);

    for (int i = 0; i < count; i++) {
      final Hash h = dataGenerator.hash();
      final BlockAccessList bal = dataGenerator.blockAccessList();
      hashes.add(h);
      accessLists.add(bal);
      when(blockchain.getBlockAccessListRlp(h)).thenReturn(Optional.of(bal.encode()));
    }

    final GetBlockAccessListsMessage request = GetBlockAccessListsMessage.create(hashes);

    final BlockAccessListsMessage expected =
        BlockAccessListsMessage.createFromBlockAccessLists(accessLists.subList(0, limit));

    assertThat(ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST))
        .contains(expected);
  }

  @Test
  public void shouldLimitBlockAccessListsByMessageSize() {
    final int count = 10;
    setupEthServer();

    final List<Hash> hashes = new ArrayList<>(count);
    final BlockAccessList bal = dataGenerator.blockAccessList();

    for (int i = 0; i < count; i++) {
      final Hash h = dataGenerator.hash();
      hashes.add(h);
      when(blockchain.getBlockAccessListRlp(h)).thenReturn(Optional.of(bal.encode()));
    }

    final int balEncodedSize = calculateRlpEncodedSize(bal);
    final int sizeLimit = RLP.MAX_PREFIX_SIZE + (4 * balEncodedSize);
    final List<BlockAccessList> expectedAccessLists = List.of(bal, bal, bal, bal);

    final int messageSizeLimit = sizeLimit;
    setupEthServer(b -> b.maxMessageSize(messageSizeLimit));

    final GetBlockAccessListsMessage request = GetBlockAccessListsMessage.create(hashes);
    final BlockAccessListsMessage expected =
        BlockAccessListsMessage.createFromBlockAccessLists(expectedAccessLists);

    assertThat(ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST))
        .contains(expected);
  }

  @Test
  public void
      shouldLimitTheNumberOfBlockAccessListsLookedUpByRequestLimitEvenWhenSomeAreUnavailable() {
    final int requestLimit = 2;
    setupEthServer(b -> b.maxGetBlockAccessLists(requestLimit));

    final Hash firstAvailableHash = dataGenerator.hash();
    final Hash unavailableHash = dataGenerator.hash();
    final Hash secondAvailableHash = dataGenerator.hash(); // should NOT be processed

    final BlockAccessList firstAvailable = dataGenerator.blockAccessList();
    final BlockAccessList secondAvailable = dataGenerator.blockAccessList();

    when(blockchain.getBlockAccessListRlp(firstAvailableHash))
        .thenReturn(Optional.of(firstAvailable.encode()));
    when(blockchain.getBlockAccessListRlp(unavailableHash)).thenReturn(Optional.empty());
    when(blockchain.getBlockAccessListRlp(secondAvailableHash))
        .thenReturn(Optional.of(secondAvailable.encode()));

    final GetBlockAccessListsMessage request =
        GetBlockAccessListsMessage.create(
            List.of(firstAvailableHash, unavailableHash, secondAvailableHash));

    // With requestLimit=2, the 3rd hash must not be looked up or included.
    final BlockAccessListsMessage expected =
        BlockAccessListsMessage.create(List.of(Optional.of(firstAvailable), Optional.empty()));

    assertThat(ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST))
        .contains(expected);
    verify(blockchain, never()).getBlockAccessListRlp(secondAvailableHash);
  }

  @Test
  public void shouldReturnEmptyResponseWhenFirstBlockAccessListWouldExceedMessageSize() {
    setupEthServer(b -> b.maxMessageSize(RLP.MAX_PREFIX_SIZE));

    final Hash firstHash = dataGenerator.hash();
    final Hash secondHash = dataGenerator.hash();

    final BlockAccessList firstBal = dataGenerator.blockAccessList();
    final BlockAccessList secondBal = dataGenerator.blockAccessList();

    when(blockchain.getBlockAccessListRlp(firstHash)).thenReturn(Optional.of(firstBal.encode()));
    when(blockchain.getBlockAccessListRlp(secondHash)).thenReturn(Optional.of(secondBal.encode()));

    final GetBlockAccessListsMessage request =
        GetBlockAccessListsMessage.create(List.of(firstHash, secondHash));

    assertThat(ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST))
        .contains(BlockAccessListsMessage.create(List.of()));
    verify(blockchain, never()).getBlockAccessListRlp(secondHash);
  }

  private void setupEthServer() {
    setupEthServer(Function.identity());
  }

  private void setupEthServer(
      final Function<
              ImmutableEthProtocolConfiguration.Builder, ImmutableEthProtocolConfiguration.Builder>
          configModifier) {
    final var configBuilder = ImmutableEthProtocolConfiguration.builder();
    final EthProtocolConfiguration ethConfig = configModifier.apply(configBuilder).build();

    new EthServer(blockchain, transactionPool, ethMessages, ethConfig);
  }

  /**
   * Sends a GetBlockHeaders request by number and returns the response. The request is encoded by
   * hand, since limit and skip are unsigned on the wire and {@link GetBlockHeadersMessage#create}
   * takes ints.
   */
  private Optional<MessageData> requestBlockHeaders(
      final long blockNumber, final long limit, final long skip, final boolean reverse) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeLongScalar(blockNumber);
    out.writeLongScalar(limit);
    out.writeLongScalar(skip);
    out.writeLongScalar(reverse ? 1 : 0);
    out.endList();
    final MessageData request =
        new RawMessage(EthProtocolMessages.GET_BLOCK_HEADERS, out.encoded());
    return ethMessages.dispatch(new EthMessage(ethPeer, request), EthProtocol.LATEST);
  }

  /**
   * Sends an eth/70 GetReceipts request and returns the response. The request is encoded by hand,
   * since firstBlockReceiptIndex is unsigned on the wire and {@link
   * GetPaginatedReceiptsMessage#create} takes an int.
   */
  private Optional<MessageData> requestPaginatedReceipts(
      final List<Hash> blockHashes, final long firstBlockReceiptIndex) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.writeLongScalar(firstBlockReceiptIndex);
    out.startList();
    blockHashes.forEach(hash -> out.writeBytes(hash.getBytes()));
    out.endList();
    final MessageData request = new RawMessage(EthProtocolMessages.GET_RECEIPTS, out.encoded());
    return ethMessages.dispatch(
        new EthMessage(ethPeer, request), EthProtocolVersion.V70.getCapability());
  }

  private List<Block> setupBlocks(final int count) {
    final List<Block> blocks = dataGenerator.blockSequence(count);
    for (Block block : blocks) {
      when(blockchain.getBlockBodyRlp(block.getHash()))
          .thenReturn(Optional.of(RLP.encode(block.getBody()::writeWrappedBodyTo)));
      when(blockchain.getBlockHeader(block.getHash())).thenReturn(Optional.of(block.getHeader()));
      when(blockchain.getBlockHeader(block.getHeader().getNumber()))
          .thenReturn(Optional.of(block.getHeader()));
    }

    return blocks;
  }

  private Map<Hash, List<TransactionReceipt>> setupBlockReceipts(final int count) {
    final Map<Hash, List<TransactionReceipt>> txReceiptsByHash = new HashMap<>();
    final List<Block> blocks = dataGenerator.blockSequence(count);
    for (Block block : blocks) {
      final List<TransactionReceipt> receipts = dataGenerator.receipts(block);
      when(blockchain.getTxReceipts(block.getHash())).thenReturn(Optional.of(receipts));
      txReceiptsByHash.put(block.getHash(), receipts);
    }

    return txReceiptsByHash;
  }

  @Test
  public void shouldLimitCellsByMessageSize() {
    // Each tx here is 2 blobs x 128 cells, so about 515 KiB of cells. A cap that fits two but not
    // three exercises the truncation boundary rather than the trivial cases either side of it.
    final List<Transaction> txs = setupBlobTransactions(3, 2);
    final int msgSizeLimit = 1_200_000;

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool, ethPeer, GetCellsMessage.create(txs, CellMask.FULL), 16, msgSizeLimit);

    // The real encoded message, not the estimate, must respect the cap.
    assertThat(response.getData().size()).isLessThanOrEqualTo(msgSizeLimit);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).hasSize(2);
    assertThat(cells.txHashes())
        .containsExactly(txs.get(0).getPayloadHash(), txs.get(1).getPayloadHash());
    assertThat(cells.cellsList()).allSatisfy(group -> assertThat(group).hasSize(2 * 128));
  }

  @Test
  public void shouldOmitNonBlobTransactionsFromCellsResponse() {
    // A peer asking for cells of a non-blob transaction gets that hash left out, not a
    // disconnect: go-ethereum skips anything it cannot serve, and devp2p's disconnect rule for
    // these messages is about a responder sending bad data, not a requester naming a bad hash.
    final List<Transaction> blobTxs = setupBlobTransactions(1, 1);
    final List<Transaction> plainTxs = setupTransactions(1);

    final List<Transaction> requested = new ArrayList<>(plainTxs);
    requested.addAll(blobTxs);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(requested, CellMask.FULL),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).containsExactly(blobTxs.getFirst().getPayloadHash());
  }

  @Test
  public void shouldOmitAFrameTransactionWithoutBlobsFromCellsResponse() {
    final Transaction frameTx =
        new TransactionTestFixture()
            .type(TransactionType.FRAME)
            .createTransaction(SignatureAlgorithmFactory.getInstance().generateKeyPair());
    when(transactionPool.getTransactionByPayloadHash(frameTx.getPayloadHash()))
        .thenReturn(Optional.of(frameTx));
    final List<Transaction> blobTxs = setupBlobTransactions(1, 1);

    final List<Transaction> requested = new ArrayList<>(List.of(frameTx));
    requested.addAll(blobTxs);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(requested, CellMask.FULL),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).containsExactly(blobTxs.getFirst().getPayloadHash());
  }

  @Test
  public void shouldOmitABlobTransactionThatCarriesNoCells() {
    // A pre-Osaka blob transaction has no cells, and its mask reads as full because there is
    // nothing missing from one that was never meant to have any. Serving it by that mask would
    // read cells that are not there, which is a crash in the message handler rather than a
    // response, and a peer on eth/72 can ask for any hash in the pool.
    final Transaction cellLessTx = setupBlobTransactionWithoutCells();
    final List<Transaction> withCells = setupBlobTransactions(1, 1);

    final List<Transaction> requested = new ArrayList<>(List.of(cellLessTx));
    requested.addAll(withCells);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(requested, CellMask.FULL),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).containsExactly(withCells.getFirst().getPayloadHash());
  }

  @Test
  public void shouldLimitTheNumberOfTransactionsServedCells() {
    final List<Transaction> txs = setupBlobTransactions(3, 1);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(txs, CellMask.FULL),
            2,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes())
        .containsExactly(txs.get(0).getPayloadHash(), txs.get(1).getPayloadHash());
  }

  @Test
  public void shouldOmitATransactionWhoseCellsDoNotCoverTheRequest() {
    // The responder may truncate how many transactions it answers for, but not which cells: the
    // response carries one mask for all of them, so a transaction this node holds too little of
    // is left out rather than answered short.
    final Transaction halfHeld = setupBlobTransactions(1, 1, range(0, 64)).getFirst();
    final Transaction fullyHeld = setupBlobTransactions(1, 1, CellMask.FULL).getFirst();

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(List.of(halfHeld, fullyHeld), CellMask.FULL),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).containsExactly(fullyHeld.getPayloadHash());
  }

  @Test
  public void shouldServeExactlyTheRequestedCells() {
    // Each synthetic cell's bytes repeat its own index, so the content says which cell was picked.
    final List<Transaction> txs = setupBlobTransactions(1, 2);
    final CellMask requestedMask = range(32, 48);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(txs, requestedMask),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.cellMask()).isEqualTo(requestedMask);
    final List<Cell> served = cells.cellsList().getFirst();
    // blob major: for each of the 2 blobs in turn, the requested cells by ascending index
    assertThat(served.stream().map(cell -> (int) cell.getData().get(0)).toList())
        .containsExactlyElementsOf(
            Stream.concat(
                    requestedMask.streamIndexes().boxed(), requestedMask.streamIndexes().boxed())
                .toList());
  }

  @Test
  public void shouldAnswerAnEmptyMaskRequestWithAnEmptyResponse() {
    // An empty mask is contained in every held one, so without the short circuit each named blob
    // transaction would come back with an empty cell group attached — wire-valid noise.
    final List<Transaction> txs = setupBlobTransactions(1, 1);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool,
            ethPeer,
            GetCellsMessage.create(txs, CellMask.EMPTY),
            16,
            EthProtocolConfiguration.DEFAULT_MAX_MESSAGE_SIZE);

    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).isEmpty();
    assertThat(cells.cellsList()).isEmpty();
  }

  @Test
  public void shouldReturnEmptyCellsResponseWhenNothingFitsTheMessageSize() {
    final List<Transaction> txs = setupBlobTransactions(1, 6);

    final MessageData response =
        EthServer.constructGetCellsResponse(
            transactionPool, ethPeer, GetCellsMessage.create(txs, CellMask.FULL), 16, 1024);

    // devp2p allows an empty response, and it is preferable to emitting a message the peer drops.
    final CellsMessage cells = CellsMessage.readFrom(response);
    assertThat(cells.txHashes()).isEmpty();
    assertThat(cells.cellsList()).isEmpty();
  }

  /** A blob transaction of the type from before cells existed, so it carries none. */
  private Transaction setupBlobTransactionWithoutCells() {
    final Transaction tx = mock(Transaction.class);
    final Hash hash = Hash.wrap(Bytes32.wrap(Bytes.repeat((byte) 0x7f, 32)));
    when(tx.getPayloadHash()).thenReturn(hash);
    when(tx.getType()).thenReturn(TransactionType.BLOB);
    when(tx.getBlobsWithCommitments())
        .thenReturn(
            Optional.of(
                BlobsWithCommitments.createFromBlobsType0(
                    List.of(new KZGCommitment(Bytes48.wrap(Bytes.repeat((byte) 1, 48)))),
                    // the payload is never read on this path, so its contents do not matter
                    List.of(new Blob(Bytes.repeat((byte) 3, 32))),
                    List.of(new KZGProof(Bytes48.wrap(Bytes.repeat((byte) 2, 48)))),
                    List.of(
                        new VersionedHash(
                            Bytes32.wrap(
                                Bytes.concatenate(
                                    Bytes.of((byte) 1), Bytes.repeat((byte) 0x7f, 31))))))));
    when(transactionPool.getTransactionByPayloadHash(hash)).thenReturn(Optional.of(tx));
    return tx;
  }

  /**
   * Blob transactions whose cells are synthetic: the server serves cells without verifying them, so
   * sizing behaviour can be exercised without a KZG trusted setup.
   */
  /** Distinguishes the blob transactions of one test from another's, hash collisions included. */
  private byte blobTxSeed = 0;

  private List<Transaction> setupBlobTransactions(final int count, final int blobsPerTx) {
    return setupBlobTransactions(count, blobsPerTx, CellMask.FULL);
  }

  /** Each cell's bytes repeat its own index, so a served cell says which one it is. */
  private List<Transaction> setupBlobTransactions(
      final int count, final int blobsPerTx, final CellMask heldMask) {
    final List<Transaction> txs = new ArrayList<>(count);
    for (int t = 0; t < count; t++) {
      final List<KZGCommitment> commitments = new ArrayList<>(blobsPerTx);
      final List<CellsWithMask> cellsWithMasks = new ArrayList<>(blobsPerTx);
      final List<KZGProof> proofs = new ArrayList<>(blobsPerTx * CELL_PROOFS_PER_BLOB);
      final List<VersionedHash> versionedHashes = new ArrayList<>(blobsPerTx);
      for (int b = 0; b < blobsPerTx; b++) {
        final List<Cell> cells = new ArrayList<>(heldMask.cardinality());
        heldMask
            .streamIndexes()
            .forEach(index -> cells.add(new Cell(Bytes.repeat((byte) index, Cell.SIZE))));
        commitments.add(new KZGCommitment(Bytes48.wrap(Bytes.repeat((byte) 1, 48))));
        cellsWithMasks.add(new CellsWithMask(cells, heldMask));
        // Proofs are never elided on the wire, so every blob carries a full set of them.
        proofs.addAll(
            Collections.nCopies(
                CELL_PROOFS_PER_BLOB, new KZGProof(Bytes48.wrap(Bytes.repeat((byte) 2, 48)))));
        versionedHashes.add(
            new VersionedHash(
                Bytes32.wrap(
                    Bytes.concatenate(Bytes.of((byte) 1), Bytes.repeat((byte) (t + 3), 31)))));
      }
      final Transaction tx = mock(Transaction.class);
      final Hash hash = Hash.wrap(Bytes32.wrap(Bytes.repeat(++blobTxSeed, 32)));
      when(tx.getPayloadHash()).thenReturn(hash);
      when(tx.getType()).thenReturn(TransactionType.BLOB);
      when(tx.getBlobsWithCommitments())
          .thenReturn(
              Optional.of(
                  BlobsWithCommitments.createFromBlobCells(
                      commitments, cellsWithMasks, proofs, versionedHashes)));
      when(transactionPool.getTransactionByPayloadHash(hash)).thenReturn(Optional.of(tx));
      txs.add(tx);
    }
    return txs;
  }

  private static CellMask range(final int fromInclusive, final int toExclusive) {
    final BitSet bits = new BitSet(CELLS_PER_EXT_BLOB);
    bits.set(fromInclusive, toExclusive);
    final byte[] bytes = new byte[CellMask.BYTE_LENGTH];
    final byte[] set = bits.toByteArray();
    System.arraycopy(set, 0, bytes, 0, set.length);
    return CellMask.fromBytes(Bytes.wrap(bytes));
  }

  private Hash setupFrameReceipts(final BogotaDevnet1FrameReceipts block) {
    final Hash blockHash = dataGenerator.hash();
    when(blockchain.getTxReceipts(blockHash)).thenReturn(Optional.of(block.receipts()));
    setupEthServer();
    return blockHash;
  }

  private List<Transaction> setupTransactions(final int count) {
    List<Transaction> txs =
        Stream.generate(dataGenerator::transaction).limit(count).collect(Collectors.toList());

    for (Transaction tx : txs) {
      when(transactionPool.getTransactionByPayloadHash(tx.getPayloadHash()))
          .thenReturn(Optional.of(tx));
    }

    return txs;
  }

  private int calculateRlpEncodedSize(final BlockBody blockBody) {
    return RLP.encode(blockBody::writeWrappedBodyTo).size();
  }

  private int calculateRlpEncodedSize(final BlockHeader header) {
    return RLP.encode(header::writeTo).size();
  }

  private int calculateRlpEncodedSize(final Transaction tx) {
    return RLP.encode(tx::writeTo).size();
  }

  private int calculateRlpEncodedSize(final List<TransactionReceipt> receipts) {
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.startList();
    receipts.forEach(
        r ->
            TransactionReceiptEncoder.writeTo(
                r, rlp, TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION));
    rlp.endList();
    return rlp.encodedSize();
  }

  private int calculatePaginatedReceiptEncodedSize(final TransactionReceipt receipt) {
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    TransactionReceiptEncoder.writeTo(
        receipt, rlp, TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION);
    return rlp.encodedSize();
  }

  private Bytes serializePaginatedReceiptsList(
      final List<List<TransactionReceipt>> receipts, final boolean lastBlockIncomplete) {
    final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
    rlp.writeLongScalar(lastBlockIncomplete ? 1 : 0);
    rlp.startList();
    for (final List<TransactionReceipt> blockReceipts : receipts) {
      final BytesValueRLPOutput encodedBlockReceipts = new BytesValueRLPOutput();
      encodedBlockReceipts.startList();
      for (final TransactionReceipt receipt : blockReceipts) {
        final BytesValueRLPOutput encodedReceipt = new BytesValueRLPOutput();
        TransactionReceiptEncoder.writeTo(
            receipt,
            encodedReceipt,
            TransactionReceiptEncodingConfiguration.ETH69_RECEIPT_CONFIGURATION);
        encodedBlockReceipts.writeRaw(encodedReceipt.encoded());
      }
      encodedBlockReceipts.endList();
      rlp.writeRaw(encodedBlockReceipts.encoded());
    }
    rlp.endList();
    return rlp.encoded();
  }

  private int calculateRlpEncodedSize(final BlockAccessList blockAccessList) {
    return blockAccessList
        .rawRlp()
        .map(
            rawRlp -> {
              final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
              rlp.writeBytes(rawRlp);
              return rlp.encodedSize();
            })
        .orElseGet(
            () -> {
              final BytesValueRLPOutput rlp = new BytesValueRLPOutput();
              BlockAccessListEncoder.encode(blockAccessList, rlp);
              return rlp.encodedSize();
            });
  }
}
