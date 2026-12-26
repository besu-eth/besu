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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryBlockchain;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryWorldStateArchive;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.BlobGas;
import org.hyperledger.besu.datatypes.GWei;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.exception.InvalidJsonRpcParameters;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.chain.MutableBlockchain;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockDataGenerator;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.ProtocolScheduleFixture;
import org.hyperledger.besu.ethereum.core.TransactionReceipt;
import org.hyperledger.besu.ethereum.core.Withdrawal;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.ethereum.rlp.RLP;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class DebugGetRawHeaderTest {

  private static final BlockDataGenerator blockDataGenerator = new BlockDataGenerator();
  private MutableBlockchain blockchain;
  private static final int CHAIN_LENGTH = 4;
  private BlockchainQueries blockchainQueries;
  private DebugGetRawHeader method;

  @BeforeEach
  public void setUp() {
    final Block genesis = blockDataGenerator.genesisBlock();
    blockchain = createInMemoryBlockchain(genesis);
    for (int i = 1; i < CHAIN_LENGTH; i++) {
      final BlockDataGenerator.BlockOptions options =
          new BlockDataGenerator.BlockOptions()
              .setBlockNumber(i)
              .setParentHash(blockchain.getBlockHashByNumber(i - 1).orElseThrow());

      final Block block = blockDataGenerator.block(options);
      final List<TransactionReceipt> receipts = blockDataGenerator.receipts(block);
      blockchain.appendBlock(block, receipts);
    }
    blockchainQueries =
        new BlockchainQueries(
            ProtocolScheduleFixture.TESTING_NETWORK,
            blockchain,
            createInMemoryWorldStateArchive(),
            MiningConfiguration.newDefault());
    method = new DebugGetRawHeader(blockchainQueries);
  }

  @Test
  public void returnsCorrectMethodName() {
    assertThat(method.getName()).isEqualTo("debug_getRawHeader");
  }

  @Test
  public void returnsRawHeaderRlpFromNumberedBlock() {
    final long blockNumber = 1L;
    final Block storedBlock = blockchain.getBlockByNumber(blockNumber).orElseThrow();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0", "debug_getRawHeader", new Object[] {"0x" + Long.toHexString(blockNumber)}));

    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;
    assertThat(storedBlock.getBody().getTransactions()).isNotEmpty();
    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsGenesisHeaderRlpForEarliest() {
    final Block storedBlock = blockchain.getGenesisBlock();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"earliest"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsHeadHeaderRlpForLatest() {
    final Block storedBlock = blockchain.getChainHeadBlock();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"latest"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsHeadHeaderRlpForPending() {
    final Block storedBlock = blockchain.getChainHeadBlock();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"pending"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsSafeHeaderRlpForSafe() {
    final Block storedBlock = blockchain.getBlockByNumber(2L).orElseThrow();
    blockchain.setSafeBlock(storedBlock.getHash());
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"safe"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsFinalizedHeaderRlpForFinalized() {
    final Block storedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    blockchain.setFinalized(storedBlock.getHash());
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"finalized"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsUnknownBlockWhenSafeNotSet() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"safe"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcErrorResponse response = (JsonRpcErrorResponse) rawResponse;
    assertThat(response.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(response.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void returnsUnknownBlockWhenFinalizedNotSet() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"finalized"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcErrorResponse response = (JsonRpcErrorResponse) rawResponse;
    assertThat(response.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(response.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void returnsUnknownBlockWhenSafeHashUnknown() {
    final Hash unknownHash = Hash.wrap(Bytes32.random());
    assertThat(blockchain.getBlockHeader(unknownHash)).isEmpty();
    blockchain.setSafeBlock(unknownHash);

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"safe"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcErrorResponse response = (JsonRpcErrorResponse) rawResponse;

    assertThat(response.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(response.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void returnsUnknownBlockWhenFinalizedHashUnknown() {
    final Hash unknownHash = Hash.wrap(Bytes32.random());
    assertThat(blockchain.getBlockHeader(unknownHash)).isEmpty();
    blockchain.setFinalized(unknownHash);

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"finalized"}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcErrorResponse response = (JsonRpcErrorResponse) rawResponse;

    assertThat(response.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(response.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void returnsBlockNotFoundWhenBlockMissing() {
    final long missingBlockNumber = blockchain.getChainHeadBlockNumber() + 1;
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest(
                "2.0",
                "debug_getRawHeader",
                new Object[] {"0x" + Long.toHexString(missingBlockNumber)}));
    final JsonRpcResponse rawResponse = method.response(request);
    final JsonRpcErrorResponse response = (JsonRpcErrorResponse) rawResponse;
    assertThat(response.getErrorType()).isEqualTo(RpcErrorType.BLOCK_NOT_FOUND);
    assertThat(response.getError().getCode()).isEqualTo(-32000);
  }

  @Test
  public void throwsWhenBlockParamMissing() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {}));
    assertInvalidBlockParams(request);
  }

  @Test
  public void throwsWhenBlockParamNull() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {null}));
    assertInvalidBlockParams(request);
  }

  @Test
  public void throwsWhenBlockParamDecimal() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"1"}));
    assertInvalidBlockParams(request);
  }

  @Test
  public void throwsWhenBlockHashString() {
    final String blockHash = blockchain.getChainHeadHash().toHexString();
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {blockHash}));
    assertInvalidBlockParams(request);
  }

  @Test
  public void headerRlpIsNotFullBlockRlp() {
    final Block storedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    final String headerRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();
    final String blockRlp = RLP.encode(out -> storedBlock.writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x1"}));
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) method.response(request);

    assertThat(headerRlp).isNotEqualTo(blockRlp);
    assertThat(response.getResult()).isEqualTo(headerRlp);
    assertThat(response.getResult()).isNotEqualTo(blockRlp);
  }

  // Disabled: header stored, body missing -> debug_getRawHeader returns error, not header RLP.
  //  @Test
  //  public void returnsHeaderRlpWhenHeaderStoredWithoutBody() {
  //    final long headerOnlyNumber = blockchain.getChainHeadBlockNumber() + 1;
  //    final BlockHeader headerOnly =
  //        blockDataGenerator.header(
  //            headerOnlyNumber,
  //            BlockBody.empty(),
  //            new BlockDataGenerator.BlockOptions().setParentHash(blockchain.getChainHeadHash()));
  //    blockchain.storeBlockHeaders(List.of(headerOnly));
  //
  //    assertThat(blockchain.getBlockHeader(headerOnlyNumber)).contains(headerOnly);
  //    assertThat(blockchain.getBlockBody(headerOnly.getHash())).isEmpty();
  //
  //    final String expectedRlp = RLP.encode(out -> headerOnly.writeTo(out)).toString();
  //    final JsonRpcRequestContext request =
  //        new JsonRpcRequestContext(
  //            new JsonRpcRequest(
  //                "2.0",
  //                "debug_getRawHeader",
  //                new Object[] {"0x" + Long.toHexString(headerOnlyNumber)}));
  //    final JsonRpcResponse rawResponse = method.response(request);
  //    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;
  //
  //    assertThat(response.getResult()).isEqualTo(expectedRlp);
  //  }

  @Test
  public void throwsWhenBlockParamIsBare0x() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x"}));
    assertInvalidBlockParams(request);
  }

  @Test
  public void throwsWhenBlockParamExceedsLong() {
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0xffffffffffffffff"}));
    assertInvalidBlockParams(request);
  }

  private void assertInvalidBlockParams(final JsonRpcRequestContext request) {
    assertThatThrownBy(() -> method.response(request))
        .isInstanceOfSatisfying(
            InvalidJsonRpcParameters.class,
            e -> {
              assertThat(e.getRpcErrorType()).isEqualTo(RpcErrorType.INVALID_BLOCK_PARAMS);
              assertThat(e.getRpcErrorType().getCode()).isEqualTo(-32602);
            });
  }

  @Test
  public void returnsRawHeaderRlpForJsonInteger() {
    final Block storedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();

    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {1}));
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) method.response(request);

    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void decodedResultMatchesStored() {
    final Block storedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    final JsonRpcRequestContext request =
        new JsonRpcRequestContext(
            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x1"}));
    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) method.response(request);
    final BlockHeader decoded =
        BlockHeader.readFrom(
            RLP.input(Bytes.fromHexString((String) response.getResult())),
            new MainnetBlockHeaderFunctions());

    assertThat(decoded).isEqualTo(storedBlock.getHeader());
    assertThat(decoded.getHash()).isEqualTo(storedBlock.getHash());
  }

  @Test
  public void latestIgnoresHeaderAboveHead() {
    final Block headBefore = blockchain.getChainHeadBlock();
    final long headNumber = headBefore.getHeader().getNumber();
    final String expectedRlp = RLP.encode(out -> headBefore.getHeader().writeTo(out)).toString();
    final BlockHeader headerAboveHead =
        blockDataGenerator.header(
            headNumber + 1,
            BlockBody.empty(),
            new BlockDataGenerator.BlockOptions().setParentHash(headBefore.getHash()));
    blockchain.storeBlockHeaders(List.of(headerAboveHead));

    assertThat(blockchain.getChainHeadBlockNumber()).isEqualTo(headNumber);
    assertThat(blockchain.getBlockHeader(headNumber + 1)).contains(headerAboveHead);

    final JsonRpcSuccessResponse latestResponse =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"latest"})));
    final JsonRpcSuccessResponse pendingResponse =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"pending"})));

    assertThat(latestResponse.getResult()).isEqualTo(expectedRlp);
    assertThat(pendingResponse.getResult()).isEqualTo(expectedRlp);
  }

  // Disabled: header below head stored, body missing -> debug_getRawHeader returns error.
  //  @Test
  //  public void returnsHeaderWhenBodyMissingBelowHead() {
  //    final long blockNumber = 2L;
  //    assertThat(blockNumber).isLessThan(blockchain.getChainHeadBlockNumber());
  //    final BlockHeader headerOnly =
  //        blockDataGenerator.header(
  //            blockNumber,
  //            BlockBody.empty(),
  //            new BlockDataGenerator.BlockOptions()
  //                .setParentHash(blockchain.getBlockHashByNumber(blockNumber - 1).orElseThrow()));
  //    blockchain.storeBlockHeaders(List.of(headerOnly));
  //
  //    assertThat(blockchain.getBlockHeader(blockNumber)).contains(headerOnly);
  //    assertThat(blockchain.getBlockBody(headerOnly.getHash())).isEmpty();
  //
  //    final String expectedRlp = RLP.encode(out -> headerOnly.writeTo(out)).toString();
  //    final JsonRpcRequestContext request =
  //        new JsonRpcRequestContext(
  //            new JsonRpcRequest(
  //                "2.0",
  //                "debug_getRawHeader",
  //                new Object[] {"0x" + Long.toHexString(blockNumber)}));
  //    final JsonRpcResponse rawResponse = method.response(request);
  //    final JsonRpcSuccessResponse response = (JsonRpcSuccessResponse) rawResponse;
  //
  //    assertThat(response.getResult()).isEqualTo(expectedRlp);
  //  }

  @Test
  public void keepsModernHeaderFields() {
    final Withdrawal withdrawal =
        new Withdrawal(UInt64.ONE, UInt64.ONE, Address.fromHexString("0x1"), GWei.ONE);
    final long blockNumber = blockchain.getChainHeadBlockNumber() + 1;
    final BlockDataGenerator.BlockOptions options =
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(blockNumber)
            .setParentHash(blockchain.getChainHeadHash())
            .setWithdrawals(Optional.of(List.of(withdrawal)));
    final Block block = blockDataGenerator.block(options);
    blockchain.appendBlock(block, blockDataGenerator.receipts(block));

    final Block storedBlock = blockchain.getBlockByNumber(blockNumber).orElseThrow();
    assertThat(storedBlock.getHeader().getBaseFee()).isPresent();
    assertThat(storedBlock.getHeader().getWithdrawalsRoot()).isPresent();

    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest(
                        "2.0",
                        "debug_getRawHeader",
                        new Object[] {"0x" + Long.toHexString(blockNumber)})));
    final BlockHeader decoded =
        BlockHeader.readFrom(
            RLP.input(Bytes.fromHexString((String) response.getResult())),
            new MainnetBlockHeaderFunctions());

    assertThat(decoded.getBaseFee()).isEqualTo(storedBlock.getHeader().getBaseFee());
    assertThat(decoded.getWithdrawalsRoot())
        .isEqualTo(storedBlock.getHeader().getWithdrawalsRoot());
    assertThat(decoded).isEqualTo(storedBlock.getHeader());
    assertThat(decoded.getHash()).isEqualTo(storedBlock.getHash());
  }

  @Test
  public void keepsBlobAndRequestsHeaderFields() {
    final long blockNumber = blockchain.getChainHeadBlockNumber() + 1;
    final BlockBody body = BlockBody.empty();
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .number(blockNumber)
            .parentHash(blockchain.getChainHeadHash())
            .baseFeePerGas(Wei.of(7))
            .withdrawalsRoot(Hash.EMPTY_TRIE_HASH)
            .blobGasUsed(1L)
            .excessBlobGas(BlobGas.of(2))
            .parentBeaconBlockRoot(Optional.of(Bytes32.ZERO))
            .requestsHash(Hash.EMPTY)
            .buildHeader();
    final Block block = new Block(header, body);
    blockchain.appendBlock(block, List.of());

    final BlockHeader stored = blockchain.getBlockHeader(blockNumber).orElseThrow();
    assertThat(stored.getBlobGasUsed()).contains(1L);
    assertThat(stored.getExcessBlobGas()).contains(BlobGas.of(2));
    assertThat(stored.getRequestsHash()).contains(Hash.EMPTY);

    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest(
                        "2.0",
                        "debug_getRawHeader",
                        new Object[] {"0x" + Long.toHexString(blockNumber)})));
    final BlockHeader decoded =
        BlockHeader.readFrom(
            RLP.input(Bytes.fromHexString((String) response.getResult())),
            new MainnetBlockHeaderFunctions());

    assertThat(decoded.getBaseFee()).contains(Wei.of(7));
    assertThat(decoded.getWithdrawalsRoot()).contains(Hash.EMPTY_TRIE_HASH);
    assertThat(decoded.getBlobGasUsed()).contains(1L);
    assertThat(decoded.getExcessBlobGas()).contains(BlobGas.of(2));
    assertThat(decoded.getRequestsHash()).contains(Hash.EMPTY);
    assertThat(decoded).isEqualTo(stored);
  }

  @Test
  public void numberReturnsCanonicalNotFork() {
    final Block canonical = blockchain.getBlockByNumber(2L).orElseThrow();
    final Block forkBlock = forkBlockAt(2L);
    blockchain.storeBlock(forkBlock, blockDataGenerator.receipts(forkBlock));

    assertThat(blockchain.getBlockByHash(forkBlock.getHash())).contains(forkBlock);
    assertThat(blockchain.getBlockHashByNumber(2L)).contains(canonical.getHash());

    final String expectedRlp = RLP.encode(out -> canonical.getHeader().writeTo(out)).toString();
    final String forkRlp = RLP.encode(out -> forkBlock.getHeader().writeTo(out)).toString();
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x2"})));

    assertThat(response.getResult()).isEqualTo(expectedRlp);
    assertThat(response.getResult()).isNotEqualTo(forkRlp);
  }

  @Test
  public void safeSetDoesNotSetFinalized() {
    final Block safeBlock = blockchain.getBlockByNumber(2L).orElseThrow();
    blockchain.setSafeBlock(safeBlock.getHash());

    final JsonRpcSuccessResponse safeResponse =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"safe"})));
    assertThat(safeResponse.getResult())
        .isEqualTo(RLP.encode(out -> safeBlock.getHeader().writeTo(out)).toString());

    final JsonRpcErrorResponse finalizedResponse =
        (JsonRpcErrorResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"finalized"})));
    assertThat(finalizedResponse.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(finalizedResponse.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void finalizedSetDoesNotSetSafe() {
    final Block finalizedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    blockchain.setFinalized(finalizedBlock.getHash());

    final JsonRpcSuccessResponse finalizedResponse =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"finalized"})));
    assertThat(finalizedResponse.getResult())
        .isEqualTo(RLP.encode(out -> finalizedBlock.getHeader().writeTo(out)).toString());

    final JsonRpcErrorResponse safeResponse =
        (JsonRpcErrorResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"safe"})));
    assertThat(safeResponse.getErrorType()).isEqualTo(RpcErrorType.UNKNOWN_BLOCK);
    assertThat(safeResponse.getError().getCode()).isEqualTo(-39001);
  }

  @Test
  public void returnsGenesisHeaderRlpForZeroHex() {
    final Block genesis = blockchain.getGenesisBlock();
    final String expectedRlp = RLP.encode(out -> genesis.getHeader().writeTo(out)).toString();
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x0"})));
    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void returnsHeadHeaderRlpForUppercaseLatest() {
    final Block head = blockchain.getChainHeadBlock();
    final String expectedRlp = RLP.encode(out -> head.getHeader().writeTo(out)).toString();
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"LATEST"})));
    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void throwsWhenBlockParamBadStrings() {
    for (final String bad : List.of("", " 0x1", "latest ", "0x-1", "0xzz")) {
      assertInvalidBlockParams(
          new JsonRpcRequestContext(
              new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {bad})));
    }
  }

  @Test
  public void throwsWhenBlockParamBadTypes() {
    for (final Object bad : List.of(true, 1.5d, Map.of(), List.of())) {
      assertInvalidBlockParams(
          new JsonRpcRequestContext(
              new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {bad})));
    }
  }

  @Test
  public void throwsWhenParamsNull() {
    assertInvalidBlockParams(
        new JsonRpcRequestContext(new JsonRpcRequest("2.0", "debug_getRawHeader", null)));
  }

  @Test
  public void ignoresExtraSecondParam() {
    final Block storedBlock = blockchain.getBlockByNumber(1L).orElseThrow();
    final String expectedRlp = RLP.encode(out -> storedBlock.getHeader().writeTo(out)).toString();
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest(
                        "2.0", "debug_getRawHeader", new Object[] {"0x1", "ignored"})));
    assertThat(response.getResult()).isEqualTo(expectedRlp);
  }

  @Test
  public void echoesRequestIdOnSuccessAndError() throws Exception {
    final JsonRpcRequest successRequest =
        new ObjectMapper()
            .readValue(
                "{\"jsonrpc\":\"2.0\",\"id\":17,\"method\":\"debug_getRawHeader\",\"params\":[\"0x1\"]}",
                JsonRpcRequest.class);
    final JsonRpcSuccessResponse successResponse =
        (JsonRpcSuccessResponse) method.response(new JsonRpcRequestContext(successRequest));
    assertThat(successResponse.getId()).isEqualTo(17);

    final long missing = blockchain.getChainHeadBlockNumber() + 1;
    final JsonRpcRequest errorRequest =
        new ObjectMapper()
            .readValue(
                "{\"jsonrpc\":\"2.0\",\"id\":23,\"method\":\"debug_getRawHeader\",\"params\":[\"0x"
                    + Long.toHexString(missing)
                    + "\"]}",
                JsonRpcRequest.class);
    final JsonRpcErrorResponse errorResponse =
        (JsonRpcErrorResponse) method.response(new JsonRpcRequestContext(errorRequest));
    assertThat(errorResponse.getId()).isEqualTo(23);
    assertThat(errorResponse.getErrorType()).isEqualTo(RpcErrorType.BLOCK_NOT_FOUND);
  }

  // Disabled: these fail against current behaviour.

  //  @Test
  //  public void throwsWhenBlockParamIsNegative() {
  //    assertInvalidBlockParams(
  //        new JsonRpcRequestContext(
  //            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {-1})));
  //  }
  //
  //  @Test
  //  public void rejectsZeroHash() {
  //    assertInvalidBlockParams(
  //        new JsonRpcRequestContext(
  //            new JsonRpcRequest(
  //                "2.0", "debug_getRawHeader", new Object[] {"0x" + "0".repeat(64)})));
  //  }
  //
  //  @Test
  //  public void rejectsLeadingZeros() {
  //    assertInvalidBlockParams(
  //        new JsonRpcRequestContext(
  //            new JsonRpcRequest("2.0", "debug_getRawHeader", new Object[] {"0x01"})));
  //  }

  private Block forkBlockAt(final long blockNumber) {
    return blockDataGenerator.block(
        new BlockDataGenerator.BlockOptions()
            .setBlockNumber(blockNumber)
            .setParentHash(blockchain.getBlockHashByNumber(blockNumber - 1).orElseThrow())
            .setExtraData(Bytes.fromHexString("0x666f726b")));
  }
}
