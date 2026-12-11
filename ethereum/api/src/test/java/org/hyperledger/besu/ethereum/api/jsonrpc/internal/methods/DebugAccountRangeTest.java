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
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createBonsaiInMemoryWorldStateArchive;
import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createInMemoryWorldState;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.crypto.SignatureAlgorithmFactory;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequest;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.JsonRpcRequestContext;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.processor.BlockReplay;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcErrorResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.RpcErrorType;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.DebugAccountRangeAtResult;
import org.hyperledger.besu.ethereum.api.query.BlockWithMetadata;
import org.hyperledger.besu.ethereum.api.query.BlockchainQueries;
import org.hyperledger.besu.ethereum.api.query.TransactionWithMetadata;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.core.ProtocolScheduleFixture;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.core.TransactionTestFixture;
import org.hyperledger.besu.ethereum.core.Util;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

public class DebugAccountRangeTest {

  private final Blockchain blockchain = mock(Blockchain.class);
  private final BlockchainQueries blockchainQueries = mock(BlockchainQueries.class);
  private final DebugAccountRange debugAccountRange =
      new DebugAccountRange(blockchainQueries, mock(BlockReplay.class));
  private final BonsaiWorldStateProvider bonsaiArchive =
      createBonsaiInMemoryWorldStateArchive(blockchain);
  private final Hash blockHash =
      Hash.fromHexString("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

  @Test
  public void nameShouldBeDebugAccountRange() {
    assertThat(debugAccountRange.getName()).isEqualTo("debug_accountRange");
  }

  @Test
  public void shouldReturnMethodNotEnabledOnBonsaiArchive() {
    when(blockchainQueries.getWorldStateArchive()).thenReturn(bonsaiArchive);

    final JsonRpcResponse response =
        debugAccountRange.response(
            new JsonRpcRequestContext(
                new JsonRpcRequest(
                    "2.0",
                    "debug_accountRange",
                    new Object[] {blockHash.toString(), "0x0", Bytes32.ZERO.toString(), 10})));

    assertThat(response).isInstanceOf(JsonRpcErrorResponse.class);
    assertThat(((JsonRpcErrorResponse) response).getErrorType())
        .isEqualTo(RpcErrorType.METHOD_NOT_ENABLED);
  }

  private static final KeyPair KEYS = SignatureAlgorithmFactory.getInstance().generateKeyPair();
  private static final Address SENDER = Util.publicKeyToAddress(KEYS.getPublicKey());
  private static final Address A = Address.fromHexString("0xaaaa");
  private static final Address B = Address.fromHexString("0xbbbb");

  @Test
  public void listsAccountsCreatedUpToAndIncludingTxIndex() {
    final List<Transaction> txs = List.of(transfer(0, A), transfer(1, B));
    final BlockHeader parent = new BlockHeaderTestFixture().number(0).buildHeader();
    final BlockHeader header =
        new BlockHeaderTestFixture()
            .number(1)
            .parentHash(parent.getHash())
            .gasLimit(10_000_000)
            .buildHeader();
    final Hash hash = header.getHash();

    final Blockchain chain = mock(Blockchain.class);
    when(chain.getBlockHeader(hash)).thenReturn(Optional.of(header));
    when(chain.getBlockBody(hash)).thenReturn(Optional.of(new BlockBody(txs, List.of())));
    final BlockReplay replay =
        new BlockReplay(ProtocolScheduleFixture.MAINNET, mock(ProtocolContext.class), chain);

    final BlockchainQueries queries = mock(BlockchainQueries.class);
    @SuppressWarnings("unchecked")
    final BlockWithMetadata<TransactionWithMetadata, Hash> block = mock(BlockWithMetadata.class);
    when(block.getHeader()).thenReturn(header);
    when(queries.blockByHash(hash)).thenReturn(Optional.of(block));
    for (int i = 0; i < txs.size(); i++) {
      final TransactionWithMetadata tx = mock(TransactionWithMetadata.class);
      when(tx.getTransaction()).thenReturn(txs.get(i));
      when(queries.transactionByBlockHashAndIndex(hash, i)).thenReturn(Optional.of(tx));
    }
    doAnswer(
            inv ->
                inv.<Function<MutableWorldState, Optional<?>>>getArgument(1).apply(parentState()))
        .when(queries)
        .getAndMapWorldState(any(Hash.class), any());
    final DebugAccountRange method = new DebugAccountRange(queries, replay);

    final Set<String> afterTx0 = accountHashes(method, hash, 0);
    final Set<String> afterTx1 = accountHashes(method, hash, 1);
    final Set<String> outOfRange = accountHashes(method, hash, txs.size());

    assertThat(outOfRange).containsExactly(SENDER.addressHash().toString());

    assertThat(afterTx0).contains(SENDER.addressHash().toString(), A.addressHash().toString());
    assertThat(afterTx0).doesNotContain(B.addressHash().toString());
    assertThat(afterTx1)
        .contains(
            SENDER.addressHash().toString(),
            A.addressHash().toString(),
            B.addressHash().toString());
  }

  private static Transaction transfer(final long nonce, final Address to) {
    return new TransactionTestFixture()
        .nonce(nonce)
        .sender(SENDER)
        .to(Optional.of(to))
        .value(Wei.of(1))
        .gasLimit(21_000)
        .chainId(Optional.empty())
        .createTransaction(KEYS);
  }

  private static MutableWorldState parentState() {
    final MutableWorldState state = createInMemoryWorldState();
    final WorldUpdater updater = state.updater();
    updater.createAccount(SENDER, 0, Wei.fromEth(1));
    updater.commit();
    return state;
  }

  private static Set<String> accountHashes(
      final DebugAccountRange method, final Hash blockHash, final int txIndex) {
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest(
                        "2.0",
                        "debug_accountRange",
                        new Object[] {
                          blockHash.toString(), txIndex, Bytes32.ZERO.toString(), 100
                        })));
    final DebugAccountRangeAtResult result = (DebugAccountRangeAtResult) response.getResult();
    return result.getAddressMap() == null
        ? Collections.emptySet()
        : result.getAddressMap().keySet();
  }
}
