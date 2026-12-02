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
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.response.JsonRpcSuccessResponse;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.DebugStorageRangeAtResult;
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
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;


public class DebugStorageRangeAtReplayTest {

  private static final KeyPair KEYS = SignatureAlgorithmFactory.getInstance().generateKeyPair();
  private static final Address SENDER = Util.publicKeyToAddress(KEYS.getPublicKey());
  private static final Address CONTRACT = Address.fromHexString("0xc0de");
  private static final Address OTHER = Address.fromHexString("0xbbbb");
  // PUSH1 1, PUSH1 0, SSTORE, STOP
  private static final Bytes STORE_ONE_IN_SLOT_ZERO = Bytes.fromHexString("0x600160005500");

  @Test
  public void storageReflectsTransactionsUpToAndIncludingTxIndex() {
    final List<Transaction> txs = List.of(tx(0, CONTRACT, 100_000), tx(1, OTHER, 21_000));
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
    final DebugStorageRangeAt method = new DebugStorageRangeAt(queries, replay);

    final String one = UInt256.ONE.toHexString();
    assertThat(storageValues(method, hash, 0)).as("after tx0, which stores 1").containsExactly(one);
    assertThat(storageValues(method, hash, 1))
        .as("after tx1, tx0 still applied")
        .containsExactly(one);
  }

  private static Transaction tx(final long nonce, final Address to, final long gasLimit) {
    return new TransactionTestFixture()
        .nonce(nonce)
        .sender(SENDER)
        .to(Optional.of(to))
        .value(Wei.ZERO)
        .gasLimit(gasLimit)
        .chainId(Optional.empty())
        .createTransaction(KEYS);
  }

  private static MutableWorldState parentState() {
    final MutableWorldState state = createInMemoryWorldState();
    final WorldUpdater updater = state.updater();
    updater.createAccount(SENDER, 0, Wei.fromEth(1));
    updater.getOrCreate(CONTRACT).setCode(STORE_ONE_IN_SLOT_ZERO);
    updater.commit();
    return state;
  }

  private static List<String> storageValues(
      final DebugStorageRangeAt method, final Hash blockHash, final int txIndex) {
    final JsonRpcSuccessResponse response =
        (JsonRpcSuccessResponse)
            method.response(
                new JsonRpcRequestContext(
                    new JsonRpcRequest(
                        "2.0",
                        "debug_storageRangeAt",
                        new Object[] {
                          blockHash.toString(), txIndex, CONTRACT.toString(), "0x0", 10
                        })));
    return ((DebugStorageRangeAtResult) response.getResult())
        .getStorage().values().stream()
            .map(DebugStorageRangeAtResult.StorageEntry::getValue)
            .toList();
  }
}
