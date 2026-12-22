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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndNoUpdateNodeHead;
import static org.hyperledger.besu.ethereum.worldstate.WorldStateQueryParams.withBlockHeaderAndUpdateNodeHead;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.BlockProcessingResult;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.mainnet.BlockExecutionContext;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.BonsaiWorldStateProvider;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Rolls of the head world state that span several batches of trie logs. */
public class BatchedWorldStateRollTest extends AbstractIsolationTests {

  private static final int TRIE_LOGS_PER_BATCH = 3;

  private final Map<Hash, Address> recipientByBlock = new HashMap<>();
  private long nextNonce = 0;
  private int nextRecipient = 1;

  @BeforeEach
  void useSmallBatches() {
    archive.setTrieLogsPerRollBatch(TRIE_LOGS_PER_BATCH);
  }

  @Test
  void rollsBackAndForwardAcrossBatches() {
    final List<Block> chain = extendCanonicalChain(10);

    assertHeadWorldStateAt(moveHeadTo(chain.get(1)), chain.get(1));
    assertHeadWorldStateAt(moveHeadTo(chain.get(9)), chain.get(9));
  }

  @Test
  void rollsAcrossForksInBatches() {
    final List<Block> canonical = extendCanonicalChain(8);
    moveHeadTo(canonical.get(2));
    final List<Block> fork = extendForkOnHead(canonical.get(2), 4);
    assertHeadWorldStateAt(Optional.of(archive.getWorldState()), fork.getLast());

    // 4 roll backs down to the fork point and 5 roll forwards, in 3 batches
    assertHeadWorldStateAt(moveHeadTo(canonical.getLast()), canonical.getLast());
    assertHeadWorldStateAt(moveHeadTo(fork.getLast()), fork.getLast());
  }

  @Test
  void interruptedRollLeavesHeadWorldStateAtTheLastPersistedBatch() {
    final List<Block> chain = extendCanonicalChain(10);
    // rolling back from block 10 to block 1 undoes blocks 10 to 2: [10, 9, 8], [7, 6, 5], [4, 3, 2]
    archive.getWorldStateKeyValueStorage().pruneTrieLog(chain.get(2).getHash());

    assertThatThrownBy(() -> moveHeadTo(chain.getFirst())).isInstanceOf(MerkleTrieException.class);

    final Block lastPersisted = chain.get(3);
    assertThat(archive.getWorldStateKeyValueStorage().getWorldStateBlockHash())
        .contains(lastPersisted.getHash());
    assertHeadWorldStateAt(Optional.of(archive.getWorldState()), lastPersisted);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rollingToABlockWithoutATrieLogSavesNone(final boolean head) {
    final Block target = extendCanonicalChain(3).getFirst();
    archive.getWorldStateKeyValueStorage().pruneTrieLog(target.getHash());
    // so a read rolls too
    archive.getWorldStateCacheManager().reset();

    final Optional<MutableWorldState> rolled =
        head
            ? moveHeadTo(target)
            : archive.getWorldState(withBlockHeaderAndNoUpdateNodeHead(target.getHeader()));

    assertThat(rolled.orElseThrow().rootHash()).isEqualTo(target.getHeader().getStateRoot());
    assertNoTrieLog(target);
  }

  @Test
  void aBatchEndingAtABlockWithoutATrieLogSavesNone() {
    final List<Block> chain = extendCanonicalChain(10);
    // the first batch undoes blocks 10 to 8
    final Block batchEnd = chain.get(6);
    archive.getWorldStateKeyValueStorage().pruneTrieLog(batchEnd.getHash());

    assertThatThrownBy(() -> moveHeadTo(chain.getFirst())).isInstanceOf(MerkleTrieException.class);

    assertNoTrieLog(batchEnd);
    assertHeadWorldStateAt(Optional.of(archive.getWorldState()), batchEnd);
  }

  @Test
  void rollsBetweenAnyTwoBlocksAcrossForks() {
    final List<Block> canonical = extendCanonicalChain(8);
    moveHeadTo(canonical.get(2));
    final List<Block> fork = extendForkOnHead(canonical.get(2), 5);
    final List<Block> blocks = new ArrayList<>();
    blocks.add(blockchain.getGenesisBlock());
    blocks.addAll(canonical);
    blocks.addAll(fork);

    // up to 10 trie logs, so rolls of one batch, of several, and with a partial last batch
    for (final Block from : blocks) {
      for (final Block to : blocks) {
        moveHeadTo(from);
        assertThat(archive.requiresBatchedHeadRoll(to.getHeader()))
            .as("batched roll from %s to %s", from.toLogString(), to.toLogString())
            .isEqualTo(trieLogsBetween(from, to) > TRIE_LOGS_PER_BATCH);

        assertHeadWorldStateAt(moveHeadTo(to), to);
        assertAccountsAt(to);
      }
    }
  }

  @Test
  void restartedArchiveFinishesAnInterruptedRoll() {
    final List<Block> chain = extendCanonicalChain(10);
    final Hash missingTrieLog = chain.get(2).getHash();
    final byte[] trieLog =
        archive.getWorldStateKeyValueStorage().getTrieLog(missingTrieLog).orElseThrow();
    archive.getWorldStateKeyValueStorage().pruneTrieLog(missingTrieLog);
    assertThatThrownBy(() -> moveHeadTo(chain.getFirst())).isInstanceOf(MerkleTrieException.class);

    final var updater = archive.getWorldStateKeyValueStorage().updater();
    updater.getTrieLogStorageTransaction().put(missingTrieLog.getBytes().toArrayUnsafe(), trieLog);
    updater.commit();
    // a restart opens the head world state at the last persisted batch
    archive = createArchive();
    archive.setTrieLogsPerRollBatch(TRIE_LOGS_PER_BATCH);
    assertHeadWorldStateAt(Optional.of(archive.getWorldState()), chain.get(3));

    assertHeadWorldStateAt(moveHeadTo(chain.getFirst()), chain.getFirst());
    assertAccountsAt(chain.getFirst());
    assertHeadWorldStateAt(moveHeadTo(chain.getLast()), chain.getLast());
    assertAccountsAt(chain.getLast());
  }

  @Test
  void batchedHeadRollCheckDoesNotTakeTheHeadWorldStateLock() {
    final List<Block> chain = extendCanonicalChain(10);
    final BonsaiWorldStateProvider spiedArchive = spy(archive);

    assertThat(spiedArchive.requiresBatchedHeadRoll(chain.get(6).getHeader())).isFalse();
    assertThat(spiedArchive.requiresBatchedHeadRoll(chain.get(5).getHeader())).isTrue();

    verify(spiedArchive, never()).withHeadWorldStateLock(any());
  }

  @Test
  void headRollIsBatchedOnlyBeyondOneBatch() {
    final List<Block> chain = extendCanonicalChain(10);

    assertThat(archive.requiresBatchedHeadRoll(chain.get(9).getHeader())).isFalse();
    assertThat(archive.requiresBatchedHeadRoll(chain.get(6).getHeader())).isFalse();
    assertThat(archive.requiresBatchedHeadRoll(chain.get(5).getHeader())).isTrue();
  }

  private void assertNoTrieLog(final Block block) {
    assertThat(archive.getWorldStateKeyValueStorage().getTrieLog(block.getHash())).isEmpty();
  }

  private Optional<MutableWorldState> moveHeadTo(final Block block) {
    return archive.getWorldState(withBlockHeaderAndUpdateNodeHead(block.getHeader()));
  }

  private void assertHeadWorldStateAt(
      final Optional<MutableWorldState> worldState, final Block block) {
    assertThat(worldState).contains(archive.getWorldState());
    assertThat(archive.getWorldState().rootHash()).isEqualTo(block.getHeader().getStateRoot());
    assertThat(archive.getWorldStateKeyValueStorage().getWorldStateBlockHash())
        .contains(block.getHash());
  }

  /**
   * Checks the accounts read through the head world state: the accounts created by the block and
   * its ancestors exist, those created by other blocks don't, and the sender's nonce counts the
   * transactions up to the block.
   */
  private void assertAccountsAt(final Block block) {
    final Set<Hash> ancestors = new HashSet<>();
    BlockHeader header = block.getHeader();
    ancestors.add(header.getHash());
    while (header.getNumber() > 0) {
      header = blockchain.getBlockHeader(header.getParentHash()).orElseThrow();
      ancestors.add(header.getHash());
    }

    final MutableWorldState worldState = archive.getWorldState();
    recipientByBlock.forEach(
        (blockHash, recipient) ->
            assertThat(worldState.get(recipient) != null)
                .as("account %s at block %s", recipient, block.toLogString())
                .isEqualTo(ancestors.contains(blockHash)));
    assertThat(worldState.get(accounts.getFirst().address()).getNonce())
        .isEqualTo(block.getHeader().getNumber());
  }

  /** The trie logs between two blocks: down to their common ancestor, then up. */
  private long trieLogsBetween(final Block from, final Block to) {
    BlockHeader fromHeader = from.getHeader();
    BlockHeader toHeader = to.getHeader();
    long trieLogs = 0;
    while (!fromHeader.getHash().equals(toHeader.getHash())) {
      if (fromHeader.getNumber() >= toHeader.getNumber()) {
        fromHeader = blockchain.getBlockHeader(fromHeader.getParentHash()).orElseThrow();
      } else {
        toHeader = blockchain.getBlockHeader(toHeader.getParentHash()).orElseThrow();
      }
      trieLogs++;
    }
    return trieLogs;
  }

  /** Appends blocks to the chain head, each sending to a new account. */
  private List<Block> extendCanonicalChain(final int count) {
    final List<Block> blocks = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final Block block = nextBlock(blockchain.getChainHeadHeader());
      assertThat(executeBlock(archive.getWorldState(), block).isSuccessful()).isTrue();
      blocks.add(block);
    }
    return blocks;
  }

  /** Stores blocks off the chain on top of the head world state, which must be at the parent. */
  private List<Block> extendForkOnHead(final Block parent, final int count) {
    nextNonce = parent.getHeader().getNumber();
    final List<Block> blocks = new ArrayList<>();
    BlockHeader parentHeader = parent.getHeader();
    for (int i = 0; i < count; i++) {
      final Block block = nextBlock(parentHeader);
      final BlockProcessingResult result =
          protocolSchedule
              .getByBlockHeader(block.getHeader())
              .getBlockProcessor()
              .processBlock(
                  BlockExecutionContext.builder()
                      .protocolContext(protocolContext)
                      .worldState(archive.getWorldState())
                      .block(block)
                      .blockAccessList(Optional.empty())
                      .build());
      assertThat(result.isSuccessful()).isTrue();
      blockchain.storeBlock(block, result.getReceipts(), Optional.empty());
      blocks.add(block);
      parentHeader = block.getHeader();
    }
    return blocks;
  }

  private Block nextBlock(final BlockHeader parent) {
    // past the precompiles, which a transfer with no gas to spare cannot call
    final Address recipient = Address.fromHexString(String.format("0xbeef%036x", nextRecipient++));
    final Block block =
        forTransactions(List.of(burnTransaction(sender1, nextNonce++, recipient)), parent);
    recipientByBlock.put(block.getHash(), recipient);
    return block;
  }
}
