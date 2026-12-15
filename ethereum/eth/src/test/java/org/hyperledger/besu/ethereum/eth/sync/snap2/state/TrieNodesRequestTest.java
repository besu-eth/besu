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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderTestFixture;
import org.hyperledger.besu.ethereum.eth.manager.EthPeer;
import org.hyperledger.besu.ethereum.eth.messages.snap.GetTrieNodesMessage;
import org.hyperledger.besu.ethereum.eth.messages.snap.TrieNodesMessage;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SyncRequest;
import org.hyperledger.besu.ethereum.eth.sync.snap2.net.SyncRequest.Protocol;
import org.hyperledger.besu.ethereum.eth.sync.snap2.state.TrieNodesRequest.NodeRef;
import org.hyperledger.besu.ethereum.p2p.rlpx.wire.MessageData;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class TrieNodesRequestTest {

  private static final Bytes32 ROOT = Bytes32.fromHexStringLenient("0x1234");
  private static final Bytes32 ACCOUNT = Bytes32.fromHexStringLenient("0xaa");
  private static final Bytes FIRST = Bytes.of(0xc1, 1);
  private static final Bytes SECOND = Bytes.of(0xc1, 2);
  private static final Bytes THIRD = Bytes.of(0xc1, 3);
  private static final Bytes FOURTH = Bytes.of(0xc1, 4);

  private final EthPeer peer = mock(EthPeer.class);
  private final BlockHeader target =
      new BlockHeaderTestFixture().number(7).stateRoot(Hash.wrap(ROOT)).buildHeader();
  // an account node, two nodes of one storage, then another account node
  private final TrieNodesRequest request =
      new TrieNodesRequest(
          target,
          List.of(
              new NodeRef(null, Bytes.of(1), hash(FIRST)),
              new NodeRef(ACCOUNT, Bytes.EMPTY, hash(SECOND)),
              new NodeRef(ACCOUNT, Bytes.of(2, 3), hash(THIRD)),
              new NodeRef(null, Bytes.of(4, 5, 6), hash(FOURTH))),
          4096);

  @Test
  void goesToSnap1PeersAtTheTargetRoot() {
    assertThat(request.protocol()).isEqualTo(Protocol.SNAP1);
    assertThat(request.priority()).isEqualTo(SyncRequest.Priority.PIVOT);
    assertThat(request.minimumPeerHeight()).isEqualTo(7);
  }

  @Test
  void groupsTheStorageNodesOfAnAccountInOnePathSet() {
    final GetTrieNodesMessage.TrieNodesPaths paths =
        GetTrieNodesMessage.readFrom(request.message(peer)).paths(false);

    assertThat(paths.worldStateRootHash().getBytes()).isEqualTo(ROOT);
    assertThat(paths.responseBytes()).isEqualTo(BigInteger.valueOf(4096));
    final List<List<Bytes>> sets = new ArrayList<>();
    paths
        .paths()
        .forEach(
            set -> {
              final List<Bytes> out = new ArrayList<>();
              set.forEach(out::add);
              sets.add(out);
            });
    assertThat(sets)
        .containsExactly(
            List.of(CompactEncoding.encode(Bytes.of(1))),
            List.of(
                ACCOUNT,
                CompactEncoding.encode(Bytes.EMPTY),
                CompactEncoding.encode(Bytes.of(2, 3))),
            List.of(CompactEncoding.encode(Bytes.of(4, 5, 6))));
  }

  @Test
  void alignsTheNodesServedWithTheRequestLeavingGaps() {
    assertThat(request.decode(response(FIRST, Bytes.EMPTY, THIRD), peer))
        .isEqualTo(Arrays.asList(FIRST, null, THIRD, null));
  }

  @Test
  void rejectsANodeNotRequestedOrOutOfOrder() {
    assertThatThrownBy(() -> request.decode(response(THIRD, FIRST), peer))
        .isInstanceOf(SyncRequest.InvalidResponseException.class);
    assertThatThrownBy(() -> request.decode(response(FIRST, Bytes.of(0xc1, 9)), peer))
        .isInstanceOf(SyncRequest.InvalidResponseException.class);
  }

  @Test
  void treatsAnAnswerWithoutNodesAsEmpty() {
    assertThatThrownBy(() -> request.decode(response(), peer))
        .isInstanceOf(SyncRequest.EmptyResponseException.class);
    assertThatThrownBy(() -> request.decode(response(Bytes.EMPTY), peer))
        .isInstanceOf(SyncRequest.EmptyResponseException.class);
  }

  private static MessageData response(final Bytes... nodes) {
    return TrieNodesMessage.create(List.of(nodes)).wrapMessageData(BigInteger.ONE);
  }

  private static Bytes32 hash(final Bytes node) {
    return Bytes32.wrap(Hash.hash(node).getBytes());
  }
}
