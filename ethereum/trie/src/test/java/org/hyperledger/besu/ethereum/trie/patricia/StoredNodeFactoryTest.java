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
package org.hyperledger.besu.ethereum.trie.patricia;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.hyperledger.besu.crypto.Hash.keccak256;

import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.Node;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.NullNode;
import org.hyperledger.besu.ethereum.trie.StoredNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class StoredNodeFactoryTest {

  private static final NodeLoader NO_NODES = (location, hash) -> Optional.empty();

  // decodes a branch of hashes and empty children directly
  private final CountingFactory factory = new CountingFactory();
  // decodes every node with the RLP decoder, as InnerNodeDiscoveryManager does
  private final CountingFactory rlpDecoder =
      new CountingFactory() {
        @Override
        protected boolean decodesHashedBranchesDirectly() {
          return false;
        }
      };

  /** Counts the branches decoded by the RLP decoder, which calls decodeBranch. */
  private static class CountingFactory extends StoredNodeFactory<Bytes> {
    private int rlpDecodedBranches;

    CountingFactory() {
      super(NO_NODES, Function.identity(), Function.identity());
    }

    @Override
    protected BranchNode<Bytes> decodeBranch(
        final Bytes location, final RLPInput nodeRLPs, final Supplier<String> errMessage) {
      rlpDecodedBranches++;
      return super.decodeBranch(location, nodeRLPs, errMessage);
    }
  }

  static Stream<Arguments> hashedBranches() {
    final Random random = new Random(1);
    final List<Arguments> branches = new ArrayList<>();
    for (final Bytes location : new Bytes[] {null, Bytes.EMPTY, Bytes.of(1, 2, 3)}) {
      for (final int children : new int[] {0, 1, 2, 3, 15, 16}) {
        branches.add(Arguments.of(location, branch(random, children, null, false)));
      }
    }
    return branches.stream();
  }

  @ParameterizedTest
  @MethodSource("hashedBranches")
  void decodesHashedBranchLikeTheRlpDecoder(final Bytes location, final Bytes rlp) {
    final Node<Bytes> decoded = factory.decode(location, rlp);
    final Node<Bytes> expected = rlpDecoder.decode(location, rlp);

    assertThat(factory.rlpDecodedBranches).isZero();
    assertThat(rlpDecoder.rlpDecodedBranches).isOne();
    assertThat(decoded).isInstanceOf(BranchNode.class);
    assertSameNode(decoded, expected);
    assertThat(decoded.getEncodedBytes()).isEqualTo(rlp);
    // BranchNode writes a stored child's hash directly: the bytes of its getEncodedBytesRef()
    final List<Bytes> childRefs =
        decoded.getChildren().stream().map(Node::getEncodedBytesRef).toList();
    assertThat(rawList(childRefs, Bytes.of(0x80))).isEqualTo(rlp);
  }

  static Stream<Arguments> otherNodes() {
    final Random random = new Random(2);
    final Bytes32 hash = Bytes32.random(random);
    return Stream.of(
        // a branch holding a value, of several bytes or of one written without a prefix
        Arguments.of(branch(random, 4, Bytes.of(1, 2, 3), false)),
        Arguments.of(branch(random, 4, Bytes.of(1), false)),
        // a branch with a child embedded in it
        Arguments.of(branch(random, 4, null, true)),
        // a leaf
        Arguments.of(list(Bytes.fromHexString("0x3a5b"), Bytes.fromHexString("0x01020304"))),
        Arguments.of(list(Bytes.fromHexString("0x20"), Bytes.random(70, random))),
        // a leaf whose encoded path is 32 bytes long, as a hash is
        Arguments.of(list(Bytes.concatenate(Bytes.of(0x20), Bytes.random(31, random)), hash)),
        // an extension
        Arguments.of(list(Bytes.fromHexString("0x1a"), hash)),
        Arguments.of(list(Bytes.fromHexString("0x00ab"), hash)),
        // an empty node
        Arguments.of(list(Bytes.EMPTY)));
  }

  @ParameterizedTest
  @MethodSource("otherNodes")
  void decodesOtherNodesLikeTheRlpDecoder(final Bytes rlp) {
    final Bytes location = Bytes.of(7);
    final Node<Bytes> decoded = factory.decode(location, rlp);
    final Node<Bytes> expected = rlpDecoder.decode(location, rlp);

    assertSameNode(decoded, expected);
  }

  static Stream<Arguments> invalidNodes() {
    final Random random = new Random(3);
    final Bytes valid = branch(random, 16, null, false);
    final Bytes shortValid = branch(random, 1, null, false);
    final Bytes fourHashes = branch(random, 4, null, false);
    final Bytes reference = Bytes.concatenate(Bytes.of(0xa0), Bytes32.random(random));
    final Bytes empty = Bytes.of(0x80);
    final List<Bytes> sixteen = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      sixteen.add(i % 2 == 0 ? reference : empty);
    }
    final List<Bytes> eighteen = new ArrayList<>(sixteen);
    eighteen.add(empty);
    eighteen.add(empty);
    return Stream.of(
        Arguments.of(Bytes.EMPTY),
        Arguments.of(Bytes.of(0xf9)),
        Arguments.of(Bytes.of(0xf9, 0x02)),
        // a byte too many or too few
        Arguments.of(Bytes.concatenate(valid, Bytes.of(0x80))),
        Arguments.of(valid.slice(0, valid.size() - 1)),
        Arguments.of(shortValid.slice(0, shortValid.size() - 1)),
        // a list size one too large or too small, in each form of the list header
        Arguments.of(withListSize(shortValid, 1)),
        Arguments.of(withListSize(shortValid, -1)),
        Arguments.of(withListSize(fourHashes, 1)),
        Arguments.of(withListSize(fourHashes, -1)),
        Arguments.of(withListSize(valid, 1)),
        Arguments.of(withListSize(valid, -1)),
        // a list size with a leading zero, in two or three bytes, or written long while under 56
        Arguments.of(Bytes.concatenate(Bytes.of(0xf9, 0x00), fourHashes.slice(1))),
        Arguments.of(Bytes.concatenate(Bytes.of(0xfa, 0x00), valid.slice(1))),
        Arguments.of(Bytes.concatenate(Bytes.of(0xf8, shortValid.size() - 1), shortValid.slice(1))),
        // 16 or 18 items
        Arguments.of(rawList(sixteen)),
        Arguments.of(rawList(eighteen)),
        // a reference written as a long string
        Arguments.of(
            rawList(
                replace(
                    replace(
                        sixteen, 0, Bytes.concatenate(Bytes.of(0xb8, 0x20), reference.slice(1))),
                    15,
                    empty),
                empty)),
        // a reference one byte short
        Arguments.of(rawList(replace(sixteen, 0, reference.slice(0, 32)), empty)),
        // a single byte written with a prefix
        Arguments.of(rawList(replace(sixteen, 0, Bytes.of(0x81, 0x01)), empty)));
  }

  @ParameterizedTest
  @MethodSource("invalidNodes")
  void failsOnInvalidRlpLikeTheRlpDecoder(final Bytes rlp) {
    final Throwable expected = catchThrowable(() -> rlpDecoder.decode(Bytes.EMPTY, rlp));
    assertThat(expected).isInstanceOf(MerkleTrieException.class);
    assertThatThrownBy(() -> factory.decode(Bytes.EMPTY, rlp))
        .isInstanceOf(MerkleTrieException.class)
        .hasMessage(expected.getMessage());
  }

  @Test
  void buildsTheLocationOfAChildWhenLoadingIt() {
    final Random random = new Random(4);
    final Bytes leaf = list(Bytes.fromHexString("0x3a5b"), Bytes.random(40, random));
    final List<Bytes> children = new ArrayList<>(Collections.nCopies(16, (Bytes) null));
    for (int i = 0; i < 16; i++) {
      children.set(i, Bytes.concatenate(Bytes.of(0xa0), keccak256(leaf)));
    }
    final Bytes rlp = rawList(children, Bytes.of(0x80));
    final List<Bytes> loadedLocations = new ArrayList<>();
    final StoredNodeFactory<Bytes> loadingFactory =
        new StoredNodeFactory<>(
            (location, hash) -> {
              loadedLocations.add(location);
              return Optional.of(leaf);
            },
            Function.identity(),
            Function.identity());

    final BranchNode<Bytes> branch = (BranchNode<Bytes>) loadingFactory.decode(Bytes.of(1, 2), rlp);
    final Node<Bytes> child = branch.child((byte) 5);
    assertThat(child).isInstanceOf(StoredNode.class);
    assertThat(child.getLocation()).contains(Bytes.of(1, 2, 5));
    assertThat(child.getValue()).isPresent();
    assertThat(loadedLocations).containsExactly(Bytes.of(1, 2, 5));

    final BranchNode<Bytes> withoutLocation = (BranchNode<Bytes>) loadingFactory.decode(null, rlp);
    assertThat(withoutLocation.child((byte) 15).getLocation()).isEmpty();
    withoutLocation.child((byte) 15).getValue();
    assertThat(loadedLocations).containsExactly(Bytes.of(1, 2, 5), null);
  }

  private static void assertSameNode(final Node<Bytes> actual, final Node<Bytes> expected) {
    assertThat(actual).hasSameClassAs(expected);
    assertThat(actual.getLocation()).isEqualTo(expected.getLocation());
    assertThat(actual.getHash()).isEqualTo(expected.getHash());
    // a stored node is not loaded here: its loader has no nodes
    if (actual instanceof StoredNode) {
      assertThat(actual.getEncodedBytesRef()).isEqualTo(expected.getEncodedBytesRef());
      return;
    }
    assertThat(actual.getEncodedBytes()).isEqualTo(expected.getEncodedBytes());
    if (actual instanceof NullNode) {
      return;
    }
    assertThat(actual.getPath()).isEqualTo(expected.getPath());
    assertThat(actual.getValue()).isEqualTo(expected.getValue());
    final List<Node<Bytes>> actualChildren = actual.getChildren();
    final List<Node<Bytes>> expectedChildren = expected.getChildren();
    assertThat(actualChildren).hasSameSizeAs(expectedChildren);
    for (int i = 0; i < actualChildren.size(); i++) {
      assertSameNode(actualChildren.get(i), expectedChildren.get(i));
    }
  }

  /**
   * A branch with the given number of children referenced by hash, at random indices, and an
   * embedded child if asked.
   */
  private static Bytes branch(
      final Random random, final int hashedChildren, final Bytes value, final boolean embedded) {
    final List<Integer> indices = new ArrayList<>();
    for (int i = 0; i < 16; i++) {
      indices.add(i);
    }
    Collections.shuffle(indices, random);
    final List<Integer> hashed = indices.subList(0, hashedChildren);
    final int embeddedIndex = embedded ? indices.get(hashedChildren) : -1;
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    for (int i = 0; i < 16; i++) {
      if (hashed.contains(i)) {
        out.writeBytes(Bytes32.random(random));
      } else if (i == embeddedIndex) {
        out.writeRaw(list(Bytes.fromHexString("0x3a"), Bytes.of(1)));
      } else {
        out.writeNull();
      }
    }
    if (value == null) {
      out.writeNull();
    } else {
      out.writeBytes(value);
    }
    out.endList();
    return out.encoded();
  }

  // the same list, with the size in its header changed by delta and written in as many bytes
  private static Bytes withListSize(final Bytes list, final int delta) {
    final int prefix = list.get(0) & 0xFF;
    if (prefix <= 0xf7) {
      return Bytes.concatenate(Bytes.of(prefix + delta), list.slice(1));
    }
    final int sizeBytes = prefix - 0xf7;
    final int size = list.slice(1, sizeBytes).toInt();
    final Bytes newSize = Bytes.ofUnsignedInt(size + delta).slice(4 - sizeBytes);
    return Bytes.concatenate(list.slice(0, 1), newSize, list.slice(1 + sizeBytes));
  }

  private static Bytes list(final Bytes... items) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    for (final Bytes item : items) {
      out.writeBytes(item);
    }
    out.endList();
    return out.encoded();
  }

  /** A list of the given items, already encoded. */
  private static Bytes rawList(final List<Bytes> items, final Bytes... more) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    for (final Bytes item : items) {
      out.writeRaw(item);
    }
    for (final Bytes item : more) {
      out.writeRaw(item);
    }
    out.endList();
    return out.encoded();
  }

  private static List<Bytes> replace(final List<Bytes> items, final int index, final Bytes item) {
    final List<Bytes> replaced = new ArrayList<>(items);
    replaced.set(index, item);
    return replaced;
  }
}
