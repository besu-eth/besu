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
package org.hyperledger.besu.ethereum.trie.patricia;

import static java.lang.String.format;

import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPException;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.Node;
import org.hyperledger.besu.ethereum.trie.NodeFactory;
import org.hyperledger.besu.ethereum.trie.NodeLoader;
import org.hyperledger.besu.ethereum.trie.NullNode;
import org.hyperledger.besu.ethereum.trie.StoredNode;
import org.hyperledger.besu.ethereum.trie.TrieBytes;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

public class StoredNodeFactory<V> implements NodeFactory<V> {
  @SuppressWarnings("rawtypes")
  private static final NullNode NULL_NODE = NullNode.instance();

  private static final int RADIX = 16;

  // RLP prefixes of an empty item and of a 32-byte item, a reference to a node by its hash
  private static final int EMPTY_ITEM = 0x80;
  private static final int HASH_ITEM = 0x80 + Bytes32.SIZE;
  private static final int HASH_ITEM_SIZE = 1 + Bytes32.SIZE;

  private final NodeLoader nodeLoader;
  private final Function<V, Bytes> valueSerializer;
  private final Function<Bytes, V> valueDeserializer;
  // a subclass may observe the nodes through the decode hooks, which the direct decoding skips
  private final boolean decodesHashedBranchesDirectly;

  public StoredNodeFactory(
      final NodeLoader nodeLoader,
      final Function<V, Bytes> valueSerializer,
      final Function<Bytes, V> valueDeserializer) {
    this.nodeLoader = nodeLoader;
    this.valueSerializer = valueSerializer;
    this.valueDeserializer = valueDeserializer;
    this.decodesHashedBranchesDirectly = getClass() == StoredNodeFactory.class;
  }

  @Override
  public Node<V> createExtension(final Bytes path, final Node<V> child) {
    return handleNewNode(new ExtensionNode<>(path, child, this));
  }

  @SuppressWarnings("unchecked")
  @Override
  public Node<V> createBranch(
      final byte leftIndex, final Node<V> left, final byte rightIndex, final Node<V> right) {
    assert (leftIndex <= RADIX);
    assert (rightIndex <= RADIX);
    assert (leftIndex != rightIndex);

    final ArrayList<Node<V>> children =
        new ArrayList<>(Collections.nCopies(RADIX, (Node<V>) NULL_NODE));

    if (leftIndex == RADIX) {
      children.set(rightIndex, right);
      return createBranch(children, left.getValue());
    } else if (rightIndex == RADIX) {
      children.set(leftIndex, left);
      return createBranch(children, right.getValue());
    } else {
      children.set(leftIndex, left);
      children.set(rightIndex, right);
      return createBranch(children, Optional.empty());
    }
  }

  @Override
  public Node<V> createBranch(final List<Node<V>> children, final Optional<V> value) {
    return handleNewNode(new BranchNode<>(children, value, this, valueSerializer));
  }

  @Override
  public Node<V> createLeaf(final Bytes path, final V value) {
    return handleNewNode(new LeafNode<>(path, value, this, valueSerializer));
  }

  private Node<V> handleNewNode(final Node<V> node) {
    node.markDirty();
    return node;
  }

  @Override
  public Optional<Node<V>> retrieve(final Bytes location, final Bytes32 hash)
      throws MerkleTrieException {
    return nodeLoader
        .getNode(location, hash)
        .map(
            rlp -> {
              final Node<V> node =
                  decode(location, rlp, () -> format("Invalid RLP value for hash %s", hash));
              // recalculating the node.hash() is expensive, so we only do this as an assertion
              assert (hash.equals(node.getHash()))
                  : "Node hash " + node.getHash() + " not equal to expected " + hash;
              return node;
            });
  }

  public Node<V> decode(final Bytes location, final Bytes rlp) {
    return decode(location, rlp, () -> String.format("Failed to decode value %s", rlp.toString()));
  }

  private Node<V> decode(final Bytes location, final Bytes rlp, final Supplier<String> errMessage)
      throws MerkleTrieException {
    if (decodesHashedBranchesDirectly) {
      final BranchNode<V> branch = decodeHashedBranch(location, rlp);
      if (branch != null) {
        return branch;
      }
    }
    try {
      return decode(location, RLP.input(rlp), errMessage);
    } catch (final RLPException ex) {
      throw new MerkleTrieException(errMessage.get(), ex);
    }
  }

  /**
   * Decodes a branch without a value whose children are all empty or referenced by hash, the shape
   * of nearly every branch in the state and storage tries, in two passes over its 17 items: one to
   * check the shape, one to build the children. The RLP decoder would compute the metadata of every
   * item three times (to count, check and read them), in a new {@link RLPInput}.
   *
   * <p>The branch is the one {@link #decodeBranch} returns for the same RLP. Any other RLP,
   * including an invalid one, is left to the RLP decoder, so that it fails the same way.
   *
   * @param location the location of the branch
   * @param rlp the RLP of a node
   * @return the branch, or null if {@code rlp} is not such a branch
   */
  @SuppressWarnings("unchecked")
  private BranchNode<V> decodeHashedBranch(final Bytes location, final Bytes rlp) {
    final int size = rlp.size();
    if (size < 2) {
      return null;
    }
    // the list header: its payload, at most 16 references and an empty value, takes a 1 or 2-byte
    // size when longer than 55 bytes, which must have no leading zero and be over 55
    final int listPrefix = rlp.get(0) & 0xFF;
    final int payloadOffset;
    final int payloadSize;
    if (listPrefix >= 0xc0 && listPrefix <= 0xf7) {
      payloadOffset = 1;
      payloadSize = listPrefix - 0xc0;
    } else if (listPrefix == 0xf8) {
      payloadOffset = 2;
      payloadSize = rlp.get(1) & 0xFF;
      if (payloadSize <= 55) {
        return null;
      }
    } else if (listPrefix == 0xf9 && size > 2 && rlp.get(1) != 0) {
      payloadOffset = 3;
      payloadSize = ((rlp.get(1) & 0xFF) << 8) | (rlp.get(2) & 0xFF);
    } else {
      return null;
    }
    if (payloadOffset + payloadSize != size) {
      return null;
    }

    int hashedChildren = 0;
    int offset = payloadOffset;
    for (int i = 0; i < RADIX; ++i) {
      if (offset >= size) {
        return null;
      }
      final int itemPrefix = rlp.get(offset) & 0xFF;
      if (itemPrefix == EMPTY_ITEM) {
        offset += 1;
      } else if (itemPrefix == HASH_ITEM) {
        hashedChildren |= 1 << i;
        offset += HASH_ITEM_SIZE;
      } else {
        return null;
      }
    }
    // an empty value, last in the list: every reference above then fits in the list
    if (offset != size - 1 || (rlp.get(offset) & 0xFF) != EMPTY_ITEM) {
      return null;
    }

    final ArrayList<Node<V>> children = new ArrayList<>(RADIX);
    offset = payloadOffset;
    for (int i = 0; i < RADIX; ++i) {
      if ((hashedChildren & (1 << i)) == 0) {
        children.add(NULL_NODE);
        offset += 1;
      } else {
        // a slice, as RLPInput.readBytes32 reads it
        final Bytes32 childHash = Bytes32.wrap(rlp.slice(offset + 1, Bytes32.SIZE));
        children.add(StoredNode.branchChild(this, location, i, childHash));
        offset += HASH_ITEM_SIZE;
      }
    }
    return new BranchNode<>(location, children, Optional.empty(), this, valueSerializer);
  }

  private Node<V> decode(
      final Bytes location, final RLPInput nodeRLPs, final Supplier<String> errMessage) {
    final int nodesCount = nodeRLPs.enterList();
    switch (nodesCount) {
      case 1:
        final NullNode<V> nullNode = decodeNull(nodeRLPs, errMessage);
        nodeRLPs.leaveList();
        return nullNode;

      case 2:
        final Bytes encodedPath = nodeRLPs.readBytes();
        final Bytes path;
        try {
          path = CompactEncoding.decode(encodedPath);
        } catch (final IllegalArgumentException ex) {
          throw new MerkleTrieException(errMessage.get() + ": invalid path " + encodedPath, ex);
        }

        final int size = path.size();
        if (size > 0 && path.get(size - 1) == CompactEncoding.LEAF_TERMINATOR) {
          final LeafNode<V> leafNode = decodeLeaf(location, path, nodeRLPs, errMessage);
          nodeRLPs.leaveList();
          return leafNode;
        } else {
          final Node<V> extensionNode = decodeExtension(location, path, nodeRLPs, errMessage);
          nodeRLPs.leaveList();
          return extensionNode;
        }

      case (RADIX + 1):
        final BranchNode<V> branchNode = decodeBranch(location, nodeRLPs, errMessage);
        nodeRLPs.leaveList();
        return branchNode;

      default:
        throw new MerkleTrieException(
            errMessage.get() + format(": invalid list size %s", nodesCount));
    }
  }

  protected Node<V> decodeExtension(
      final Bytes location,
      final Bytes path,
      final RLPInput valueRlp,
      final Supplier<String> errMessage) {
    final RLPInput childRlp = valueRlp.readAsRlp();
    if (childRlp.nextIsList()) {
      final Node<V> childNode =
          decode(location == null ? null : TrieBytes.concat(location, path), childRlp, errMessage);
      return new ExtensionNode<>(location, path, childNode, this);
    } else {
      final Bytes32 childHash = childRlp.readBytes32();
      final StoredNode<V> childNode =
          new StoredNode<>(
              this, location == null ? null : TrieBytes.concat(location, path), childHash);
      return new ExtensionNode<>(location, path, childNode, this);
    }
  }

  @SuppressWarnings("unchecked")
  protected BranchNode<V> decodeBranch(
      final Bytes location, final RLPInput nodeRLPs, final Supplier<String> errMessage) {
    final ArrayList<Node<V>> children = new ArrayList<>(RADIX);
    for (int i = 0; i < RADIX; ++i) {
      if (nodeRLPs.nextIsNull()) {
        nodeRLPs.skipNext();
        children.add(NULL_NODE);
      } else if (nodeRLPs.nextIsList()) {
        final Node<V> child =
            decode(
                location == null ? null : TrieBytes.append(location, (byte) i),
                nodeRLPs,
                errMessage);
        children.add(child);
      } else {
        final Bytes32 childHash = nodeRLPs.readBytes32();
        children.add(StoredNode.branchChild(this, location, i, childHash));
      }
    }

    final Optional<V> value;
    if (nodeRLPs.nextIsNull()) {
      nodeRLPs.skipNext();
      value = Optional.empty();
    } else {
      value = Optional.of(decodeValue(nodeRLPs, errMessage));
    }

    return new BranchNode<>(location, children, value, this, valueSerializer);
  }

  protected LeafNode<V> decodeLeaf(
      final Bytes location,
      final Bytes path,
      final RLPInput valueRlp,
      final Supplier<String> errMessage) {
    if (valueRlp.nextIsNull()) {
      throw new MerkleTrieException(errMessage.get() + ": leaf has null value");
    }
    final V value = decodeValue(valueRlp, errMessage);
    return new LeafNode<>(location, path, value, this, valueSerializer);
  }

  @SuppressWarnings("unchecked")
  private NullNode<V> decodeNull(final RLPInput nodeRLPs, final Supplier<String> errMessage) {
    if (!nodeRLPs.nextIsNull()) {
      throw new MerkleTrieException(errMessage.get() + ": list size 1 but not null");
    }
    nodeRLPs.skipNext();
    return NULL_NODE;
  }

  private V decodeValue(final RLPInput valueRlp, final Supplier<String> errMessage) {
    final Bytes bytes;
    try {
      bytes = valueRlp.readBytes();
    } catch (final RLPException ex) {
      throw new MerkleTrieException(
          errMessage.get() + ": failed decoding value rlp " + valueRlp, ex);
    }
    return deserializeValue(errMessage, bytes);
  }

  private V deserializeValue(final Supplier<String> errMessage, final Bytes bytes) {
    final V value;
    try {
      value = valueDeserializer.apply(bytes);
    } catch (final IllegalArgumentException ex) {
      throw new MerkleTrieException(errMessage.get() + ": failed deserializing value " + bytes, ex);
    }
    return value;
  }
}
