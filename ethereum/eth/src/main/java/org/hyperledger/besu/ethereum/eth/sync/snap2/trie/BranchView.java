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
package org.hyperledger.besu.ethereum.eth.sync.snap2.trie;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPOutput;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.rlp.RLPInput;
import org.hyperledger.besu.ethereum.trie.CompactEncoding;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Sees a node of a trie with 32-byte keys as a branch: an extension or a leaf is the branch whose
 * one child holds the rest of it, encoded as the trie would encode the node at that location. Nodes
 * being canonical, the children of two tries at a location are equal exactly when their subtries
 * are, whatever the shape of the nodes above.
 */
public final class BranchView {

  /** Nibbles of a full key, the depth of a leaf with an empty path. */
  public static final int KEY_NIBBLES = 64;

  private BranchView() {}

  /**
   * A child: how its parent refers to it, and its encoding when known without a lookup, as an
   * inline node or the rest of an extension or a leaf.
   *
   * @param ref the hash reference, RLP encoded, or the inline node
   * @param node the node, null when only its hash is known
   */
  public record Child(Bytes ref, Bytes node) {

    /** Returns the hash of a child referred to by hash, null for an inline one. */
    public Bytes32 hash() {
      return isHashRef(ref) ? Bytes32.wrap(ref.slice(1)) : null;
    }
  }

  /** Returns the child of a node referred to by the given hash, as a root is. */
  public static Child byHash(final Bytes32 hash) {
    return new Child(RLP.encodeOne(hash), null);
  }

  /**
   * Returns the 16 children of a node above the depth of the keys, null for the empty ones.
   *
   * @throws IllegalArgumentException if the node is not a branch, an extension or a leaf with a
   *     non-empty path
   */
  public static Child[] children(final Bytes node) {
    final Child[] children = new Child[16];
    final RLPInput in = RLP.input(node);
    final int items = in.enterList();
    if (items == 17) {
      for (int i = 0; i < 16; i++) {
        children[i] = readChild(in);
      }
      if (!in.readBytes().isEmpty()) {
        throw new IllegalArgumentException("branch value in a 32-byte key trie");
      }
      return children;
    }
    if (items != 2) {
      throw new IllegalArgumentException("invalid node");
    }
    final Bytes path = CompactEncoding.decode(in.readBytes());
    final boolean leaf = isLeafPath(path);
    final Bytes rest = leaf ? path.slice(0, path.size() - 1) : path;
    if (rest.isEmpty()) {
      throw new IllegalArgumentException(
          leaf ? "leaf at the depth of the keys" : "empty extension");
    }
    final int nibble = rest.get(0);
    if (leaf) {
      children[nibble] = child(leaf(rest.slice(1), in.readBytes()));
    } else {
      final Child next = readChild(in);
      if (next == null) {
        throw new IllegalArgumentException("extension without child");
      }
      children[nibble] = rest.size() == 1 ? next : child(extension(rest.slice(1), next.ref()));
    }
    return children;
  }

  /**
   * Returns the value of a leaf at the depth of the keys.
   *
   * @throws IllegalArgumentException if the node is not a leaf with an empty path
   */
  public static Bytes leafValue(final Bytes node) {
    final RLPInput in = RLP.input(node);
    if (in.enterList() != 2) {
      throw new IllegalArgumentException("not a leaf");
    }
    final Bytes path = CompactEncoding.decode(in.readBytes());
    if (path.size() != 1 || !isLeafPath(path)) {
      throw new IllegalArgumentException("not a leaf at the depth of the keys");
    }
    return in.readBytes();
  }

  /** Returns the hash of a node. */
  public static Bytes32 hash(final Bytes node) {
    return Bytes32.wrap(Hash.hash(node).getBytes());
  }

  /** Returns the key at a location of {@value #KEY_NIBBLES} nibbles. */
  public static Bytes32 key(final Bytes location) {
    if (location.size() != KEY_NIBBLES) {
      throw new IllegalArgumentException("not the location of a key");
    }
    return padded(location, (byte) 0);
  }

  /** Returns the first key under a location. */
  public static Bytes32 firstKey(final Bytes location) {
    return padded(location, (byte) 0);
  }

  /** Returns the last key under a location. */
  public static Bytes32 lastKey(final Bytes location) {
    return padded(location, (byte) 0x0f);
  }

  private static Bytes32 padded(final Bytes location, final byte nibble) {
    final byte[] key = new byte[32];
    for (int i = 0; i < KEY_NIBBLES; i++) {
      final int value = i < location.size() ? location.get(i) : nibble;
      key[i >>> 1] |= (byte) ((i & 1) == 0 ? value << 4 : value);
    }
    return Bytes32.wrap(key);
  }

  // a node smaller than a hash is inlined in its parent
  private static Child child(final Bytes node) {
    return new Child(node.size() < 32 ? node : RLP.encodeOne(hash(node)), node);
  }

  private static Child readChild(final RLPInput in) {
    if (in.nextIsList()) {
      final Bytes inline = in.readAsRlp().raw();
      return new Child(inline, inline);
    }
    final Bytes value = in.readBytes();
    if (value.isEmpty()) {
      return null;
    }
    if (value.size() != 32) {
      throw new IllegalArgumentException("invalid child reference");
    }
    return new Child(RLP.encodeOne(value), null);
  }

  private static Bytes leaf(final Bytes path, final Bytes value) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(
        CompactEncoding.encode(Bytes.concatenate(path, Bytes.of(CompactEncoding.LEAF_TERMINATOR))));
    out.writeBytes(value);
    out.endList();
    return out.encoded();
  }

  private static Bytes extension(final Bytes path, final Bytes childRef) {
    final BytesValueRLPOutput out = new BytesValueRLPOutput();
    out.startList();
    out.writeBytes(CompactEncoding.encode(path));
    out.writeRaw(childRef);
    out.endList();
    return out.encoded();
  }

  private static boolean isLeafPath(final Bytes path) {
    return !path.isEmpty() && path.get(path.size() - 1) == CompactEncoding.LEAF_TERMINATOR;
  }

  private static boolean isHashRef(final Bytes ref) {
    return ref.size() == 33 && ref.get(0) == (byte) 0xa0;
  }
}
