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
package org.hyperledger.besu.ethereum.core.encoding;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * The EIP-8141 transaction hash vectors: {@code assets/eip-8141/transaction-hash-vectors.json} of
 * ethereum/EIPs at commit f3d69cfabc2c65607c8d8dd6847bf38418073f4b (ethereum/EIPs#12845), CC0,
 * which {@code vectors.py} in the same directory writes. Each is a frame transaction in its
 * EIP-2718 form, with the roots and hashes the specification derives from it.
 */
public final class FrameTransactionHashVectors {

  /** The only vector with a partial: the signing preimage of its signature hash. */
  public static final String MIXED = "mixed";

  private static final String RESOURCE = "eip-8141/transaction-hash-vectors.json";

  private static final List<Vector> VECTORS = load();

  /**
   * A frame transaction and the values the specification derives from it.
   *
   * @param name the scenario of {@code vectors.py}
   * @param rawTransaction {@code 0x06 || serialize(tx)}
   * @param payloadRoot {@code hash_tree_root(tx.payload)}
   * @param sigHash the canonical signature hash
   * @param proofsRoot {@code hash_tree_root(tx.proofs)}
   * @param txRoot {@code hash_tree_root(tx)}
   * @param txHash the transaction hash
   * @param signingPreimage the signing data whose SHA-256 hash is the signature hash, if given
   */
  public record Vector(
      String name,
      Bytes rawTransaction,
      Bytes32 payloadRoot,
      Bytes32 sigHash,
      Bytes32 proofsRoot,
      Bytes32 txRoot,
      Bytes32 txHash,
      Optional<Bytes> signingPreimage) {

    @Override
    public String toString() {
      return name;
    }
  }

  private FrameTransactionHashVectors() {}

  /**
   * Every vector, in file order.
   *
   * @return the vectors
   */
  public static List<Vector> all() {
    return VECTORS;
  }

  /**
   * The vector of a scenario.
   *
   * @param name the scenario of {@code vectors.py}
   * @return its vector
   */
  public static Vector named(final String name) {
    return VECTORS.stream()
        .filter(vector -> vector.name().equals(name))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("No vector " + name));
  }

  private static List<Vector> load() {
    final URL resource =
        Objects.requireNonNull(FrameTransactionHashVectors.class.getResource(RESOURCE), RESOURCE);
    final JsonNode vectors;
    try {
      vectors = new ObjectMapper().readTree(resource);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    final List<Vector> loaded = new ArrayList<>();
    for (final JsonNode vector : vectors) {
      loaded.add(
          new Vector(
              vector.get("name").asText(),
              bytes(vector, "rawTransaction"),
              Bytes32.wrap(bytes(vector, "payloadRoot")),
              Bytes32.wrap(bytes(vector, "sigHash")),
              Bytes32.wrap(bytes(vector, "proofsRoot")),
              Bytes32.wrap(bytes(vector, "txRoot")),
              Bytes32.wrap(bytes(vector, "txHash")),
              Optional.ofNullable(vector.get("partial"))
                  .map(partial -> bytes(partial, "signingPreimage"))));
    }
    return List.copyOf(loaded);
  }

  private static Bytes bytes(final JsonNode node, final String field) {
    return Bytes.fromHexString(node.get(field).asText());
  }
}
