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
package org.hyperledger.besu.ethereum.p2p.discovery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.crypto.SECP256K1;

import java.util.List;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt64;
import org.ethereum.beacon.discovery.schema.EnrField;
import org.ethereum.beacon.discovery.schema.IdentitySchema;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.schema.NodeRecordFactory;
import org.junit.jupiter.api.Test;

class DiscoveryPeerFactoryTest {

  private static final String VALID_ENR =
      "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
          + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
          + "mFwwIN0Y3CCdl-DdWRwgnZf";

  private static Bytes compressedKey() {
    final SECP256K1 secp256k1 = new SECP256K1();
    return secp256k1.compressPublicKey(secp256k1.generateKeyPair().getPublicKey());
  }

  private static NodeRecord record(final EnrField... fields) {
    return NodeRecordFactory.DEFAULT.createFromValues(UInt64.ONE, List.of(fields));
  }

  @Test
  void tryFromNodeRecordConvertsARecordWithAnIp() {
    final NodeRecord nodeRecord = NodeRecordFactory.DEFAULT.fromEnr(VALID_ENR);

    assertThat(DiscoveryPeerFactory.tryFromNodeRecord(nodeRecord, false))
        .hasValueSatisfying(
            peer ->
                assertThat(peer.getId())
                    .isEqualTo(DiscoveryPeerFactory.fromNodeRecord(nodeRecord, false).getId()));
  }

  @Test
  void tryFromNodeRecordSkipsARecordWithNoIp() {
    final NodeRecord withoutIp =
        record(
            new EnrField(EnrField.ID, IdentitySchema.V4),
            new EnrField(EnrField.PKEY_SECP256K1, compressedKey()),
            new EnrField(EnrField.UDP, 30303));

    // the throwing conversion rejects it ...
    assertThatThrownBy(() -> DiscoveryPeerFactory.fromNodeRecord(withoutIp, false))
        .isInstanceOf(IllegalArgumentException.class);
    // ... while the non-throwing one skips it
    assertThat(DiscoveryPeerFactory.tryFromNodeRecord(withoutIp, false)).isEmpty();
    assertThat(DiscoveryPeerFactory.tryFromNodeRecord(withoutIp, true)).isEmpty();
  }

  @Test
  void tryFromNodeRecordSkipsARecordWithAMalformedKey() {
    final NodeRecord malformedKey =
        record(
            new EnrField(EnrField.ID, IdentitySchema.V4),
            new EnrField(EnrField.PKEY_SECP256K1, Bytes.wrap(new byte[33])),
            new EnrField(EnrField.IP_V4, Bytes.of(127, 0, 0, 1)),
            new EnrField(EnrField.TCP, 30303),
            new EnrField(EnrField.UDP, 30303));

    assertThat(DiscoveryPeerFactory.tryFromNodeRecord(malformedKey, false)).isEmpty();
  }

  @Test
  void tryFromNodeRecordSkipsARecordWithAnOutOfRangeTcpPort() {
    final NodeRecord outOfRangeTcpPort =
        record(
            new EnrField(EnrField.ID, IdentitySchema.V4),
            new EnrField(EnrField.PKEY_SECP256K1, compressedKey()),
            new EnrField(EnrField.IP_V4, Bytes.of(192, 0, 2, 1)),
            new EnrField(EnrField.TCP, 70000),
            new EnrField(EnrField.UDP, 30303));

    // the throwing conversion rejects it ...
    assertThatThrownBy(() -> DiscoveryPeerFactory.fromNodeRecord(outOfRangeTcpPort, false))
        .isInstanceOf(IllegalArgumentException.class);
    // ... while the non-throwing one skips it
    assertThat(DiscoveryPeerFactory.tryFromNodeRecord(outOfRangeTcpPort, false)).isEmpty();
  }
}
