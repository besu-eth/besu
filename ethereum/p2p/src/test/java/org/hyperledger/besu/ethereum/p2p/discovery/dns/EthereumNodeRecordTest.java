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
package org.hyperledger.besu.ethereum.p2p.discovery.dns;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt64;
import org.ethereum.beacon.discovery.schema.EnrField;
import org.ethereum.beacon.discovery.schema.IdentitySchema;
import org.ethereum.beacon.discovery.schema.NodeRecord;
import org.ethereum.beacon.discovery.schema.NodeRecordFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class EthereumNodeRecordTest {

  private static final String ENR_WITH_ADDRESS =
      "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
          + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
          + "mFwwIN0Y3CCdl-DdWRwgnZf";

  @ParameterizedTest
  @MethodSource("validEnrNodes")
  void enrIsParsed(
      final String enr,
      final Bytes expectedPublicKey,
      final InetAddress expectedIp,
      final int expectedTcpPort,
      final int expectedUdpPort) {
    final EthereumNodeRecord record = EthereumNodeRecord.fromEnr(enr);
    assertThat(record.publicKey()).isEqualTo(expectedPublicKey);
    assertThat(record.ip().get()).isEqualTo(expectedIp);
    assertThat(record.tcp()).isEqualTo(Optional.of(expectedTcpPort));
    assertThat(record.udp()).isEqualTo(Optional.of(expectedUdpPort));
  }

  @Test
  void recordWithAddressIsAddressable() {
    final NodeRecord nodeRecord = NodeRecordFactory.DEFAULT.fromEnr(ENR_WITH_ADDRESS);

    assertThat(EthereumNodeRecord.fromNodeRecordIfAddressable(nodeRecord))
        .contains(EthereumNodeRecord.fromNodeRecord(nodeRecord));
  }

  @Test
  void recordWithOnlyIpv6AddressIsAddressable() throws Exception {
    final InetAddress ipV6 = InetAddress.getByName("2001:db8::1");
    final NodeRecord nodeRecord =
        nodeRecord(
            validCompressedKey(), new EnrField(EnrField.IP_V6, Bytes.wrap(ipV6.getAddress())));

    final Optional<EthereumNodeRecord> record =
        EthereumNodeRecord.fromNodeRecordIfAddressable(nodeRecord);

    assertThat(record).isPresent();
    assertThat(record.get().ip()).isEmpty();
    assertThat(record.get().ipV6()).contains(ipV6);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("recordsWithoutUsableAddress")
  void recordWithoutUsableAddressIsNotAddressable(
      final String description, final NodeRecord nodeRecord) {
    assertThat(EthereumNodeRecord.fromNodeRecordIfAddressable(nodeRecord)).isEmpty();
    assertThatThrownBy(() -> EthereumNodeRecord.fromNodeRecord(nodeRecord))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no IPv4 or IPv6 address");
  }

  private static Stream<Arguments> recordsWithoutUsableAddress() {
    return Stream.of(
        Arguments.of("no address", nodeRecord(validCompressedKey())),
        Arguments.of(
            "malformed IPv4 bytes",
            nodeRecord(validCompressedKey(), new EnrField(EnrField.IP_V4, Bytes.of(10, 0, 0)))),
        // The address is checked before the key is decoded, so a bad key is never reached.
        Arguments.of(
            "no address and a malformed key",
            nodeRecord(Bytes.concatenate(Bytes.of(0x05), Bytes.random(32)))));
  }

  private static Bytes validCompressedKey() {
    return (Bytes) NodeRecordFactory.DEFAULT.fromEnr(ENR_WITH_ADDRESS).get(EnrField.PKEY_SECP256K1);
  }

  private static NodeRecord nodeRecord(final Bytes compressedKey, final EnrField... fields) {
    final List<EnrField> allFields = new ArrayList<>();
    allFields.add(new EnrField(EnrField.ID, IdentitySchema.V4));
    allFields.add(new EnrField(EnrField.PKEY_SECP256K1, compressedKey));
    allFields.addAll(List.of(fields));
    return NodeRecordFactory.DEFAULT.createFromValues(UInt64.ONE, allFields);
  }

  private static Stream<Arguments> validEnrNodes() throws Exception {
    return Stream.of(
        Arguments.of(
            "enr:-KO4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl-DdWRwgnZf",
            Bytes.fromHexString(
                "0x570fb7e3decb1cc8e281887632d788a08f5bc961674a6191fb9f74fca91a4871957e3775d4bdfd4fdeff9bff92ad2f5965234d0e"
                    + "3c04ab4b85ab3eabd3193c35"),
            InetAddress.getByAddress(new byte[] {15, (byte) 204, (byte) 180, 57}),
            30303,
            30303),
        Arguments.of(
            "enr:-Jy4QK1ecw-CGrDDZ4YwFrhgqctD0tWMHKJhUVxsS4um3aUFe3yBHRtVL9uYKk16DurN1IdSKTOB1zNCvjBybjZ_KAq"
                + "GAYtJ5U8wg2V0aMfGhJsZKtCAgmlkgnY0gmlwhA_MtDmJc2VjcDI1NmsxoQNXD7fj3sscyOKBiHYy14igj1vJYWdKYZH7n3T8qRpIcYRzb"
                + "mFwwIN0Y3CCdl8=",
            Bytes.fromHexString(
                "0x570fb7e3decb1cc8e281887632d788a08f5bc961674a6191fb9f74fca91a4871957e3775d4bdfd4fdeff9bff92ad2f5965234d0e"
                    + "3c04ab4b85ab3eabd3193c35"),
            InetAddress.getByAddress(new byte[] {15, (byte) 204, (byte) 180, 57}),
            30303,
            30303));
  }
}
