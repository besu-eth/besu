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
package org.hyperledger.besu.datatypes;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class AddressTest {

  @Test
  void addressHashMatchesKeccakWhenCacheEntriesCollide() {
    // more addresses than cache entries, twice over, so entries are replaced and hit again
    for (int round = 0; round < 2; round++) {
      for (int i = 0; i < 50_000; i++) {
        final Address address = Address.extract(Bytes32.leftPad(Bytes.ofUnsignedInt(i)));

        assertThat(address.addressHash()).isEqualTo(Hash.hash(address.getBytes()));
      }
    }
  }

  @Test
  void addressHashOfSliceMatchesCopy() {
    final Bytes32 word = Bytes32.fromHexString("0x" + "ab".repeat(12) + "12".repeat(20));
    final Address slice = Address.extract(word);
    final Address copy = Address.wrap(Bytes.wrap(slice.getBytes().toArray()));

    assertThat(slice.addressHash()).isEqualTo(copy.addressHash());
    assertThat(copy.addressHash()).isEqualTo(Hash.hash(copy.getBytes()));
  }
}
