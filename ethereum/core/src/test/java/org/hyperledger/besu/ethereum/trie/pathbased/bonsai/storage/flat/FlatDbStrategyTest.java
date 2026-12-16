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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.flat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.storage.code.CodeHashCodeStorageStrategy;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class FlatDbStrategyTest {

  private final FlatDbStrategy strategy =
      new BonsaiFullFlatDbStrategy(new NoOpMetricsSystem(), new CodeHashCodeStorageStrategy());
  private final SegmentedKeyValueStorage storage = mock(SegmentedKeyValueStorage.class);
  private final AtomicBoolean closed = new AtomicBoolean();

  private void storeOneAccount() {
    final Stream<Pair<byte[], byte[]>> accounts =
        Stream.of(Pair.of(Bytes32.ZERO.toArrayUnsafe(), Bytes.of(1).toArrayUnsafe()))
            .onClose(() -> closed.set(true));
    when(storage.streamFromKey(eq(ACCOUNT_INFO_STATE), any())).thenReturn(accounts);
  }

  @Test
  void closesTheStreamOnceTheRangeIsRead() {
    storeOneAccount();

    assertThat(strategy.streamAccountFlatDatabase(storage, Bytes32.ZERO, pair -> true)).hasSize(1);
    assertThat(closed).isTrue();
  }

  @Test
  void closesTheStreamWhenTheRangeReadThrows() {
    storeOneAccount();

    assertThatThrownBy(
            () ->
                strategy.streamAccountFlatDatabase(
                    storage,
                    Bytes32.ZERO,
                    pair -> {
                      throw new IllegalStateException("cannot encode the account");
                    }))
        .isInstanceOf(IllegalStateException.class);
    assertThat(closed).isTrue();
  }
}
