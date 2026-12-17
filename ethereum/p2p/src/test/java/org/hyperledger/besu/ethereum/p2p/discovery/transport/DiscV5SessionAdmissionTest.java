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
package org.hyperledger.besu.ethereum.p2p.discovery.transport;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class DiscV5SessionAdmissionTest {
  private static final InetSocketAddress SENDER =
      new InetSocketAddress(InetAddress.getLoopbackAddress(), 30303);

  private final AtomicLong nanos = new AtomicLong();
  private final DiscV5SessionAdmission admission =
      new DiscV5SessionAdmission(1, 1, DemuxCounters.NO_OP_COUNTER, nanos::get);

  @Test
  void admittedSenderStaysAdmittedWhileActive() {
    final Bytes id = Bytes32.random();
    assertThat(admission.tryAdmit(id, SENDER)).isTrue();

    // well past the token refill, but never idle for the expiry
    for (int i = 0; i < 10; i++) {
      advanceSeconds(100);
      assertThat(admission.tryAdmit(id, SENDER)).isTrue();
      admission.tryAdmit(Bytes32.random(), SENDER); // keeps the bucket empty
    }
  }

  @Test
  void idleSenderExpiresAndNeedsATokenAgain() {
    final Bytes id = Bytes32.random();
    assertThat(admission.tryAdmit(id, SENDER)).isTrue();

    advanceSeconds(DiscV5SessionAdmission.ADMITTED_SENDER_IDLE_EXPIRY.toSeconds() + 1);
    assertThat(admission.tryAdmit(Bytes32.random(), SENDER)).isTrue(); // takes the refilled token

    assertThat(admission.tryAdmit(id, SENDER)).isFalse();
  }

  @Test
  void burstDoesNotGrowBeyondItsCapAfterAQuietPeriod() {
    final DiscV5SessionAdmission burstOfTwo =
        new DiscV5SessionAdmission(1, 2, DemuxCounters.NO_OP_COUNTER, nanos::get);
    advanceSeconds(3_600);

    assertThat(burstOfTwo.tryAdmit(Bytes32.random(), SENDER)).isTrue();
    assertThat(burstOfTwo.tryAdmit(Bytes32.random(), SENDER)).isTrue();
    assertThat(burstOfTwo.tryAdmit(Bytes32.random(), SENDER)).isFalse();
  }

  @Test
  void floodFromOneSourceDoesNotThrottleAnother() {
    // Uses up the flooding source's only token, as a stream of spoofed packets would
    assertThat(admission.tryAdmit(Bytes32.random(), SENDER)).isTrue();
    assertThat(admission.tryAdmit(Bytes32.random(), SENDER)).isFalse();

    // Any other source still gets its own token, so no one source can lock out the rest
    final InetSocketAddress other = new InetSocketAddress("192.0.2.1", 30303);
    assertThat(admission.tryAdmit(Bytes32.random(), other)).isTrue();
  }

  @Test
  void portsOfOneAddressShareASource() {
    assertThat(admission.tryAdmit(Bytes32.random(), SENDER)).isTrue();
    assertThat(
            admission.tryAdmit(
                Bytes32.random(), new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234)))
        .isFalse();
  }

  @Test
  void ipv6AddressesInOneSlash64ShareASource() {
    // One host commonly holds a whole /64, so each address in it is not a fresh source
    assertThat(admission.tryAdmit(Bytes32.random(), new InetSocketAddress("2001:db8::1", 30303)))
        .isTrue();
    assertThat(
            admission.tryAdmit(
                Bytes32.random(), new InetSocketAddress("2001:db8::ffff:ffff:ffff:ffff", 30303)))
        .isFalse();
    // The next /64 is another source
    assertThat(
            admission.tryAdmit(Bytes32.random(), new InetSocketAddress("2001:db8:0:1::1", 30303)))
        .isTrue();
  }

  @Test
  void ipv4MappedAddressSharesASourceWithItsIpv4Address() throws Exception {
    assertThat(
            DiscV5SessionAdmission.sourceOf(
                new InetSocketAddress(InetAddress.getByName("::ffff:192.0.2.1"), 30303)))
        .isEqualTo(InetAddress.getByName("192.0.2.1"));
  }

  private void advanceSeconds(final long seconds) {
    nanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
  }
}
