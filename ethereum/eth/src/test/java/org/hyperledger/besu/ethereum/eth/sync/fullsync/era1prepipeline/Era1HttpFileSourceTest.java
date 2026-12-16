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
package org.hyperledger.besu.ethereum.eth.sync.fullsync.era1prepipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

class Era1HttpFileSourceTest {
  @Test
  void listsOnlyEra1FilesFromTheConfiguredDirectory() throws IOException {
    final var server =
        HttpServer.create(
            new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), 0), 0);
    final String file = "mainnet-00000-5ec1ffb8.era1";
    final byte[] listing =
        ("<a href='"
                + file
                + "'>archive</a>"
                + "<a data-href='mainnet-00001-12345678.era1'>metadata</a>"
                + "<a href='../mainnet-00001-12345678.era1'>parent</a>"
                + "<a href='mainnet-00001-12345678.ere'>other format</a>")
            .getBytes(StandardCharsets.UTF_8);
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            exchange.sendResponseHeaders(200, listing.length);
            exchange.getResponseBody().write(listing);
          }
        });
    server.start();
    try {
      final URI root = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
      final var source = new Era1FileSource(root, 0);
      assertThat(source.hasNext()).isTrue();
      assertThat(source.next()).isEqualTo(root.resolve(file));
      assertThat(source.hasNext()).isFalse();
    } finally {
      server.stop(0);
    }
  }
}
