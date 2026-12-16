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

import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.mainnet.MainnetBlockHeaderFunctions;
import org.hyperledger.besu.testutil.DeterministicEthScheduler;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class Era1FileReaderTest {
  private Era1FileReader era1FileReader;

  @BeforeEach
  public void beforeTest() {
    era1FileReader =
        new Era1FileReader(new MainnetBlockHeaderFunctions(), new DeterministicEthScheduler());
  }

  @Test
  public void testApplyForFile()
      throws ExecutionException, InterruptedException, URISyntaxException {
    final URI testFileUri =
        Era1FileSourceTest.class
            .getClassLoader()
            .getResource("mainnet-00000-5ec1ffb8.era1")
            .toURI();
    CompletableFuture<List<Block>> result = era1FileReader.apply(testFileUri);

    Assertions.assertTrue(result.isDone());
    List<Block> blockList = result.get();
    Assertions.assertEquals(8192, blockList.size());
    Assertions.assertEquals(0, blockList.getFirst().getHeader().getNumber());
    Assertions.assertEquals(8191, blockList.getLast().getHeader().getNumber());
  }

  @Test
  void doesNotRetryAnIncompleteArchiveDeliveredInFull() throws IOException {
    final var requests = new AtomicInteger();
    final var server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            requests.incrementAndGet();
            // A complete version entry, with the rest of the archive missing.
            final byte[] version = {0x65, 0x32, 0, 0, 0, 0, 0, 0};
            exchange.sendResponseHeaders(200, version.length);
            exchange.getResponseBody().write(version);
          }
        });
    server.start();
    try {
      final URI uri =
          URI.create("http://localhost:" + server.getAddress().getPort() + "/invalid.era1");
      final var failure =
          Assertions.assertThrows(ExecutionException.class, () -> era1FileReader.apply(uri).get());
      Assertions.assertInstanceOf(EOFException.class, failure.getCause());
      Assertions.assertEquals(1, requests.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void retriesRemoteArchiveWithTruncatedResponse()
      throws IOException, ExecutionException, InterruptedException {
    final var server =
        HttpServer.create(
            new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), 0), 0);
    final String file = "mainnet-00000-5ec1ffb8.era1";
    final var requests = new AtomicInteger();
    server.createContext(
        "/" + file,
        exchange -> {
          try (exchange;
              var input = getClass().getClassLoader().getResourceAsStream(file)) {
            // The first response stops on an entry boundary after a valid index.
            final byte[] archive = input.readAllBytes();
            exchange.sendResponseHeaders(
                200, requests.incrementAndGet() == 1 ? archive.length + 1 : 0);
            exchange.getResponseBody().write(archive);
          }
        });
    server.start();
    try {
      final URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/" + file);
      final List<Block> blocks = era1FileReader.apply(uri).get();
      Assertions.assertEquals(2, requests.get());
      Assertions.assertEquals(8192, blocks.size());
      Assertions.assertEquals(0, blocks.getFirst().getHeader().getNumber());
      Assertions.assertEquals(8191, blocks.getLast().getHeader().getNumber());
    } finally {
      server.stop(0);
    }
  }
}
