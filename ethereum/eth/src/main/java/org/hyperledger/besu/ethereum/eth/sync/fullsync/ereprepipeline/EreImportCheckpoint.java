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
package org.hyperledger.besu.ethereum.eth.sync.fullsync.ereprepipeline;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.BlockHeader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

import org.apache.tuweni.bytes.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Records a completed remote import so a normal restart does not depend on the archive host. */
final class EreImportCheckpoint {
  private static final Logger LOG = LoggerFactory.getLogger(EreImportCheckpoint.class);
  // Two hex hashes, a decimal block number and two newlines fit in 153 bytes.
  private static final int MAX_CHECKPOINT_BYTES = 153;
  private final Path file;
  private final boolean remote;
  private final String source;

  EreImportCheckpoint(final Path staging, final URI directory) {
    file = staging.resolve("completed");
    remote = "https".equals(directory.getScheme()) || "http".equals(directory.getScheme());
    source =
        Hash.hash(Bytes.wrap(directory.toASCIIString().getBytes(StandardCharsets.UTF_8)))
            .toHexString();
  }

  boolean isComplete(final Blockchain blockchain) throws IOException {
    if (!remote || !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
      return false;
    }
    final byte[] data;
    try (var input = Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS)) {
      data = input.readNBytes(MAX_CHECKPOINT_BYTES + 1);
    }
    if (data.length > MAX_CHECKPOINT_BYTES) {
      return false;
    }
    final var lines = new String(data, StandardCharsets.US_ASCII).lines().toList();
    if (lines.size() != 3 || !source.equals(lines.getFirst())) {
      return false;
    }
    try {
      final long height = Long.parseLong(lines.get(1));
      return height >= 0
          && height <= blockchain.getChainHeadBlockNumber()
          && blockchain
              .getBlockHashByNumber(height)
              .map(Hash::toHexString)
              .filter(lines.getLast()::equals)
              .isPresent();
    } catch (NumberFormatException e) {
      LOG.warn("Ignoring invalid Ere completion height");
      return false;
    }
  }

  void save(final BlockHeader head) {
    if (!remote) {
      return;
    }
    try {
      final Path temp = Files.createTempFile(file.getParent(), "besu-ere-", ".tmp");
      try {
        Files.writeString(
            temp, source + "\n" + head.getNumber() + "\n" + head.getHash().toHexString());
        Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } finally {
        Files.deleteIfExists(temp);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to save Ere import checkpoint", e);
    }
  }
}
