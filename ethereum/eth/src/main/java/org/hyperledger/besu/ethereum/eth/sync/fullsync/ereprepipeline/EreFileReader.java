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

import static org.hyperledger.besu.util.e2store.E2StoreReader.MAX_COMPONENT_SIZE;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.core.Block;
import org.hyperledger.besu.ethereum.core.BlockBody;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.BlockHeaderFunctions;
import org.hyperledger.besu.ethereum.eth.sync.fullsync.ArchiveClient;
import org.hyperledger.besu.ethereum.rlp.BytesValueRLPInput;
import org.hyperledger.besu.util.ere.EreReader;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Semaphore;
import java.util.function.Function;
import java.util.stream.Stream;

import org.apache.tuweni.bytes.Bytes;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stages remote archives and decodes blocks individually for ordered full validation and import.
 */
final class EreFileReader implements AutoCloseable {
  static final int MAX_STAGED_ARCHIVES = 2;
  private static final Logger LOG = LoggerFactory.getLogger(EreFileReader.class);
  private static final long MAX_DOWNLOAD_SIZE = 16L * 1024 * 1024 * 1024;
  private final BlockHeaderFunctions headerFunctions;
  private final Path temporaryDirectory;
  // Reserve before scheduling a download, in source order. Completed futures also occupy disk.
  private final Semaphore downloadSlots = new Semaphore(MAX_STAGED_ARCHIVES);
  private final Set<Path> temporaryFiles = new HashSet<>();
  private volatile boolean closed;

  EreFileReader(final BlockHeaderFunctions headerFunctions, final Path temporaryDirectory) {
    this.headerFunctions = headerFunctions;
    this.temporaryDirectory = temporaryDirectory;
  }

  void initialize() throws IOException {
    Files.createDirectories(temporaryDirectory);
    if (!Files.isDirectory(temporaryDirectory, LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Ere staging directory must not be a symbolic link");
    }
    try (var files = Files.newDirectoryStream(temporaryDirectory, "besu-ere-*.tmp")) {
      for (final Path file : files) {
        if (Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
          Files.deleteIfExists(file);
        }
      }
    }
  }

  URI reserveDownload(final URI uri) {
    if (!"file".equals(uri.getScheme())) {
      try {
        downloadSlots.acquire();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new CancellationException("Ere staging interrupted");
      }
    }
    return uri;
  }

  Archive prepare(final URI uri) throws IOException {
    EreFileSource.metadata(uri);
    if (closed) {
      throw new IOException("Ere reader is closed");
    }
    if ("file".equals(uri.getScheme())) {
      return new Archive(uri, Path.of(uri), false);
    }
    if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())) {
      throw new IOException("Unsupported Ere URI scheme");
    }
    final Path temporary = Files.createTempFile(temporaryDirectory, "besu-ere-", ".tmp");
    try {
      download(uri, temporary);
      synchronized (this) {
        if (closed) {
          throw new IOException("Ere reader closed while downloading");
        }
        temporaryFiles.add(temporary);
      }
      return new Archive(uri, temporary, true);
    } catch (IOException | RuntimeException e) {
      try {
        Files.deleteIfExists(temporary);
      } catch (IOException cleanup) {
        e.addSuppressed(cleanup);
      }
      throw e;
    }
  }

  Stream<Block> read(final Archive archive, final BlockHeader currentHead, final Hash genesisHash) {
    try {
      return openBlocks(archive, currentHead, genesisHash).onClose(() -> release(archive));
    } catch (IOException e) {
      release(archive);
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      release(archive);
      throw e;
    }
  }

  private Stream<Block> openBlocks(
      final Archive archive, final BlockHeader currentHead, final Hash genesisHash)
      throws IOException {
    final var decoder =
        new BlockDecoder(EreFileSource.metadata(archive.uri()), currentHead, genesisHash);
    final var channel = Files.newByteChannel(archive.path());
    try {
      return new EreReader(new SnappyFactory())
          .read(channel, MAX_COMPONENT_SIZE)
          .map(decoder)
          .filter(block -> block.getHeader().getNumber() > currentHead.getNumber())
          .onClose(() -> closeChannel(channel));
    } catch (IOException | RuntimeException e) {
      try {
        channel.close();
      } catch (IOException cleanup) {
        e.addSuppressed(cleanup);
      }
      throw e;
    }
  }

  private static void closeChannel(final SeekableByteChannel channel) {
    try {
      channel.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private synchronized void release(final Archive archive) {
    if (archive.temporary()) {
      try {
        archive.close();
        temporaryFiles.remove(archive.path());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } finally {
        downloadSlots.release();
      }
    }
  }

  private final class BlockDecoder implements Function<EreReader.BlockData, Block> {
    private final EreFileSource.FileMetadata metadata;
    private final BlockHeader currentHead;
    private final Hash genesisHash;
    private @Nullable BlockHeader previous;

    private BlockDecoder(
        final EreFileSource.FileMetadata metadata,
        final BlockHeader currentHead,
        final Hash genesisHash) {
      this.metadata = metadata;
      this.currentHead = currentHead;
      this.genesisHash = genesisHash;
    }

    @Override
    public Block apply(final EreReader.BlockData data) {
      try {
        return decode(data);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private Block decode(final EreReader.BlockData data) throws IOException {
      if (closed || Thread.currentThread().isInterrupted()) {
        throw new IOException("Ere import interrupted");
      }
      final var headerInput = new BytesValueRLPInput(Bytes.wrap(data.header()), false);
      final BlockHeader header = BlockHeader.readFrom(headerInput, headerFunctions);
      final var bodyInput = new BytesValueRLPInput(Bytes.wrap(data.body()), false);
      final BlockBody body = BlockBody.readWrappedBodyFrom(bodyInput, headerFunctions, true);
      if (!headerInput.isDone() || !bodyInput.isDone() || header.getNumber() != data.number()) {
        throw new IOException("Ere block index or RLP data does not match its header");
      }
      if (previous == null
          ? data.number() != metadata.epoch() * EreFileSource.BLOCKS_PER_ARCHIVE
          : !header.getParentHash().equals(previous.getHash())) {
        throw new IOException("Ere archive has an incorrect start or discontinuous chain");
      }
      if (data.number() == 0 && !header.getHash().equals(genesisHash)) {
        throw new IOException("Ere genesis does not match the configured network");
      }
      if (data.number() == currentHead.getNumber()
          && !header.getHash().equals(currentHead.getHash())) {
        throw new IOException("Ere resume block does not match the existing chain head");
      }
      if (data.last()
          && !header.getHash().toHexString().substring(2).startsWith(metadata.lastHashPrefix())) {
        throw new IOException("Ere filename does not match its last block hash");
      }
      previous = header;
      return new Block(header, body);
    }
  }

  private void download(final URI uri, final Path target) throws IOException {
    ArchiveClient.read(
        uri,
        "Ere archive",
        (input, expected) -> {
          if (expected > MAX_DOWNLOAD_SIZE) {
            throw new IOException("Ere archive exceeds download size limit");
          }
          long total = 0;
          try (var output = Files.newOutputStream(target)) {
            final byte[] buffer = new byte[64 * 1024];
            int count;
            while ((count = input.read(buffer)) != -1) {
              total += count;
              if (total > MAX_DOWNLOAD_SIZE) {
                throw new IOException("Ere archive exceeds download size limit");
              }
              if (closed || Thread.currentThread().isInterrupted()) {
                throw new IOException("Ere download cancelled");
              }
              output.write(buffer, 0, count);
            }
          }
          return total;
        });
  }

  @Override
  public synchronized void close() {
    closed = true;
    // Wake the single source thread if the pipeline aborted with both slots occupied.
    downloadSlots.release();
    for (final Path file : temporaryFiles) {
      try {
        Files.deleteIfExists(file);
      } catch (IOException e) {
        LOG.warn("Unable to remove temporary Ere archive {}", file, e);
      }
    }
    temporaryFiles.clear();
  }

  record Archive(URI uri, Path path, boolean temporary) implements AutoCloseable {
    @Override
    public void close() throws IOException {
      if (temporary) {
        Files.deleteIfExists(path);
      }
    }
  }
}
