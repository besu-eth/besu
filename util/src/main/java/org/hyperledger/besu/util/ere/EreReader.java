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
package org.hyperledger.besu.util.ere;

import static org.hyperledger.besu.util.e2store.E2StoreReader.ACCUMULATOR;
import static org.hyperledger.besu.util.e2store.E2StoreReader.BODY;
import static org.hyperledger.besu.util.e2store.E2StoreReader.DIFFICULTY;
import static org.hyperledger.besu.util.e2store.E2StoreReader.ENTRY_HEADER_SIZE;
import static org.hyperledger.besu.util.e2store.E2StoreReader.HEADER;
import static org.hyperledger.besu.util.e2store.E2StoreReader.MAX_BLOCKS;
import static org.hyperledger.besu.util.e2store.E2StoreReader.VERSION;
import static org.hyperledger.besu.util.e2store.E2StoreReader.readBytes;
import static org.hyperledger.besu.util.e2store.E2StoreReader.readEntry;

import org.hyperledger.besu.util.e2store.E2StoreReader;
import org.hyperledger.besu.util.e2store.E2StoreReader.Entry;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Reads the header and body components of an Ere archive for full block import. RLP decoding, block
 * validation and authentication of the chain are the caller's responsibility. Receipts, proofs and
 * total difficulty are indexed but not decoded or cryptographically verified here.
 */
public class EreReader {
  private static final int INDEX = 0x3267;
  private static final int RECEIPTS = 0x0a;
  private static final int PROOF = 0x0b;
  private final E2StoreReader entries;

  /**
   * Creates an Ere reader.
   *
   * @param snappyFactory the factory for framed Snappy decompression
   */
  public EreReader(final SnappyFactory snappyFactory) {
    this.entries = new E2StoreReader(snappyFactory);
  }

  /**
   * RLP-encoded block components and their position in the index.
   *
   * @param number block number declared by the index
   * @param header decoded header bytes
   * @param body decoded body bytes
   * @param last whether the block ends the archive
   */
  public record BlockData(long number, byte[] header, byte[] body, boolean last) {}

  /**
   * Validates the complete index, then decompresses each block on demand in index order. The caller
   * must keep the channel open during sequential consumption and close it afterwards.
   *
   * @param channel a seekable channel containing one complete Ere archive
   * @param maxComponentSize maximum encoded and decoded bytes per header or body
   * @return the ordered blocks, throwing UncheckedIOException on a payload error
   * @throws IOException for malformed or truncated framing or index data
   */
  public Stream<BlockData> read(final SeekableByteChannel channel, final int maxComponentSize)
      throws IOException {
    if (maxComponentSize <= 0 || maxComponentSize == Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Component size limit must be between 1 and 2147483646");
    }
    final BlockIndex index = scan(channel);
    return IntStream.range(0, index.blocks().size())
        .mapToObj(
            i -> {
              final BlockEntries block = index.blocks().get(i);
              try {
                return new BlockData(
                    index.start() + i,
                    entries.decompress(channel, block.header(), maxComponentSize),
                    entries.decompress(channel, block.body(), maxComponentSize),
                    i == index.blocks().size() - 1);
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            });
  }

  private BlockIndex scan(final SeekableByteChannel channel) throws IOException {
    final long size = channel.size();
    final Entry version = readEntry(channel, 0, size);
    if (version.type() != VERSION || version.length() != 0) {
      throw new IOException("Ere archive must start with an empty version entry");
    }
    final Map<Long, Entry> components = new HashMap<>();
    boolean accumulatorSeen = false;
    long position = ENTRY_HEADER_SIZE;
    while (position < size) {
      final Entry entry = readEntry(channel, position, size);
      final long end = position + ENTRY_HEADER_SIZE + entry.length();
      if (entry.type() == INDEX) {
        if (end != size) {
          throw new IOException("Ere index must be the final entry");
        }
        return readIndex(channel, entry, components);
      }
      switch (entry.type()) {
        case HEADER, BODY, RECEIPTS, PROOF, DIFFICULTY -> {
          if (components.size() >= MAX_BLOCKS * 5) {
            throw new IOException("Too many Ere block components");
          }
          if (entry.type() == DIFFICULTY && entry.length() != 32) {
            throw new IOException("Ere total difficulty must contain 32 bytes");
          }
          components.put(position, entry);
        }
        case ACCUMULATOR -> {
          if (accumulatorSeen || entry.length() != 32) {
            throw new IOException("Invalid Ere accumulator entry");
          }
          accumulatorSeen = true;
        }
        case VERSION, 0x05, 0x3266 ->
            throw new IOException("Unexpected version or legacy Era1 entry in Ere archive");
        default -> {
          // e2store permits unknown entries, which are skipped without allocating their payload.
        }
      }
      position = end;
    }
    throw new IOException("Missing Ere dynamic block index");
  }

  private BlockIndex readIndex(
      final SeekableByteChannel channel, final Entry index, final Map<Long, Entry> components)
      throws IOException {
    if (index.length() < 24 || index.length() > 24L + MAX_BLOCKS * 5L * Long.BYTES) {
      throw new IOException("Invalid Ere index length");
    }
    final ByteBuffer data =
        readBytes(channel, index.offset() + ENTRY_HEADER_SIZE, (int) index.length());
    final long start = data.getLong();
    final long componentCount = data.getLong(data.limit() - 16);
    final long count = data.getLong(data.limit() - 8);
    if (count < 1 || count > MAX_BLOCKS || componentCount < 2 || componentCount > 5) {
      throw new IOException("Invalid Ere block or component count");
    }
    if (start < 0 || start > Long.MAX_VALUE - (count - 1)) {
      throw new IOException("Ere block number is outside the supported range");
    }
    if (index.length() != 24 + count * componentCount * Long.BYTES
        || components.size() != count * componentCount) {
      throw new IOException("Ere index does not match the component entries");
    }
    final List<BlockEntries> blocks = new ArrayList<>((int) count);
    final var visited = new HashSet<Long>();
    final int[] layout = new int[(int) componentCount];
    for (int block = 0; block < count; block++) {
      final Map<Integer, Entry> row = new HashMap<>();
      for (int slot = 0; slot < componentCount; slot++) {
        // Offsets are two's-complement relative to the beginning of the index record, not each
        // slot.
        final long relative = data.getLong();
        if (relative >= 0 || relative < ENTRY_HEADER_SIZE - index.offset()) {
          throw new IOException("Ere component offset is outside the data section");
        }
        final long absolute = index.offset() + relative;
        final Entry component = components.get(absolute);
        if (component == null || !visited.add(absolute)) {
          throw new IOException("Ere index points to a missing or duplicate component");
        }
        if (row.put(component.type(), component) != null) {
          throw new IOException("Duplicate component type in Ere block index");
        }
        if (block == 0) {
          layout[slot] = component.type();
        } else if (layout[slot] != component.type()) {
          throw new IOException("Inconsistent component layout in Ere index");
        }
      }
      final Entry header = row.get(HEADER);
      final Entry body = row.get(BODY);
      if (header == null || body == null) {
        throw new IOException("Ere index requires a header and body for every block");
      }
      blocks.add(new BlockEntries(header, body));
    }
    return new BlockIndex(start, blocks);
  }

  private record BlockEntries(Entry header, Entry body) {}

  private record BlockIndex(long start, List<BlockEntries> blocks) {}
}
