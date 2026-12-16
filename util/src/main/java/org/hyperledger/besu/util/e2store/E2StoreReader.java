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
package org.hyperledger.besu.util.e2store;

import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SeekableByteChannel;
import java.util.Arrays;
import java.util.Optional;

import org.xerial.snappy.Snappy;

/** Reads e2store entry framing and bounded, framed Snappy payloads shared by ERA1 and Ere. */
public final class E2StoreReader {
  /** Format version. */
  public static final int VERSION = 0x3265;

  /** Compressed block header. */
  public static final int HEADER = 0x03;

  /** Compressed block body. */
  public static final int BODY = 0x04;

  /** Total difficulty. */
  public static final int DIFFICULTY = 0x06;

  /** Epoch accumulator. */
  public static final int ACCUMULATOR = 0x07;

  /** Resource limit on a single compressed or decompressed block component. */
  public static final int MAX_COMPONENT_SIZE = 64 * 1024 * 1024;

  /** Maximum blocks in one archive. */
  public static final int MAX_BLOCKS = 8192;

  /** Entry type, payload length and two reserved bytes. */
  public static final int ENTRY_HEADER_SIZE = 8;

  private static final int MAX_SNAPPY_CHUNK_SIZE = 65536;
  private static final byte[] SNAPPY_STREAM_HEADER = {
    (byte) 0xff, 6, 0, 0, 's', 'N', 'a', 'P', 'p', 'Y'
  };
  private final SnappyFactory snappyFactory;

  /**
   * Creates a reader using the supplied framed Snappy decoder.
   *
   * @param snappyFactory factory for framed streams
   */
  public E2StoreReader(final SnappyFactory snappyFactory) {
    this.snappyFactory = snappyFactory;
  }

  /**
   * Entry metadata. The offset identifies the beginning of the entry header.
   *
   * @param type unsigned type code
   * @param offset absolute header position
   * @param length unsigned payload size in bytes
   */
  public record Entry(int type, long offset, long length) {}

  /**
   * Reads a sequential entry header. Only EOF on an entry boundary terminates the stream.
   *
   * @param input stream positioned at the next entry
   * @param offset absolute header position
   * @return the entry, or empty at the end of the stream
   * @throws IOException if the header is invalid or incomplete
   */
  public static Optional<Entry> readEntry(final InputStream input, final long offset)
      throws IOException {
    final byte[] header = input.readNBytes(ENTRY_HEADER_SIZE);
    if (header.length == 0) {
      return Optional.empty();
    }
    if (header.length < ENTRY_HEADER_SIZE) {
      throw new EOFException("Truncated e2store entry header");
    }
    return Optional.of(parseHeader(ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN), offset));
  }

  private static Entry parseHeader(final ByteBuffer header, final long position)
      throws IOException {
    final int type = Short.toUnsignedInt(header.getShort());
    final long length = Integer.toUnsignedLong(header.getInt());
    if (header.getShort() != 0) {
      throw new IOException("Nonzero e2store reserved bytes");
    }
    return new Entry(type, position, length);
  }

  /**
   * Reads an entry at an absolute offset and checks that its payload fits in the archive.
   *
   * @param channel archive channel
   * @param position absolute header position
   * @param size archive length in bytes
   * @return the parsed entry
   * @throws IOException if the header is invalid or the entry is truncated
   */
  public static Entry readEntry(
      final SeekableByteChannel channel, final long position, final long size) throws IOException {
    if (position < 0 || size - position < ENTRY_HEADER_SIZE) {
      throw new EOFException("Truncated e2store entry header");
    }
    final Entry entry = parseHeader(readBytes(channel, position, ENTRY_HEADER_SIZE), position);
    if (entry.length() > size - position - ENTRY_HEADER_SIZE) {
      throw new EOFException("Truncated e2store entry payload");
    }
    return entry;
  }

  /**
   * Reads a sequential payload after checking the size before allocation.
   *
   * @param input stream positioned at the payload
   * @param entry the parsed header
   * @param limit maximum permitted length
   * @return the complete payload
   * @throws IOException if the payload is oversized or truncated
   */
  public static byte[] readPayload(final InputStream input, final Entry entry, final int limit)
      throws IOException {
    checkLength(entry, limit);
    final byte[] payload = input.readNBytes((int) entry.length());
    if (payload.length != entry.length()) {
      throw new EOFException("Truncated e2store entry payload");
    }
    return payload;
  }

  private static void checkLength(final Entry entry, final int limit) throws IOException {
    if (entry.length() > limit) {
      throw new IOException("Encoded e2store component exceeds size limit");
    }
  }

  /**
   * Reads and decompresses one indexed entry.
   *
   * @param channel archive channel
   * @param entry entry to read
   * @param maxComponentSize limit on encoded and decoded bytes
   * @return the decoded component
   * @throws IOException if the component is malformed or too large
   */
  public byte[] decompress(
      final SeekableByteChannel channel, final Entry entry, final int maxComponentSize)
      throws IOException {
    checkLength(entry, maxComponentSize);
    return decompress(
        readBytes(channel, entry.offset() + ENTRY_HEADER_SIZE, (int) entry.length()).array(),
        maxComponentSize);
  }

  /**
   * Decompresses a framed payload, checking chunk sizes before allocating decoder buffers.
   *
   * @param encoded framed bytes, compacted in place to remove skippable chunks
   * @param maxComponentSize limit on encoded and decoded bytes
   * @return the decoded component
   * @throws IOException if the payload is malformed or too large
   */
  public byte[] decompress(final byte[] encoded, final int maxComponentSize) throws IOException {
    if (maxComponentSize < 1
        || maxComponentSize == Integer.MAX_VALUE
        || encoded.length > maxComponentSize) {
      throw new IOException("Invalid e2store component size or limit");
    }
    try (var stream =
        snappyFactory.createFramedInputStream(checkSnappyFrames(encoded, maxComponentSize))) {
      final byte[] decoded = stream.readNBytes(maxComponentSize + 1);
      if (decoded.length > maxComponentSize) {
        throw new IOException("Decoded e2store component exceeds size limit");
      }
      return decoded;
    }
  }

  private byte[] checkSnappyFrames(final byte[] encoded, final int maxComponentSize)
      throws IOException {
    if (encoded.length < SNAPPY_STREAM_HEADER.length
        || !Arrays.equals(
            encoded,
            0,
            SNAPPY_STREAM_HEADER.length,
            SNAPPY_STREAM_HEADER,
            0,
            SNAPPY_STREAM_HEADER.length)) {
      throw new IOException("Invalid e2store Snappy stream identifier");
    }
    long decodedSize = 0;
    int retained = SNAPPY_STREAM_HEADER.length;
    int position = retained;
    while (position < encoded.length) {
      if (encoded.length - position < 4) {
        throw new EOFException("Truncated e2store Snappy chunk header");
      }
      final int type = Byte.toUnsignedInt(encoded[position]);
      final int length =
          Byte.toUnsignedInt(encoded[position + 1])
              | (Byte.toUnsignedInt(encoded[position + 2]) << 8)
              | (Byte.toUnsignedInt(encoded[position + 3]) << 16);
      if (length > encoded.length - position - 4) {
        throw new EOFException("Truncated e2store Snappy chunk payload");
      }
      if (type == 0 || type == 1) {
        if (length < (type == 0 ? 5 : 4)) {
          throw new IOException("Invalid e2store Snappy data chunk length");
        }
        // Check declared sizes before the framed decoder allocates its output buffers.
        final int decoded =
            type == 0 ? Snappy.uncompressedLength(encoded, position + 8, length - 4) : length - 4;
        if (decoded < 0 || decoded > MAX_SNAPPY_CHUNK_SIZE) {
          throw new IOException("e2store Snappy chunk exceeds the format size limit");
        }
        decodedSize += decoded;
        if (decodedSize > maxComponentSize) {
          throw new IOException("Decoded e2store component exceeds size limit");
        }
        // Remove skippable chunks and repeated identifiers iteratively so the framed decoder
        // cannot recurse through an attacker-controlled sequence of metadata chunks.
        System.arraycopy(encoded, position, encoded, retained, length + 4);
        retained += length + 4;
      } else if (type == 0xff) {
        if (length != 6
            || !Arrays.equals(
                encoded,
                position,
                position + 10,
                SNAPPY_STREAM_HEADER,
                0,
                SNAPPY_STREAM_HEADER.length)) {
          throw new IOException("Invalid e2store Snappy stream identifier");
        }
      } else if (type < 0x80) {
        throw new IOException("Unsupported unskippable e2store Snappy chunk");
      }
      position += length + 4;
    }
    return retained == encoded.length ? encoded : Arrays.copyOf(encoded, retained);
  }

  /**
   * Reads exactly the requested number of little-endian bytes.
   *
   * @param channel archive channel
   * @param position absolute position
   * @param length validated number of bytes to read
   * @return the little-endian buffer
   * @throws IOException if the input ends early or the channel fails
   */
  public static ByteBuffer readBytes(
      final SeekableByteChannel channel, final long position, final int length) throws IOException {
    channel.position(position);
    final ByteBuffer buffer = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
    while (buffer.hasRemaining()) {
      if (channel.read(buffer) < 0) {
        throw new EOFException("Truncated e2store archive");
      }
    }
    return buffer.flip();
  }
}
