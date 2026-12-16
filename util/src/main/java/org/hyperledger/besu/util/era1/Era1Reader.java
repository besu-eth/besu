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
package org.hyperledger.besu.util.era1;

import static org.hyperledger.besu.util.e2store.E2StoreReader.MAX_COMPONENT_SIZE;

import org.hyperledger.besu.util.e2store.E2StoreReader;
import org.hyperledger.besu.util.e2store.E2StoreReader.Entry;
import org.hyperledger.besu.util.io.InputStreamFactory;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import org.jspecify.annotations.Nullable;

/** Reads era1 files */
public class Era1Reader {
  private final E2StoreReader entries;
  private final InputStreamFactory inputStreamFactory;

  /**
   * Creates a new Era1Reader with the supplied SnappyFactory
   *
   * @param snappyFactory A factory to provide objects for snappy decompression
   * @param inputStreamFactory A factory to provide input stream objects
   */
  public Era1Reader(
      final SnappyFactory snappyFactory, final InputStreamFactory inputStreamFactory) {
    this.entries = new E2StoreReader(snappyFactory);
    this.inputStreamFactory = inputStreamFactory;
  }

  /**
   * Reads the entire supplied InputStream, calling appropriate methods on the supplied
   * Era1ReaderListener as different parts of the file are read
   *
   * @param inputStream The InputStream
   * @param listener the Era1ReaderListener
   * @throws IOException If there are any problems reading from the InputStream, or creating and
   *     using other streams, such as a SnappyFramedInputStream
   */
  public void read(final InputStream inputStream, final Era1ReaderListener listener)
      throws IOException {
    try (var input = inputStreamFactory.wrapInBufferedInputStream(inputStream)) {
      int blockIndex = 0;
      Era1Type previous = null;
      long offset = 0;
      while (true) {
        final var next = E2StoreReader.readEntry(input, offset);
        if (next.isEmpty()) {
          if (previous != Era1Type.BLOCK_INDEX) {
            throw new EOFException("Truncated ERA1 archive before block index");
          }
          return;
        }
        final Entry entry = next.get();
        offset += E2StoreReader.ENTRY_HEADER_SIZE + entry.length();
        final Era1Type type = Era1Type.getForTypeCode(entry.type());
        checkOrder(previous, type);
        switch (type) {
          case EMPTY -> {
            input.skipNBytes(entry.length());
            continue;
          }
          case VERSION -> requireSize(entry, 0);
          case COMPRESSED_EXECUTION_BLOCK_HEADER -> {
            if (blockIndex >= E2StoreReader.MAX_BLOCKS) {
              throw new IOException("Too many ERA1 blocks");
            }
            listener.handleExecutionBlockHeader(
                new Era1ExecutionBlockHeader(decompress(input, entry), blockIndex));
          }
          case COMPRESSED_EXECUTION_BLOCK_BODY ->
              listener.handleExecutionBlockBody(
                  new Era1ExecutionBlockBody(decompress(input, entry), blockIndex));
          case COMPRESSED_EXECUTION_BLOCK_RECEIPTS ->
              listener.handleExecutionBlockReceipts(
                  new Era1ExecutionBlockReceipts(decompress(input, entry), blockIndex));
          case TOTAL_DIFFICULTY -> {
            requireSize(entry, 32);
            listener.handleTotalDifficulty(
                new Era1TotalDifficulty(E2StoreReader.readPayload(input, entry, 32), blockIndex++));
          }
          case ACCUMULATOR -> {
            requireSize(entry, 32);
            listener.handleAccumulator(
                new Era1Accumulator(E2StoreReader.readPayload(input, entry, 32)));
          }
          case BLOCK_INDEX -> listener.handleBlockIndex(readIndex(input, entry, blockIndex));
        }
        previous = type;
      }
    }
  }

  private static void checkOrder(final @Nullable Era1Type previous, final Era1Type type)
      throws IOException {
    final boolean valid =
        switch (type) {
          case VERSION -> previous == null;
          case COMPRESSED_EXECUTION_BLOCK_HEADER ->
              previous == Era1Type.VERSION || previous == Era1Type.TOTAL_DIFFICULTY;
          case COMPRESSED_EXECUTION_BLOCK_BODY ->
              previous == Era1Type.COMPRESSED_EXECUTION_BLOCK_HEADER;
          case COMPRESSED_EXECUTION_BLOCK_RECEIPTS ->
              previous == Era1Type.COMPRESSED_EXECUTION_BLOCK_BODY;
          case TOTAL_DIFFICULTY -> previous == Era1Type.COMPRESSED_EXECUTION_BLOCK_RECEIPTS;
          case ACCUMULATOR -> previous == Era1Type.TOTAL_DIFFICULTY;
          case BLOCK_INDEX -> previous == Era1Type.ACCUMULATOR;
          case EMPTY -> true;
        };
    if (!valid) {
      throw new IOException("Unexpected ERA1 entry " + type + " after " + previous);
    }
  }

  private static void requireSize(final Entry entry, final int size) throws IOException {
    if (entry.length() != size) {
      throw new IOException("Unexpected ERA1 entry size for type " + entry.type());
    }
  }

  private byte[] decompress(final InputStream input, final Entry entry) throws IOException {
    return entries.decompress(
        E2StoreReader.readPayload(input, entry, MAX_COMPONENT_SIZE), MAX_COMPONENT_SIZE);
  }

  private static Era1BlockIndex readIndex(
      final InputStream input, final Entry entry, final int blockCount) throws IOException {
    if (entry.length() < 2 * Long.BYTES || entry.length() % Long.BYTES != 0) {
      throw new IOException("Invalid ERA1 index length");
    }
    final ByteBuffer data =
        ByteBuffer.wrap(
                E2StoreReader.readPayload(
                    input, entry, (E2StoreReader.MAX_BLOCKS + 2) * Long.BYTES))
            .order(ByteOrder.LITTLE_ENDIAN);
    final long start = data.getLong();
    final List<Long> indexes = new ArrayList<>();
    while (data.remaining() > Long.BYTES) {
      indexes.add(data.getLong());
    }
    if (data.getLong() != indexes.size() || indexes.size() != blockCount) {
      throw new IOException("ERA1 index count does not match the archive");
    }
    return new Era1BlockIndex(start, indexes);
  }
}
