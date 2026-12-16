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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import org.hyperledger.besu.util.io.InputStreamFactory;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class Era1ReaderTest {
  private final SnappyFactory snappy = new SnappyFactory();
  private final Era1Reader reader = new Era1Reader(snappy, new InputStreamFactory());
  private final Era1ReaderListener listener = mock(Era1ReaderListener.class);

  @Test
  void readsFramedComponentsAndSkipsPadding() throws IOException {
    final var archive = archiveWithComponents();
    archive.write(entry(Era1Type.TOTAL_DIFFICULTY, new byte[32]));
    archive.write(entry(Era1Type.ACCUMULATOR, new byte[32]));
    archive.write(entry(Era1Type.BLOCK_INDEX, index(1)));

    reader.read(new ByteArrayInputStream(archive.toByteArray()), listener);

    final var header = ArgumentCaptor.forClass(Era1ExecutionBlockHeader.class);
    final var body = ArgumentCaptor.forClass(Era1ExecutionBlockBody.class);
    final var receipts = ArgumentCaptor.forClass(Era1ExecutionBlockReceipts.class);
    final var difficulty = ArgumentCaptor.forClass(Era1TotalDifficulty.class);
    final var accumulator = ArgumentCaptor.forClass(Era1Accumulator.class);
    verify(listener).handleExecutionBlockHeader(header.capture());
    verify(listener).handleExecutionBlockBody(body.capture());
    verify(listener).handleExecutionBlockReceipts(receipts.capture());
    verify(listener).handleTotalDifficulty(difficulty.capture());
    verify(listener).handleAccumulator(accumulator.capture());
    verify(listener).handleBlockIndex(new Era1BlockIndex(8192, List.of(-32L)));
    verifyNoMoreInteractions(listener);
    assertThat(header.getValue().header()).containsExactly(1);
    assertThat(header.getValue().blockIndex()).isZero();
    assertThat(body.getValue().block()).containsExactly(2);
    assertThat(body.getValue().blockIndex()).isZero();
    assertThat(receipts.getValue().receipts()).containsExactly(3);
    assertThat(receipts.getValue().blockIndex()).isZero();
    assertThat(difficulty.getValue().totalDifficulty()).hasSize(32);
    assertThat(accumulator.getValue().accumulator()).hasSize(32);
  }

  @Test
  void rejectsTruncatedHeadersAndPayloads() {
    assertInvalid(new byte[7], "Truncated");
    assertInvalid(withVersion(new byte[] {3, 0, 2, 0, 0, 0, 0, 0, 1}), "Truncated");
  }

  @Test
  void rejectsReservedBytesAndOversizedUnsignedLengthBeforeAllocation() {
    assertInvalid(new byte[] {3, 0, 0, 0, 0, 0, 1, 0}, "reserved");
    assertInvalid(withVersion(new byte[] {3, 0, -1, -1, -1, -1, 0, 0}), "size limit");
  }

  @Test
  void rejectsIncompleteAndRepeatedBlockComponents() throws IOException {
    final byte[] header = entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_HEADER, compressed(1));
    assertInvalid(withVersion(header), "Truncated");
    assertInvalid(withVersion(header, header), "Unexpected ERA1 entry");
    assertInvalid(
        withVersion(entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_BODY, compressed(2))),
        "Unexpected ERA1 entry");
  }

  @Test
  void rejectsMalformedComponents() throws IOException {
    assertInvalid(
        withVersion(entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_HEADER, new byte[16])), "Snappy");
    final var archive = archiveWithComponents();
    archive.write(entry(Era1Type.TOTAL_DIFFICULTY, new byte[33]));
    assertInvalid(archive.toByteArray(), "size");
  }

  @Test
  void requiresAnIndexThatMatchesTheBlocksRead() throws IOException {
    final var archive = archiveWithComponents();
    archive.write(entry(Era1Type.TOTAL_DIFFICULTY, new byte[32]));
    archive.write(entry(Era1Type.ACCUMULATOR, new byte[32]));
    assertInvalid(archive.toByteArray(), "Truncated");
    for (final byte[] invalid : List.of(new byte[17], index(2), new byte[16])) {
      final var copy = new ByteArrayOutputStream();
      archive.writeTo(copy);
      copy.write(entry(Era1Type.BLOCK_INDEX, invalid));
      assertInvalid(copy.toByteArray(), "index");
    }
  }

  private ByteArrayOutputStream archiveWithComponents() throws IOException {
    final var archive = new ByteArrayOutputStream();
    archive.write(
        withVersion(
            entry(Era1Type.EMPTY, new byte[5]),
            entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_HEADER, compressed(1)),
            entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_BODY, compressed(2)),
            entry(Era1Type.COMPRESSED_EXECUTION_BLOCK_RECEIPTS, compressed(3))));
    return archive;
  }

  private static byte[] withVersion(final byte[]... entries) {
    final var archive = new ByteArrayOutputStream();
    archive.writeBytes(entry(Era1Type.VERSION, new byte[0]));
    for (final var data : entries) {
      archive.writeBytes(data);
    }
    return archive.toByteArray();
  }

  private void assertInvalid(final byte[] data, final String message) {
    assertThatIOException()
        .isThrownBy(() -> reader.read(new ByteArrayInputStream(data), listener))
        .withMessageContaining(message);
  }

  private static byte[] index(final long count) {
    return ByteBuffer.allocate(24)
        .order(ByteOrder.LITTLE_ENDIAN)
        .putLong(8192)
        .putLong(-32)
        .putLong(count)
        .array();
  }

  private static byte[] entry(final Era1Type type, final byte[] payload) {
    return ByteBuffer.allocate(8 + payload.length)
        .order(ByteOrder.LITTLE_ENDIAN)
        .put(type.getTypeCode())
        .putInt(payload.length)
        .putShort((short) 0)
        .put(payload)
        .array();
  }

  private byte[] compressed(final int content) throws IOException {
    final var output = new ByteArrayOutputStream();
    try (var stream = snappy.createFramedOutputStream(output)) {
      stream.write(content);
    }
    return output.toByteArray();
  }
}
