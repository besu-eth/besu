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
package org.hyperledger.besu.ethereum.eth.sync.fullsync;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import com.google.common.io.CountingInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Lists and reads local or HTTP archives. HTTP retries always restart at the first byte. */
public final class ArchiveClient {
  private static final Logger LOG = LoggerFactory.getLogger(ArchiveClient.class);
  private static final int MAX_LISTING_SIZE = 8 * 1024 * 1024;
  private static final int MAX_ATTEMPTS = 3;
  private static final Pattern LINK =
      Pattern.compile("<a\\b[^<>]*\\shref\\s*=\\s*[\"']([^\"'<>]+)[\"']", Pattern.CASE_INSENSITIVE);

  private ArchiveClient() {}

  /** Accept only plain filenames matching the format, never links to a different path or host. */
  public static List<URI> list(final URI directory, final Pattern fileName, final String format)
      throws IOException {
    if ("file".equals(directory.getScheme())) {
      try (var files = Files.list(Path.of(directory))) {
        return files
            .filter(Files::isRegularFile)
            .filter(path -> fileName.matcher(path.getFileName().toString()).matches())
            .map(Path::toUri)
            .toList();
      }
    }
    if (directory.isOpaque() || !directory.getRawPath().endsWith("/")) {
      throw new IllegalArgumentException(format + " HTTP directory URI must end with /");
    }
    return read(
        directory,
        format + " directory",
        (input, expected) -> {
          final byte[] data = input.readNBytes(MAX_LISTING_SIZE + 1);
          if (data.length > MAX_LISTING_SIZE) {
            throw new IOException(format + " directory listing exceeds size limit");
          }
          final List<URI> result = new ArrayList<>();
          final var links = LINK.matcher(new String(data, StandardCharsets.UTF_8));
          while (links.find()) {
            final String link = links.group(1);
            if (fileName.matcher(link).matches()) {
              result.add(directory.resolve(link));
            }
          }
          return result;
        });
  }

  /** Reads a fresh stream on each attempt. The size is negative if the server omitted it. */
  @FunctionalInterface
  public interface Reader<T> {
    T read(InputStream input, long size) throws IOException;
  }

  public static <T> T read(final URI uri, final String description, final Reader<T> reader)
      throws IOException {
    if ("file".equals(uri.getScheme())) {
      final Path path = Path.of(uri);
      try (var input = Files.newInputStream(path)) {
        return reader.read(input, Files.size(path));
      }
    }
    if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())) {
      throw new IllegalArgumentException("Unsupported archive URI scheme");
    }
    for (int attempt = 1; ; attempt++) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedIOException("Archive request interrupted");
      }
      try {
        return request(uri, description, reader);
      } catch (SocketException | SocketTimeoutException | RetryableHttpException e) {
        if (attempt == MAX_ATTEMPTS || Thread.currentThread().isInterrupted()) {
          throw e;
        }
        // Never include the source URL, which may contain a private path.
        LOG.warn(
            "{} request failed (attempt {}/{}): {}. Retrying.",
            description,
            attempt,
            MAX_ATTEMPTS,
            e instanceof RetryableHttpException ? e.getMessage() : e.getClass().getSimpleName());
        try {
          Thread.sleep(250L * attempt);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Archive retry interrupted");
        }
      }
    }
  }

  private static <T> T request(final URI uri, final String description, final Reader<T> reader)
      throws IOException {
    final HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection();
    connection.setConnectTimeout(30000);
    connection.setReadTimeout(60000);
    connection.setInstanceFollowRedirects(false);
    try {
      final int status = connection.getResponseCode();
      if (status == 408 || status == 429 || status >= 500) {
        throw new RetryableHttpException(description + " returned HTTP " + status);
      }
      if (status != HttpURLConnection.HTTP_OK) {
        throw new IOException(description + " returned HTTP " + status);
      }
      final long expected = connection.getContentLengthLong();
      try (var input = new CountingInputStream(new ResponseStream(connection.getInputStream()))) {
        final T result = reader.read(input, expected);
        if (expected >= 0 && input.getCount() != expected) {
          throw new RetryableHttpException("Truncated " + description);
        }
        return result;
      }
    } finally {
      connection.disconnect();
    }
  }

  // A short HTTP response can surface as a plain IOException. Only retry transport errors,
  // leaving decoding and local file failures to the caller.
  private static final class ResponseStream extends FilterInputStream {
    private ResponseStream(final InputStream input) {
      super(input);
    }

    @Override
    public int read() throws IOException {
      try {
        return in.read();
      } catch (IOException e) {
        throw new RetryableHttpException(e);
      }
    }

    @Override
    public int read(final byte[] buffer, final int offset, final int length) throws IOException {
      try {
        return in.read(buffer, offset, length);
      } catch (IOException e) {
        throw new RetryableHttpException(e);
      }
    }
  }

  private static final class RetryableHttpException extends IOException {
    private RetryableHttpException(final IOException cause) {
      super("Response read failed (" + cause.getClass().getSimpleName() + ")", cause);
    }

    private RetryableHttpException(final String message) {
      super(message);
    }
  }
}
