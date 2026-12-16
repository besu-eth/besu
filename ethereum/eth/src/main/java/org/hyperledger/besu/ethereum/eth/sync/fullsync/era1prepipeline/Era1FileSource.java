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

import org.hyperledger.besu.ethereum.eth.sync.fullsync.ArchiveClient;
import org.hyperledger.besu.util.e2store.E2StoreReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.regex.Pattern;

public class Era1FileSource implements Iterator<URI> {
  private static final Pattern ERA1_FILE_PATTERN =
      Pattern.compile("(?:mainnet|sepolia)-(?<fileNumber>\\d{5})-[0-9a-fA-F]{8}\\.era1");
  private static final String ERA1_PATTERN_FILE_NUMBER_GROUP = "fileNumber";

  private final URI era1PathUri;

  private int currentFileNumber;
  private boolean loaded;
  private final Map<Integer, URI> era1DirectoryContentsByFileNumber = new HashMap<>();

  public Era1FileSource(final URI era1PathUri, final long currentHeadBlockNumber) {
    this.era1PathUri = era1PathUri;
    currentFileNumber = (int) (currentHeadBlockNumber / E2StoreReader.MAX_BLOCKS);
  }

  @Override
  public boolean hasNext() {
    load();

    return era1DirectoryContentsByFileNumber.containsKey(currentFileNumber);
  }

  @Override
  public URI next() {
    load();
    return era1DirectoryContentsByFileNumber.get(currentFileNumber++);
  }

  private void load() {
    if (loaded) {
      return;
    }
    try {
      for (final URI uri : ArchiveClient.list(era1PathUri, ERA1_FILE_PATTERN, "ERA1")) {
        final String path = uri.getPath();
        final var matcher = ERA1_FILE_PATTERN.matcher(path.substring(path.lastIndexOf('/') + 1));
        if (matcher.matches()) {
          era1DirectoryContentsByFileNumber.put(
              Integer.parseInt(matcher.group(ERA1_PATTERN_FILE_NUMBER_GROUP)), uri);
        }
      }
      loaded = true;
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to list ERA1 directory", e);
    }
  }
}
