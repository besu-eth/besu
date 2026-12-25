/*
 * Copyright ConsenSys AG.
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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.parameters;

import static java.util.Collections.singletonList;

import org.hyperledger.besu.datatypes.LogTopic;

import java.io.IOException;
import java.util.List;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.google.common.collect.Lists;
import org.apache.tuweni.bytes.Bytes32;
import org.jspecify.annotations.Nullable;

public class TopicsDeserializer extends StdDeserializer<List<List<LogTopic>>> {
  private static final int TOPIC_HEX_LENGTH = 2 + 2 * Bytes32.SIZE;

  public TopicsDeserializer() {
    this(null);
  }

  public TopicsDeserializer(final Class<?> vc) {
    super(vc);
  }

  @Override
  public List<List<LogTopic>> deserialize(
      final JsonParser jsonparser, final DeserializationContext context) throws IOException {
    final JsonNode topicsNode = jsonparser.getCodec().readTree(jsonparser);
    final List<List<LogTopic>> topics = Lists.newArrayList();

    if (!topicsNode.isArray()) {
      topics.add(singletonList(parseTopic(topicsNode)));
    } else {
      for (JsonNode child : topicsNode) {
        if (child.isArray()) {
          final List<LogTopic> childItems = Lists.newArrayList();
          for (JsonNode subChild : child) {
            childItems.add(parseTopic(subChild));
          }
          topics.add(childItems);
        } else {
          topics.add(singletonList(parseTopic(child)));
        }
      }
    }

    return topics;
  }

  private static @Nullable LogTopic parseTopic(final JsonNode node) {
    if (node.isNull()) {
      return null;
    }
    final String value = node.textValue();
    if (value == null || value.length() != TOPIC_HEX_LENGTH || !value.startsWith("0x")) {
      throw new IllegalArgumentException("Expected a 0x-prefixed 32-byte log topic or null");
    }
    return LogTopic.fromHexString(value);
  }
}
