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
package org.hyperledger.besu.ethereum.trie.pathbased.bonsai.trielog;

import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.archive.history.TrieNodeCapture;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.trielogs.TrieLog;

/** Told of each executed block the first time its trie log is saved. */
public interface TrieLogHistoryListener {

  /**
   * Called once per block hash, never on a roll of the head state, so a block that is executed
   * again after a reorg is not reported twice.
   *
   * @param header the block
   * @param trieLog the block's frozen trie log
   * @param capture the trie nodes the block's state root computation loaded and wrote, or null if
   *     {@link #wantsNodeHistory} is false
   */
  void onTrieLogSaved(BlockHeader header, TrieLog trieLog, TrieNodeCapture capture);

  /**
   * Whether the listener keeps trie node history, so that persisting a block captures its nodes. A
   * block's persist does no capture work when this is false.
   *
   * @return true if captures are wanted
   */
  default boolean wantsNodeHistory() {
    return false;
  }
}
