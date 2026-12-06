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
package org.hyperledger.besu.ethereum.eth.sync.snap2.state;

import static org.hyperledger.besu.ethereum.eth.sync.snap2.trie.BranchView.KEY_NIBBLES;

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.ethereum.eth.sync.snap2.state.TrieNodesRequest.NodeRef;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.Accounts;
import org.hyperledger.besu.ethereum.eth.sync.snap2.storage.SyncStateStorage;
import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.BranchView;
import org.hyperledger.besu.ethereum.eth.sync.snap2.trie.BranchView.Child;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.function.Predicate;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds how the persisted state differs from a newer pivot without block access lists, as the
 * snap/1 heal does: the tries of the new root are walked against the tries written for the
 * persisted ranges, and only the nodes that differ are fetched, down to the accounts and slots that
 * changed. Keys outside the persisted ranges are left out, the download fetches them at the new
 * pivot.
 *
 * <p>Each node is seen as a branch (see {@link BranchView}), so that two tries are compared child
 * by child whatever their shapes. Where the trie written lacks a node, as at the edge of a range,
 * the new keys are all fetched and the flat state tells which ones went away.
 *
 * <p>The walk reads the persisted state and writes nothing; the caller keeps it from changing until
 * the outcome is applied. One instance heals once.
 */
final class StateHealer {

  private static final Logger LOG = LoggerFactory.getLogger(StateHealer.class);
  private static final Bytes32 EMPTY_ROOT = Bytes32.wrap(Hash.EMPTY_TRIE_HASH.getBytes());
  // rounds in a row in which no peer served a node, before the heal gives up; each leaves out
  // the peers that lacked the nodes, so the rounds end once no peer is left
  private static final int MAX_EMPTY_ROUNDS = 8;

  /** Fetches nodes at the new root, aligned with the request, null for those not served. */
  @FunctionalInterface
  interface NodeFetcher {
    CompletableFuture<List<Bytes>> fetch(List<NodeRef> nodes);
  }

  /**
   * One trie: the account trie, or the storage trie of an account.
   *
   * @param account the account of a storage trie, null for the account trie
   * @param covered the persisted keys
   * @param oldRootNode the root node of the trie written when it is not stored, as for a storage
   *     still downloading, null otherwise
   * @param newRoot the root of the trie at the new pivot
   */
  private record Trie(Bytes32 account, KeyRangeSet covered, Bytes oldRootNode, Bytes32 newRoot) {}

  /**
   * A location to compare.
   *
   * @param old the child of the persisted trie there, null when empty
   * @param oldUnknown whether the persisted trie lacks the node, so the flat state tells instead
   * @param fresh the child of the new trie there, null when empty
   * @param fetched whether the node of {@code fresh} was just fetched
   * @param reconcile the range whose old keys the flat state tells, null if none
   */
  private record Item(
      Trie trie,
      Bytes location,
      Child old,
      boolean oldUnknown,
      Child fresh,
      boolean fetched,
      Reconcile reconcile) {

    Item withNode(final Bytes node) {
      return new Item(
          trie, location, old, oldUnknown, new Child(fresh.ref(), node), true, reconcile);
    }
  }

  /** A range of a trie whose keys the new trie no longer holds go away, unless seen. */
  private record Reconcile(Trie trie, Bytes location, Set<Bytes32> seen) {}

  private final SyncStateStorage storage;
  private final StateCoverage coverage;
  private final Predicate<Bytes32> trieLeft;
  private final NodeFetcher fetcher;
  private final TrieNodeCache cache;
  private final int batchSize;
  private final Executor executor;
  private final HealedState healed = new HealedState();
  // the walk runs one round at a time, on one thread at a time
  private final ArrayDeque<Item> queue = new ArrayDeque<>();
  private final List<Item> waiting = new ArrayList<>();
  private final List<Reconcile> reconciles = new ArrayList<>();
  // the pending storages the walk brings to the new root, with their new root node once fetched
  private final Map<Trie, Bytes> pendingStorages = new LinkedHashMap<>();
  // filled by the answers
  private final ConcurrentLinkedQueue<Item> answered = new ConcurrentLinkedQueue<>();
  private int emptyRounds;

  /**
   * Creates a heal.
   *
   * @param trieLeft whether the download completed the storage of an account without its trie
   * @param batchSize nodes asked in one request
   * @param executor runs the rounds of the walk
   */
  StateHealer(
      final SyncStateStorage storage,
      final StateCoverage coverage,
      final Predicate<Bytes32> trieLeft,
      final NodeFetcher fetcher,
      final TrieNodeCache cache,
      final int batchSize,
      final Executor executor) {
    this.storage = storage;
    this.coverage = coverage;
    this.trieLeft = trieLeft;
    this.fetcher = fetcher;
    this.cache = cache;
    this.batchSize = batchSize;
    this.executor = executor;
  }

  /**
   * Finds what changed in the persisted ranges between the state roots. Fails with a {@link
   * HealAbortedException} when peers stop serving the nodes.
   */
  CompletableFuture<HealedState> heal(final Bytes32 oldRoot, final Bytes32 newRoot) {
    if (!oldRoot.equals(newRoot) && !coverage.accounts().isEmpty()) {
      queue.add(
          new Item(
              new Trie(null, coverage.accounts(), null, newRoot),
              Bytes.EMPTY,
              BranchView.byHash(oldRoot),
              false,
              BranchView.byHash(newRoot),
              false,
              null));
    }
    return CompletableFuture.supplyAsync(this::round, executor).thenCompose(next -> next);
  }

  // compares what it can, then fetches the nodes it lacks and goes on once they are back
  private CompletableFuture<HealedState> round() {
    for (Item item = answered.poll(); item != null; item = answered.poll()) {
      queue.add(item);
    }
    while (!queue.isEmpty()) {
      process(queue.poll());
    }
    if (waiting.isEmpty()) {
      finish();
      return CompletableFuture.completedFuture(healed);
    }
    LOG.debug(
        "SNAP2 heal round | {} nodes to fetch, {} fetched, {} accounts, {} storage tries",
        waiting.size(),
        healed.fetchedNodes,
        healed.accounts.size(),
        healed.healedStorages);
    // the nodes of a storage share a path set
    waiting.sort(
        Comparator.comparing(
            (Item item) -> item.trie().account(),
            Comparator.nullsFirst(Comparator.naturalOrder())));
    final List<CompletableFuture<Integer>> requests = new ArrayList<>();
    for (int i = 0; i < waiting.size(); i += batchSize) {
      requests.add(fetch(List.copyOf(waiting.subList(i, Math.min(waiting.size(), i + batchSize)))));
    }
    waiting.clear();
    return CompletableFuture.allOf(requests.toArray(CompletableFuture[]::new))
        .thenComposeAsync(
            unused -> {
              final int served = requests.stream().mapToInt(CompletableFuture::join).sum();
              if (served > 0) {
                emptyRounds = 0;
                return round();
              }
              if (++emptyRounds >= MAX_EMPTY_ROUNDS) {
                return CompletableFuture.failedFuture(
                    new HealAbortedException(
                        "no peer served the trie nodes in " + emptyRounds + " rounds"));
              }
              return round();
            },
            executor);
  }

  // asks a batch, the nodes not served going back to the next round; returns how many were served
  private CompletableFuture<Integer> fetch(final List<Item> batch) {
    final List<NodeRef> refs =
        batch.stream()
            .map(item -> new NodeRef(item.trie().account(), item.location(), item.fresh().hash()))
            .toList();
    return fetcher
        .fetch(refs)
        .thenApply(
            nodes -> {
              int served = 0;
              for (int i = 0; i < batch.size(); i++) {
                final Bytes node = nodes.get(i);
                if (node == null) {
                  answered.add(batch.get(i));
                } else {
                  cache.put(refs.get(i).hash(), node);
                  answered.add(batch.get(i).withNode(node));
                  served++;
                }
              }
              return served;
            });
  }

  private void process(final Item item) {
    final Child old = item.old();
    final Child fresh = item.fresh();
    if (fresh == null && (old == null || item.oldUnknown())) {
      // nothing on either side, or a reconcile tells which old keys went away
      return;
    }
    final boolean unchanged =
        !item.oldUnknown() && old != null && fresh != null && old.ref().equals(fresh.ref());
    if (unchanged && !movedDown(item)) {
      return;
    }
    final Trie trie = item.trie();
    final Bytes location = item.location();
    if (!trie.covered().intersects(BranchView.firstKey(location), BranchView.lastKey(location))) {
      return;
    }
    if (unchanged) {
      // same subtrie, but the new trie stores its top node here, not inside the node above
      healed.nodes.add(new HealedState.Node(trie.account(), location, fresh.hash(), old.node()));
      return;
    }
    if (fresh == null) {
      // every persisted key below went away
      reconciles.add(new Reconcile(trie, location, Set.of()));
      return;
    }
    final Bytes newNode = newNode(item);
    if (newNode == null) {
      waiting.add(item);
      return;
    }
    boolean oldUnknown = item.oldUnknown();
    Reconcile reconcile = item.reconcile();
    Bytes oldNode = null;
    if (!oldUnknown && old != null) {
      oldNode = old.node() != null ? old.node() : persistedNode(trie, location, old.hash());
      if (oldNode == null) {
        // not written: no persisted key below, or the flat state tells
        oldUnknown = true;
        reconcile = new Reconcile(trie, location, new HashSet<>());
        reconciles.add(reconcile);
      }
    }
    if (location.size() == KEY_NIBBLES) {
      leaf(trie, location, oldUnknown, oldNode, newNode, reconcile);
      return;
    }
    final Child[] newChildren = BranchView.children(newNode);
    final Child[] oldChildren =
        oldUnknown || oldNode == null ? new Child[16] : BranchView.children(oldNode);
    for (int i = 0; i < 16; i++) {
      queue.add(
          new Item(
              trie,
              Bytes.concatenate(location, Bytes.of(i)),
              oldChildren[i],
              oldUnknown,
              newChildren[i],
              false,
              reconcile));
    }
  }

  // the old child is the rest of an extension or a leaf above, the new one a node of a branch
  private static boolean movedDown(final Item item) {
    final Child old = item.old();
    final Child fresh = item.fresh();
    return !item.location().isEmpty()
        && old.node() != null
        && old.hash() != null
        && fresh.node() == null;
  }

  // the node of the new trie, known or fetched, null until fetched
  private Bytes newNode(final Item item) {
    final Child fresh = item.fresh();
    if (fresh.node() != null) {
      if (item.fetched()) {
        keep(item.trie(), item.location(), fresh.hash(), fresh.node());
      }
      return fresh.node();
    }
    final Bytes cached = cache.get(fresh.hash());
    if (cached != null) {
      keep(item.trie(), item.location(), fresh.hash(), cached);
    }
    return cached;
  }

  // a node of the new trie, written with the outcome
  private void keep(final Trie trie, final Bytes location, final Bytes32 hash, final Bytes node) {
    healed.fetchedNodes++;
    healed.fetchedBytes += node.size();
    if (trie.account() != null && location.isEmpty()) {
      if (pendingStorages.containsKey(trie)) {
        // a pending storage keeps its root node until complete
        pendingStorages.put(trie, node);
      } else {
        healed.storageRoots.add(new HealedState.Node(trie.account(), location, hash, node));
      }
      return;
    }
    healed.nodes.add(new HealedState.Node(trie.account(), location, hash, node));
  }

  private Bytes persistedNode(final Trie trie, final Bytes location, final Bytes32 hash) {
    if (location.isEmpty() && trie.oldRootNode() != null) {
      return BranchView.hash(trie.oldRootNode()).equals(hash) ? trie.oldRootNode() : null;
    }
    final Optional<Bytes> node =
        trie.account() == null
            ? storage.accountTrieNode(location, hash)
            : storage.storageTrieNode(trie.account(), location, hash);
    return node.orElse(null);
  }

  private void leaf(
      final Trie trie,
      final Bytes location,
      final boolean oldUnknown,
      final Bytes oldNode,
      final Bytes newNode,
      final Reconcile reconcile) {
    final Bytes32 key = BranchView.key(location);
    if (!trie.covered().contains(key)) {
      return;
    }
    final Bytes newValue = newNode == null ? null : BranchView.leafValue(newNode);
    if (reconcile != null && newValue != null) {
      reconcile.seen().add(key);
    }
    if (trie.account() == null) {
      final Bytes oldValue;
      if (oldUnknown) {
        oldValue = storage.getAccount(key).orElse(null);
      } else {
        oldValue = oldNode == null ? null : BranchView.leafValue(oldNode);
      }
      account(key, oldValue, newValue);
    } else {
      final Bytes32 oldValue;
      if (oldUnknown) {
        oldValue = flatSlot(trie.account(), key);
      } else {
        oldValue = oldNode == null ? null : slotValue(BranchView.leafValue(oldNode));
      }
      final Bytes32 value = newValue == null ? null : slotValue(newValue);
      if (!Objects.equals(oldValue, value)) {
        healed.putSlot(trie.account(), key.copy(), value);
      }
    }
  }

  private void account(final Bytes32 key, final Bytes oldValue, final Bytes newValue) {
    if (Objects.equals(oldValue, newValue)) {
      return;
    }
    final Bytes32 account = key.copy();
    if (newValue == null) {
      removeAccount(account);
      return;
    }
    healed.accounts.put(account, newValue);
    final PatriciaTrieAccountValue updated = Accounts.decode(newValue);
    final PatriciaTrieAccountValue previous = oldValue == null ? null : Accounts.decode(oldValue);
    if (!updated.getCodeHash().equals(Hash.EMPTY)
        && (previous == null || !previous.getCodeHash().equals(updated.getCodeHash()))) {
      healed.codeHashes.add(Bytes32.wrap(updated.getCodeHash().getBytes()));
    }
    final Bytes32 newRoot = Bytes32.wrap(updated.getStorageRoot().getBytes());
    final Bytes32 oldRoot =
        previous == null ? EMPTY_ROOT : Bytes32.wrap(previous.getStorageRoot().getBytes());
    if (newRoot.equals(oldRoot)) {
      return;
    }
    if (newRoot.equals(EMPTY_ROOT)) {
      healed.droppedStorages.add(account);
      return;
    }
    if (previous == null || oldRoot.equals(EMPTY_ROOT)) {
      // slots written lately, faster by ranges than node by node
      healed.newStorages.put(account, newRoot);
      return;
    }
    final StorageTask task = coverage.storageTask(account);
    if (task != null) {
      healPending(account, task, oldRoot, newRoot);
    } else if (!trieLeft.test(account) && storage.hasStorageTrie(account, oldRoot)) {
      healStorage(new Trie(account, KeyRangeSet.full(), null, newRoot), oldRoot);
    } else {
      downloadAgain(account, newRoot);
    }
  }

  // the persisted slot ranges of a storage still downloading, with the trie written for them
  private void healPending(
      final Bytes32 account, final StorageTask task, final Bytes32 oldRoot, final Bytes32 newRoot) {
    if (task.covered().isEmpty()) {
      healed.rebases.put(account, new HealedState.Rebase(newRoot, null));
      return;
    }
    final Optional<Bytes> rootNode = task.partialRootNode();
    if (rootNode.isEmpty() || !task.hasTrieAt(oldRoot)) {
      downloadAgain(account, newRoot);
      return;
    }
    final Trie trie = new Trie(account, task.covered(), rootNode.get(), newRoot);
    pendingStorages.put(trie, null);
    healStorage(trie, oldRoot);
  }

  private void healStorage(final Trie trie, final Bytes32 oldRoot) {
    healed.healedStorages++;
    queue.add(
        new Item(
            trie,
            Bytes.EMPTY,
            new Child(BranchView.byHash(oldRoot).ref(), trie.oldRootNode()),
            false,
            BranchView.byHash(trie.newRoot()),
            false,
            null));
  }

  private void removeAccount(final Bytes32 account) {
    healed.accounts.remove(account);
    healed.removedAccounts.add(account);
    healed.droppedStorages.add(account);
  }

  private void downloadAgain(final Bytes32 account, final Bytes32 newRoot) {
    healed.droppedStorages.add(account);
    healed.newStorages.put(account, newRoot);
  }

  // the old keys of each reconciled range that the new trie no longer holds go away
  private void finish() {
    for (final Reconcile reconcile : reconciles) {
      final Trie trie = reconcile.trie();
      final Bytes location = reconcile.location();
      for (final KeyRangeSet.Range part :
          trie.covered().within(BranchView.firstKey(location), BranchView.lastKey(location))) {
        if (trie.account() == null) {
          final List<Bytes32> gone = new ArrayList<>();
          storage.scan(
              part.from(),
              part.to(),
              new SyncStateStorage.ScanVisitor() {
                @Override
                public boolean onAccount(final Bytes32 accountHash, final Bytes account) {
                  if (!reconcile.seen().contains(accountHash)) {
                    gone.add(accountHash.copy());
                  }
                  return false;
                }

                @Override
                public void onSlot(
                    final Bytes32 accountHash, final Bytes32 slotHash, final Bytes value) {}
              });
          gone.forEach(this::removeAccount);
        } else {
          storage.scanStorage(
              trie.account(),
              part.from(),
              part.to(),
              (slot, value) -> {
                if (!reconcile.seen().contains(slot)) {
                  healed.putSlot(trie.account(), slot.copy(), null);
                }
              });
        }
      }
    }
    pendingStorages.forEach(
        (trie, rootNode) ->
            healed.rebases.put(trie.account(), new HealedState.Rebase(trie.newRoot(), rootNode)));
  }

  private Bytes32 flatSlot(final Bytes32 account, final Bytes32 slot) {
    final Bytes32[] value = {null};
    storage.scanStorage(account, slot, slot, (key, stored) -> value[0] = Bytes32.leftPad(stored));
    return value[0];
  }

  private static Bytes32 slotValue(final Bytes leafValue) {
    return Bytes32.leftPad(RLP.decodeOne(leafValue));
  }
}
