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
package org.hyperledger.besu.tests.acceptance.plugins;

import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.plugin.BesuPlugin;
import org.hyperledger.besu.plugin.ServiceManager;
import org.hyperledger.besu.plugin.services.AsyncSubscription;
import org.hyperledger.besu.plugin.services.PicoCLIOptions;
import org.hyperledger.besu.plugin.services.Subscription;
import org.hyperledger.besu.plugin.services.transactionpool.TransactionPoolService;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.auto.service.AutoService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

/**
 * Subscribes to transaction events through {@link TransactionPoolService}.
 *
 * <p>The transaction added listener writes a {@code subscribedTx.<n>} file for each added
 * transaction.
 *
 * <p>When {@code --plugin-tx-pool-subscription-test-ordering-group-enabled} is set, the plugin also
 * subscribes a held added listener, and a dropped listener that joins its ordering group. The held
 * listener waits until the {@code releaseOrderedListeners} file exists before handling each event,
 * so the events of its group stay queued meanwhile, while the first listener, which has a queue of
 * its own, keeps receiving its events. Both listeners of the group append their events, in the
 * order they receive them, to the {@code orderedEvents} file, as {@code added <hash>} and {@code
 * dropped <hash> <reason>} lines. The {@code orderingGroups} file records the ordering group of
 * each listener.
 */
@AutoService(BesuPlugin.class)
public class TestTransactionPoolSubscriptionPlugin implements BesuPlugin {
  private static final Logger LOG =
      LoggerFactory.getLogger(TestTransactionPoolSubscriptionPlugin.class);
  private static final long RELEASE_POLL_MILLIS = 100;
  private static final long RELEASE_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(2);

  @CommandLine.Option(names = "--plugin-tx-pool-subscription-test-ordering-group-enabled")
  boolean orderingGroupEnabled = false;

  private ServiceManager context;
  private final List<Subscription> subscriptions = new ArrayList<>();
  private final AtomicInteger transactionCounter = new AtomicInteger();
  private volatile boolean stopped;
  private File callbackDir;

  @Override
  public void register(final ServiceManager context) {
    this.context = context;
    context
        .getService(PicoCLIOptions.class)
        .orElseThrow()
        .addPicoCLIOptions("tx-pool-subscription", this);
    callbackDir = new File(System.getProperty("besu.plugins.dir", "plugins"));
  }

  @Override
  public void start() {
    stopped = false;
    final Optional<TransactionPoolService> service =
        context.getService(TransactionPoolService.class);
    service.ifPresent(this::subscribe);
    LOG.info("Subscribed to transaction added: {}", service.isPresent());
  }

  private void subscribe(final TransactionPoolService service) {
    final AsyncSubscription transactionAdded =
        service.subscribeTransactionAdded(this::onTransactionAdded);
    subscriptions.add(transactionAdded);

    if (orderingGroupEnabled) {
      final AsyncSubscription orderedAdded =
          service.subscribeTransactionAdded(this::onOrderedTransactionAdded);
      subscriptions.add(orderedAdded);
      final AsyncSubscription orderedDropped =
          service.subscribeTransactionDropped(
              this::onOrderedTransactionDropped, orderedAdded.orderingGroup());
      subscriptions.add(orderedDropped);
      LOG.info(
          "Subscribed the ordered listeners to ordering group {}", orderedAdded.orderingGroup());
      writeCallbackFile(
          "orderingGroups",
          List.of(
              "transactionAdded=" + transactionAdded.orderingGroup().id(),
              "orderedAdded=" + orderedAdded.orderingGroup().id(),
              "orderedDropped=" + orderedDropped.orderingGroup().id()));
    }
  }

  @Override
  public void stop() {
    stopped = true;
    subscriptions.forEach(Subscription::close);
    subscriptions.clear();
  }

  private void onTransactionAdded(final Transaction transaction) {
    final int count = transactionCounter.incrementAndGet();
    LOG.info("Transaction added via subscription (seen {}) - {}", count, transaction.getHash());
    writeCallbackFile(
        "subscribedTx." + count, Collections.singletonList(transaction.getHash().toHexString()));
  }

  private void onOrderedTransactionAdded(final Transaction transaction) {
    awaitRelease();
    appendOrderedEvent("added " + transaction.getHash().toHexString());
  }

  private void onOrderedTransactionDropped(final Transaction transaction, final String reason) {
    appendOrderedEvent("dropped " + transaction.getHash().toHexString() + " " + reason);
  }

  private void awaitRelease() {
    final File releaseFile = new File(callbackDir, "releaseOrderedListeners");
    final long deadline = System.nanoTime() + RELEASE_TIMEOUT_NANOS;
    while (!releaseFile.exists() && !stopped && System.nanoTime() < deadline) {
      try {
        Thread.sleep(RELEASE_POLL_MILLIS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private void appendOrderedEvent(final String event) {
    LOG.info("Ordered transaction event: {}", event);
    try {
      final File eventsFile = ensureCallbackFile("orderedEvents");
      Files.writeString(
          eventsFile.toPath(),
          event + System.lineSeparator(),
          StandardCharsets.UTF_8,
          StandardOpenOption.CREATE,
          StandardOpenOption.APPEND);
    } catch (final IOException ioe) {
      throw new RuntimeException(ioe);
    }
  }

  private void writeCallbackFile(final String name, final List<String> lines) {
    try {
      Files.write(ensureCallbackFile(name).toPath(), lines);
    } catch (final IOException ioe) {
      throw new RuntimeException(ioe);
    }
  }

  private File ensureCallbackFile(final String name) {
    final File callbackFile = new File(callbackDir, name);
    if (!callbackFile.getParentFile().exists()) {
      callbackFile.getParentFile().mkdirs();
      callbackFile.getParentFile().deleteOnExit();
    }
    callbackFile.deleteOnExit();
    return callbackFile;
  }
}
