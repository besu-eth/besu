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
package org.hyperledger.besu.ethereum.api.jsonrpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.hyperledger.besu.ethereum.api.tls.TlsClientAuthConfiguration.Builder.aTlsClientAuthConfiguration;
import static org.hyperledger.besu.ethereum.api.tls.TlsConfiguration.Builder.aTlsConfiguration;

import org.hyperledger.besu.ethereum.api.jsonrpc.health.HealthService;
import org.hyperledger.besu.ethereum.api.jsonrpc.internal.methods.JsonRpcMethod;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.methods.WebSocketMethodsFactory;
import org.hyperledger.besu.ethereum.api.jsonrpc.websocket.subscription.SubscriptionManager;
import org.hyperledger.besu.ethereum.api.tls.FileBasedPasswordProvider;
import org.hyperledger.besu.ethereum.api.tls.SelfSignedP12Certificate;
import org.hyperledger.besu.ethereum.api.tls.TlsConfiguration;
import org.hyperledger.besu.ethereum.eth.manager.EthScheduler;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.nat.NatService;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.vertx.core.Vertx;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class EngineJsonRpcServiceTlsClientAuthTest {
  @TempDir private static Path folder;

  private static final SelfSignedP12Certificate JVM_DEFAULT_TRUSTED_CERT =
      SelfSignedP12Certificate.create();

  private final SelfSignedP12Certificate besuCertificate = SelfSignedP12Certificate.create();
  private final SelfSignedP12Certificate trustedClientCertificate =
      SelfSignedP12Certificate.create();

  private Vertx vertx;
  private EngineJsonRpcService engineJsonRpcService;
  private EthScheduler scheduler;
  private String baseUrl;
  private String previousTrustStore;
  private String previousTrustStorePassword;

  @BeforeEach
  public void initServer() throws Exception {
    vertx = Vertx.vertx();

    previousTrustStore =
        System.setProperty(
            "javax.net.ssl.trustStore", JVM_DEFAULT_TRUSTED_CERT.getKeyStoreFile().toString());
    previousTrustStorePassword =
        System.setProperty(
            "javax.net.ssl.trustStorePassword", new String(JVM_DEFAULT_TRUSTED_CERT.getPassword()));

    final JsonRpcConfiguration config = JsonRpcConfiguration.createEngineDefault();
    config.setPort(0);
    config.setHostsAllowlist(List.of("*"));
    config.setAuthenticationEnabled(false);
    config.setTlsConfiguration(createTruststoreOnlyTlsConfiguration());

    final Map<String, JsonRpcMethod> methods =
        new WebSocketMethodsFactory(
                new SubscriptionManager(new NoOpMetricsSystem()), new HashMap<>(), 0)
            .methods();

    scheduler = new EthScheduler(1, 1, 1, new NoOpMetricsSystem());
    engineJsonRpcService =
        new EngineJsonRpcService(
            vertx,
            folder,
            config,
            new NoOpMetricsSystem(),
            new NatService(Optional.empty(), true),
            methods,
            Optional.empty(),
            scheduler,
            Optional.empty(),
            HealthService.ALWAYS_HEALTHY,
            HealthService.ALWAYS_HEALTHY);
    engineJsonRpcService.start().join();
    baseUrl = engineJsonRpcService.url();
  }

  @AfterEach
  public void shutdownServer() {
    restoreProperty("javax.net.ssl.trustStore", previousTrustStore);
    restoreProperty("javax.net.ssl.trustStorePassword", previousTrustStorePassword);

    try {
      if (engineJsonRpcService != null) {
        engineJsonRpcService.stop().join();
      }
    } finally {
      if (scheduler != null) {
        scheduler.stop();
      }
      if (vertx != null) {
        vertx.close().toCompletionStage().toCompletableFuture().join();
      }
    }
  }

  private static void restoreProperty(final String key, final String previousValue) {
    if (previousValue == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, previousValue);
    }
  }

  private Optional<TlsConfiguration> createTruststoreOnlyTlsConfiguration() {
    final Path truststorePath = createTempFile();
    try (FileOutputStream truststoreOutputStream = new FileOutputStream(truststorePath.toFile())) {
      final KeyStore truststore = KeyStore.getInstance("PKCS12");
      truststore.load(null, null);
      truststore.setCertificateEntry(
          "trustedClientCertificate", trustedClientCertificate.getCertificate());
      truststore.store(truststoreOutputStream, trustedClientCertificate.getPassword());
    } catch (final Exception e) {
      throw new RuntimeException("Failed to create truststore", e);
    }

    return Optional.of(
        aTlsConfiguration()
            .withKeyStorePath(besuCertificate.getKeyStoreFile())
            .withKeyStorePasswordSupplier(
                new FileBasedPasswordProvider(createPasswordFile(besuCertificate)))
            .withClientAuthConfiguration(
                aTlsClientAuthConfiguration()
                    .withTruststorePath(truststorePath)
                    .withTruststorePasswordSupplier(
                        new FileBasedPasswordProvider(createPasswordFile(trustedClientCertificate)))
                    .build())
            .build());
  }

  @Test
  public void acceptsClientCertificateInConfiguredTruststore() throws Exception {
    final OkHttpClient client =
        TlsOkHttpClientBuilder.anOkHttpClient()
            .withBesuCertificate(besuCertificate)
            .withOkHttpCertificate(trustedClientCertificate)
            .build();
    try (final Response response = client.newCall(readinessRequest()).execute()) {
      assertThat(response.code()).isEqualTo(200);
    }
  }

  @Test
  public void rejectsClientCertificateTrustedOnlyByJvmDefaultTruststore() {
    final OkHttpClient client =
        TlsOkHttpClientBuilder.anOkHttpClient()
            .withBesuCertificate(besuCertificate)
            .withOkHttpCertificate(JVM_DEFAULT_TRUSTED_CERT)
            .build();
    assertThatIOException().isThrownBy(() -> client.newCall(readinessRequest()).execute().close());
  }

  @Test
  public void rejectsClientCertificateAbsentFromConfiguredTruststore() {
    final OkHttpClient client =
        TlsOkHttpClientBuilder.anOkHttpClient()
            .withBesuCertificate(besuCertificate)
            .withOkHttpCertificate(SelfSignedP12Certificate.create())
            .build();
    assertThatIOException().isThrownBy(() -> client.newCall(readinessRequest()).execute().close());
  }

  private Path createPasswordFile(final SelfSignedP12Certificate certificate) {
    try {
      return Files.writeString(createTempFile(), new String(certificate.getPassword()));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Path createTempFile() {
    try {
      return Files.createTempFile(folder, "newFile", "");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Request readinessRequest() {
    return new Request.Builder().get().url(baseUrl + HealthService.READINESS_PATH).build();
  }
}
