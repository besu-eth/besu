/*
 * Copyright contributors to Hyperledger Besu.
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
package org.hyperledger.besu.tests.acceptance.dsl.node;

import static org.hyperledger.besu.controller.BesuController.DATABASE_PATH;

import org.hyperledger.besu.Runner;
import org.hyperledger.besu.RunnerBuilder;
import org.hyperledger.besu.chainexport.Era1AccumulatorFactory;
import org.hyperledger.besu.chainexport.Era1BlockExporter;
import org.hyperledger.besu.chainexport.Era1BlockIndexConverter;
import org.hyperledger.besu.chainexport.Era1FileWriterFactory;
import org.hyperledger.besu.chainexport.RlpBlockExporter;
import org.hyperledger.besu.chainimport.Era1BlockImporter;
import org.hyperledger.besu.chainimport.JsonBlockImporter;
import org.hyperledger.besu.chainimport.RlpBlockImporter;
import org.hyperledger.besu.cli.BesuCommand;
import org.hyperledger.besu.cli.config.EthNetworkConfig;
import org.hyperledger.besu.components.BesuComponent;
import org.hyperledger.besu.config.CheckpointConfigOptions;
import org.hyperledger.besu.config.GenesisConfig;
import org.hyperledger.besu.config.NetworkDefinition;
import org.hyperledger.besu.controller.BesuController;
import org.hyperledger.besu.controller.BesuControllerBuilder;
import org.hyperledger.besu.crypto.KeyPairUtil;
import org.hyperledger.besu.cryptoservices.KeyPairSecurityModule;
import org.hyperledger.besu.cryptoservices.NodeKey;
import org.hyperledger.besu.cryptoservices.pluginadapter.SecurityModuleServiceImpl;
import org.hyperledger.besu.ethereum.api.ApiConfiguration;
import org.hyperledger.besu.ethereum.api.graphql.GraphQLConfiguration;
import org.hyperledger.besu.ethereum.api.jsonrpc.InProcessRpcConfiguration;
import org.hyperledger.besu.ethereum.api.pluginadapter.HealthCheckServiceImpl;
import org.hyperledger.besu.ethereum.api.pluginadapter.RpcEndpointRegistryImpl;
import org.hyperledger.besu.ethereum.blockcreation.pluginadapter.TransactionSelectionServiceImpl;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.core.ImmutableMiningConfiguration;
import org.hyperledger.besu.ethereum.core.MiningConfiguration;
import org.hyperledger.besu.ethereum.core.encoding.BlockBodyEncoder;
import org.hyperledger.besu.ethereum.core.encoding.BlockHeaderEncoder;
import org.hyperledger.besu.ethereum.core.encoding.receipt.TransactionReceiptEncoder;
import org.hyperledger.besu.ethereum.core.plugins.ImmutablePluginConfiguration;
import org.hyperledger.besu.ethereum.core.plugins.PluginInfo;
import org.hyperledger.besu.ethereum.eth.EthProtocolConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.SynchronizerConfiguration;
import org.hyperledger.besu.ethereum.eth.sync.common.checkpoint.Checkpoint;
import org.hyperledger.besu.ethereum.eth.transactions.BlobCacheModule;
import org.hyperledger.besu.ethereum.eth.transactions.ImmutableTransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.TransactionPoolConfiguration;
import org.hyperledger.besu.ethereum.eth.transactions.pluginadapter.TransactionPoolValidatorServiceImpl;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSchedule;
import org.hyperledger.besu.ethereum.mainnet.pluginadapter.TransactionValidatorServiceImpl;
import org.hyperledger.besu.ethereum.p2p.peers.EnodeURLImpl;
import org.hyperledger.besu.ethereum.permissioning.pluginadapter.PermissioningServiceImpl;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueStorageProvider;
import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueStorageProviderBuilder;
import org.hyperledger.besu.ethereum.transaction.TransactionSimulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.code.BonsaiCodeCacheModule;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.preload.BonsaiCachedMerkleTrieLoaderModule;
import org.hyperledger.besu.ethereum.worldstate.DataStorageConfiguration;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.metrics.MetricCategoryRegistryImpl;
import org.hyperledger.besu.metrics.MetricsSystemModule;
import org.hyperledger.besu.metrics.ObservableMetricsSystem;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.metrics.prometheus.MetricsConfiguration;
import org.hyperledger.besu.plugin.CoreConfiguration;
import org.hyperledger.besu.plugin.rpc.RpcConfiguration;
import org.hyperledger.besu.plugin.services.BesuConfiguration;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.health.LivenessCheckPlugin;
import org.hyperledger.besu.plugin.services.health.ReadinessCheckPlugin;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageFactory;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBPlugin;
import org.hyperledger.besu.plugin.storage.StorageConfiguration;
import org.hyperledger.besu.services.BesuConfigurationImpl;
import org.hyperledger.besu.services.BesuPluginContextImpl;
import org.hyperledger.besu.services.BesuPluginServiceRegistrar;
import org.hyperledger.besu.services.PicoCLIOptionsImpl;
import org.hyperledger.besu.services.StorageServiceImpl;
import org.hyperledger.besu.services.SubProtocolServiceImpl;
import org.hyperledger.besu.services.kvstore.InMemoryStoragePlugin;
import org.hyperledger.besu.util.io.OutputStreamFactory;
import org.hyperledger.besu.util.snappy.SnappyFactory;

import java.io.File;
import java.net.URI;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import javax.inject.Inject;
import javax.inject.Named;
import javax.inject.Singleton;

import dagger.Component;
import dagger.Module;
import dagger.Provides;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;

public class ThreadBesuNodeRunner implements BesuNodeRunner {

  private static final Logger LOG = LoggerFactory.getLogger(ThreadBesuNodeRunner.class);
  private final Map<String, Runner> besuRunners = new HashMap<>();

  private final Map<Node, BesuPluginContextImpl> besuPluginContextMap = new ConcurrentHashMap<>();

  private final VertxOptions vertxOptions;

  /** Instantiates a new Thread besu node runner with default Vertx options. */
  public ThreadBesuNodeRunner() {
    this(new VertxOptions());
  }

  /**
   * Instantiates a new Thread besu node runner.
   *
   * <p>Each started node gets its own Vertx instance created from these options, since the node's
   * Runner closes its Vertx on shutdown. Use smaller thread pools to reduce thread usage when
   * running many nodes or tests in parallel.
   *
   * @param vertxOptions the Vertx options used to create each node's Vertx instance
   */
  public ThreadBesuNodeRunner(final VertxOptions vertxOptions) {
    this.vertxOptions = new VertxOptions(vertxOptions);
  }

  @Override
  public void startNode(final BesuNode node) {

    if (MDC.get("node") != null) {
      LOG.error("ThreadContext node is already set to {}", MDC.get("node"));
    }
    MDC.put("node", node.getName());

    if (!node.getRunCommand().isEmpty()) {
      throw new UnsupportedOperationException("commands are not supported with thread runner");
    }

    BesuNodeProviderModule module = new BesuNodeProviderModule(node);
    AcceptanceTestBesuComponent component =
        DaggerThreadBesuNodeRunner_AcceptanceTestBesuComponent.builder()
            .besuNodeProviderModule(module)
            .build();

    final Path dataDir = node.homeDirectory();
    final PermissioningServiceImpl permissioningService = new PermissioningServiceImpl();

    GlobalOpenTelemetry.resetForTest();
    final ObservableMetricsSystem metricsSystem =
        (ObservableMetricsSystem) component.getMetricsSystem();
    final List<EnodeURLImpl> bootnodes =
        node.getConfiguration().getBootnodes().stream()
            .filter(b -> b.startsWith("enode://"))
            .map(b -> EnodeURLImpl.fromURI(URI.create(b)))
            .toList();

    final EthNetworkConfig.Builder networkConfigBuilder = component.ethNetworkConfigBuilder();
    networkConfigBuilder.setEnodeBootNodes(bootnodes);
    node.getConfiguration()
        .getGenesisConfig()
        .map(GenesisConfig::fromConfig)
        .ifPresent(networkConfigBuilder::setGenesisConfig);
    final EthNetworkConfig ethNetworkConfig = networkConfigBuilder.build();
    final BesuControllerBuilder builder = component.besuControllerBuilder();
    builder.networkConfiguration(node.getNetworkingConfiguration());

    builder.dataDirectory(dataDir);
    builder.nodeKey(new NodeKey(new KeyPairSecurityModule(KeyPairUtil.loadKeyPair(dataDir))));

    node.getGenesisConfig().map(GenesisConfig::fromConfig).ifPresent(builder::genesisConfig);

    final BesuPluginContextImpl besuPluginContext =
        besuPluginContextMap.computeIfAbsent(node, n -> component.getBesuPluginContext());

    builder.besuComponent(component);

    final BesuController besuController = component.besuController();
    InProcessRpcConfiguration inProcessRpcConfiguration = node.inProcessRpcConfiguration();

    final RunnerBuilder runnerBuilder = new RunnerBuilder();
    runnerBuilder.permissioningConfiguration(node.getPermissioningConfiguration());
    runnerBuilder.apiConfiguration(node.getApiConfiguration());

    runnerBuilder
        .vertx(Vertx.vertx(vertxOptions))
        .besuController(besuController)
        .ethNetworkConfig(ethNetworkConfig)
        .discoveryEnabled(node.isDiscoveryEnabled())
        .p2pAdvertisedHost(node.getHostName())
        .p2pListenPort(0)
        .networkingConfiguration(node.getNetworkingConfiguration())
        .jsonRpcConfiguration(node.jsonRpcConfiguration())
        .webSocketConfiguration(node.webSocketConfiguration())
        .jsonRpcIpcConfiguration(node.jsonRpcIpcConfiguration())
        .dataDir(node.homeDirectory())
        .metricsSystem(metricsSystem)
        .permissioningService(permissioningService)
        .metricsConfiguration(node.getMetricsConfiguration())
        .p2pEnabled(node.isP2pEnabled())
        .graphQLConfiguration(GraphQLConfiguration.createDefault())
        .staticNodes(node.getStaticNodes().stream().map(EnodeURLImpl::fromString).toList())
        .besuPluginContext(besuPluginContext)
        .autoLogBloomCaching(false)
        .storageProvider(besuController.getStorageProvider())
        .rpcEndpointRegistry(component.rpcEndpointRegistry())
        .healthCheckService(component.healthCheckService())
        .inProcessRpcConfiguration(inProcessRpcConfiguration)
        .transactionValidatorService(component.getTransactionValidatorService());
    node.engineRpcConfiguration().ifPresent(runnerBuilder::engineJsonRpcConfiguration);
    final Runner runner = runnerBuilder.build();

    BesuPluginServiceRegistrar.registerStartServices(
        besuPluginContext,
        besuController,
        runner,
        metricsSystem,
        besuController.getMiningParameters(),
        inProcessRpcConfiguration.isEnabled());

    try {
      besuPluginContext.startPlugins();

      runner.startExternalServices();

      runner.startEthereumMainLoop();

      BesuPluginServiceRegistrar.registerRunningServices(besuPluginContext, besuController, runner);
      besuPluginContext.afterMainLoop();
    } catch (final Exception | LinkageError e) {
      // as BesuCommand.initialProcess(): the plugins that started do not outlive a failed start
      besuPluginContext.stopPluginsForRestart();
      throw e;
    }

    besuRunners.put(node.getName(), runner);
    MDC.remove("node");
  }

  @Override
  public void stopNode(final BesuNode node) {
    // the order of BesuCommand's shutdown hook: plugins, then the runner, then the class loader
    final BesuPluginContextImpl pluginContext = besuPluginContextMap.remove(node);
    if (pluginContext != null) {
      pluginContext.stopPlugins();
    }
    try {
      node.stop();
      killRunner(node.getName());
    } finally {
      if (pluginContext != null) {
        pluginContext.closePluginClassLoader();
      }
    }
  }

  @Override
  public void shutdown() {
    final List<BesuPluginContextImpl> pluginContexts =
        new ArrayList<>(besuPluginContextMap.values());
    besuPluginContextMap.clear();
    pluginContexts.forEach(BesuPluginContextImpl::stopPlugins);

    // iterate over a copy of the set so that besuRunner can be updated when a runner is killed
    new HashSet<>(besuRunners.keySet()).forEach(this::killRunner);

    pluginContexts.forEach(BesuPluginContextImpl::closePluginClassLoader);
  }

  @Override
  public boolean isActive(final String nodeName) {
    return besuRunners.containsKey(nodeName);
  }

  private void killRunner(final String name) {
    LOG.info("Killing " + name + " runner");

    if (besuRunners.containsKey(name)) {
      try {
        besuRunners.get(name).close();
        besuRunners.remove(name);
      } catch (final Exception e) {
        throw new RuntimeException("Error shutting down node " + name, e);
      }
    } else {
      LOG.error("There was a request to kill an unknown node: {}", name);
    }
  }

  @Override
  public void startConsoleCapture() {
    throw new RuntimeException("Console contents can only be captured in process execution");
  }

  @Override
  public String getConsoleContents() {
    throw new RuntimeException("Console contents can only be captured in process execution");
  }

  @Override
  public String peekConsoleContents() {
    throw new RuntimeException("Console contents can only be captured in process execution");
  }

  @Module
  @SuppressWarnings("CloseableProvides")
  static class BesuNodeProviderModule {

    private final BesuNode toProvide;

    public BesuNodeProviderModule(final BesuNode toProvide) {
      this.toProvide = toProvide;
    }

    @Provides
    @Singleton
    MetricsConfiguration provideMetricsConfiguration() {
      if (toProvide.getMetricsConfiguration() != null) {
        return toProvide.getMetricsConfiguration();
      } else {
        return MetricsConfiguration.builder().build();
      }
    }

    @Provides
    public BesuNode provideBesuNodeRunner() {
      return toProvide;
    }

    @Provides
    @Named("ExtraCLIOptions")
    public List<String> provideExtraCLIOptions() {
      return toProvide.getExtraCLIOptions();
    }

    @Provides
    @Named("RequestedPlugins")
    public List<String> provideRequestedPlugins() {
      return toProvide.getRequestedPlugins();
    }

    @Provides
    Path provideDataDir() {
      return toProvide.homeDirectory();
    }

    @Provides
    @Singleton
    RpcEndpointRegistryImpl provideRpcEndpointRegistry(
        final BesuPluginContextImpl besuPluginContext) {
      return new RpcEndpointRegistryImpl(
          besuPluginContext::isRegistering,
          besuPluginContext::currentRegistrant,
          besuPluginContext::isRunning);
    }

    @Provides
    @Singleton
    HealthCheckServiceImpl provideHealthCheckService(
        final BesuPluginContextImpl besuPluginContext) {
      return new HealthCheckServiceImpl(
          besuPluginContext::isRegistering, besuPluginContext::currentRegistrant);
    }

    @Provides
    @Singleton
    SubProtocolServiceImpl provideSubProtocolService(
        final BesuPluginContextImpl besuPluginContext) {
      return new SubProtocolServiceImpl(
          besuPluginContext::isRegistering, besuPluginContext::currentRegistrant);
    }

    @Provides
    @Singleton
    StorageServiceImpl provideStorageService(final BesuPluginContextImpl besuPluginContext) {
      return new StorageServiceImpl(
          besuPluginContext::isRegistering, besuPluginContext::currentRegistrant);
    }

    @Provides
    @Singleton
    SecurityModuleServiceImpl provideSecurityModuleService(
        final BesuPluginContextImpl besuPluginContext) {
      return new SecurityModuleServiceImpl(
          besuPluginContext::isRegistering, besuPluginContext::currentRegistrant);
    }

    @Provides
    @Singleton
    PermissioningServiceImpl providePermissioningService(
        final BesuPluginContextImpl besuPluginContext) {
      return new PermissioningServiceImpl(besuPluginContext::isRegistering);
    }

    @Provides
    @Singleton
    Blockchain provideBlockchain(final BesuController besuController) {
      return besuController.getProtocolContext().getBlockchain();
    }

    @Provides
    @SuppressWarnings("CloseableProvides")
    WorldStateArchive provideWorldStateArchive(final BesuController besuController) {
      return besuController.getProtocolContext().getWorldStateArchive();
    }

    @Provides
    ProtocolSchedule provideProtocolSchedule(final BesuController besuController) {
      return besuController.getProtocolSchedule();
    }

    @Provides
    ApiConfiguration provideApiConfiguration(final BesuNode node) {
      return node.getApiConfiguration();
    }

    @Provides
    @Singleton
    TransactionPoolValidatorServiceImpl provideTransactionPoolValidatorService(
        final BesuPluginContextImpl besuPluginContext) {
      return new TransactionPoolValidatorServiceImpl(besuPluginContext::isRegistering);
    }

    @Provides
    @Singleton
    TransactionValidatorServiceImpl provideTransactionValidatorService(
        final BesuPluginContextImpl besuPluginContext) {
      return new TransactionValidatorServiceImpl(besuPluginContext::isRegistering);
    }

    @Provides
    DataStorageConfiguration provideDataStorageConfiguration(final BesuNode node) {
      return node.getDataStorageConfiguration();
    }

    @Provides
    @Singleton
    TransactionSelectionServiceImpl provideTransactionSelectionService(
        final BesuPluginContextImpl besuPluginContext) {
      return new TransactionSelectionServiceImpl(besuPluginContext::isRegistering);
    }

    @Provides
    @Singleton
    TransactionPoolConfiguration provideTransactionPoolConfiguration(
        final BesuNode node,
        final TransactionPoolValidatorServiceImpl transactionPoolValidatorServiceImpl) {

      TransactionPoolConfiguration txPoolConfig =
          ImmutableTransactionPoolConfiguration.builder()
              .from(node.getTransactionPoolConfiguration())
              .strictTransactionReplayProtectionEnabled(node.isStrictTxReplayProtectionEnabled())
              .transactionPoolValidatorService(transactionPoolValidatorServiceImpl)
              .build();
      return txPoolConfig;
    }

    @Provides
    @Singleton
    TransactionSimulator provideTransactionSimulator(
        final Blockchain blockchain,
        final WorldStateArchive worldStateArchive,
        final ProtocolSchedule protocolSchedule,
        final MiningConfiguration miningConfiguration,
        final ApiConfiguration apiConfiguration) {
      return new TransactionSimulator(
          blockchain,
          worldStateArchive,
          protocolSchedule,
          miningConfiguration,
          apiConfiguration.getGasCap());
    }

    @Provides
    @Singleton
    MetricCategoryRegistryImpl provideMetricCategoryRegistry(
        final BesuPluginContextImpl besuPluginContext) {
      return new MetricCategoryRegistryImpl(
          besuPluginContext::isRegistering, besuPluginContext::currentRegistrant);
    }
  }

  /**
   * An ordering token: produced once the plugins have defined their options and registered, so a
   * provider that depends on it runs after the registrations, such as the storage provider that
   * picks a factory from the storage service carried here.
   */
  record PluginsRegistered(StorageServiceImpl storageService) {}

  @Module
  public static class ThreadBesuNodeRunnerModule {
    @Provides
    @Singleton
    public ThreadBesuNodeRunner provideThreadBesuNodeRunner() {
      return new ThreadBesuNodeRunner();
    }
  }

  @Module
  @SuppressWarnings("CloseableProvides")
  public static class BesuControllerModule {
    @Provides
    @Singleton
    public SynchronizerConfiguration provideSynchronizationConfiguration(final BesuNode node) {
      // Use the synchronizer configuration set on the node, otherwise use default
      if (node.getSynchronizerConfiguration() != null) {
        return node.getSynchronizerConfiguration();
      }
      final SynchronizerConfiguration synchronizerConfiguration =
          SynchronizerConfiguration.builder().build();
      return synchronizerConfiguration;
    }

    @Singleton
    @Provides
    public BesuControllerBuilder provideBesuControllerBuilder(
        final EthNetworkConfig ethNetworkConfig,
        final SynchronizerConfiguration synchronizerConfiguration,
        final TransactionPoolConfiguration transactionPoolConfiguration,
        final DataStorageConfiguration dataStorageConfiguration) {

      final Optional<Checkpoint> checkpoint = getCheckpoint(ethNetworkConfig);
      final BesuControllerBuilder builder =
          new BesuController.Builder()
              .checkpoint(checkpoint)
              .fromEthNetworkConfig(ethNetworkConfig, synchronizerConfiguration.getSyncMode());
      builder.transactionPoolConfiguration(transactionPoolConfiguration);
      builder.dataStorageConfiguration(dataStorageConfiguration);
      return builder;
    }

    private Optional<Checkpoint> getCheckpoint(final EthNetworkConfig ethNetworkConfig) {
      final CheckpointConfigOptions checkpointConfigOptions =
          ethNetworkConfig.genesisConfig().getConfigOptions().getCheckpointOptions();
      if (checkpointConfigOptions == CheckpointConfigOptions.DEFAULT) {
        return Optional.empty();
      } else if (!checkpointConfigOptions.isValid()) {
        throw new IllegalArgumentException(
            "The checkpoint block configured in the genesis file is not valid.");
      } else {
        try {
          return Checkpoint.fromConfig(checkpointConfigOptions);
        } catch (final IllegalArgumentException e) {
          throw new IllegalArgumentException(
              "The checkpoint block configured in the genesis file is not valid: " + e.getMessage(),
              e);
        }
      }
    }

    @Provides
    @Singleton
    public BesuController provideBesuController(
        final SynchronizerConfiguration synchronizerConfiguration,
        final BesuControllerBuilder builder,
        final MetricsSystem metricsSystem,
        final KeyValueStorageProvider storageProvider,
        final MiningConfiguration miningConfiguration,
        final ApiConfiguration apiConfiguration,
        final DataStorageConfiguration dataStorageConfiguration,
        final SubProtocolServiceImpl subProtocolService) {

      builder
          .synchronizerConfiguration(synchronizerConfiguration)
          .metricsSystem((ObservableMetricsSystem) metricsSystem)
          .dataStorageConfiguration(dataStorageConfiguration)
          .ethProtocolConfiguration(EthProtocolConfiguration.DEFAULT)
          .clock(Clock.systemUTC())
          .storageProvider(storageProvider)
          .evmConfiguration(EvmConfiguration.DEFAULT)
          .maxPeers(25)
          .maxRemotelyInitiatedPeers(15)
          .miningParameters(miningConfiguration)
          .randomPeerPriority(false)
          .apiConfiguration(apiConfiguration)
          .pluginSubProtocols(subProtocolService.getSubProtocols());
      return builder.build();
    }

    @Provides
    @Singleton
    public EthNetworkConfig.Builder provideEthNetworkConfigBuilder() {
      final EthNetworkConfig.Builder networkConfigBuilder =
          new EthNetworkConfig.Builder(EthNetworkConfig.getNetworkConfig(NetworkDefinition.DEV));
      return networkConfigBuilder;
    }

    @Provides
    public EthNetworkConfig provideEthNetworkConfig(
        final EthNetworkConfig.Builder networkConfigBuilder) {

      final EthNetworkConfig ethNetworkConfig = networkConfigBuilder.build();
      return ethNetworkConfig;
    }

    @Singleton
    @Provides
    public BesuPluginContextImpl providePluginContext() {
      return new BesuPluginContextImpl();
    }

    /**
     * Runs the define-options and registration phases, the same way and in the same order as {@code
     * BesuCommand}: the built-in plugins first, then the plugins of the plugins directory.
     */
    @Provides
    @Singleton
    public PluginsRegistered providePluginsRegistered(
        final StorageServiceImpl storageService,
        final SecurityModuleServiceImpl securityModuleService,
        final RpcEndpointRegistryImpl rpcEndpointRegistry,
        final HealthCheckServiceImpl healthCheckService,
        final BesuConfigurationImpl commonPluginConfiguration,
        final PermissioningServiceImpl permissioningService,
        final TransactionSelectionServiceImpl transactionSelectionServiceImpl,
        final TransactionPoolValidatorServiceImpl transactionPoolValidatorServiceImpl,
        final TransactionValidatorServiceImpl transactionValidatorServiceImpl,
        final MetricsConfiguration metricsConfiguration,
        final MetricCategoryRegistryImpl metricCategoryRegistry,
        final SubProtocolServiceImpl subProtocolService,
        final @Named("ExtraCLIOptions") List<String> extraCLIOptions,
        final @Named("RequestedPlugins") List<String> requestedPlugins,
        final BesuPluginContextImpl besuPluginContext) {
      final CommandLine commandLine = new CommandLine(CommandSpec.create());
      final PicoCLIOptionsImpl picoCLIOptions = new PicoCLIOptionsImpl(commandLine);
      besuPluginContext.addService(BesuConfiguration.class, commonPluginConfiguration);
      besuPluginContext.addService(CoreConfiguration.class, commonPluginConfiguration);
      besuPluginContext.addService(StorageConfiguration.class, commonPluginConfiguration);
      besuPluginContext.addService(RpcConfiguration.class, commonPluginConfiguration);
      metricCategoryRegistry.setMetricsConfiguration(metricsConfiguration);
      BesuPluginServiceRegistrar.registerRegistrationServices(
          besuPluginContext,
          securityModuleService,
          storageService,
          metricCategoryRegistry,
          permissioningService,
          rpcEndpointRegistry,
          transactionSelectionServiceImpl,
          transactionPoolValidatorServiceImpl,
          transactionValidatorServiceImpl,
          healthCheckService,
          subProtocolService);
      final Path pluginsPath;
      final String pluginDir = System.getProperty("besu.plugins.dir");
      if (pluginDir == null || pluginDir.isEmpty()) {
        pluginsPath = commonPluginConfiguration.getDataPath().resolve("plugins");
        final File pluginsDirFile = pluginsPath.toFile();
        if (!pluginsDirFile.isDirectory()) {
          pluginsDirFile.mkdirs();
          pluginsDirFile.deleteOnExit();
        }
        System.setProperty("besu.plugins.dir", pluginsPath.toString());
      } else {
        pluginsPath = Path.of(pluginDir);
      }

      besuPluginContext.addBuiltInPlugin(new RocksDBPlugin());
      besuPluginContext.addBuiltInPlugin(new InMemoryStoragePlugin());
      besuPluginContext.addBuiltInPlugin(new LivenessCheckPlugin());
      besuPluginContext.addBuiltInPlugin(new ReadinessCheckPlugin());
      besuPluginContext.initialize(
          ImmutablePluginConfiguration.builder()
              .pluginsDir(pluginsPath)
              .requestedPluginsInfo(requestedPlugins.stream().map(PluginInfo::new).toList())
              .build());
      besuPluginContext.defineOptions(picoCLIOptions);
      picoCLIOptions.optionsDefinitionCompleted();
      commandLine.parseArgs(extraCLIOptions.toArray(new String[0]));
      besuPluginContext.beginRegistration();
      besuPluginContext.registerPlugins();
      besuPluginContext.endRegistration();
      return new PluginsRegistered(storageService);
    }

    /**
     * The storage provider of the node, built on the factory the built-in storage plugins
     * registered with the context's storage service: the in-memory one unless the node asks for
     * another by name.
     */
    @Provides
    public KeyValueStorageProvider provideKeyValueStorageProvider(
        final BesuConfigurationImpl commonPluginConfiguration,
        final MetricsSystem metricsSystem,
        final BesuNode node,
        final PluginsRegistered pluginsRegistered) {
      final String storageName = node.getStorageImplementation().orElse("memory");
      final KeyValueStorageFactory storageFactory =
          pluginsRegistered
              .storageService()
              .getByName(storageName)
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "No KeyValueStorageFactory found for key: " + storageName));
      return new KeyValueStorageProviderBuilder()
          .withStorageFactory(storageFactory)
          .withCommonConfiguration(commonPluginConfiguration)
          .withMetricsSystem(metricsSystem)
          .build();
    }

    @Provides
    public MiningConfiguration provideMiningParameters(
        final TransactionSelectionServiceImpl transactionSelectionServiceImpl,
        final BesuNode node) {
      final var miningParameters =
          ImmutableMiningConfiguration.builder()
              .from(node.getMiningParameters())
              .transactionSelectionService(transactionSelectionServiceImpl)
              .build();

      return miningParameters;
    }

    @Provides
    @Inject
    BesuConfigurationImpl provideBesuConfiguration(
        final Path dataDir, final MiningConfiguration miningConfiguration, final BesuNode node) {
      final BesuConfigurationImpl commonPluginConfiguration = new BesuConfigurationImpl();
      commonPluginConfiguration.init(
          dataDir, dataDir.resolve(DATABASE_PATH), node.getDataStorageConfiguration());
      commonPluginConfiguration.withMiningParameters(miningConfiguration);
      return commonPluginConfiguration;
    }
  }

  @Module
  public static class ObservableMetricsSystemModule {
    @Provides
    @Singleton
    public ObservableMetricsSystem provideObservableMetricsSystem() {
      return new NoOpMetricsSystem();
    }
  }

  @Module
  public static class MockBesuCommandModule {

    @Provides
    BesuCommand provideBesuCommand(final BesuPluginContextImpl pluginContext) {
      final BesuCommand besuCommand =
          new BesuCommand(
              RlpBlockImporter::new,
              JsonBlockImporter::new,
              Era1BlockImporter::new,
              RlpBlockExporter::new,
              (blockchain, networkName) ->
                  new Era1BlockExporter(
                      blockchain,
                      networkName,
                      new Era1FileWriterFactory(new OutputStreamFactory(), new SnappyFactory()),
                      new Era1AccumulatorFactory(),
                      new Era1BlockIndexConverter(),
                      new BlockHeaderEncoder(),
                      new BlockBodyEncoder(),
                      new TransactionReceiptEncoder()),
              new RunnerBuilder(),
              new BesuController.Builder(),
              pluginContext,
              System.getenv(),
              LoggerFactory.getLogger(MockBesuCommandModule.class));
      besuCommand.toCommandLine();
      return besuCommand;
    }

    @Provides
    @Named("besuCommandLogger")
    @Singleton
    Logger provideBesuCommandLogger() {
      return LoggerFactory.getLogger(MockBesuCommandModule.class);
    }
  }

  @Singleton
  @Component(
      modules = {
        ThreadBesuNodeRunner.BesuControllerModule.class,
        ThreadBesuNodeRunner.MockBesuCommandModule.class,
        ThreadBesuNodeRunner.ObservableMetricsSystemModule.class,
        ThreadBesuNodeRunnerModule.class,
        BonsaiCachedMerkleTrieLoaderModule.class,
        MetricsSystemModule.class,
        ThreadBesuNodeRunner.BesuNodeProviderModule.class,
        BlobCacheModule.class,
        BonsaiCodeCacheModule.class,
      })
  public interface AcceptanceTestBesuComponent extends BesuComponent {
    BesuController besuController();

    BesuControllerBuilder besuControllerBuilder(); // TODO: needing this sucks

    EthNetworkConfig.Builder ethNetworkConfigBuilder();

    RpcEndpointRegistryImpl rpcEndpointRegistry();

    HealthCheckServiceImpl healthCheckService();

    ObservableMetricsSystem getObservableMetricsSystem();

    ThreadBesuNodeRunner getThreadBesuNodeRunner();

    TransactionValidatorServiceImpl getTransactionValidatorService();
  }
}
