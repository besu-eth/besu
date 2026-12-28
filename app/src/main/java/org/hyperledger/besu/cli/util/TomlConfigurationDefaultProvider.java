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
package org.hyperledger.besu.cli.util;

import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.util.number.Fraction;
import org.hyperledger.besu.util.number.Percentage;
import org.hyperledger.besu.util.number.PositiveNumber;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.tuweni.toml.Toml;
import org.apache.tuweni.toml.TomlArray;
import org.apache.tuweni.toml.TomlParseError;
import org.apache.tuweni.toml.TomlParseResult;
import picocli.CommandLine;
import picocli.CommandLine.IDefaultValueProvider;
import picocli.CommandLine.Model.ArgSpec;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.ParameterException;

/** The Toml config file default value provider used by PicoCli. */
public class TomlConfigurationDefaultProvider implements IDefaultValueProvider {

  private final CommandLine commandLine;
  private final File configFile;
  private final InputStream configurationInputStream;
  private TomlParseResult result;
  private Set<List<String>> keyPaths;
  private boolean isUnknownOptionsChecked;

  /**
   * Instantiates a new Toml config file default value provider.
   *
   * @param commandLine the command line
   * @param configFile the configuration file
   * @param configurationInputStream the input stream
   */
  private TomlConfigurationDefaultProvider(
      final CommandLine commandLine,
      final File configFile,
      final InputStream configurationInputStream) {
    this.commandLine = commandLine;
    this.configFile = configFile;
    this.configurationInputStream = configurationInputStream;
  }

  /**
   * Creates a new TomlConfigurationDefaultProvider from a file.
   *
   * @param commandLine the command line
   * @param configFile the configuration file
   * @return a new TomlConfigurationDefaultProvider
   * @throws ParameterException if the configuration file is not found
   */
  public static TomlConfigurationDefaultProvider fromFile(
      final CommandLine commandLine, final File configFile) {
    if (!configFile.exists()) {
      throw new ParameterException(
          commandLine, "Unable to read TOML configuration, file not found.");
    }
    return new TomlConfigurationDefaultProvider(commandLine, configFile, null);
  }

  /**
   * Creates a new TomlConfigurationDefaultProvider from an input stream.
   *
   * @param commandLine the command line
   * @param inputStream the input stream
   * @return a new TomlConfigurationDefaultProvider
   */
  public static TomlConfigurationDefaultProvider fromInputStream(
      final CommandLine commandLine, final InputStream inputStream) {
    return new TomlConfigurationDefaultProvider(commandLine, null, inputStream);
  }

  @Override
  public String defaultValue(final ArgSpec argSpec) {
    loadConfigurationIfNotLoaded();

    // only options can be used in config because a name is needed for the key
    // so we skip default for positional params
    return argSpec.isOption() ? getConfigurationValue(((OptionSpec) argSpec)) : null;
  }

  private String getConfigurationValue(final OptionSpec optionSpec) {
    final Optional<List<String>> keyPath = getKeyPath(optionSpec);
    if (keyPath.isEmpty()) {
      return null;
    }

    final List<String> path = keyPath.get();
    final Class<?> type = valueType(optionSpec);
    if (type.equals(Boolean.class) || type.equals(boolean.class)) {
      return result.getBoolean(path).toString();
    } else if (optionSpec.isMultiValue() || result.isArray(path)) {
      return decodeTomlArray(result.getArray(path).toList());
    } else if (isNumericType(type)) {
      return result.get(path).toString();
    } else {
      return result.getString(path);
    }
  }

  // For an Optional<T> option picocli reports Optional as the type and T as the auxiliary type.
  // The TOML value has to be read as T, e.g. an unquoted integer for Optional<Integer>.
  private static Class<?> valueType(final OptionSpec optionSpec) {
    final Class<?>[] auxiliaryTypes = optionSpec.auxiliaryTypes();
    return optionSpec.typeInfo().isOptional() && auxiliaryTypes.length > 0
        ? auxiliaryTypes[0]
        : optionSpec.type();
  }

  private boolean isNumericType(final Class<?> type) {
    return type.equals(Byte.class)
        || type.equals(byte.class)
        || type.equals(Short.class)
        || type.equals(short.class)
        || type.equals(Integer.class)
        || type.equals(int.class)
        || type.equals(Long.class)
        || type.equals(long.class)
        || type.equals(Wei.class)
        || type.equals(BigInteger.class)
        || type.equals(Double.class)
        || type.equals(double.class)
        || type.equals(Float.class)
        || type.equals(float.class)
        || type.equals(Percentage.class)
        || type.equals(Fraction.class)
        || type.equals(PositiveNumber.class)
        || type.equals(Duration.class);
  }

  private Optional<List<String>> getKeyPath(final OptionSpec spec) {
    final List<String> names =
        Arrays.stream(spec.names()).map(name -> name.replaceFirst("^-+", "")).toList();

    // Prefer a top-level value under any alias before looking under table headings.
    for (final String name : names) {
      final List<String> path = List.of(name);
      if (keyPaths.contains(path)) {
        return Optional.of(path);
      }
    }

    return names.stream()
        .flatMap(name -> keyPaths.stream().filter(path -> path.getLast().equals(name)))
        .findFirst();
  }

  private String decodeTomlArray(final List<Object> tomlArrayElements) {
    return tomlArrayElements.stream()
        .map(
            tomlObject -> {
              if (tomlObject instanceof TomlArray tomlArray) {
                return "[".concat(decodeTomlArray(tomlArray.toList())).concat("]");
              } else {
                return tomlObject.toString();
              }
            })
        .collect(Collectors.joining(","));
  }

  private void checkConfigurationValidity() {
    if (result == null || result.isEmpty()) {
      throw new ParameterException(
          commandLine, "Unable to read from empty TOML configuration file.");
    }

    if (!isUnknownOptionsChecked && !commandLine.isUnmatchedArgumentsAllowed()) {
      checkUnknownOptions();
      isUnknownOptionsChecked = true;
    }
  }

  /** Load configuration from file. */
  public void loadConfigurationIfNotLoaded() {
    if (result == null) {
      if (configFile != null) {
        try (InputStream is = new FileInputStream(configFile)) {
          loadToml(is);
        } catch (final FileNotFoundException e) {
          throw new ParameterException(
              commandLine, "Unable to read TOML configuration, file not found.", e);
        } catch (final IOException e) {
          throw new ParameterException(commandLine, "Unable to read TOML configuration.", e);
        }
      } else {
        try {
          loadToml(configurationInputStream);
        } catch (final IOException e) {
          throw new ParameterException(commandLine, "Unable to read TOML configuration.", e);
        }
      }
    }
    checkConfigurationValidity();
  }

  private void loadToml(final InputStream is) throws IOException {
    final TomlParseResult result = Toml.parse(is);

    if (result.hasErrors()) {
      final String errors =
          result.errors().stream().map(TomlParseError::toString).collect(Collectors.joining("%n"));

      throw new ParameterException(
          commandLine, String.format("Invalid TOML configuration: %s", errors));
    }

    this.result = result;
    // Tuweni excludes table nodes and preserves quoted key components in these paths.
    this.keyPaths = result.keyPathSet();
  }

  private void checkUnknownOptions() {
    final CommandSpec commandSpec = commandLine.getCommandSpec();
    final Set<String> unknownOptionsList =
        keyPaths.stream()
            .map(List::getLast)
            .filter(option -> !commandSpec.optionsMap().containsKey("--" + option))
            .collect(Collectors.toSet());

    if (!unknownOptionsList.isEmpty()) {
      final String csvUnknownOptions = String.join(", ", unknownOptionsList);
      throw new ParameterException(
          commandLine,
          String.format(
              "Unknown option%s in TOML configuration file: %s",
              unknownOptionsList.size() > 1 ? "s" : "", csvUnknownOptions));
    }
  }
}
