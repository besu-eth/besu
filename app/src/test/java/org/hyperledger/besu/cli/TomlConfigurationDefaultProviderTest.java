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
package org.hyperledger.besu.cli;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.cli.options.LoggingFormat;
import org.hyperledger.besu.cli.options.LoggingLevelOption;
import org.hyperledger.besu.cli.util.TomlConfigurationDefaultProvider;
import org.hyperledger.besu.datatypes.Wei;

import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.ParameterException;

@ExtendWith(MockitoExtension.class)
public class TomlConfigurationDefaultProviderTest {
  @Mock CommandLine mockCommandLine;

  @Mock CommandSpec mockCommandSpec;

  @Test
  public void defaultValueForMatchingKey(final @TempDir Path temp) throws IOException {
    when(mockCommandLine.getCommandSpec()).thenReturn(mockCommandSpec);
    Map<String, OptionSpec> validOptionsMap = new HashMap<>();
    validOptionsMap.put("--a-short-option", null);
    validOptionsMap.put("--an-actual-long-option", null);
    validOptionsMap.put("--a-longer-option", null);
    when(mockCommandSpec.optionsMap()).thenReturn(validOptionsMap);

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    try (final BufferedWriter fileWriter =
        Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8)) {

      fileWriter.write("a-short-option='123'");
      fileWriter.newLine();
      fileWriter.write("an-actual-long-option=" + Long.MAX_VALUE);
      fileWriter.newLine();
      fileWriter.write("a-longer-option='1234'");
      fileWriter.flush();

      final TomlConfigurationDefaultProvider providerUnderTest =
          TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

      // this option must be found in config
      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-short-option").type(Integer.class).build()))
          .isEqualTo("123");

      // this option must be found in config as one of its names is present in the file.
      // also this is the shortest one.
      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-short-option", "another-name-for-the-option")
                      .type(Integer.class)
                      .build()))
          .isEqualTo("123");

      // this option must be found in config as one of its names is present in the file.
      // also this is a long.
      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("an-actual-long-option", "another-name-for-the-option")
                      .type(Long.class)
                      .build()))
          .isEqualTo(String.valueOf(Long.MAX_VALUE));

      // this option must be found in config as one of its names is present in the file.
      // also this is the longest one.
      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("l", "longer", "a-longer-option").type(Integer.class).build()))
          .isEqualTo("1234");
    }
  }

  @Test
  public void defaultValueForOptionMustMatchType(final @TempDir Path temp) throws IOException {
    when(mockCommandLine.getCommandSpec()).thenReturn(mockCommandSpec);
    Map<String, OptionSpec> validOptionsMap = new HashMap<>();
    validOptionsMap.put("--a-boolean-option", null);
    validOptionsMap.put("--another-boolean-option", null);
    validOptionsMap.put("--a-primitive-boolean-option", null);
    validOptionsMap.put("--another-primitive-boolean-option", null);
    validOptionsMap.put("--a-multi-value-option", null);
    validOptionsMap.put("--an-int-value-option", null);
    validOptionsMap.put("--a-primitive-int-value-option", null);
    validOptionsMap.put("--a-wei-value-option", null);
    validOptionsMap.put("--a-string-value-option", null);
    validOptionsMap.put("--a-nested-multi-value-option", null);
    validOptionsMap.put("--a-double-value-option", null);
    validOptionsMap.put("--a-double-value-option-int", null);

    when(mockCommandSpec.optionsMap()).thenReturn(validOptionsMap);

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    try (final BufferedWriter fileWriter =
        Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8)) {

      fileWriter.write("a-boolean-option=true");
      fileWriter.newLine();
      fileWriter.write("another-boolean-option=false");
      fileWriter.newLine();
      fileWriter.write("a-primitive-boolean-option=true");
      fileWriter.newLine();
      fileWriter.write("another-primitive-boolean-option=false");
      fileWriter.newLine();
      fileWriter.write("a-multi-value-option=[\"value1\", \"value2\"]");
      fileWriter.newLine();
      fileWriter.write("an-int-value-option=123");
      fileWriter.newLine();
      fileWriter.write("a-primitive-int-value-option=456");
      fileWriter.newLine();
      fileWriter.write("a-wei-value-option=1");
      fileWriter.newLine();
      fileWriter.write("a-string-value-option='my value'");
      fileWriter.newLine();
      fileWriter.write(
          "a-nested-multi-value-option=[ [\"value1\", \"value2\"], [\"value3\", \"value4\"] ]");
      fileWriter.newLine();
      fileWriter.write("a-double-value-option=0.01");
      fileWriter.newLine();
      fileWriter.write("a-double-value-option-int=1"); // should be able to parse int as double
      fileWriter.flush();

      final TomlConfigurationDefaultProvider providerUnderTest =
          TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-boolean-option").type(Boolean.class).build()))
          .isEqualTo("true");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("another-boolean-option").type(Boolean.class).build()))
          .isEqualTo("false");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-primitive-boolean-option").type(boolean.class).build()))
          .isEqualTo("true");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("another-primitive-boolean-option")
                      .type(boolean.class)
                      .build()))
          .isEqualTo("false");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-multi-value-option").type(Collection.class).build()))
          .isEqualTo("value1,value2");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("an-int-value-option").type(Integer.class).build()))
          .isEqualTo("123");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-primitive-int-value-option").type(int.class).build()))
          .isEqualTo("456");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-wei-value-option").type(Wei.class).build()))
          .isEqualTo("1");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-string-value-option").type(String.class).build()))
          .isEqualTo("my value");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-double-value-option").type(Double.class).build()))
          .isEqualTo("0.01");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-double-value-option-int").type(Double.class).build()))
          .isEqualTo("1");

      assertThat(
              providerUnderTest.defaultValue(
                  OptionSpec.builder("a-nested-multi-value-option").type(Collection.class).build()))
          .isEqualTo("[value1,value2],[value3,value4]");
    }
  }

  @Test
  public void configFileNotFoundMustThrow() {
    final File nonExistingFile = new File("doesnt.exit");
    assertThatThrownBy(
            () -> TomlConfigurationDefaultProvider.fromFile(mockCommandLine, nonExistingFile))
        .isInstanceOf(ParameterException.class)
        .hasMessage("Unable to read TOML configuration, file not found.");
  }

  @Test
  public void invalidConfigMustThrow(final @TempDir Path temp) throws IOException {

    final File tempConfigFile = Files.createTempFile("invalid", "toml").toFile();

    final TomlConfigurationDefaultProvider providerUnderTest =
        TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

    assertThatThrownBy(
            () ->
                providerUnderTest.defaultValue(
                    OptionSpec.builder("an-option").type(String.class).build()))
        .isInstanceOf(ParameterException.class)
        .hasMessageContaining("Unable to read from empty TOML configuration file.");
  }

  @Test
  public void invalidConfigContentMustThrow(final @TempDir Path temp) throws IOException {

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    final BufferedWriter fileWriter = Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8);

    fileWriter.write("an-invalid-syntax=======....");
    fileWriter.flush();

    final TomlConfigurationDefaultProvider providerUnderTest =
        TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

    assertThatThrownBy(
            () ->
                providerUnderTest.defaultValue(
                    OptionSpec.builder("an-option").type(String.class).build()))
        .isInstanceOf(ParameterException.class)
        .hasMessage(
            "Invalid TOML configuration: org.apache.tuweni.toml.TomlParseError: Unexpected '=', expected ', \", ''', "
                + "\"\"\", a number, a boolean, a date/time, an array, or a table (line 1, column 19)");
  }

  @Test
  public void unknownOptionMustThrow(final @TempDir Path temp) throws IOException {

    when(mockCommandLine.getCommandSpec()).thenReturn(mockCommandSpec);
    Map<String, OptionSpec> validOptionsMap = new HashMap<>();
    when(mockCommandSpec.optionsMap()).thenReturn(validOptionsMap);

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    final BufferedWriter fileWriter = Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8);

    fileWriter.write("invalid_option=true");
    fileWriter.flush();

    final TomlConfigurationDefaultProvider providerUnderTest =
        TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

    assertThatThrownBy(
            () ->
                providerUnderTest.defaultValue(
                    OptionSpec.builder("an-option").type(String.class).build()))
        .isInstanceOf(ParameterException.class)
        .hasMessage("Unknown option in TOML configuration file: invalid_option");
  }

  @Test
  public void tomlTableHeadingsMustBeIgnored(final @TempDir Path temp) throws IOException {

    when(mockCommandLine.getCommandSpec()).thenReturn(mockCommandSpec);

    Map<String, OptionSpec> validOptionsMap = new HashMap<>();
    validOptionsMap.put("--a-valid-option", null);
    validOptionsMap.put("--another-valid-option", null);
    validOptionsMap.put("--onemore-valid-option", null);
    when(mockCommandSpec.optionsMap()).thenReturn(validOptionsMap);

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    final BufferedWriter fileWriter = Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8);

    fileWriter.write("a-valid-option=123");
    fileWriter.newLine();
    fileWriter.write("[ignoreme]");
    fileWriter.newLine();
    fileWriter.write("another-valid-option=456");
    fileWriter.newLine();
    fileWriter.write("onemore-valid-option=789");
    fileWriter.newLine();
    fileWriter.flush();

    final TomlConfigurationDefaultProvider providerUnderTest =
        TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

    assertThat(
            providerUnderTest.defaultValue(
                OptionSpec.builder("a-valid-option").type(Integer.class).build()))
        .isEqualTo("123");

    assertThat(
            providerUnderTest.defaultValue(
                OptionSpec.builder("another-valid-option").type(Integer.class).build()))
        .isEqualTo("456");

    assertThat(
            providerUnderTest.defaultValue(
                OptionSpec.builder("onemore-valid-option").type(Integer.class).build()))
        .isEqualTo("789");
  }

  @ParameterizedTest
  @ValueSource(strings = {"[logging]", "[node.logging]", "[\"node.dev\".logging]"})
  public void tableHeadingsMustNotSetTheLogLevel(final String heading) {
    final LoggingLevelOption options = LoggingLevelOption.create();
    parseToml(options, heading + "\nlogging-format = \"ECS\"");

    assertThat(options.getLogLevel()).isNull();
    assertThat(options.getLoggingFormat()).isEqualTo(LoggingFormat.ECS);
  }

  @Test
  public void optionCanHaveTheSameNameAsItsTable() {
    final LoggingLevelOption options = LoggingLevelOption.create();
    parseToml(options, "[logging]\nlogging = \"DEBUG\"");

    assertThat(options.getLogLevel()).isEqualTo("DEBUG");
  }

  @Test
  public void tableHeadingsMustNotSetNumericOptions() {
    final OptionalOptions options = new OptionalOptions();
    parseToml(options, "[node.an-unset-optional-int-option]\nan-optional-int-option = 6500");

    assertThat(options.unsetOptionalInt).isEmpty();
    assertThat(options.optionalInt).contains(6500);
  }

  @Test
  public void topLevelOptionsTakePrecedenceOverTableEntries() {
    final LoggingLevelOption options = LoggingLevelOption.create();
    parseToml(options, "logging = \"DEBUG\"\n[node]\nlogging = \"WARN\"");

    assertThat(options.getLogLevel()).isEqualTo("DEBUG");
  }

  private static void parseToml(final Object options, final String toml) {
    final CommandLine commandLine = new CommandLine(options);
    commandLine.setDefaultValueProvider(
        TomlConfigurationDefaultProvider.fromInputStream(
            commandLine, new ByteArrayInputStream(toml.getBytes(UTF_8))));
    commandLine.parseArgs();
  }

  @Test
  public void tomlTableHeadingsMustNotSkipValidationOfUnknownOptions(final @TempDir Path temp)
      throws IOException {

    when(mockCommandLine.getCommandSpec()).thenReturn(mockCommandSpec);

    Map<String, OptionSpec> validOptionsMap = new HashMap<>();
    validOptionsMap.put("--a-valid-option", null);
    when(mockCommandSpec.optionsMap()).thenReturn(validOptionsMap);

    final File tempConfigFile = temp.resolve("config.toml").toFile();
    final BufferedWriter fileWriter = Files.newBufferedWriter(tempConfigFile.toPath(), UTF_8);

    fileWriter.write("[ignoreme]");
    fileWriter.newLine();
    fileWriter.write("a-valid-option=123");
    fileWriter.newLine();
    fileWriter.write("invalid-option=789");
    fileWriter.newLine();
    fileWriter.flush();

    final TomlConfigurationDefaultProvider providerUnderTest =
        TomlConfigurationDefaultProvider.fromFile(mockCommandLine, tempConfigFile);

    assertThatThrownBy(
            () ->
                providerUnderTest.defaultValue(
                    OptionSpec.builder("an-option").type(String.class).build()))
        .isInstanceOf(ParameterException.class)
        .hasMessage("Unknown option in TOML configuration file: invalid-option");
  }

  static class OptionalOptions {
    @CommandLine.Option(names = "--an-optional-int-option")
    Optional<Integer> optionalInt = Optional.empty();

    @CommandLine.Option(names = "--an-optional-double-option")
    Optional<Double> optionalDouble = Optional.empty();

    @CommandLine.Option(names = "--an-optional-boolean-option")
    Optional<Boolean> optionalBoolean = Optional.empty();

    @CommandLine.Option(names = "--an-unset-optional-int-option")
    Optional<Integer> unsetOptionalInt = Optional.empty();
  }

  @Test
  public void optionalOptionsReadUnquotedTomlValues(final @TempDir Path temp) throws IOException {
    final File tempConfigFile = temp.resolve("config.toml").toFile();
    Files.writeString(
        tempConfigFile.toPath(),
        """
        an-optional-int-option=6500
        an-optional-double-option=0.25
        an-optional-boolean-option=true
        """,
        UTF_8);

    final OptionalOptions options = new OptionalOptions();
    final CommandLine commandLine = new CommandLine(options);
    commandLine.setDefaultValueProvider(
        TomlConfigurationDefaultProvider.fromFile(commandLine, tempConfigFile));
    commandLine.parseArgs();

    assertThat(options.optionalInt).contains(6500);
    assertThat(options.optionalDouble).contains(0.25);
    assertThat(options.optionalBoolean).contains(true);
    assertThat(options.unsetOptionalInt).isEmpty();
  }

  @Test
  public void optionalOptionsStillReadQuotedTomlValues(final @TempDir Path temp)
      throws IOException {
    final File tempConfigFile = temp.resolve("config.toml").toFile();
    Files.writeString(
        tempConfigFile.toPath(),
        """
        an-optional-int-option="6500"
        an-optional-double-option="0.25"
        """,
        UTF_8);

    final OptionalOptions options = new OptionalOptions();
    final CommandLine commandLine = new CommandLine(options);
    commandLine.setDefaultValueProvider(
        TomlConfigurationDefaultProvider.fromFile(commandLine, tempConfigFile));
    commandLine.parseArgs();

    assertThat(options.optionalInt).contains(6500);
    assertThat(options.optionalDouble).contains(0.25);
  }
}
