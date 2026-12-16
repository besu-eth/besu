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
package org.hyperledger.besu.datatypes.parameters;

import static com.google.common.base.Preconditions.checkArgument;

import com.fasterxml.jackson.annotation.JsonCreator;
import org.checkerframework.checker.signedness.qual.Unsigned;

/** A parameter that represents an unsigned long value. */
public class UnsignedLongParameter {

  @Unsigned private final long value;

  /**
   * Create a new UnsignedLongParameter
   *
   * @param value the value
   */
  @JsonCreator
  public UnsignedLongParameter(final String value) {
    checkArgument(value != null);
    if (value.startsWith("0x")) {
      this.value = Long.parseUnsignedLong(value.substring(2), 16);
    } else {
      this.value = Long.parseUnsignedLong(value, 16);
    }
  }

  /**
   * Create a new UnsignedLongParameter from a JSON number.
   *
   * <p>A negative number is rejected, since it would otherwise read as a value of 2^63 or more.
   * Values of 2^63 or more come as hex strings, through the String constructor.
   *
   * @param value the value
   * @throws IllegalArgumentException if the value is negative
   */
  @JsonCreator
  public UnsignedLongParameter(final long value) {
    checkArgument(value >= 0, "negative value %s for an unsigned quantity", value);
    this.value = value;
  }

  /**
   * Get the value of the parameter
   *
   * @return the value
   */
  public @Unsigned long getValue() {
    return value;
  }
}
