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
package org.hyperledger.besu.util.era1;

import org.hyperledger.besu.util.e2store.E2StoreReader;

import java.util.HexFormat;

/** An enumeration of known sections of era1 files */
public enum Era1Type {
  /** An empty section */
  EMPTY(0x0000),
  /** A snappy compressed execution block header */
  COMPRESSED_EXECUTION_BLOCK_HEADER(E2StoreReader.HEADER),
  /** A snappy compressed execution block body */
  COMPRESSED_EXECUTION_BLOCK_BODY(E2StoreReader.BODY),
  /** A snappy compressed list of execution block transaction receipts */
  COMPRESSED_EXECUTION_BLOCK_RECEIPTS(0x0005),
  /** The total difficulty */
  TOTAL_DIFFICULTY(E2StoreReader.DIFFICULTY),
  /** The accumulator */
  ACCUMULATOR(E2StoreReader.ACCUMULATOR),
  /** A version section */
  VERSION(E2StoreReader.VERSION),
  /** An execution block index */
  BLOCK_INDEX(0x3266),
  ;
  private final int typeCode;

  Era1Type(final int typeCode) {
    this.typeCode = typeCode;
  }

  static Era1Type getForTypeCode(final int code) {
    for (final Era1Type type : values()) {
      if (type.typeCode == code) {
        return type;
      }
    }
    throw new IllegalArgumentException(
        "typeCode "
            + HexFormat.of().toHexDigits(Short.reverseBytes((short) code))
            + " is not recognised");
  }

  /**
   * Gets the type code
   *
   * @return the type code
   */
  public byte[] getTypeCode() {
    return new byte[] {(byte) typeCode, (byte) (typeCode >>> 8)};
  }

  /**
   * Gets the Era1Type corresponding to the supplied typeCode
   *
   * @param typeCode the typeCode to find the corresponding Era1Type for
   * @return the Era1Type corresponding to the supplied typeCode
   * @throws IllegalArgumentException if there is no Era1Type corresponding to the supplied typeCode
   */
  public static Era1Type getForTypeCode(final byte[] typeCode) {
    if (typeCode == null || typeCode.length != 2) {
      throw new IllegalArgumentException("typeCode must be 2 bytes");
    }

    return getForTypeCode(Byte.toUnsignedInt(typeCode[0]) | (Byte.toUnsignedInt(typeCode[1]) << 8));
  }
}
