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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results;

import org.hyperledger.besu.ethereum.vm.AbstractDebugOperationTracer;
import org.hyperledger.besu.evm.tracing.TraceFrame;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

@JsonPropertyOrder({
  "pc",
  "op",
  "gas",
  "gasCost",
  "stateGasCost",
  "stateGasReservoir",
  "depth",
  "refund",
  "stack",
  "memory",
  "returnData",
  "storage"
})
public class StructLog {

  private static final char[] hexChars = "0123456789abcdef".toCharArray();
  private final int depth;
  private final long gas;
  private final long gasCost;
  private final long stateGasCost;
  private final long stateGasReservoir;
  private final long refund;
  private final String[] memory;
  private final String op;
  private final int pc;
  private final String[] stack;
  private final Object storage;
  private final String reason;
  private final String returnData;

  public StructLog(final TraceFrame traceFrame) {
    depth = traceFrame.getDepth() + 1;
    gas = traceFrame.getGasRemaining();
    gasCost = traceFrame.getGasCost().orElse(0L);
    stateGasCost = traceFrame.getStateGasCost();
    stateGasReservoir = traceFrame.getStateGasReservoir();
    refund = traceFrame.getGasRefund();
    memory =
        traceFrame
            .getMemory()
            .map(a -> Arrays.stream(a).map(StructLog::toBytes32Hex).toArray(String[]::new))
            .orElse(null);
    op =
        AbstractDebugOperationTracer.structLogOpName(
            traceFrame.getOpcode(), traceFrame.getOpcodeNumber());
    pc = traceFrame.getPc();
    stack =
        traceFrame
            .getStack()
            .map(
                a ->
                    Arrays.stream(a).map(bytes -> toCompactHex(bytes, true)).toArray(String[]::new))
            .orElse(null);

    storage = traceFrame.getStorage().map(StructLog::formatStorage).orElse(null);
    reason = traceFrame.getRevertReason().map(bytes -> toCompactHex(bytes, true)).orElse(null);
    returnData = traceFrame.getReturnData().map(Bytes::toHexString).orElse(null);
  }

  private static Map<String, String> formatStorage(final Map<UInt256, UInt256> storage) {
    final Map<String, String> formattedStorage = new TreeMap<>();
    storage.forEach((key, value) -> formattedStorage.put(toBytes32Hex(key), toBytes32Hex(value)));
    return formattedStorage;
  }

  /**
   * Encodes bytes as a 0x-prefixed, zero-padded 32-byte hex string (always 66 chars). Used for
   * memory words and storage keys/values per the execution-apis opcode tracer spec.
   */
  public static String toBytes32Hex(final Bytes abytes) {
    final byte[] raw = abytes.toArrayUnsafe();
    final StringBuilder sb = new StringBuilder(66);
    sb.append("0x");
    for (int i = raw.length; i < 32; i++) {
      sb.append("00");
    }
    for (final byte b : raw) {
      sb.append(hexChars[(b >> 4) & 0xF]);
      sb.append(hexChars[b & 0xF]);
    }
    return sb.toString();
  }

  @JsonGetter("depth")
  public int depth() {
    return depth;
  }

  @JsonGetter("gas")
  public long gas() {
    return gas;
  }

  @JsonGetter("gasCost")
  public long gasCost() {
    return gasCost;
  }

  @JsonGetter("stateGasCost")
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public long stateGasCost() {
    return stateGasCost;
  }

  @JsonGetter("stateGasReservoir")
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public long stateGasReservoir() {
    return stateGasReservoir;
  }

  @JsonGetter("refund")
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public long refund() {
    return refund;
  }

  @JsonGetter("memory")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String[] memory() {
    return memory;
  }

  @JsonGetter("op")
  public String op() {
    return op;
  }

  @JsonGetter("pc")
  public int pc() {
    return pc;
  }

  @JsonGetter("stack")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String[] stack() {
    return stack;
  }

  @JsonGetter("storage")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public Object storage() {
    return storage;
  }

  @JsonGetter("reason")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String reason() {
    return reason;
  }

  @JsonGetter("returnData")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public String returnData() {
    return returnData;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final StructLog structLog = (StructLog) o;
    return depth == structLog.depth
        && gas == structLog.gas
        && gasCost == structLog.gasCost
        && pc == structLog.pc
        && Arrays.equals(memory, structLog.memory)
        && Objects.equals(op, structLog.op)
        && Arrays.equals(stack, structLog.stack)
        && Objects.equals(storage, structLog.storage);
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(depth, gas, gasCost, op, pc, storage);
    result = 31 * result + Arrays.hashCode(memory);
    result = 31 * result + Arrays.hashCode(stack);
    return result;
  }

  public static String toCompactHex(final Bytes abytes, final boolean prefix) {
    final byte[] bytes = abytes.toArrayUnsafe();
    final int size = bytes.length;
    int firstNonZero = 0;
    while (firstNonZero < size && bytes[firstNonZero] == 0) {
      firstNonZero++;
    }
    // zero is the most common stack value, so it gets a shared string
    if (firstNonZero == size) {
      return prefix ? "0x0" : "0";
    }
    final StringBuilder result = new StringBuilder((size - firstNonZero) * 2 + (prefix ? 2 : 0));
    if (prefix) {
      result.append("0x");
    }
    final int highNibble = (bytes[firstNonZero] >> 4) & 0xF;
    if (highNibble != 0) {
      result.append(hexChars[highNibble]);
    }
    result.append(hexChars[bytes[firstNonZero] & 0xF]);
    for (int i = firstNonZero + 1; i < size; i++) {
      result.append(hexChars[(bytes[i] >> 4) & 0xF]);
      result.append(hexChars[bytes[i] & 0xF]);
    }
    return result.toString();
  }

  /**
   * Writes compact hex directly into a char[] buffer. Returns the number of chars written. No
   * StringBuilder, no String allocation.
   */
  public static int toCompactHex(final Bytes abytes, final boolean prefix, final char[] buf) {
    final byte[] bytes = abytes.toArrayUnsafe();
    final int size = bytes.length;
    if (size == 0) {
      if (prefix) {
        buf[0] = '0';
        buf[1] = 'x';
        buf[2] = '0';
        return 3;
      } else {
        buf[0] = '0';
        return 1;
      }
    }
    int pos = 0;
    if (prefix) {
      buf[pos++] = '0';
      buf[pos++] = 'x';
    }
    boolean leadingZero = true;
    for (int i = 0; i < size; i++) {
      final byte b = bytes[i];
      final int hi = (b >> 4) & 0xF;
      if (!leadingZero || hi != 0) {
        buf[pos++] = hexChars[hi];
        leadingZero = false;
      }
      final int lo = b & 0xF;
      if (!leadingZero || lo != 0 || i == size - 1) {
        buf[pos++] = hexChars[lo];
        leadingZero = false;
      }
    }
    return pos;
  }

  /**
   * Appends compact hex representation to an existing StringBuilder, avoiding allocation. The
   * StringBuilder is cleared before use but retains its internal buffer.
   */
  public static void toCompactHex(
      final Bytes abytes, final boolean prefix, final StringBuilder buf) {
    buf.setLength(0);

    if (abytes.isEmpty()) {
      buf.append(prefix ? "0x0" : "0");
      return;
    }

    final byte[] bytes = abytes.toArrayUnsafe();
    final int size = bytes.length;

    if (prefix) {
      buf.append("0x");
    }

    boolean leadingZero = true;

    for (int i = 0; i < size; i++) {
      final byte b = bytes[i];

      final int highNibble = (b >> 4) & 0xF;
      if (!leadingZero || highNibble != 0) {
        buf.append(hexChars[highNibble]);
        leadingZero = false;
      }

      final int lowNibble = b & 0xF;
      if (!leadingZero || lowNibble != 0 || i == size - 1) {
        buf.append(hexChars[lowNibble]);
        leadingZero = false;
      }
    }
  }
}
