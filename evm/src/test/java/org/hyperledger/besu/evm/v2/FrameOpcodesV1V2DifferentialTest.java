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
package org.hyperledger.besu.evm.v2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hyperledger.besu.evm.v2.ProgramRun.CALLEE;
import static org.hyperledger.besu.evm.v2.ProgramRun.CONTRACT;
import static org.hyperledger.besu.evm.v2.ProgramRun.SENDER;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.frame.FrameTransactionContext;
import org.hyperledger.besu.evm.frame.FrameTransactionContext.FrameInfo;
import org.hyperledger.besu.evm.frame.ProofClaim;
import org.hyperledger.besu.evm.gascalculator.AmsterdamGasCalculator;
import org.hyperledger.besu.evm.v2.ProgramRun.Execution;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Runs the EIP-8141 opcodes on the v1 interpreter and on EVM v2 inside a frame transaction, and
 * requires both to end in the same state, including the approval context.
 */
class FrameOpcodesV1V2DifferentialTest {

  // A protocol verifier address, as a proof frame resolves it.
  private static final Address VERIFIER = Address.fromHexString("0x81a1");

  private static final List<Integer> OPCODES = List.of(0xaa, 0xb0, 0xb1, 0xb2, 0xb3, 0xb4, 0xb5);

  private static final List<Bytes32> SLOTS =
      IntStream.rangeClosed(0, 3).mapToObj(i -> Bytes32.leftPad(Bytes.of(i))).toList();

  private static final Bytes32 PATTERN =
      Bytes32.fromHexString("0x0123456789abcdeffedcba98765432100f1e2d3c4b5a69788796a5b4c3d2e1f0");

  // The proof frame's claim: PATTERN is its key.
  private static final Bytes CLAIM = ProofClaim.encode(PATTERN, Bytes32.leftPad(Bytes.of(0x5e)));

  // Where the prelude leaves the claim in memory, for HASCLAIM to test.
  private static final int CLAIM_OFFSET = 0x40;

  private static final Bytes SIGNATURE_HASH =
      Bytes.concatenate(PATTERN, Bytes.fromHexString("0x1122334455667788"));

  private static final List<Long> GAS = List.of(0L, 1L, 2L, 3L, 5L, 50L, 1_000_000L);

  /** Contexts that select every branch of the operations: who may approve, and what has run. */
  private static final Map<String, Supplier<FrameTransactionContext>> CONTEXTS =
      new LinkedHashMap<>();

  static {
    // EIP-8141: frame data introspection halts in a proof frame
    CONTEXTS.put("proof frame", () -> context(SENDER, 0));
    CONTEXTS.put("VERIFY frame", () -> context(SENDER, 1));
    CONTEXTS.put("contract is the sender", () -> context(CONTRACT, 1));
    CONTEXTS.put("SENDER frame", () -> context(SENDER, 2));
  }

  /** The stacks each opcode runs on, top first. */
  private static final Map<String, List<Bytes>> STACKS = new LinkedHashMap<>();

  static {
    STACKS.put("empty", List.of());
    STACKS.put("one item", List.of(Bytes.of(1)));
    for (int param = 0; param <= 0x11; param++) {
      for (int index = 0; index <= 2; index++) {
        // TXPARAM reads the top; FRAMEPARAM an index above the parameter
        STACKS.put(
            String.format("index %d, parameter 0x%02x", index, param),
            List.of(Bytes.of(index), Bytes.of(param)));
      }
      STACKS.put(String.format("parameter 0x%02x", param), List.of(Bytes.of(param)));
    }
    // HASCLAIM takes verifier, offset and length: the claim of the proof frame, the same with a
    // dirty upper byte in the verifier word, a shifted slice, lengths just outside the claim
    // sizes, and a slice far out in memory
    final Bytes32 verifierWord = Bytes32.leftPad(VERIFIER.getBytes());
    final Bytes claimOffset = Bytes.of(CLAIM_OFFSET);
    final Bytes claimLength = Bytes.of(CLAIM.size());
    STACKS.put("the proven claim", List.of(verifierWord, claimOffset, claimLength));
    STACKS.put(
        "the proven claim, dirty verifier",
        List.of(Bytes.concatenate(Bytes.of(1), verifierWord.slice(1)), claimOffset, claimLength));
    STACKS.put("a shifted claim", List.of(verifierWord, Bytes.of(CLAIM_OFFSET + 1), claimLength));
    STACKS.put("a claim length of 65", List.of(verifierWord, claimOffset, Bytes.of(65)));
    STACKS.put("a claim length of 131", List.of(verifierWord, claimOffset, Bytes.of(131)));
    STACKS.put(
        "a claim far out in memory",
        List.of(verifierWord, Bytes.of(0x01, 0x00, 0x00), Bytes.of(130)));
    for (int scope = 0; scope <= 4; scope++) {
      // APPROVE takes offset, length, scope; the copies take memory offset, source offset,
      // length and index
      STACKS.put("approve scope " + scope, List.of(Bytes.of(0), Bytes.of(0x20), Bytes.of(scope)));
    }
    for (int index = 0; index <= 2; index++) {
      STACKS.put(
          "copy from index " + index,
          List.of(Bytes.of(1), Bytes.of(2), Bytes.of(0x30), Bytes.of(index)));
      STACKS.put("load past the end of index " + index, List.of(Bytes.of(0x1f), Bytes.of(index)));
    }
    STACKS.put(
        "large values",
        List.of(
            Bytes32.ZERO.not(),
            Bytes.of(0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff),
            Bytes.of(0x01, 0x00),
            Bytes.concatenate(Bytes.of(0x80), Bytes.wrap(new byte[31]))));
    STACKS.put(
        "an index just past an int",
        List.of(Bytes.of(0x80, 0, 0, 0), Bytes.of(0x80, 0, 0, 0), Bytes.of(0), Bytes.of(0)));
  }

  @Test
  void frameOpcodesEndInTheSameStateOnV1AndV2() {
    final EVM v1 = MainnetEVMs.bogota(new AmsterdamGasCalculator(), BigInteger.ONE, ProgramRun.V1);
    final EVM v2 = MainnetEVMs.bogota(new AmsterdamGasCalculator(), BigInteger.ONE, ProgramRun.V2);
    // leaves a pattern in memory, for APPROVE to return, and the claim after it, for HASCLAIM
    final Bytes prelude =
        Bytes.concatenate(
            Bytes.of(0x7f),
            PATTERN,
            Bytes.fromHexString("0x600052"),
            mstore(CLAIM_OFFSET, CLAIM.slice(0, 32)),
            mstore(CLAIM_OFFSET + 32, CLAIM.slice(32, 32)),
            mstore(CLAIM_OFFSET + 64, Bytes32.rightPad(CLAIM.slice(64))));
    final List<String> differences = new ArrayList<>();
    int runs = 0;
    for (final int opcode : OPCODES) {
      for (final Map.Entry<String, List<Bytes>> stack : STACKS.entrySet()) {
        for (final Map.Entry<String, Supplier<FrameTransactionContext>> context :
            CONTEXTS.entrySet()) {
          for (final boolean isStatic : List.of(false, true)) {
            final Bytes code =
                Bytes.concatenate(prelude, push(stack.getValue()), Bytes.of(opcode, 0x00));
            final long beforeOpcode =
                1_000_000L
                    - run(
                            v1,
                            Bytes.concatenate(prelude, push(stack.getValue())),
                            1_000_000L,
                            isStatic,
                            context)
                        .frame()
                        .getRemainingGas();
            for (final long gas : GAS) {
              final long limit = Math.min(1_000_000L, beforeOpcode + gas);
              final String onV1 = describe(run(v1, code, limit, isStatic, context));
              final String onV2 = describe(run(v2, code, limit, isStatic, context));
              runs++;
              if (!onV2.equals(onV1)) {
                differences.add(
                    String.format(
                        "opcode 0x%02x on the %s stack, %s%s, with %d gas:%n  v1 %s%n  v2 %s",
                        opcode,
                        stack.getKey(),
                        context.getKey(),
                        isStatic ? ", static" : "",
                        limit,
                        onV1,
                        onV2));
              }
            }
          }
        }
      }
    }
    assertThat(runs).isGreaterThan(10_000);
    assertThat(differences).isEmpty();
  }

  /** 0xb6 and 0xb7 are undefined on Bogota: neither EVM registers an operation there. */
  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"v1, 0xb6", "v1, 0xb7", "v2, 0xb6", "v2, 0xb7"})
  void unassignedOpcodesHaltAsInvalidOperations(final String evmName, final int opcode) {
    final EVM evm =
        MainnetEVMs.bogota(
            new AmsterdamGasCalculator(),
            BigInteger.ONE,
            evmName.equals("v1") ? ProgramRun.V1 : ProgramRun.V2);
    final Execution execution =
        ProgramRun.executeTracedInFrameTransaction(
            evm, Bytes.of(opcode, 0x00), Bytes.EMPTY, 100_000L, false, SLOTS, context(SENDER, 1));
    assertThat(execution.outcome().haltReason()).isEqualTo("INVALID_OPERATION");
    assertThat(execution.outcome().remainingGas()).isZero();
  }

  private static Execution run(
      final EVM evm,
      final Bytes code,
      final long gas,
      final boolean isStatic,
      final Map.Entry<String, Supplier<FrameTransactionContext>> context) {
    return ProgramRun.executeTracedInFrameTransaction(
        evm, code, Bytes.EMPTY, gas, isStatic, SLOTS, context.getValue().get());
  }

  private static String describe(final Execution execution) {
    final FrameTransactionContext context = execution.frame().getFrameTransactionContext().get();
    return execution.outcome()
        + " payer "
        + context.payer()
        + " sender approved "
        + context.senderApproved();
  }

  /**
   * A context with a proof frame, a VERIFY frame targeting the contract, which may approve both
   * scopes, and a SENDER frame to the callee.
   */
  private static FrameTransactionContext context(final Address sender, final int currentFrame) {
    final FrameTransactionContext context =
        new FrameTransactionContext(
            List.of(
                new FrameInfo(
                    FrameTransactionContext.MODE_PROOF,
                    0,
                    VERIFIER,
                    20_000L,
                    0L,
                    Wei.ZERO,
                    Bytes.concatenate(CLAIM, Bytes.fromHexString("0xa1a2a3a4a5"))),
                new FrameInfo(
                    FrameTransactionContext.MODE_VERIFY,
                    FrameTransactionContext.APPROVE_SCOPE_MASK,
                    CONTRACT,
                    50_000L,
                    10_000L,
                    Wei.ZERO,
                    Bytes.concatenate(PATTERN, Bytes.of(0xab, 0xcd))),
                new FrameInfo(
                    FrameTransactionContext.MODE_SENDER,
                    FrameTransactionContext.ATOMIC_BATCH_FLAG,
                    CALLEE,
                    70_000L,
                    0L,
                    Wei.of(3),
                    Bytes.of(0x11, 0x22, 0x33))),
            sender,
            SIGNATURE_HASH,
            9L,
            Wei.of(2),
            Wei.of(11),
            Wei.of(1_000));
    for (int completed = 0; completed < currentFrame; completed++) {
      context.recordFrameCompletion(
          completed, FrameTransactionContext.STATUS_SUCCESS, 21_000L, 300L);
    }
    context.setCurrentFrameIndex(currentFrame);
    return context;
  }

  /** {@code MSTORE(offset, word)}, with PUSH32 for the word. */
  private static Bytes mstore(final int offset, final Bytes word) {
    return Bytes.concatenate(Bytes.of(0x7f), word, Bytes.of(0x60, offset, 0x52));
  }

  /** Pushes the items, given top first, with one PUSH32 each. */
  private static Bytes push(final List<Bytes> topFirst) {
    final List<Bytes> pushes = new ArrayList<>();
    for (int i = topFirst.size() - 1; i >= 0; i--) {
      pushes.add(Bytes.of(0x7f));
      pushes.add(Bytes32.leftPad(topFirst.get(i)));
    }
    return Bytes.concatenate(pushes);
  }
}
