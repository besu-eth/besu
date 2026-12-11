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
package org.hyperledger.besu.ethereum.core;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.TransactionType;
import org.hyperledger.besu.datatypes.Wei;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;

/**
 * Frame transactions whose EIP-7825 bound, {@code max(frame_tx_intrinsic_gas + total execution gas,
 * calldata_floor_gas)}, sits at the cap of 2^24 or just past it. No fixture exists for an
 * EIP-8141-only fork, so the frame sizes are worked out by hand from the EIP-8141 formulas:
 *
 * <ul>
 *   <li>Standard: one VERIFY frame with empty data, so {@code frame_tx_intrinsic_gas = 12,000 + 475
 *       = 12,475} and the floor is {@code 12,000 + 64 x 79 = 17,056}. An execution limit of {@code
 *       2^24 - 12,475 = 16,764,741} reaches the cap exactly.
 *   <li>Floor: a VERIFY frame with an execution limit of 100,000 plus a DEFAULT frame carrying
 *       {@code n} zero bytes. The intrinsic gas is {@code 12,000 + 2 x 475 + 4n} while the floor,
 *       64 gas for each of the {@code 79 + 79 + n} serialized frame bytes, is {@code 22,112 + 64n},
 *       so the floor binds. It moves in steps of 64 and cannot meet the cap exactly: {@code n =
 *       261,798} gives a floor of 16,777,184, 32 under the cap; one more zero byte gives
 *       16,777,248, 32 over.
 * </ul>
 *
 * <p>Every vector also declares state gas, which the cap does not count.
 */
public final class FrameGasCapVectors {

  /** The EIP-7825 transaction gas limit cap the vectors are built against. */
  public static final long CAP = 16_777_216L;

  private static final Address SENDER =
      Address.fromHexString("0x2129976602d58c0b4bd97278eb25aeeec63a7e17");
  private static final long AT_CAP_EXECUTION_GAS = 16_764_741L;
  private static final int AT_CAP_FLOOR_ZERO_BYTES = 261_798;
  private static final long VERIFY_STATE_GAS = 1_566_720L;
  private static final long FLOOR_FRAME_STATE_GAS = 400_000L;

  private FrameGasCapVectors() {}

  /**
   * Intrinsic plus execution gas is exactly the cap; valid.
   *
   * @return the transaction
   */
  public static Transaction atCapStandard() {
    return build(List.of(verifyFrame(AT_CAP_EXECUTION_GAS)));
  }

  /**
   * One more unit of frame execution gas than {@link #atCapStandard()}; over the cap.
   *
   * @return the transaction
   */
  public static Transaction aboveCapStandard() {
    return build(List.of(verifyFrame(AT_CAP_EXECUTION_GAS + 1)));
  }

  /**
   * The calldata floor binds, 32 under the cap; valid.
   *
   * @return the transaction
   */
  public static Transaction atCapFloor() {
    return floorVariant(AT_CAP_FLOOR_ZERO_BYTES);
  }

  /**
   * One more zero byte than {@link #atCapFloor()}, which takes the calldata floor 32 over the cap.
   *
   * @return the transaction
   */
  public static Transaction aboveCapFloor() {
    return floorVariant(AT_CAP_FLOOR_ZERO_BYTES + 1);
  }

  private static Transaction floorVariant(final int zeroBytes) {
    return build(
        List.of(
            verifyFrame(100_000L),
            new Frame(
                Frame.MODE_DEFAULT,
                0,
                Optional.empty(),
                0L,
                FLOOR_FRAME_STATE_GAS,
                Wei.ZERO,
                Bytes.wrap(new byte[zeroBytes]))));
  }

  private static Frame verifyFrame(final long executionGas) {
    return new Frame(
        Frame.MODE_VERIFY,
        Frame.APPROVE_SCOPE_MASK,
        Optional.empty(),
        executionGas,
        VERIFY_STATE_GAS,
        Wei.ZERO,
        Bytes.EMPTY);
  }

  private static Transaction build(final List<Frame> frames) {
    return Transaction.builder()
        .type(TransactionType.FRAME)
        .chainId(BigInteger.ONE)
        .nonce(0L)
        .sender(SENDER)
        .frames(frames)
        .maxFee(Wei.fromEth(1))
        .maxPriorityFeePerGas(Wei.ZERO)
        .versionedHashes(List.of())
        .build();
  }
}
