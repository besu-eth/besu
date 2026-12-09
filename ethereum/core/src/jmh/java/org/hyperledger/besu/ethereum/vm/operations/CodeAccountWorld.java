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
package org.hyperledger.besu.ethereum.vm.operations;

import static org.hyperledger.besu.ethereum.core.InMemoryKeyValueStorageProvider.createBonsaiInMemoryWorldStateArchive;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.chain.Blockchain;
import org.hyperledger.besu.ethereum.worldstate.WorldStateArchive;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.frame.BlockValues;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.Random;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * An in-memory Bonsai world state holding accounts with code, for benchmarks of the opcodes that
 * read another account's code (EXTCODESIZE, EXTCODECOPY, the CALL family).
 */
public final class CodeAccountWorld {

  /** The account the benchmarked frames execute as. */
  public static final Address CALLER =
      Address.fromHexString("0x00000000000000000000000000000000000c0de0");

  private CodeAccountWorld() {}

  /**
   * Creates an empty in-memory Bonsai world state.
   *
   * @return an updater over the empty world state
   * @throws Exception if the world state archive cannot be closed
   */
  public static WorldUpdater create() throws Exception {
    try (WorldStateArchive archive =
        createBonsaiInMemoryWorldStateArchive(mock(Blockchain.class))) {
      return archive.getWorldState().updater();
    }
  }

  /**
   * Creates an account holding {@code code}, commits it and loads it once, so that the trie path is
   * in memory before measuring.
   *
   * @param world the world state
   * @param address the account's address
   * @param code the account's code
   */
  public static void putAccount(final WorldUpdater world, final Address address, final Bytes code) {
    world.createAccount(address, 1, Wei.ZERO).setCode(code);
    world.commit();
    world.get(address);
  }

  /**
   * Returns deterministic code of {@code size} bytes. It starts with PUSH1, so it is never mistaken
   * for an EIP-7702 delegation designator or EOF code.
   *
   * @param size the code size in bytes
   * @return the code
   */
  public static Bytes code(final int size) {
    if (size == 0) {
      return Bytes.EMPTY;
    }
    final byte[] code = new byte[size];
    new Random(42L).nextBytes(code);
    code[0] = 0x60;
    return Bytes.wrap(code);
  }

  /**
   * Returns the EIP-7702 delegation designator pointing at {@code target}.
   *
   * @param target the delegation target
   * @return {@code 0xef0100 || target}
   */
  public static Bytes delegationDesignator(final Address target) {
    return Bytes.concatenate(Bytes.fromHexString("0xef0100"), target.getBytes());
  }

  /**
   * Returns a message-call frame builder over {@code world}, executing as {@link #CALLER} with
   * unlimited gas. Add {@code enableEvmV2(true)} for EVM v2 benchmarks.
   *
   * @param world the world state the frame reads accounts from
   * @return the frame builder
   */
  public static MessageFrame.Builder messageCallFrameBuilder(final WorldUpdater world) {
    return MessageFrame.builder()
        .worldUpdater(world)
        .originator(Address.ZERO)
        .gasPrice(Wei.ONE)
        .blobGasPrice(Wei.ONE)
        .blockValues(mock(BlockValues.class))
        .miningBeneficiary(Address.ZERO)
        .blockHashLookup((__, ___) -> Hash.ZERO)
        .type(MessageFrame.Type.MESSAGE_CALL)
        .initialGas(Long.MAX_VALUE)
        .address(CALLER)
        .contract(CALLER)
        .inputData(Bytes32.ZERO)
        .sender(Address.ZERO)
        .value(Wei.ZERO)
        .apparentValue(Wei.ZERO)
        .code(Code.EMPTY_CODE)
        .completer(__ -> {});
  }
}
