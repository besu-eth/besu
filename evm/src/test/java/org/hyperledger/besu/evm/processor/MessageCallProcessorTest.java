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
package org.hyperledger.besu.evm.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.precompile.PrecompileContractRegistry;
import org.hyperledger.besu.evm.precompile.PrecompiledContract;
import org.hyperledger.besu.evm.testutils.TestMessageFrameBuilder;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@Nested
@ExtendWith(MockitoExtension.class)
class MessageCallProcessorTest extends AbstractMessageProcessorTest<MessageCallProcessor> {

  private static final Address SENDER = Address.fromHexString("0x5e4d");
  private static final Address RECIPIENT = Address.fromHexString("0xc0de");

  @Mock EVM evm;
  @Mock PrecompileContractRegistry precompileContractRegistry;
  @Mock PrecompiledContract contract;

  @Override
  protected MessageCallProcessor getAbstractMessageProcessor() {
    return new MessageCallProcessor(evm, precompileContractRegistry);
  }

  @Test
  public void callWithoutValueCreatesTheRecipientAndLeavesTheSenderUntouched() {
    final ToyWorld world = new ToyWorld();
    world.createAccount(SENDER, 1, Wei.of(10));
    final WorldUpdater updater = world.updater();
    final MessageFrame frame = callFrame(updater, Wei.ZERO);

    getAbstractMessageProcessor().start(frame);

    assertThat(frame.getState()).isEqualTo(MessageFrame.State.CODE_EXECUTING);
    assertThat(updater.getTouchedAccounts())
        .extracting(Account::getAddress)
        .containsExactly(RECIPIENT);
  }

  @Test
  public void callWithValueTransfersIt() {
    final ToyWorld world = new ToyWorld();
    world.createAccount(SENDER, 1, Wei.of(10));
    final WorldUpdater updater = world.updater();
    final MessageFrame frame = callFrame(updater, Wei.of(3));

    getAbstractMessageProcessor().start(frame);

    assertThat(frame.getState()).isEqualTo(MessageFrame.State.CODE_EXECUTING);
    assertThat(updater.get(SENDER).getBalance()).isEqualTo(Wei.of(7));
    assertThat(updater.get(RECIPIENT).getBalance()).isEqualTo(Wei.of(3));
  }

  private static MessageFrame callFrame(final WorldUpdater updater, final Wei value) {
    return new TestMessageFrameBuilder()
        .worldUpdater(updater)
        .sender(SENDER)
        .address(RECIPIENT)
        .value(value)
        .build();
  }

  /** The trace reports the gas the call actually used: a refunded requirement is not used. */
  @ParameterizedTest(name = "{index}: charged while executing {0}, refunded {1}")
  @CsvSource({"0, false", "200, false", "3100, false", "200, true"})
  void shouldTracePrecompileContractCall(
      final long chargedWhileExecuting, final boolean isRefundGas) {
    when(operationTracer.isEnabled()).thenReturn(true);
    final Address sender = Address.ZERO;
    final Address recipient = Address.fromHexString("0x1");

    final ToyWorld toyWorld = new ToyWorld();
    toyWorld.createAccount(sender);
    toyWorld.createAccount(recipient);

    final MessageFrame messageFrame =
        new TestMessageFrameBuilder()
            .worldUpdater(toyWorld)
            .sender(sender)
            .address(recipient)
            .initialGas(10_000L)
            .operationTracer(operationTracer)
            .build();

    when(precompileContractRegistry.get(any())).thenReturn(contract);
    when(contract.gasRequirement(any())).thenReturn(3000L);
    when(contract.computePrecompile(any(), eq(messageFrame)))
        .thenAnswer(
            invocation -> {
              messageFrame.decrementRemainingGas(chargedWhileExecuting);
              return new PrecompiledContract.PrecompileContractResult(
                  Bytes.EMPTY, isRefundGas, MessageFrame.State.COMPLETED_SUCCESS, Optional.empty());
            });

    getAbstractMessageProcessor().process(messageFrame);

    verify(operationTracer)
        .tracePrecompileCall(
            messageFrame, (isRefundGas ? 0L : 3000L) + chargedWhileExecuting, Bytes.EMPTY);
  }

  @Test
  public void shouldTracePrecompileContractCallOutOfGas() {
    Address sender = Address.ZERO;
    Address recipient = Address.fromHexString("0x1");

    ToyWorld toyWorld = new ToyWorld();
    toyWorld.createAccount(sender);
    toyWorld.createAccount(recipient);

    when(operationTracer.isEnabled()).thenReturn(true);
    final MessageFrame messageFrame =
        new TestMessageFrameBuilder()
            .worldUpdater(toyWorld)
            .sender(sender)
            .address(recipient)
            .initialGas(5L)
            .operationTracer(operationTracer)
            .build();

    when(precompileContractRegistry.get(any())).thenReturn(contract);
    when(contract.gasRequirement(any())).thenReturn(10L);

    getAbstractMessageProcessor().process(messageFrame);

    verify(operationTracer, times(1)).tracePrecompileCall(eq(messageFrame), anyLong(), any());
  }

  @Test
  void zeroValueCallDoesNotReadSender() {
    final Address sender = Address.fromHexString("0xfffffffffffffffffffffffffffffffffffffffe");
    final Address recipient = Address.fromHexString("0x1234");

    final ToyWorld world = new UnreadableAccountWorld(sender);
    world.createAccount(recipient);

    final MessageFrame messageFrame =
        new TestMessageFrameBuilder()
            .worldUpdater(world)
            .sender(sender)
            .address(recipient)
            .value(Wei.ZERO)
            .build();

    getAbstractMessageProcessor().start(messageFrame);

    assertThat(messageFrame.getState()).isEqualTo(MessageFrame.State.CODE_EXECUTING);
  }

  /** A world that fails on any read of one account, as a witness without its trie path does. */
  private static class UnreadableAccountWorld extends ToyWorld {
    private final Address unreadable;

    UnreadableAccountWorld(final Address unreadable) {
      this.unreadable = unreadable;
    }

    @Override
    public Account get(final Address address) {
      checkReadable(address);
      return super.get(address);
    }

    @Override
    public MutableAccount getAccount(final Address address) {
      checkReadable(address);
      return super.getAccount(address);
    }

    private void checkReadable(final Address address) {
      if (unreadable.equals(address)) {
        throw new IllegalStateException("Unexpected read of account " + address);
      }
    }
  }
}
