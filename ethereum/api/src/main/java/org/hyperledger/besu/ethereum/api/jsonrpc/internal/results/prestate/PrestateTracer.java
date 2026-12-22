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
package org.hyperledger.besu.ethereum.api.jsonrpc.internal.results.prestate;

import static org.hyperledger.besu.evm.internal.Words.clampedAdd;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.debug.TraceOptions;
import org.hyperledger.besu.ethereum.mainnet.ProtocolSpec;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.EvmSpecVersion;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.internal.Words;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.tracing.TracedStack;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.evm.worldstate.WorldView;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * Native {@code prestateTracer} implementation built directly on {@link OperationTracer} context
 * hooks instead of post-processing a full opcode-level trace.
 *
 * <p>Mirrors Geth's {@code eth/tracers/native/prestate.go}: snapshots the pre-transaction state of
 * every account touched by the transaction (sender, recipient, coinbase, 7702 authorities and
 * delegation targets, plus accounts and storage slots referenced by account/storage-accessing
 * opcodes), and in {@code diffMode} reports the post-transaction changes.
 *
 * <p>Geth's {@code OnOpcode} fires only after stack and gas validation succeeded, while Besu fires
 * {@link #tracePreExecution} before validation; state is therefore snapshotted eagerly into a
 * pending record and only installed when {@link #tracePostExecution} observes that the opcode did
 * not exceptionally halt.
 *
 * <p>One instance traces exactly one transaction and is not thread-safe.
 *
 * @see <a
 *     href="https://geth.ethereum.org/docs/developers/evm-tracing/built-in-tracers#prestate-tracer">
 *     Geth prestateTracer Documentation</a>
 */
public class PrestateTracer implements OperationTracer {

  private static final int BALANCE = 0x31;
  private static final int EXTCODESIZE = 0x3B;
  private static final int EXTCODECOPY = 0x3C;
  private static final int EXTCODEHASH = 0x3F;
  private static final int SLOAD = 0x54;
  private static final int SSTORE = 0x55;
  private static final int CREATE = 0xF0;
  private static final int CALL = 0xF1;
  private static final int CALLCODE = 0xF2;
  private static final int DELEGATECALL = 0xF4;
  private static final int CREATE2 = 0xF5;
  private static final int STATICCALL = 0xFA;
  private static final int SELFDESTRUCT = 0xFF;

  private final boolean diffMode;
  private final boolean disableCode;
  private final boolean disableStorage;
  private final boolean includeEmpty;
  private final boolean eip6780;
  private final boolean eip7702;
  private final int maxInitcodeSize;
  private final GasCalculator gasCalculator;
  private final EVM evm;

  private final Map<Address, AccountState> pre = new HashMap<>();
  private final Map<Address, AccountState> post = new HashMap<>();
  private final Set<Address> created = new HashSet<>();
  private final Set<Address> deleted = new HashSet<>();
  private boolean coinbaseLookedUp;
  private Pending pending;

  /**
   * Instantiates a new prestate tracer.
   *
   * @param traceOptions the trace options containing the tracer configuration
   * @param protocolSpec the protocol spec of the block containing the traced transaction
   */
  public PrestateTracer(final TraceOptions traceOptions, final ProtocolSpec protocolSpec) {
    this.diffMode = traceOptions.tracerConfigFlag("diffMode");
    this.disableCode = traceOptions.tracerConfigFlag("disableCode");
    this.disableStorage = traceOptions.tracerConfigFlag("disableStorage");
    this.includeEmpty = traceOptions.tracerConfigFlag("includeEmpty");
    final EvmSpecVersion evmVersion = protocolSpec.getEvm().getEvmVersion();
    this.eip6780 = evmVersion.compareTo(EvmSpecVersion.CANCUN) >= 0;
    this.eip7702 = evmVersion.compareTo(EvmSpecVersion.PRAGUE) >= 0;
    this.maxInitcodeSize = protocolSpec.getEvm().getMaxInitcodeSize();
    this.gasCalculator = protocolSpec.getGasCalculator();
    this.evm = protocolSpec.getEvm();
  }

  @Override
  public void tracePrepareTransaction(final WorldView worldView, final Transaction transaction) {
    pre.clear();
    post.clear();
    created.clear();
    deleted.clear();
    coinbaseLookedUp = false;
    pending = null;

    final Address from = transaction.getSender();
    final Address to;
    if (transaction.isContractCreation()) {
      to = transaction.contractAddress().orElseThrow();
      created.add(to);
    } else {
      to = transaction.getTo().orElseThrow();
      // Lookup the delegation target
      delegationTarget(worldView, to).ifPresent(target -> lookupAccount(worldView, target));
    }
    lookupAccount(worldView, from);
    lookupAccount(worldView, to);

    // Add accounts with authorizations to the prestate before they get applied.
    for (final var authorization : transaction.getCodeDelegationList().orElse(List.of())) {
      authorization.authorizer().ifPresent(authority -> lookupAccount(worldView, authority));
    }
  }

  @Override
  public void traceContextEnter(final MessageFrame frame) {
    if (!coinbaseLookedUp) {
      coinbaseLookedUp = true;
      lookupAccount(frame.getWorldUpdater(), frame.getMiningBeneficiary());
    }
  }

  @Override
  public void tracePreExecution(final MessageFrame frame) {
    pending = null;
    final Operation op = frame.getCurrentOperation();
    if (op == null || TracedStack.size(frame) < op.getStackItemsConsumed()) {
      return;
    }
    final WorldUpdater world = frame.getWorldUpdater();
    final Address self = frame.getRecipientAddress();
    switch (op.getOpcode()) {
      case SLOAD, SSTORE -> {
        if (disableStorage) {
          return;
        }
        final UInt256 key = UInt256.fromBytes(TracedStack.item(frame, 0));
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, self);
        final AccountState existing = pre.get(self);
        if (existing != null && existing.storage != null && existing.storage.containsKey(key)) {
          return;
        }
        final Account account = world.get(self);
        final UInt256 value = account == null ? UInt256.ZERO : account.getStorageValue(key);
        pending = new Pending(accounts, self, key, value, null, null);
      }
      case EXTCODECOPY, EXTCODEHASH, EXTCODESIZE, BALANCE -> {
        final Address target = Words.toAddress(TracedStack.item(frame, 0));
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, target);
        pending = new Pending(accounts, null, null, null, null, null);
      }
      case SELFDESTRUCT -> {
        final Address target = Words.toAddress(TracedStack.item(frame, 0));
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, target);
        final Address deletedAddress = (!eip6780 || created.contains(self)) ? self : null;
        pending = new Pending(accounts, null, null, null, null, deletedAddress);
      }
      case CALL, CALLCODE, DELEGATECALL, STATICCALL -> {
        final Address target = Words.toAddress(TracedStack.item(frame, 1));
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, target);
        // Lookup the delegation target
        delegationTarget(world, target).ifPresent(t -> snapshotInto(accounts, world, t));
        pending = new Pending(accounts, null, null, null, null, null);
      }
      case CREATE -> {
        final Account caller = world.get(self);
        final Address addr = Address.contractAddress(self, caller == null ? 0L : caller.getNonce());
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, addr);
        pending = new Pending(accounts, null, null, null, addr, null);
      }
      case CREATE2 -> {
        // Mirror the early aborts of the CREATE2 operation: Geth's OnOpcode fires only after gas
        // and initcode-size validation, and reading initcode before it would allocate memory the
        // EVM will refuse to expand. The cost is computed here rather than by the operation, which
        // reads the stack of only one of the EVM versions.
        final int offset = Words.clampedToInt(TracedStack.item(frame, 1));
        final int size = Words.clampedToInt(TracedStack.item(frame, 2));
        if (frame.getRemainingGas() < create2Cost(frame, offset, size)
            || size > maxInitcodeSize
            || (long) offset + size > Integer.MAX_VALUE) {
          return;
        }
        final Bytes initCode = size == 0 ? Bytes.EMPTY : frame.shadowReadMemory(offset, size);
        final Bytes32 salt = Bytes32.leftPad(TracedStack.item(frame, 3));
        final Bytes32 create2Hash =
            Bytes32.wrap(
                Hash.hash(
                        Bytes.concatenate(
                            Bytes.of((byte) 0xff),
                            self.getBytes(),
                            salt,
                            Hash.hash(initCode).getBytes()))
                    .getBytes());
        final Address addr = Address.extract(create2Hash);
        final List<Map.Entry<Address, AccountState>> accounts = new ArrayList<>(1);
        snapshotInto(accounts, world, addr);
        pending = new Pending(accounts, null, null, null, addr, null);
      }
      default -> {}
    }
  }

  @Override
  public void tracePostExecution(
      final MessageFrame frame, final Operation.OperationResult operationResult) {
    final Pending currentPending = pending;
    pending = null;
    // Besu fires tracePreExecution before stack/gas validation whereas Geth's OnOpcode fires
    // after it. Every halt Besu can raise on these opcodes corresponds to a Geth error raised
    // before OnOpcode: stack underflow, out-of-gas, EIP-3860 CODE_TOO_LARGE, and static-context
    // write protection (Geth checks readOnly inside the dynamic gas functions — gasCallIntrinsic,
    // gasCallEIP7702, makeSelfdestructGasFn, gasCreate2Eip3860 — not in the opcode body), so the
    // snapshot is discarded on exceptional halt.
    if (currentPending != null && frame.getState() != MessageFrame.State.EXCEPTIONAL_HALT) {
      currentPending.accounts().forEach(entry -> install(entry.getKey(), entry.getValue()));
      if (currentPending.storageAddress() != null) {
        final AccountState state = pre.get(currentPending.storageAddress());
        if (state != null && state.storage != null) {
          state.storage.putIfAbsent(currentPending.storageKey(), currentPending.storageValue());
        }
      }
      if (currentPending.createdAddress() != null) {
        created.add(currentPending.createdAddress());
      }
      // The opcode alone does not decide deletion: EIP-4758 SENDALL, which takes 0xFF from
      // Bogota, never tags the account, so only an account the operation tagged is deleted.
      if (currentPending.deletedAddress() != null
          && frame.getSelfDestructs().contains(currentPending.deletedAddress())) {
        deleted.add(currentPending.deletedAddress());
      }
    }
  }

  /**
   * Snapshots an account a precompile reads, such as the signer EIP-8151 {@code ecRecover} checks
   * the code of. Its output depends on that code even when it rejects the signer, so a replay of
   * the prestate needs the account. The precompile has paid for the read by now, so the snapshot is
   * installed at once.
   */
  @Override
  public void tracePrecompileAccountRead(final MessageFrame frame, final Address address) {
    lookupAccount(frame.getWorldUpdater(), address);
  }

  @Override
  public void traceEndTransaction(
      final WorldView worldView,
      final Transaction tx,
      final boolean status,
      final org.apache.tuweni.bytes.Bytes output,
      final List<org.hyperledger.besu.datatypes.Log> logs,
      final long gasUsed,
      final Set<Address> selfDestructs,
      final long timeNs) {
    if (diffMode) {
      processDiffState(worldView);
    }
    // Remove accounts that were empty prior to execution, unless the user
    // requested to include empty accounts.
    if (!includeEmpty) {
      pre.values().removeIf(state -> state.empty);
    }
  }

  /**
   * Builds the prestate tracer result for the traced transaction.
   *
   * @return the completed result (diff shape when {@code diffMode} is enabled)
   */
  public PrestateTracerResult buildResult() {
    return diffMode
        ? new PrestateTracerResult.Diff(toJson(post), toJson(pre))
        : new PrestateTracerResult.Prestate(toJson(pre));
  }

  private Map<String, PrestateTracerResult.Account> toJson(
      final Map<Address, AccountState> accounts) {
    final Map<String, PrestateTracerResult.Account> result = new TreeMap<>();
    accounts.forEach((addr, state) -> result.put(addr.toHexString(), state.toJson()));
    return result;
  }

  private void processDiffState(final WorldView world) {
    for (final Address addr : List.copyOf(pre.keySet())) {
      // The deleted account's state is pruned from post but kept in pre.
      if (deleted.contains(addr)) {
        continue;
      }
      final AccountState prevState = pre.get(addr);
      final Account now = world.get(addr);
      final Wei newBalance = now == null ? Wei.ZERO : now.getBalance();
      final long newNonce = now == null ? 0L : now.getNonce();
      // Geth reports the literal zero codeHash for an address with no stateObject, distinct
      // from an existing codeless account's EmptyCodeHash, and runs Finalise (EIP-161 empty
      // account deletion) before OnTxEnd. Besu fires traceEndTransaction before
      // clearAccountsThatAreEmpty runs, so approximate the post-clearing view by treating a
      // fully empty account as nonexistent. This is not exact: a pre-existing empty account that
      // was only read (never touched), or any empty account before EIP-161, is not deleted by
      // Geth and would not get a codeHash diff there, but does here.
      final boolean nonexistent =
          now == null
              || (now.getNonce() == 0 && now.getCode().isEmpty() && now.getBalance().isZero());
      final Hash newCodeHash = nonexistent ? Hash.ZERO : now.getCodeHash();
      final Bytes newCode = now == null ? Bytes.EMPTY : now.getCode();

      boolean modified = false;
      final AccountState postState = new AccountState();
      postState.storage = disableStorage ? null : new HashMap<>();

      if (!newBalance.equals(prevState.balance)) {
        modified = true;
        postState.balance = newBalance;
      }
      if (newNonce != prevState.nonce) {
        modified = true;
        postState.nonce = newNonce;
      }
      final Hash prevCodeHash = prevState.codeHash == null ? Hash.EMPTY : prevState.codeHash;
      if (!newCodeHash.equals(prevCodeHash)) {
        modified = true;
        postState.codeHash = newCodeHash;
      }
      if (!disableCode) {
        final Bytes prevCode = prevState.code == null ? Bytes.EMPTY : prevState.code;
        if (!newCode.equals(prevCode)) {
          modified = true;
          postState.code = newCode;
        }
      }
      if (!disableStorage && prevState.storage != null) {
        for (final var entry : List.copyOf(prevState.storage.entrySet())) {
          final UInt256 key = entry.getKey();
          final UInt256 val = entry.getValue();
          if (val.isZero()) {
            prevState.storage.remove(key);
          }
          final UInt256 newVal = now == null ? UInt256.ZERO : now.getStorageValue(key);
          if (val.equals(newVal)) {
            prevState.storage.remove(key);
          } else {
            modified = true;
            if (!newVal.isZero()) {
              postState.storage.put(key, newVal);
            }
          }
        }
      }
      if (modified) {
        post.put(addr, postState);
      } else {
        pre.remove(addr);
      }
    }
  }

  /** Snapshots the account if it is not already recorded. */
  private void lookupAccount(final WorldView world, final Address addr) {
    if (!pre.containsKey(addr)) {
      install(addr, snapshotAccount(world, addr));
    }
  }

  /** Snapshots the account into {@code out} if not already recorded in {@code pre}. */
  private void snapshotInto(
      final List<Map.Entry<Address, AccountState>> out,
      final WorldUpdater world,
      final Address addr) {
    if (!pre.containsKey(addr)) {
      out.add(Map.entry(addr, snapshotAccount(world, addr)));
    }
  }

  private void install(final Address addr, final AccountState state) {
    pre.putIfAbsent(addr, state);
  }

  private AccountState snapshotAccount(final WorldView world, final Address addr) {
    final Account account = world.get(addr);
    final AccountState state = new AccountState();
    state.balance = account == null ? Wei.ZERO : account.getBalance();
    state.nonce = account == null ? 0L : account.getNonce();
    final Bytes rawCode = account == null ? Bytes.EMPTY : account.getCode();
    state.code = rawCode.isEmpty() ? null : rawCode;
    final Hash rawCodeHash = account == null ? Hash.EMPTY : account.getCodeHash();
    state.codeHash =
        (Hash.EMPTY.equals(rawCodeHash) || Hash.ZERO.equals(rawCodeHash)) ? null : rawCodeHash;
    // Storage is always empty at snapshot time, so the emptiness check reduces to
    // nonce/code/balance; it must run before disableCode clears the code.
    state.empty = state.nonce == 0 && state.code == null && state.balance.isZero();
    if (disableCode) {
      state.code = null;
    }
    state.storage = disableStorage ? null : new HashMap<>();
    return state;
  }

  private long create2Cost(final MessageFrame frame, final int offset, final int size) {
    return clampedAdd(
        clampedAdd(
            gasCalculator.txCreateCost(),
            gasCalculator.memoryExpansionGasCost(frame, offset, size)),
        clampedAdd(gasCalculator.createKeccakCost(size), gasCalculator.initcodeCost(size)));
  }

  private Optional<Address> delegationTarget(final WorldView world, final Address addr) {
    if (eip7702) {
      final Account account = world.get(addr);
      if (account != null && evm.isDelegationIndicator(account.getCode())) {
        return Optional.of(CodeDelegationHelper.getTargetAddress(account.getCode()));
      }
    }
    return Optional.empty();
  }

  /**
   * Snapshot read during {@link #tracePreExecution} and installed only when the opcode did not
   * exceptionally halt.
   *
   * @param accounts accounts to install (never null, may be empty)
   * @param storageAddress contract whose storage slot was read (null when not a storage access)
   * @param storageKey the storage slot key
   * @param storageValue the storage slot value read before execution
   * @param createdAddress address created by a CREATE/CREATE2 opcode (null when not creating)
   * @param deletedAddress address 0xFF deletes under Geth's rules, kept only if the operation
   *     tagged it for self-destruct (null when not deleting)
   */
  private record Pending(
      List<Map.Entry<Address, AccountState>> accounts,
      Address storageAddress,
      UInt256 storageKey,
      UInt256 storageValue,
      Address createdAddress,
      Address deletedAddress) {}

  private static final class AccountState {
    Wei balance;
    long nonce;
    Bytes code;
    Hash codeHash;
    Map<UInt256, UInt256> storage;
    boolean empty;

    PrestateTracerResult.Account toJson() {
      return new PrestateTracerResult.Account(
          balance == null ? null : balance.toShortHexString(),
          code == null ? null : code.toHexString(),
          codeHash == null ? null : codeHash.toHexString(),
          nonce == 0 ? null : nonce,
          storage == null || storage.isEmpty()
              ? null
              : storage.entrySet().stream()
                  .collect(
                      TreeMap::new,
                      (m, e) -> m.put(e.getKey().toHexString(), e.getValue().toHexString()),
                      TreeMap::putAll));
    }
  }
}
