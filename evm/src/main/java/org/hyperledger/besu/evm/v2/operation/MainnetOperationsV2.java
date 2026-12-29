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
package org.hyperledger.besu.evm.v2.operation;

import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.log.EIP7708TransferLogEmitter;
import org.hyperledger.besu.evm.log.TransferLogEmitter;
import org.hyperledger.besu.evm.operation.OperationRegistry;
import org.hyperledger.besu.evm.operation.SStoreOperation;

import java.math.BigInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/** The EVM v2 operations of each mainnet fork. */
public final class MainnetOperationsV2 {

  private MainnetOperationsV2() {
    // utility class
  }

  /**
   * Builds frontier's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @return the operations
   */
  public static OperationRegistry frontier(final GasCalculator gasCalculator) {
    final OperationRegistry registry = new OperationRegistry();
    registerFrontierOperations(registry, gasCalculator);
    return registry;
  }

  /**
   * Builds homestead's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @return the operations
   */
  public static OperationRegistry homestead(final GasCalculator gasCalculator) {
    final OperationRegistry registry = new OperationRegistry();
    registerHomesteadOperations(registry, gasCalculator);
    return registry;
  }

  /**
   * Builds byzantium's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @return the operations
   */
  public static OperationRegistry byzantium(final GasCalculator gasCalculator) {
    final OperationRegistry registry = new OperationRegistry();
    registerByzantiumOperations(registry, gasCalculator);
    return registry;
  }

  /**
   * Builds constantinople's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @return the operations
   */
  public static OperationRegistry constantinople(final GasCalculator gasCalculator) {
    final OperationRegistry registry = new OperationRegistry();
    registerConstantinopleOperations(registry, gasCalculator);
    return registry;
  }

  /**
   * Builds istanbul's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry istanbul(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerIstanbulOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds london's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry london(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerLondonOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds paris's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry paris(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerParisOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds shanghai's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry shanghai(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerShanghaiOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds cancun's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry cancun(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerCancunOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds prague's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry prague(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerPragueOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds Osaka's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry osaka(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerOsakaOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds amsterdam's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry amsterdam(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerAmsterdamOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds heze's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry heze(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerHezeOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds bogota's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry bogota(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerBogotaOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds polis's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry polis(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerPolisOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds bangkok's EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry bangkok(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerBangkokOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds the future EIPs' EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry futureEips(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerFutureEipsOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Builds the experimental EIPs' EVM v2 operations.
   *
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   * @return the operations
   */
  public static OperationRegistry experimentalEips(
      final GasCalculator gasCalculator, final BigInteger chainId) {
    final OperationRegistry registry = new OperationRegistry();
    registerExperimentalEipsOperations(registry, gasCalculator, chainId);
    return registry;
  }

  /**
   * Register frontier's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   */
  private static void registerFrontierOperations(
      final OperationRegistry registry, final GasCalculator gasCalculator) {
    for (int i = 0; i < 255; i++) {
      registry.put(new InvalidOperationV2(i, gasCalculator));
    }
    registry.put(new AddOperationV2(gasCalculator));
    registry.put(new MulOperationV2(gasCalculator));
    registry.put(new SubOperationV2(gasCalculator));
    registry.put(new DivOperationV2(gasCalculator));
    registry.put(new SDivOperationV2(gasCalculator));
    registry.put(new ModOperationV2(gasCalculator));
    registry.put(new SModOperationV2(gasCalculator));
    registry.put(new AddModOperationV2(gasCalculator));
    registry.put(new MulModOperationV2(gasCalculator));
    registry.put(new ExpOperationV2(gasCalculator));
    registry.put(new SignExtendOperationV2(gasCalculator));
    registry.put(new LtOperationV2(gasCalculator));
    registry.put(new GtOperationV2(gasCalculator));
    registry.put(new SLtOperationV2(gasCalculator));
    registry.put(new SGtOperationV2(gasCalculator));
    registry.put(new EqOperationV2(gasCalculator));
    registry.put(new IsZeroOperationV2(gasCalculator));
    registry.put(new AndOperationV2(gasCalculator));
    registry.put(new OrOperationV2(gasCalculator));
    registry.put(new XorOperationV2(gasCalculator));
    registry.put(new NotOperationV2(gasCalculator));
    registry.put(new ByteOperationV2(gasCalculator));
    registry.put(new Keccak256OperationV2(gasCalculator));
    registry.put(new AddressOperationV2(gasCalculator));
    registry.put(new BalanceOperationV2(gasCalculator));
    registry.put(new OriginOperationV2(gasCalculator));
    registry.put(new CallerOperationV2(gasCalculator));
    registry.put(new CallValueOperationV2(gasCalculator));
    registry.put(new CallDataLoadOperationV2(gasCalculator));
    registry.put(new CallDataSizeOperationV2(gasCalculator));
    registry.put(new CallDataCopyOperationV2(gasCalculator));
    registry.put(new CodeSizeOperationV2(gasCalculator));
    registry.put(new CodeCopyOperationV2(gasCalculator));
    registry.put(new GasPriceOperationV2(gasCalculator));
    registry.put(new ExtCodeCopyOperationV2(gasCalculator));
    registry.put(new ExtCodeSizeOperationV2(gasCalculator));
    registry.put(new BlockHashOperationV2(gasCalculator));
    registry.put(new CoinbaseOperationV2(gasCalculator));
    registry.put(new TimestampOperationV2(gasCalculator));
    registry.put(new NumberOperationV2(gasCalculator));
    registry.put(new DifficultyOperationV2(gasCalculator));
    registry.put(new GasLimitOperationV2(gasCalculator));
    registry.put(new PopOperationV2(gasCalculator));
    registry.put(new MLoadOperationV2(gasCalculator));
    registry.put(new MStoreOperationV2(gasCalculator));
    registry.put(new MStore8OperationV2(gasCalculator));
    registry.put(new SLoadOperationV2(gasCalculator));
    registry.put(new SStoreOperationV2(gasCalculator, SStoreOperation.FRONTIER_MINIMUM));
    registry.put(new JumpOperationV2(gasCalculator));
    registry.put(new JumpiOperationV2(gasCalculator));
    registry.put(new PCOperationV2(gasCalculator));
    registry.put(new MSizeOperationV2(gasCalculator));
    registry.put(new GasOperationV2(gasCalculator));
    registry.put(new JumpDestOperationV2(gasCalculator));
    registry.put(new ReturnOperationV2(gasCalculator));
    registry.put(new StopOperationV2(gasCalculator));
    registry.put(new SelfDestructOperationV2(gasCalculator, false, TransferLogEmitter.NOOP));
    registry.put(new CreateOperationV2(gasCalculator));
    registry.put(new CallOperationV2(gasCalculator));
    registry.put(new CallCodeOperationV2(gasCalculator));
    registry.put(new PushOperationV2.SingleByte(1, gasCalculator));

    // Register the PUSH2, PUSH3, ..., PUSH32 operations.
    for (int i = 2; i <= 8; ++i) {
      registry.put(new PushOperationV2.SingleLimb(i, gasCalculator));
    }
    for (int i = 9; i <= 32; ++i) {
      registry.put(new PushOperationV2.MultiLimb(i, gasCalculator));
    }

    // Register the DUP1, DUP2, ..., DUP16 operations.
    for (int i = 1; i <= 16; ++i) {
      registry.put(new DupOperationV2(i, gasCalculator));
    }

    // Register the SWAP1, SWAP2, ..., SWAP16 operations.
    for (int i = 1; i <= 16; ++i) {
      registry.put(new SwapOperationV2(i, gasCalculator));
    }

    // Register the LOG0, LOG1, ..., LOG4 operations.
    for (int i = 0; i < 5; ++i) {
      registry.put(new LogOperationV2(i, gasCalculator));
    }
  }

  /**
   * Register homestead's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   */
  private static void registerHomesteadOperations(
      final OperationRegistry registry, final GasCalculator gasCalculator) {
    registerFrontierOperations(registry, gasCalculator);
    registry.put(new DelegateCallOperationV2(gasCalculator));
  }

  /**
   * Register byzantium's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   */
  private static void registerByzantiumOperations(
      final OperationRegistry registry, final GasCalculator gasCalculator) {
    registerHomesteadOperations(registry, gasCalculator);
    registry.put(new ReturnDataCopyOperationV2(gasCalculator));
    registry.put(new ReturnDataSizeOperationV2(gasCalculator));
    registry.put(new RevertOperationV2(gasCalculator));
    registry.put(new StaticCallOperationV2(gasCalculator));
  }

  /**
   * Register constantinople's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   */
  private static void registerConstantinopleOperations(
      final OperationRegistry registry, final GasCalculator gasCalculator) {
    registerByzantiumOperations(registry, gasCalculator);
    registry.put(new Create2OperationV2(gasCalculator));
    registry.put(new ShlOperationV2(gasCalculator));
    registry.put(new ShrOperationV2(gasCalculator));
    registry.put(new SarOperationV2(gasCalculator));
    registry.put(new ExtCodeHashOperationV2(gasCalculator));
  }

  /**
   * Register istanbul's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerIstanbulOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerConstantinopleOperations(registry, gasCalculator);
    registry.put(
        new ChainIdOperationV2(gasCalculator, Bytes32.leftPad(Bytes.of(chainId.toByteArray()))));
    registry.put(new SelfBalanceOperationV2(gasCalculator));
    registry.put(new SStoreOperationV2(gasCalculator, SStoreOperation.EIP_1706_MINIMUM));
  }

  /**
   * Register london's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerLondonOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerIstanbulOperations(registry, gasCalculator, chainId);
    registry.put(new BaseFeeOperationV2(gasCalculator));
  }

  /**
   * Register paris's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerParisOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerLondonOperations(registry, gasCalculator, chainId);
    registry.put(new PrevRanDaoOperationV2(gasCalculator));
  }

  /**
   * Register shanghai's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerShanghaiOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerParisOperations(registry, gasCalculator, chainId);
    registry.put(new PushOperationV2.SingleByte(0, gasCalculator));
  }

  /**
   * Register cancun's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerCancunOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerShanghaiOperations(registry, gasCalculator, chainId);

    // EIP-1153 TSTORE/TLOAD
    registry.put(new TStoreOperationV2(gasCalculator));
    registry.put(new TLoadOperationV2(gasCalculator));

    // EIP-4844 BLOBHASH
    registry.put(new BlobHashOperationV2(gasCalculator));

    // EIP-5656 MCOPY
    registry.put(new MCopyOperationV2(gasCalculator));

    // EIP-6780 nerf self destruct
    registry.put(new SelfDestructOperationV2(gasCalculator, true, TransferLogEmitter.NOOP));

    // EIP-7516 BLOBBASEFEE
    registry.put(new BlobBaseFeeOperationV2(gasCalculator));
  }

  /**
   * Register prague's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerPragueOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerCancunOperations(registry, gasCalculator, chainId);
  }

  /**
   * Register Osaka's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerOsakaOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerPragueOperations(registry, gasCalculator, chainId);

    // EIP-7939: CLZ opcode
    registry.put(new CountLeadingZerosOperationV2(gasCalculator));
  }

  /**
   * Register amsterdam's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerAmsterdamOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerOsakaOperations(registry, gasCalculator, chainId);

    // EIP-7708: SelfDestruct with transfer log emission
    registry.put(
        new SelfDestructOperationV2(gasCalculator, true, EIP7708TransferLogEmitter.INSTANCE));

    // EIP-7843 SLOTNUM opcode
    registry.put(new SlotNumOperationV2(gasCalculator));

    // EIP-8024: DUPN, SWAPN, EXCHANGE
    registry.put(new DupNOperationV2(gasCalculator));
    registry.put(new SwapNOperationV2(gasCalculator));
    registry.put(new ExchangeOperationV2(gasCalculator));
  }

  /**
   * Register heze's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerHezeOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerAmsterdamOperations(registry, gasCalculator, chainId);
  }

  /**
   * Register bogota's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerBogotaOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerHezeOperations(registry, gasCalculator, chainId);
  }

  /**
   * Register polis's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerPolisOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerBogotaOperations(registry, gasCalculator, chainId);
  }

  /**
   * Register bangkok's EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerBangkokOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerPolisOperations(registry, gasCalculator, chainId);
  }

  /**
   * Register the future EIPs' EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerFutureEipsOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerBogotaOperations(registry, gasCalculator, chainId);

    // EIP-5920 PAY opcode
    registry.put(new PayOperationV2(gasCalculator));
  }

  /**
   * Register the experimental EIPs' EVM v2 operations.
   *
   * @param registry the registry
   * @param gasCalculator the gas calculator
   * @param chainId the chain id
   */
  private static void registerExperimentalEipsOperations(
      final OperationRegistry registry,
      final GasCalculator gasCalculator,
      final BigInteger chainId) {
    registerFutureEipsOperations(registry, gasCalculator, chainId);
  }
}
