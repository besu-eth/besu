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
package org.hyperledger.besu.plugin.services.metrics;

/**
 * Statistics supplied by an external cache. Counts are non-negative and cumulative for the lifetime
 * of the cache. Size is the number of entries currently in the cache.
 *
 * @param hitCount the total number of requests that found an entry in the cache
 * @param missCount the total number of requests that did not find an entry in the cache
 * @param evictionCount the total number of evicted entries
 * @param size the current number of cached entries
 */
public record ExternalCacheStats(long hitCount, long missCount, long evictionCount, long size) {}
