// Package tidesdb
// Copyright (C) TidesDB
//
// Original Author: Alex Gaetano Padula
//
// Licensed under the Mozilla Public License, v. 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.mozilla.org/en-US/MPL/2.0/
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * # TidesDB
 *
 * TypeScript bindings for TidesDB - A high-performance embedded key-value storage engine.
 *
 * TidesDB is a fast and efficient key-value storage engine library written in C.
 * The underlying data structure is based on a log-structured merge-tree (LSM-tree).
 * This TypeScript binding provides a safe, idiomatic interface to TidesDB 10 with full
 * support for all features.
 *
 * ## Features
 *
 * - MVCC with five isolation levels from READ UNCOMMITTED to SERIALIZABLE
 * - Snapshots, point-in-time reads and two-phase commit
 * - Column families (isolated key spaces sharing one memtable and write-ahead log)
 * - Bidirectional and range-bounded iterators
 * - TTL (time to live) support with automatic key expiration
 * - Range and prefix deletes
 * - Per column family encoding pipelines (LZ4, LZ4 Fast, ZSTD, Snappy)
 * - Bloom filters, a block cache, and detailed statistics
 * - Savepoints for partial transaction rollback
 *
 * ## Example
 *
 * ```typescript
 * import { TidesDB } from 'tidesdb';
 *
 * // Open database
 * const db = TidesDB.open({ dbPath: './mydb' });
 *
 * // Create a column family
 * db.createColumnFamily('my_cf');
 *
 * // Get the column family
 * const cf = db.getColumnFamily('my_cf');
 *
 * // Write data in a transaction
 * const txn = db.beginTransaction();
 * txn.put(cf, Buffer.from('key1'), Buffer.from('value1'));
 * txn.put(cf, Buffer.from('key2'), Buffer.from('value2'), 60); // expires in 60 s
 * txn.commit();
 * txn.free();
 *
 * // Read data
 * const readTxn = db.beginTransaction();
 * const value = readTxn.get(cf, Buffer.from('key1'));
 * console.log('Value:', value.toString());
 *
 * // Iterate over data
 * const iter = readTxn.newIterator(cf);
 * iter.seekToFirst();
 * while (iter.isValid()) {
 *   const { key, value: val } = iter.keyValue();
 *   console.log(`Key: ${key.toString()}, Value: ${val.toString()}`);
 *   iter.next();
 * }
 * iter.free();
 * readTxn.free();
 *
 * // Close database
 * db.close();
 * ```
 */

// Re-export all public types and classes
export { TidesDB, PreparedTransaction } from './tidesdb';
export { defaultConfig, defaultColumnFamilyConfig } from './config';
export { ColumnFamily } from './column-family';
export { Transaction } from './transaction';
export { Iterator } from './iterator';
export { Snapshot } from './snapshot';
export { TidesDBError, checkResult } from './error';
export {
  TDB_MAX_CF_NAME_LEN,
  TDB_ENCODING_PIPELINE_MAX,
  TDB_MAX_RANGE_BOUND_SIZE,
  TDB_MAX_LEVELS,
  TDB_MAX_ENCODING_CHAINS,
} from './ffi';
export {
  CompressionAlgorithm,
  SyncMode,
  LogLevel,
  IsolationLevel,
  TxnState,
  StallReason,
  IoClass,
  ErrorCode,
  Config,
  ColumnFamilyConfig,
  CfStats,
  DbStats,
  CacheStats,
  StallStat,
  StallStats,
  IoStat,
  IoStats,
  EncodingStats,
  RangeStats,
  LatestValue,
  CommitOp,
  CommitHookCallback,
} from './types';
