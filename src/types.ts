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
 * Compression algorithms supported by TidesDB. Every value is always defined,
 * but a backend is only usable when the linked library was built with it; ask
 * `TidesDB.isCompressionAvailable()` before choosing one. The numeric value is
 * also the encoding id recorded in an encoding pipeline.
 */
export enum CompressionAlgorithm {
  NoCompression = 0,
  SnappyCompression = 1,
  Lz4Compression = 2,
  ZstdCompression = 3,
  Lz4FastCompression = 4,
}

/**
 * Durability modes for the write-ahead log, which is shared by every column
 * family and so set once per database.
 */
export enum SyncMode {
  /** Nothing at commit; a crash of the process or the machine may lose commits. */
  None = 0,
  /** fsync every commit; no commit is lost on a crash. */
  Full = 1,
  /** fsync on a background interval; only a machine crash can lose the last interval. */
  Interval = 2,
}

/**
 * Log levels. A message is emitted when its severity is at or above the
 * configured level, so a higher level emits fewer lines.
 */
export enum LogLevel {
  None = 0,
  Trace = 1,
  Info = 2,
  Warn = 3,
  Error = 4,
}

/**
 * Transaction isolation levels, weakest to strongest.
 */
export enum IsolationLevel {
  /** Every version is visible, including sequences still in progress. */
  ReadUncommitted = 0,
  /** The newest committed version, with the ceiling re-read on every operation. */
  ReadCommitted = 1,
  /** Frozen snapshot; commit validates that every key read is unchanged and no key appeared in a scanned range. */
  RepeatableRead = 2,
  /** Frozen snapshot; commit claims each written key first-committer-wins. */
  Snapshot = 3,
  /** Both of the checks above. */
  Serializable = 4,
}

/**
 * Transaction lifecycle state, as reported by `Transaction.state()`.
 */
export enum TxnState {
  /** Buffering writes, not yet resolved. */
  Active = 0,
  /** Durably prepared under an xid, awaiting commit or rollback. */
  Prepared = 1,
  /** Committed and applied. */
  Committed = 2,
  /** Rolled back, aborted or expired. */
  Aborted = 3,
}

/**
 * Places a writer can be made to wait, indexing `StallStats.reasons`.
 */
export enum StallReason {
  /** Waiting on the write-ahead log, for staging space or for the write. */
  WalAppend = 0,
  /** Waiting to take the rotation lock while another committer rotated. */
  RotateLock = 1,
  /** Performing a memtable rotation on everyone's behalf. */
  RotateWork = 2,
  /** Held by write admission because the unflushed backlog was too deep. */
  Admission = 3,
  /** Inside a manifest commit. */
  ManifestCommit = 4,
}

/**
 * Kinds of file the engine writes, indexing `IoStats.classes`.
 */
export enum IoClass {
  /** Key logs, written by flush and compaction. */
  Sstable = 0,
  /** The write-ahead log. */
  Wal = 1,
  /** Value log segments. */
  Vlog = 2,
}

/**
 * Result codes from TidesDB.
 */
export enum ErrorCode {
  Success = 0,
  ErrMemory = -1,
  ErrInvalidArgs = -2,
  ErrNotFound = -3,
  ErrIO = -4,
  ErrCorruption = -5,
  ErrExists = -6,
  /** Another transaction committed a conflicting write first; retry the transaction. */
  ErrConflict = -7,
  /** A value does not fit the space that has to hold it. */
  ErrTooLarge = -8,
  ErrMemoryLimit = -9,
  /** Invalid database handle, or the database is closing. */
  ErrInvalidDB = -10,
  ErrUnknown = -11,
  /**
   * Transient contention. Nothing was written and nothing is lost; retry. A
   * commit or prepare that reports it behind a backup has ended its
   * transaction, so the whole transaction is retried. Also returned when the
   * directory is already open in another handle.
   */
  ErrLocked = -12,
  /** Defined by TidesDB 10 but not returned by any operation. */
  ErrReadonly = -13,
  /** The transaction outlived its timeout and was aborted. */
  ErrTxnExpired = -14,
  /** The device or filesystem is out of space; retrying succeeds once space is freed. */
  ErrNoSpace = -15,
  /** The transaction was aborted from outside with `Transaction.requestAbort()`. */
  ErrTxnAborted = -16,
  /** The requested point in time is no longer reconstructable. */
  ErrTooOld = -17,
  /** The process runs as root, which TidesDB refuses on POSIX systems. */
  ErrRootExecution = -18,
}

/**
 * Configuration for opening a TidesDB instance. The memtable, write-ahead log,
 * value log, block cache and worker pool are shared by every column family, so
 * their settings live here. Any field left out takes the library default.
 */
export interface Config {
  /** Path to the database directory. */
  dbPath: string;
  /** Number of flush worker threads. */
  numFlushThreads?: number;
  /** Number of compaction worker threads. */
  numCompactionThreads?: number;
  /** Minimum severity to log. Logging is process-wide; the last database opened sets it. */
  logLevel?: LogLevel;
  /** Size in bytes of the block cache for hot sstable blocks. */
  blockCacheSize?: number;
  /**
   * Maximum concurrently open sstable file handles. Lowered at open to fit the
   * process's open-file ceiling; see `TidesDB.raiseOpenFileLimit()`.
   */
  maxOpenSSTables?: number;
  /** Write the log to `<dbPath>/LOG` instead of stderr. The sink is process-wide. */
  logToFile?: boolean;
  /** Size in bytes past which the log file is truncated, 0 for never. Only with `logToFile`. */
  logTruncationAt?: number;
  /** Memory the active memtable may occupy before it is rotated, 0 for auto. */
  memtableWriteBufferSize?: number;
  /** Memtable skip list max level, 0 for the default. */
  memtableSkipListMaxLevel?: number;
  /** Memtable skip list level probability, 0 for the default. */
  memtableSkipListProbability?: number;
  /** Durability mode for the write-ahead log. */
  memtableSyncMode?: SyncMode;
  /** fsync interval in microseconds for `SyncMode.Interval`, 0 for the default. */
  memtableSyncIntervalUs?: number;
  /**
   * Values at or above this size go to the shared value log, 0 for the default.
   * Keep it at or under a quarter of a column family's `btreeKlogBlockSize`.
   */
  valueSeparationThreshold?: number;
  /** Size at which the value log seals a segment and opens a new one, 0 for the default. */
  vlogSegmentSize?: number;
  /** Immutable memtable queue depth at which writes stall for backpressure, 0 for never. */
  memtableL0QueueStallThreshold?: number;
  /** Seconds the active memtable may sit unwritten before it is rotated, 0 for never. */
  memtableIdleFlushSeconds?: number;
  /**
   * Seconds a transaction may stay active before its next operation expires
   * it, 0 for no timeout. Override per transaction with `Transaction.setTimeout()`.
   */
  txnTimeoutSeconds?: number;
}

/**
 * Configuration for a column family. Any field left out takes the library
 * default on create, and keeps its current value on a runtime update. Every
 * field can be changed at runtime.
 */
export interface ColumnFamilyConfig {
  /** Target size ratio between successive levels. */
  levelSizeRatio?: number;
  /** Floor on the level count. */
  minLevels?: number;
  /** How far above the largest level the dividing level sits. */
  dividingLevelOffset?: number;
  /** Keep every value in the key log whatever its size, ignoring `Config.valueSeparationThreshold`. */
  keepValuesInline?: boolean;
  /** Target btree key-log node size in bytes, 0 to let the btree choose its own larger default. */
  btreeKlogBlockSize?: number;
  /**
   * Encodings applied in order to key-log nodes and separated values, at most
   * eight stages. Empty stores data verbatim.
   */
  encodingPipeline?: CompressionAlgorithm[];
  /**
   * Shorthand for a one-stage `encodingPipeline`. When set it replaces the
   * pipeline; `CompressionAlgorithm.NoCompression` clears it.
   */
  compressionAlgorithm?: CompressionAlgorithm;
  /** Build bloom filters for point-get pruning. */
  enableBloomFilter?: boolean;
  /** Target bloom filter false-positive rate. */
  bloomFpr?: number;
  /** Isolation level for transactions begun with `TidesDB.beginTransactionCf()`. */
  defaultIsolationLevel?: IsolationLevel;
  /** L1 sstable count that triggers compaction. */
  l1FileCountTrigger?: number;
  /**
   * Tombstone density in `[0, 1]` above which an sstable escalates compaction,
   * 0 to disable.
   */
  tombstoneDensityTrigger?: number;
  /** Minimum entries for an sstable to be judged by the density trigger, 0 for no minimum. */
  tombstoneDensityMinEntries?: number;
}

/**
 * Statistics for a column family. The `level*` arrays have `numLevels`
 * entries, index 0 being L1. Memtable figures are database-level and live in
 * `DbStats`.
 */
export interface CfStats {
  /** The family's current name, which reflects renames. */
  name: string;
  /** Deepest level that holds an sstable, 0 for a family with nothing flushed. */
  numLevels: number;
  /** A copy of the column family configuration. */
  config: ColumnFamilyConfig;
  /** On-disk size of each level in bytes. */
  levelSizes: number[];
  /** Sstable count of each level. */
  levelNumSSTables: number[];
  /** Key count of each level. */
  levelKeyCounts: number[];
  /** Tombstone count of each level. */
  levelTombstoneCounts: number[];
  /** Sum of each sstable's distinct key count. */
  totalKeys: number;
  /** The family's own on-disk size, the sum of its key logs. */
  totalDataSize: number;
  /** Average key length in bytes. */
  avgKeySize: number;
  /** Average value length in bytes. */
  avgValueSize: number;
  /** Point-lookup read amplification, the sstables a worst-case get may probe. */
  readAmp: number;
  /** Total btree nodes. */
  btreeTotalNodes: number;
  /** Maximum btree height. */
  btreeMaxHeight: number;
  /** Average btree height. */
  btreeAvgHeight: number;
  /** Total tombstones across every sstable. */
  totalTombstones: number;
  /** `totalTombstones / totalKeys`, 0 when there are no keys. */
  tombstoneRatio: number;
  /** Worst per-sstable tombstone density observed. */
  maxSstDensity: number;
  /** 1-based level where `maxSstDensity` was observed, 0 if none. */
  maxSstDensityLevel: number;
  /** This family's attributed share of write-ahead log bytes. */
  walBytesWritten: number;
  /** On-disk bytes this family's flushes wrote. */
  flushBytesWritten: number;
  /** On-disk bytes this family's compactions wrote. */
  compactionBytesWritten: number;
  /** On-disk bytes this family's compactions read. */
  compactionBytesRead: number;
  /** Logical key and value bytes committed to this family. */
  userBytesWritten: number;
  /** Compactions this family has run. */
  compactionCount: number;
  /** Distinct keys still only in the shared memtables. */
  unflushedKeyCount: number;
  /** Memory held by this family's bloom filter directories outside the block cache. */
  filterResidentBytes: number;
}

/**
 * Database-level statistics. Sequence numbers are bigints, everything else is
 * a number.
 */
export interface DbStats {
  /** Number of column families. */
  numColumnFamilies: number;
  /** Immutable memtables awaiting flush (the L0 queue depth). */
  immutableMemtableCount: number;
  /** Compaction jobs queued. */
  compactionPendingCount: number;
  /** Total sstables across every column family and level. */
  totalSstableCount: number;
  /** On-disk key-log bytes across every column family. */
  totalDataSizeBytes: number;
  /** Currently open sstable file handles. */
  numOpenSstables: number;
  /** Current global sequence number (the MVCC clock). */
  globalSeq: bigint;
  /** Oldest frozen snapshot any live transaction holds. */
  minSnapshotSeq: bigint;
  /** Live registered transactions (read committed and stronger). */
  activeTxnCount: number;
  /** Bytes held by in-flight transactions. */
  txnMemoryBytes: number;
  /** Transactions committed since open. */
  txnCommits: number;
  /** Commits and prepares refused with a conflict since open. */
  txnConflicts: number;
  /** Memory the active memtable occupies. */
  memtableBytes: number;
  /** Whether an immutable memtable is queued or flushing. */
  isFlushing: boolean;
  /** Next column family id to be assigned. */
  nextCfIndex: number;
  /** Generation of the active write-ahead log. */
  walGeneration: number;
  /** Sstables flushed across every column family. */
  flushCount: number;
  /** Compactions run across every column family. */
  compactionCount: number;
  /** Flush output bytes. */
  flushBytesWritten: number;
  /** Compaction output bytes. */
  compactionBytesWritten: number;
  /** Compaction input bytes. */
  compactionBytesRead: number;
  /** Framed write-ahead log bytes, measured at the append. */
  walBytesWritten: number;
  /** Logical committed bytes. */
  userBytesWritten: number;
  /** Total value-log file size. */
  vlogFileSize: number;
  /** Values currently indexed in the value log. */
  vlogValueCount: number;
  /** Uncompressed length the indexed values represent. */
  vlogUsedBytes: number;
  /** On-disk length of the indexed values. */
  vlogStoredBytes: number;
  /** Value-log bytes the live sstables still reference. */
  vlogLiveBytes: number;
  /** Open value-log segment files. */
  vlogSegmentCount: number;
  /** Value-log bytes ever appended, reclamation rewrites included. */
  vlogBytesWritten: number;
  /** Value-log bytes beyond what live values account for. */
  vlogDeadBytes: number;
  /** Value-log reclaims attempted. */
  vlogReclaimCalls: number;
  /** Value-log reclaim passes that drained a segment. */
  vlogReclaimPasses: number;
  /** Value-log segment files a reclaim has unlinked. */
  vlogSegmentsRetired: number;
  /** Sealed segments worth draining. */
  vlogSegmentsDrainable: number;
  /** Commits the L0 admission policy made dwell. */
  writesThrottled: number;
  /** Commits the L0 admission policy made wait for the flush queue. */
  writesBlocked: number;
  /** Total microseconds commits were held in L0 admission. */
  writeStallUs: number;
  /** Commits admitted only because the admission wait ceiling expired. */
  writeStallCeilingHits: number;
}

/**
 * Statistics for the block cache.
 */
export interface CacheStats {
  /** Whether the block cache is enabled. */
  enabled: boolean;
  /** Total number of cached entries. */
  totalEntries: number;
  /** Total bytes used by the cache. */
  totalBytes: number;
  /** Cache hits. */
  hits: number;
  /** Cache misses. */
  misses: number;
  /** `hits / (hits + misses)`, 0 before any lookup. */
  hitRate: number;
  /** Number of cache partitions. */
  numPartitions: number;
}

/**
 * How much waiting one stall reason accounted for since the database opened.
 */
export interface StallStat {
  /** How many times a thread waited here. */
  count: number;
  /** The summed wait in microseconds. */
  totalUs: number;
  /** The longest single wait in microseconds. */
  maxUs: number;
}

/**
 * Where writers have been made to wait since the database opened.
 */
export interface StallStats {
  walAppend: StallStat;
  rotateLock: StallStat;
  rotateWork: StallStat;
  admission: StallStat;
  manifestCommit: StallStat;
  /** Every reason, indexed by `StallReason`. */
  reasons: StallStat[];
}

/**
 * What one class of file asked of the device since the database opened.
 */
export interface IoStat {
  /** Writes issued. */
  ops: number;
  /** Bytes written. */
  bytes: number;
  /** The summed time inside those writes in microseconds. */
  totalUs: number;
  /** The slowest single write in microseconds. */
  maxUs: number;
}

/**
 * What each class of file asked of the device since the database opened.
 */
export interface IoStats {
  sstable: IoStat;
  wal: IoStat;
  vlog: IoStat;
  /** Every class, indexed by `IoClass`. */
  classes: IoStat[];
}

/**
 * What one encoding chain achieved on the data it wrote.
 */
export interface EncodingStats {
  /** Encoding ids in the order applied, empty when stored verbatim. Ids 1 to 4 are `CompressionAlgorithm` values. */
  ids: number[];
  /** Size of the data before encoding. */
  logicalBytes: number;
  /** Size of the data on disk. */
  storedBytes: number;
  /** Values for the value log, sstables for the key logs. */
  itemCount: number;
}

/**
 * What a query planner needs to know about a key range.
 */
export interface RangeStats {
  /** Sstables a scan of the range would merge. */
  sstablesOverlapping: number;
  /** Live keys the range holds. */
  estimatedKeys: number;
  /** Whether `estimatedKeys` was counted exactly rather than estimated. */
  keysExact: boolean;
}

/**
 * The newest committed version of a key, from `Transaction.getLatest()`.
 */
export interface LatestValue {
  /** The value, or null when the key is absent. */
  value: Buffer | null;
  /** The sequence to pass to `Transaction.setWriteBase()`, returned for an absent key too. */
  seq: bigint;
}

/**
 * A single operation in a committed transaction batch, passed to commit hook
 * callbacks.
 */
export interface CommitOp {
  /** The key, or the inclusive lower bound of a range or prefix delete. */
  key: Buffer;
  /** The value, or null for every kind of delete. */
  value: Buffer | null;
  /**
   * The exclusive upper bound of a range or prefix delete, so every key in
   * `[key, rangeEnd)` was deleted. Null for every other operation, and for a
   * range delete with no upper bound.
   */
  rangeEnd: Buffer | null;
  /** Absolute expiry in Unix seconds as the engine stored it, -1 when it never expires. */
  ttl: number;
  /** Whether this is a delete (point, single, range or prefix). */
  isDelete: boolean;
}

/**
 * Callback invoked after a transaction commits to a column family, with that
 * family's whole batch. Return 0 on success; a non-zero return or a thrown
 * error is logged by the engine as a warning and does not roll back the commit.
 */
export type CommitHookCallback = (ops: CommitOp[], commitSeq: bigint) => number;
