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

import {
  koffi,
  tidesdb_open,
  tidesdb_close,
  tidesdb_strerror,
  tidesdb_create_column_family,
  tidesdb_drop_column_family,
  tidesdb_rename_column_family,
  tidesdb_clone_column_family,
  tidesdb_get_column_family,
  tidesdb_list_column_families,
  tidesdb_txn_begin,
  tidesdb_txn_begin_with_isolation,
  tidesdb_txn_begin_cf,
  tidesdb_txn_begin_at_snapshot,
  tidesdb_txn_begin_at_seq,
  tidesdb_snapshot_create,
  tidesdb_oldest_readable_seq,
  tidesdb_recover_prepared,
  tidesdb_flush_memtable,
  tidesdb_is_flushing,
  tidesdb_sync_wal,
  tidesdb_backup,
  tidesdb_checkpoint,
  tidesdb_get_db_stats,
  tidesdb_get_cache_stats,
  tidesdb_get_stall_stats,
  tidesdb_get_io_stats,
  tidesdb_get_klog_encoding_stats,
  tidesdb_get_vlog_encoding_stats,
  tidesdb_stall_reason_name,
  tidesdb_io_class_name,
  tidesdb_raise_open_file_limit,
  tidesdb_compression_available,
  tidesdb_free,
  EncodingStatsStruct,
  PreparedTxnStruct,
  TDB_MAX_ENCODING_CHAINS,
  copyBytes,
  toBigInt,
  toNumber,
  RegisteredCallback,
} from "./ffi";
import { checkResult, TidesDBError } from "./error";
import { ColumnFamily, ColumnFamilyOwner } from "./column-family";
import { Transaction } from "./transaction";
import { Snapshot } from "./snapshot";
import {
  buildConfigStruct,
  buildCfConfigStruct,
  checkIsolationLevel,
  defaultColumnFamilyConfig,
  mergeDefined,
} from "./config";
import {
  Config,
  ColumnFamilyConfig,
  CacheStats,
  DbStats,
  EncodingStats,
  IoClass,
  IoStat,
  IoStats,
  IsolationLevel,
  CompressionAlgorithm,
  ErrorCode,
  StallReason,
  StallStat,
  StallStats,
} from "./types";

// Opaque pointer type for database
type DBPtr = unknown;

/**
 * A transaction that was prepared before the last shutdown and never
 * resolved, as listed by `TidesDB.recoverPrepared()`.
 */
export interface PreparedTransaction {
  /** The transaction id it was prepared under. */
  xid: Buffer;
  /** The transaction, in the prepared state. */
  txn: Transaction;
}

/**
 * TidesDB database instance.
 */
export class TidesDB implements ColumnFamilyOwner {
  private _db: DBPtr | null;
  private _hooks = new Map<bigint, RegisteredCallback>();

  private constructor(db: DBPtr) {
    this._db = db;
  }

  /**
   * Raise this process's open-file ceiling toward `desired` descriptors so a
   * database can keep more SSTables open. Call **before** `open()`, since the
   * engine lowers `maxOpenSSTables` to fit the ceiling at open time. An
   * explicit, opt-in operator action; a failed or partial raise is non-fatal.
   *
   * @param desired Target descriptor count; `<= 0` just reports the current ceiling.
   * @returns The open-file ceiling in effect after the attempt.
   */
  static raiseOpenFileLimit(desired: number): number {
    return tidesdb_raise_open_file_limit(desired) as number;
  }

  /**
   * Query whether a compression backend was compiled into the linked library.
   * Every algorithm is always defined, but whether it can actually be used is a
   * build-time choice (the `-DTIDESDB_WITH_*` options).
   *
   * @param algorithm Compression algorithm to check.
   * @returns `true` if the backend is available at runtime.
   */
  static isCompressionAvailable(algorithm: CompressionAlgorithm): boolean {
    return tidesdb_compression_available(algorithm) !== 0;
  }

  /**
   * The library's short description of a result code. An unrecognised code
   * describes itself as unknown.
   * @param code Any `ErrorCode` value.
   */
  static strerror(code: number): string {
    return tidesdb_strerror(code) as string;
  }

  /**
   * The library's stable short name for a stall reason.
   */
  static stallReasonName(reason: StallReason): string {
    return tidesdb_stall_reason_name(reason) as string;
  }

  /**
   * The library's stable short name for an io class.
   */
  static ioClassName(cls: IoClass): string {
    return tidesdb_io_class_name(cls) as string;
  }

  /**
   * Open or create a database with the given configuration. Fields left out
   * take the library defaults. Throws `ErrLocked` when another handle, in this
   * process or another, already has the directory open, and
   * `ErrRootExecution` when the process runs as root.
   */
  static open(config: Config): TidesDB {
    const cConfig = buildConfigStruct(config);

    const dbPtrOut: unknown[] = [null];
    const result = tidesdb_open(cConfig, dbPtrOut);
    checkResult(result, "failed to open database");

    return new TidesDB(dbPtrOut[0]);
  }

  /**
   * Get the internal pointer (for internal use).
   */
  get ptr(): DBPtr {
    if (!this._db) throw new Error("Database has been closed");
    return this._db;
  }

  /**
   * Keep a registered commit hook callback alive for a column family, and
   * release the one it replaces (for internal use).
   */
  setHook(cf: unknown, registered: RegisteredCallback | null): void {
    const key = koffi.address(cf);
    const previous = this._hooks.get(key);
    if (previous) koffi.unregister(previous);
    if (registered) {
      this._hooks.set(key, registered);
    } else {
      this._hooks.delete(key);
    }
  }

  /**
   * Close the database. Every transaction, iterator and snapshot derived from
   * it must already be freed. Pending data is flushed; a caller that needs it
   * on the device before closing calls `syncWal()` or `checkpoint()` first.
   */
  close(): void {
    if (this._db) {
      const result = tidesdb_close(this._db);
      this._db = null;
      for (const registered of this._hooks.values()) {
        koffi.unregister(registered);
      }
      this._hooks.clear();
      checkResult(result, "failed to close database");
    }
  }

  /**
   * Create a new column family. Fields left out of `config` take the library
   * defaults. Throws `ErrExists` if the name is taken.
   */
  createColumnFamily(name: string, config: ColumnFamilyConfig = {}): void {
    const merged = mergeDefined(defaultColumnFamilyConfig(), config);
    const cConfig = buildCfConfigStruct(merged, name);

    const result = tidesdb_create_column_family(this.ptr, name, cConfig);
    checkResult(result, "failed to create column family");
  }

  /**
   * Drop a column family and all associated data. This cannot be undone, and
   * any handle held for the family is invalid afterwards.
   */
  dropColumnFamily(name: string): void {
    const db = this.ptr;
    const cf = tidesdb_get_column_family(db, name);

    const result = tidesdb_drop_column_family(db, name);
    checkResult(result, "failed to drop column family");

    if (cf) this.setHook(cf, null);
  }

  /**
   * Rename a column family atomically. Existing handles stay valid. Throws
   * `ErrLocked` if the family stayed under compaction for the whole wait.
   * @param oldName Current name of the column family.
   * @param newName New name for the column family.
   */
  renameColumnFamily(oldName: string, newName: string): void {
    const result = tidesdb_rename_column_family(this.ptr, oldName, newName);
    checkResult(result, "failed to rename column family");
  }

  /**
   * Clone a column family with all its data to a new name. The clone is a
   * point-in-time copy, independent of the source; a commit hook on the source
   * is not copied.
   * @param sourceName Name of the source column family.
   * @param destName Name for the cloned column family.
   */
  cloneColumnFamily(sourceName: string, destName: string): void {
    const result = tidesdb_clone_column_family(this.ptr, sourceName, destName);
    checkResult(result, "failed to clone column family");
  }

  /**
   * Get a column family by name. Throws `ErrNotFound` if it does not exist.
   */
  getColumnFamily(name: string): ColumnFamily {
    const cfPtr = tidesdb_get_column_family(this.ptr, name);

    if (!cfPtr) {
      throw new TidesDBError(
        ErrorCode.ErrNotFound,
        `column family not found: ${name}`,
      );
    }

    return new ColumnFamily(this, cfPtr, name);
  }

  /**
   * List all column families in the database.
   */
  listColumnFamilies(): string[] {
    const namesPtrOut: unknown[] = [null];
    const countOut: number[] = [0];

    const result = tidesdb_list_column_families(
      this.ptr,
      namesPtrOut,
      countOut,
    );
    checkResult(result, "failed to list column families");

    const count = countOut[0];
    const array = namesPtrOut[0];
    if (count === 0 || !array) {
      return [];
    }

    // The array and every name in it were allocated for the caller.
    const ptrs = koffi.decode(array, "void *", count) as unknown[];
    const names = ptrs.map((p) => {
      const name = koffi.decode(p, "char", -1) as string;
      tidesdb_free(p);
      return name;
    });
    tidesdb_free(array);
    return names;
  }

  /**
   * Begin a new transaction at `IsolationLevel.ReadCommitted`.
   */
  beginTransaction(): Transaction {
    const txnPtrOut: unknown[] = [null];
    const result = tidesdb_txn_begin(this.ptr, txnPtrOut);
    checkResult(result, "failed to begin transaction");

    return new Transaction(txnPtrOut[0]);
  }

  /**
   * Begin a new transaction with the specified isolation level.
   */
  beginTransactionWithIsolation(isolation: IsolationLevel): Transaction {
    checkIsolationLevel(isolation);
    const txnPtrOut: unknown[] = [null];
    const result = tidesdb_txn_begin_with_isolation(
      this.ptr,
      isolation,
      txnPtrOut,
    );
    checkResult(result, "failed to begin transaction with isolation");

    return new Transaction(txnPtrOut[0]);
  }

  /**
   * Begin a new transaction at a column family's configured
   * `defaultIsolationLevel`.
   */
  beginTransactionCf(cf: ColumnFamily): Transaction {
    const txnPtrOut: unknown[] = [null];
    const result = tidesdb_txn_begin_cf(this.ptr, cf.ptr, txnPtrOut);
    checkResult(result, "failed to begin transaction for column family");

    return new Transaction(txnPtrOut[0]);
  }

  /**
   * Name the database as it stands now, so it can be read again later with
   * `beginTransactionAtSnapshot()`. Release the snapshot when done with it.
   */
  createSnapshot(): Snapshot {
    const snapPtrOut: unknown[] = [null];
    const result = tidesdb_snapshot_create(this.ptr, snapPtrOut);
    checkResult(result, "failed to create snapshot");

    return new Snapshot(snapPtrOut[0]);
  }

  /**
   * Begin a transaction whose reads resolve as of a snapshot. It runs at
   * `RepeatableRead` with its snapshot pinned there, and accepts writes whose
   * commit validates against that older point in time. The snapshot must
   * outlive the transaction.
   */
  beginTransactionAtSnapshot(snapshot: Snapshot): Transaction {
    const txnPtrOut: unknown[] = [null];
    const result = tidesdb_txn_begin_at_snapshot(
      this.ptr,
      snapshot.ptr,
      txnPtrOut,
    );
    checkResult(result, "failed to begin transaction at snapshot");

    return new Transaction(txnPtrOut[0]);
  }

  /**
   * Begin a transaction reading as of an explicit sequence, such as one from
   * `Transaction.readSnapshot()`. Throws `ErrTooOld` once compaction has
   * discarded the versions that sequence resolves to; a sequence stays
   * readable only while an open transaction or a snapshot holds it.
   */
  beginTransactionAtSeq(seq: bigint): Transaction {
    const txnPtrOut: unknown[] = [null];
    const result = tidesdb_txn_begin_at_seq(this.ptr, seq, txnPtrOut);
    checkResult(result, "failed to begin transaction at sequence");

    return new Transaction(txnPtrOut[0]);
  }

  /**
   * The oldest sequence `beginTransactionAtSeq()` still accepts. It only
   * rises while the database is open, and starts again from 0 after a reopen.
   */
  oldestReadableSeq(): bigint {
    return toBigInt(tidesdb_oldest_readable_seq(this.ptr));
  }

  /**
   * List the transactions that were prepared before the last shutdown and
   * never committed or rolled back. Each is in the prepared state; resolve it
   * with `commitPrepared()` or `rollbackPrepared()` and then free it.
   *
   * The set is fixed when the database opens, so calling this again before a
   * reopen lists the same transactions, including ones already resolved.
   * Resolve each entry once.
   */
  recoverPrepared(): PreparedTransaction[] {
    const db = this.ptr;
    const countOut: number[] = [0];
    let result = tidesdb_recover_prepared(db, null, 0, countOut);
    checkResult(result, "failed to count prepared transactions");

    const count = countOut[0];
    if (count <= 0) return [];

    const buf = Buffer.alloc(koffi.sizeof(PreparedTxnStruct) * count);
    result = tidesdb_recover_prepared(db, buf, count, countOut);
    checkResult(result, "failed to recover prepared transactions");

    const filled = Math.min(countOut[0], count);
    const entries = koffi.decode(buf, PreparedTxnStruct, filled) as Array<
      Record<string, unknown>
    >;
    return entries
      .filter((e) => e.txn)
      .map((e) => ({
        // the xid is borrowed from the database, so copy it out
        xid: copyBytes(e.xid, toNumber(e.xid_size)),
        txn: new Transaction(e.txn),
      }));
  }

  /**
   * Rotate the memtable and flush it to sstables, waiting a bounded time for
   * the flush queue to drain. The memtable is shared, so this flushes every
   * column family. Throws `ErrLocked` if the queue had not drained when the
   * wait expired; the flush itself carries on.
   */
  flushMemtable(): void {
    const result = tidesdb_flush_memtable(this.ptr);
    checkResult(result, "failed to flush memtable");
  }

  /**
   * Check whether an immutable memtable is queued or being flushed.
   */
  isFlushing(): boolean {
    return tidesdb_is_flushing(this.ptr) !== 0;
  }

  /**
   * Force an fsync of the write-ahead log, for explicit durability control
   * under `SyncMode.None` or `SyncMode.Interval`.
   */
  syncWal(): void {
    const result = tidesdb_sync_wal(this.ptr);
    checkResult(result, "failed to sync WAL");
  }

  /**
   * Write a consistent, directly openable copy of the database into `dir`,
   * which must be absent or empty. The backup briefly holds commits; a commit
   * or prepare held past the wait bound throws `ErrLocked` and has ended its
   * transaction, while a `commitPrepared()` held the same way stays prepared.
   * @param dir Backup directory path.
   */
  backup(dir: string): void {
    const result = tidesdb_backup(this.ptr, dir);
    checkResult(result, "failed to create backup");
  }

  /**
   * Establish a durability barrier in the live database: flush the memtable to
   * L1, then force the value log, the write-ahead log and the manifest to disk
   * regardless of the sync mode. It writes no copy; use `backup()` for that.
   */
  checkpoint(): void {
    const result = tidesdb_checkpoint(this.ptr);
    checkResult(result, "failed to create checkpoint");
  }

  /**
   * Get aggregate statistics across the entire database instance.
   */
  getDbStats(): DbStats {
    const s: Record<string, unknown> = {};
    const result = tidesdb_get_db_stats(this.ptr, s);
    checkResult(result, "failed to get database stats");

    return {
      numColumnFamilies: s.num_column_families as number,
      immutableMemtableCount: s.immutable_memtable_count as number,
      compactionPendingCount: s.compaction_pending_count as number,
      totalSstableCount: s.total_sstable_count as number,
      totalDataSizeBytes: toNumber(s.total_data_size_bytes),
      numOpenSstables: s.num_open_sstables as number,
      globalSeq: toBigInt(s.global_seq),
      minSnapshotSeq: toBigInt(s.min_snapshot_seq),
      activeTxnCount: s.active_txn_count as number,
      txnMemoryBytes: toNumber(s.txn_memory_bytes),
      txnCommits: toNumber(s.txn_commits),
      txnConflicts: toNumber(s.txn_conflicts),
      memtableBytes: toNumber(s.memtable_bytes),
      isFlushing: (s.is_flushing as number) !== 0,
      nextCfIndex: s.next_cf_index as number,
      walGeneration: toNumber(s.wal_generation),
      flushCount: toNumber(s.flush_count),
      compactionCount: toNumber(s.compaction_count),
      flushBytesWritten: toNumber(s.flush_bytes_written),
      compactionBytesWritten: toNumber(s.compaction_bytes_written),
      compactionBytesRead: toNumber(s.compaction_bytes_read),
      walBytesWritten: toNumber(s.wal_bytes_written),
      userBytesWritten: toNumber(s.user_bytes_written),
      vlogFileSize: toNumber(s.vlog_file_size),
      vlogValueCount: toNumber(s.vlog_value_count),
      vlogUsedBytes: toNumber(s.vlog_used_bytes),
      vlogStoredBytes: toNumber(s.vlog_stored_bytes),
      vlogLiveBytes: toNumber(s.vlog_live_bytes),
      vlogSegmentCount: toNumber(s.vlog_segment_count),
      vlogBytesWritten: toNumber(s.vlog_bytes_written),
      vlogDeadBytes: toNumber(s.vlog_dead_bytes),
      vlogReclaimCalls: toNumber(s.vlog_reclaim_calls),
      vlogReclaimPasses: toNumber(s.vlog_reclaim_passes),
      vlogSegmentsRetired: toNumber(s.vlog_segments_retired),
      vlogSegmentsDrainable: toNumber(s.vlog_segments_drainable),
      writesThrottled: toNumber(s.writes_throttled),
      writesBlocked: toNumber(s.writes_blocked),
      writeStallUs: toNumber(s.write_stall_us),
      writeStallCeilingHits: toNumber(s.write_stall_ceiling_hits),
    };
  }

  /**
   * Get statistics about the block cache.
   */
  getCacheStats(): CacheStats {
    const s: Record<string, unknown> = {};
    const result = tidesdb_get_cache_stats(this.ptr, s);
    checkResult(result, "failed to get cache stats");

    return {
      enabled: (s.enabled as number) !== 0,
      totalEntries: toNumber(s.total_entries),
      totalBytes: toNumber(s.total_bytes),
      hits: toNumber(s.hits),
      misses: toNumber(s.misses),
      hitRate: s.hit_rate as number,
      numPartitions: toNumber(s.num_partitions),
    };
  }

  /**
   * Get where writers have been made to wait since the database opened.
   */
  getStallStats(): StallStats {
    const s: Record<string, unknown> = {};
    const result = tidesdb_get_stall_stats(this.ptr, s);
    checkResult(result, "failed to get stall stats");

    const reasons: StallStat[] = (
      s.reasons as Array<Record<string, unknown>>
    ).map((r) => ({
      count: toNumber(r.count),
      totalUs: toNumber(r.total_us),
      maxUs: toNumber(r.max_us),
    }));

    return {
      walAppend: reasons[StallReason.WalAppend],
      rotateLock: reasons[StallReason.RotateLock],
      rotateWork: reasons[StallReason.RotateWork],
      admission: reasons[StallReason.Admission],
      manifestCommit: reasons[StallReason.ManifestCommit],
      reasons,
    };
  }

  /**
   * Get what each class of file asked of the device since the database
   * opened. Only the key logs and the write-ahead log are measured.
   */
  getIoStats(): IoStats {
    const s: Record<string, unknown> = {};
    const result = tidesdb_get_io_stats(this.ptr, s);
    checkResult(result, "failed to get io stats");

    const classes: IoStat[] = (
      s.classes as Array<Record<string, unknown>>
    ).map((c) => ({
      ops: toNumber(c.ops),
      bytes: toNumber(c.bytes),
      totalUs: toNumber(c.total_us),
      maxUs: toNumber(c.max_us),
    }));

    return {
      sstable: classes[IoClass.Sstable],
      wal: classes[IoClass.Wal],
      vlog: classes[IoClass.Vlog],
      classes,
    };
  }

  /**
   * Get what each encoding chain achieved on the key logs, one entry per
   * chain the live sstables were written with.
   */
  getKlogEncodingStats(): EncodingStats[] {
    return this.encodingStats(
      tidesdb_get_klog_encoding_stats,
      "failed to get klog encoding stats",
    );
  }

  /**
   * Get what each encoding chain achieved on the values separated into the
   * value log.
   */
  getVlogEncodingStats(): EncodingStats[] {
    return this.encodingStats(
      tidesdb_get_vlog_encoding_stats,
      "failed to get vlog encoding stats",
    );
  }

  private encodingStats(
    fn: (...args: unknown[]) => number,
    context: string,
  ): EncodingStats[] {
    const max = TDB_MAX_ENCODING_CHAINS;
    const buf = Buffer.alloc(koffi.sizeof(EncodingStatsStruct) * max);
    const countOut: unknown[] = [0];
    const result = fn(this.ptr, buf, max, countOut);
    checkResult(result, context);

    const count = Math.min(toNumber(countOut[0]), max);
    if (count === 0) return [];

    const entries = koffi.decode(buf, EncodingStatsStruct, count) as Array<
      Record<string, unknown>
    >;
    return entries.map((e) => ({
      ids: (e.ids as number[]).slice(0, e.id_count as number),
      logicalBytes: toNumber(e.logical_bytes),
      storedBytes: toNumber(e.stored_bytes),
      itemCount: toNumber(e.item_count),
    }));
  }
}
