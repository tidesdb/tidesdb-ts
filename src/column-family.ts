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
  tidesdb_get_cf_stats,
  tidesdb_cf_estimate_cardinality,
  tidesdb_range_stats,
  tidesdb_compact,
  tidesdb_compact_range,
  tidesdb_is_compacting,
  tidesdb_cf_update_runtime_config,
  tidesdb_cf_set_commit_hook,
  CommitOpStruct,
  commitHookPtrType,
  copyBytes,
  toBigInt,
  toNumber,
  RegisteredCallback,
} from "./ffi";
import { checkResult } from "./error";
import {
  buildCfConfigStruct,
  decodeCfConfigStruct,
  mergeDefined,
} from "./config";
import {
  CfStats,
  ColumnFamilyConfig,
  CommitOp,
  CommitHookCallback,
  RangeStats,
} from "./types";

// Opaque pointer types for column family and database
type CFPtr = unknown;
type DBPtr = unknown;

/**
 * The parts of an open database a column family handle needs: the database
 * pointer for calls that take one, and the registry that keeps commit hook
 * callbacks alive until they are replaced, cleared or the database closes.
 */
export interface ColumnFamilyOwner {
  readonly ptr: DBPtr;
  setHook(cf: CFPtr, registered: RegisteredCallback | null): void;
}

/**
 * Represents a column family in TidesDB. Handles are cheap; several may refer
 * to the same family. A handle is invalid once its family is dropped or the
 * database is closed.
 */
export class ColumnFamily {
  private _cf: CFPtr;
  private _name: string;
  private _owner: ColumnFamilyOwner;

  constructor(owner: ColumnFamilyOwner, cf: CFPtr, name: string) {
    this._owner = owner;
    this._cf = cf;
    this._name = name;
  }

  /**
   * Get the name the handle was looked up by. A rename keeps the handle valid
   * but does not change this; `getStats().name` reports the current name.
   */
  get name(): string {
    return this._name;
  }

  /**
   * Get the internal pointer (for internal use).
   */
  get ptr(): CFPtr {
    return this._cf;
  }

  /**
   * Get statistics about the column family.
   */
  getStats(): CfStats {
    const out: Record<string, unknown> = {};
    const result = tidesdb_get_cf_stats(this._cf, out);
    checkResult(result, "failed to get stats");

    const numLevels = out.num_levels as number;
    const levels = (field: string): number[] =>
      (out[field] as unknown[]).slice(0, numLevels).map(toNumber);
    const config = out.config as Record<string, unknown>;

    return {
      name: config.name as string,
      numLevels,
      config: decodeCfConfigStruct(config),
      levelSizes: levels("level_sizes"),
      levelNumSSTables: levels("level_num_sstables"),
      levelKeyCounts: levels("level_key_counts"),
      levelTombstoneCounts: levels("level_tombstone_counts"),
      totalKeys: toNumber(out.total_keys),
      totalDataSize: toNumber(out.total_data_size),
      avgKeySize: out.avg_key_size as number,
      avgValueSize: out.avg_value_size as number,
      readAmp: out.read_amp as number,
      btreeTotalNodes: toNumber(out.btree_total_nodes),
      btreeMaxHeight: out.btree_max_height as number,
      btreeAvgHeight: out.btree_avg_height as number,
      totalTombstones: toNumber(out.total_tombstones),
      tombstoneRatio: out.tombstone_ratio as number,
      maxSstDensity: out.max_sst_density as number,
      maxSstDensityLevel: out.max_sst_density_level as number,
      walBytesWritten: toNumber(out.wal_bytes_written),
      flushBytesWritten: toNumber(out.flush_bytes_written),
      compactionBytesWritten: toNumber(out.compaction_bytes_written),
      compactionBytesRead: toNumber(out.compaction_bytes_read),
      userBytesWritten: toNumber(out.user_bytes_written),
      compactionCount: toNumber(out.compaction_count),
      unflushedKeyCount: toNumber(out.unflushed_key_count),
      filterResidentBytes: toNumber(out.filter_resident_bytes),
    };
  }

  /**
   * Estimate the number of distinct keys in the column family.
   */
  estimateCardinality(): number {
    const out: unknown[] = [0];
    const result = tidesdb_cf_estimate_cardinality(this._cf, out);
    checkResult(result, "failed to estimate cardinality");
    return toNumber(out[0]);
  }

  /**
   * Describe the key range `[keyA, keyB)` for a query planner: how many
   * sstables a scan would merge and how many live keys it holds. Both figures
   * come from one layout snapshot, and the count includes data still in the
   * memtable.
   * @param keyA Range start, inclusive.
   * @param keyB Range end, exclusive.
   */
  rangeStats(keyA: Buffer, keyB: Buffer): RangeStats {
    const out: Record<string, unknown> = {};
    const result = tidesdb_range_stats(
      this._owner.ptr,
      this._cf,
      keyA,
      keyA.length,
      keyB,
      keyB.length,
      out,
    );
    checkResult(result, "failed to get range stats");

    return {
      sstablesOverlapping: toNumber(out.sstables_overlapping),
      estimatedKeys: toNumber(out.estimated_keys),
      keysExact: (out.keys_exact as number) !== 0,
    };
  }

  /**
   * Synchronously run one forced compaction pass, merging even when no
   * trigger is due. Throws `ErrLocked` without waiting if the family is
   * already compacting, being reconfigured or being renamed; retry later.
   */
  compact(): void {
    const result = tidesdb_compact(this._owner.ptr, this._cf);
    checkResult(result, "failed to compact column family");
  }

  /**
   * Synchronously compact every SSTable whose key range overlaps
   * `[startKey, endKey)`. Output is merged toward the largest level affected.
   *
   * Pass `null` for an unbounded endpoint on that side. Both endpoints
   * `null` or empty is rejected with `ErrInvalidArgs`; for full compaction
   * use `compact()`. Throws `ErrLocked` without waiting if the family is
   * already compacting or the layout moved while planning.
   *
   * @param startKey Inclusive start key, or null for unbounded.
   * @param endKey Exclusive end key, or null for unbounded.
   */
  compactRange(startKey: Buffer | null, endKey: Buffer | null): void {
    const startBuf = startKey && startKey.length > 0 ? startKey : null;
    const endBuf = endKey && endKey.length > 0 ? endKey : null;
    const startSize = startBuf ? startBuf.length : 0;
    const endSize = endBuf ? endBuf.length : 0;

    const result = tidesdb_compact_range(
      this._owner.ptr,
      this._cf,
      startBuf,
      startSize,
      endBuf,
      endSize,
    );
    checkResult(result, "failed to compact range");
  }

  /**
   * Check if a compaction is in progress. This is also true while a runtime
   * configuration update or a rename holds the family.
   * @returns true if compacting, false otherwise.
   */
  isCompacting(): boolean {
    return tidesdb_is_compacting(this._cf) !== 0;
  }

  /**
   * Apply configuration changes at runtime. Every field can change, since
   * keys are always ordered byte-wise. Fields left out of `config` keep their
   * current values. Throws `ErrLocked` without waiting if the family is
   * compacting or under another reconfiguration or rename, and
   * `ErrInvalidArgs` for a configuration that fails validation.
   * @param config Fields to change.
   * @param persistToDisk If true, write the configuration to the manifest so
   *                      it survives a reopen.
   */
  updateRuntimeConfig(
    config: ColumnFamilyConfig,
    persistToDisk: boolean = false,
  ): void {
    const merged = mergeDefined(this.getStats().config, config);
    const cConfig = buildCfConfigStruct(merged, this._name);

    const result = tidesdb_cf_update_runtime_config(
      this._owner.ptr,
      this._cf,
      cConfig,
      persistToDisk ? 1 : 0,
    );
    checkResult(result, "failed to update runtime config");
  }

  /**
   * Set a commit hook callback for this column family, replacing any existing
   * one. The callback fires synchronously on the committing thread after every
   * commit (and every `commitPrepared()`) that touches the family, with the
   * family's whole batch, once the commit is logged, applied and visible. It is
   * not a durability signal under `SyncMode.None` or `SyncMode.Interval`.
   * The hook belongs to the column family, not the handle, and stays installed
   * until it is replaced, cleared, or the database closes.
   * @param callback Function invoked with (ops, commitSeq). Return 0 on success.
   */
  setCommitHook(callback: CommitHookCallback): void {
    const wrapper = (
      opsPtr: unknown,
      numOps: number,
      commitSeq: unknown,
      _ctx: unknown,
    ): number => {
      try {
        return callback(decodeCommitOps(opsPtr, numOps), toBigInt(commitSeq));
      } catch {
        return -1;
      }
    };

    const registered = koffi.register(wrapper, commitHookPtrType);
    const result = tidesdb_cf_set_commit_hook(
      this._owner.ptr,
      this._cf,
      registered,
      null,
    );
    if (result !== 0) {
      koffi.unregister(registered);
      checkResult(result, "failed to set commit hook");
    }
    this._owner.setHook(this._cf, registered);
  }

  /**
   * Clear the commit hook for this column family.
   * Disables the callback immediately.
   */
  clearCommitHook(): void {
    const result = tidesdb_cf_set_commit_hook(
      this._owner.ptr,
      this._cf,
      null,
      null,
    );
    checkResult(result, "failed to clear commit hook");
    this._owner.setHook(this._cf, null);
  }
}

/**
 * Decode the ops a commit hook receives. A delete that carries a value is a
 * range or prefix delete, and the value is its exclusive upper bound.
 */
function decodeCommitOps(opsPtr: unknown, numOps: number): CommitOp[] {
  if (numOps <= 0 || !opsPtr) return [];

  const rawOps = koffi.decode(opsPtr, CommitOpStruct, numOps) as Array<
    Record<string, unknown>
  >;

  return rawOps.map((raw) => {
    const isDelete = (raw.is_delete as number) !== 0;
    const bytes = copyBytes(raw.value, raw.value_size as number);
    return {
      key: copyBytes(raw.key, raw.key_size as number),
      value: isDelete ? null : bytes,
      rangeEnd: isDelete && bytes.length > 0 ? bytes : null,
      ttl: toNumber(raw.ttl),
      isDelete,
    };
  });
}
