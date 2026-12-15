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

import koffi from "koffi";

// The struct layouts below mirror the TidesDB 10.3.0 public header (db.h)
// field for field, since koffi marshals them in place. src/layout.test.ts
// checks every size and offset against what the C compiler reports, and
// tools/struct-layout.c regenerates those figures when the header changes.

/** Longest column family name, including the terminating NUL. */
export const TDB_MAX_CF_NAME_LEN = 128;
/** Most stacked encodings a column family may apply. */
export const TDB_ENCODING_PIPELINE_MAX = 8;
/** Longest bound a range or prefix delete accepts, in bytes. */
export const TDB_MAX_RANGE_BOUND_SIZE = 256;
/** Number of sstable levels the per-level stat arrays are sized to. */
export const TDB_MAX_LEVELS = 8;
/** Most encoding chains the encoding stats calls report. */
export const TDB_MAX_ENCODING_CHAINS = 16;
/** Number of stall reasons in tidesdb_stall_stats_t. */
export const TDB_STALL_COUNT = 5;
/** Number of io classes in tidesdb_io_stats_t. */
export const TDB_IO_COUNT = 3;

// time_t is 64 bits on every target the binding is built and tested for
// (64-bit Linux, macOS and Windows).
const TIME_T = "int64_t";

// Opaque handles, used only through pointers
const tidesdb_t = koffi.opaque("tidesdb_t");
const tidesdb_column_family_t = koffi.opaque("tidesdb_column_family_t");
const tidesdb_txn_t = koffi.opaque("tidesdb_txn_t");
const tidesdb_snapshot_t = koffi.opaque("tidesdb_snapshot_t");
const tidesdb_iter_t = koffi.opaque("tidesdb_iter_t");

export const tidesdbPtr = koffi.pointer(tidesdb_t);
export const columnFamilyPtr = koffi.pointer(tidesdb_column_family_t);
export const txnPtr = koffi.pointer(tidesdb_txn_t);
export const snapshotPtr = koffi.pointer(tidesdb_snapshot_t);
export const iterPtr = koffi.pointer(tidesdb_iter_t);

// tidesdb_commit_op_t, one operation of a committed batch passed to a hook
export const CommitOpStruct = koffi.struct("tidesdb_commit_op_t", {
  key: "const uint8_t *",
  key_size: "size_t",
  value: "const uint8_t *",
  value_size: "size_t",
  ttl: TIME_T,
  is_delete: "int",
});

const commitHookProto = koffi.proto("tidesdb_commit_hook_fn", "int", [
  "const tidesdb_commit_op_t *",
  "int",
  "uint64_t",
  "void *",
]);
export const commitHookPtrType = koffi.pointer(commitHookProto);

/** A JavaScript function registered with koffi as a C callback. */
export type RegisteredCallback = ReturnType<typeof koffi.register>;

// tidesdb_column_family_config_t
export const ColumnFamilyConfigStruct = koffi.struct(
  "tidesdb_column_family_config_t",
  {
    name: koffi.array("char", TDB_MAX_CF_NAME_LEN),
    level_size_ratio: "size_t",
    min_levels: "int",
    dividing_level_offset: "int",
    keep_values_inline: "int",
    btree_klog_block_size: "size_t",
    encoding_pipeline: koffi.array(
      "uint8_t",
      TDB_ENCODING_PIPELINE_MAX,
      "Array",
    ),
    encoding_count: "uint8_t",
    enable_bloom_filter: "int",
    bloom_fpr: "double",
    default_isolation_level: "int",
    l1_file_count_trigger: "int",
    tombstone_density_trigger: "double",
    tombstone_density_min_entries: "uint64_t",
    commit_hook_fn: "void *",
    commit_hook_ctx: "void *",
  },
);

// tidesdb_config_t
export const TidesDBConfigStruct = koffi.struct("tidesdb_config_t", {
  db_path: "char *",
  num_flush_threads: "int",
  num_compaction_threads: "int",
  log_level: "int",
  block_cache_size: "size_t",
  max_open_sstables: "size_t",
  log_to_file: "int",
  log_truncation_at: "size_t",
  memtable_write_buffer_size: "size_t",
  memtable_skip_list_max_level: "int",
  memtable_skip_list_probability: "float",
  memtable_sync_mode: "int",
  memtable_sync_interval_us: "uint64_t",
  value_separation_threshold: "size_t",
  vlog_segment_size: "size_t",
  memtable_l0_queue_stall_threshold: "int",
  memtable_idle_flush_seconds: "int",
  txn_timeout_seconds: "int64_t",
});

// tidesdb_cf_stats_t, a flat value with nothing to free
export const CfStatsStruct = koffi.struct("tidesdb_cf_stats_t", {
  num_levels: "int",
  config: ColumnFamilyConfigStruct,
  level_sizes: koffi.array("size_t", TDB_MAX_LEVELS, "Array"),
  level_num_sstables: koffi.array("int", TDB_MAX_LEVELS, "Array"),
  level_key_counts: koffi.array("uint64_t", TDB_MAX_LEVELS, "Array"),
  level_tombstone_counts: koffi.array("uint64_t", TDB_MAX_LEVELS, "Array"),
  total_keys: "uint64_t",
  total_data_size: "uint64_t",
  avg_key_size: "double",
  avg_value_size: "double",
  read_amp: "double",
  btree_total_nodes: "uint64_t",
  btree_max_height: "uint32_t",
  btree_avg_height: "double",
  total_tombstones: "uint64_t",
  tombstone_ratio: "double",
  max_sst_density: "double",
  max_sst_density_level: "int",
  wal_bytes_written: "uint64_t",
  flush_bytes_written: "uint64_t",
  compaction_bytes_written: "uint64_t",
  compaction_bytes_read: "uint64_t",
  user_bytes_written: "uint64_t",
  compaction_count: "uint64_t",
  unflushed_key_count: "uint64_t",
  filter_resident_bytes: "uint64_t",
});

// tidesdb_cache_stats_t
export const CacheStatsStruct = koffi.struct("tidesdb_cache_stats_t", {
  enabled: "int",
  total_entries: "size_t",
  total_bytes: "size_t",
  hits: "uint64_t",
  misses: "uint64_t",
  hit_rate: "double",
  num_partitions: "size_t",
});

// tidesdb_encoding_stats_t
export const EncodingStatsStruct = koffi.struct("tidesdb_encoding_stats_t", {
  ids: koffi.array("uint8_t", TDB_ENCODING_PIPELINE_MAX, "Array"),
  id_count: "int",
  logical_bytes: "uint64_t",
  stored_bytes: "uint64_t",
  item_count: "uint64_t",
});

// tidesdb_db_stats_t
export const DbStatsStruct = koffi.struct("tidesdb_db_stats_t", {
  num_column_families: "int",
  immutable_memtable_count: "int",
  compaction_pending_count: "int",
  total_sstable_count: "int",
  total_data_size_bytes: "uint64_t",
  num_open_sstables: "int",
  global_seq: "uint64_t",
  min_snapshot_seq: "uint64_t",
  active_txn_count: "int",
  txn_memory_bytes: "int64_t",
  txn_commits: "uint64_t",
  txn_conflicts: "uint64_t",
  memtable_bytes: "size_t",
  is_flushing: "int",
  next_cf_index: "uint32_t",
  wal_generation: "uint64_t",
  flush_count: "uint64_t",
  compaction_count: "uint64_t",
  flush_bytes_written: "uint64_t",
  compaction_bytes_written: "uint64_t",
  compaction_bytes_read: "uint64_t",
  wal_bytes_written: "uint64_t",
  user_bytes_written: "uint64_t",
  vlog_file_size: "uint64_t",
  vlog_value_count: "uint64_t",
  vlog_used_bytes: "uint64_t",
  vlog_stored_bytes: "uint64_t",
  vlog_live_bytes: "uint64_t",
  vlog_segment_count: "uint64_t",
  vlog_bytes_written: "uint64_t",
  vlog_dead_bytes: "uint64_t",
  vlog_reclaim_calls: "uint64_t",
  vlog_reclaim_passes: "uint64_t",
  vlog_segments_retired: "uint64_t",
  vlog_segments_drainable: "uint64_t",
  writes_throttled: "uint64_t",
  writes_blocked: "uint64_t",
  write_stall_us: "uint64_t",
  write_stall_ceiling_hits: "uint64_t",
});

// tidesdb_prepared_txn_t, one in-doubt transaction found at open
export const PreparedTxnStruct = koffi.struct("tidesdb_prepared_txn_t", {
  txn: "tidesdb_txn_t *",
  xid: "const uint8_t *",
  xid_size: "size_t",
});

// tidesdb_stall_stat_t and tidesdb_stall_stats_t
export const StallStatStruct = koffi.struct("tidesdb_stall_stat_t", {
  count: "uint64_t",
  total_us: "uint64_t",
  max_us: "uint64_t",
});
export const StallStatsStruct = koffi.struct("tidesdb_stall_stats_t", {
  reasons: koffi.array(StallStatStruct, TDB_STALL_COUNT, "Array"),
});

// tidesdb_io_stat_t and tidesdb_io_stats_t
export const IoStatStruct = koffi.struct("tidesdb_io_stat_t", {
  ops: "uint64_t",
  bytes: "uint64_t",
  total_us: "uint64_t",
  max_us: "uint64_t",
});
export const IoStatsStruct = koffi.struct("tidesdb_io_stats_t", {
  classes: koffi.array(IoStatStruct, TDB_IO_COUNT, "Array"),
});

// tidesdb_range_stats_t
export const RangeStatsStruct = koffi.struct("tidesdb_range_stats_t", {
  sstables_overlapping: "uint64_t",
  estimated_keys: "uint64_t",
  keys_exact: "int",
});

// Load the TidesDB library. The loader's own search path decides which file
// is found, so LD_LIBRARY_PATH, DYLD_LIBRARY_PATH or PATH select the build.
function getLibraryPath(): string {
  if (process.platform === "darwin") {
    return "libtidesdb.dylib";
  } else if (process.platform === "win32") {
    // MinGW builds produce libtidesdb.dll, MSVC produces tidesdb.dll
    return "libtidesdb.dll";
  } else {
    return "libtidesdb.so";
  }
}

const libPath = getLibraryPath();
export const lib = koffi.load(libPath);

// Errors and capabilities
export const tidesdb_strerror = lib.func(
  "const char *tidesdb_strerror(int code)",
);
export const tidesdb_compression_available = lib.func(
  "int tidesdb_compression_available(int type)",
);

// Defaults and process limits
export const tidesdb_default_column_family_config = lib.func(
  "tidesdb_column_family_config_t tidesdb_default_column_family_config()",
);
export const tidesdb_default_config = lib.func(
  "tidesdb_config_t tidesdb_default_config()",
);
export const tidesdb_raise_open_file_limit = lib.func(
  "long tidesdb_raise_open_file_limit(long desired)",
);

// Database lifecycle
export const tidesdb_open = lib.func(
  "int tidesdb_open(const tidesdb_config_t *config, _Out_ tidesdb_t **db)",
);
export const tidesdb_close = lib.func("int tidesdb_close(tidesdb_t *db)");

// Column families
export const tidesdb_create_column_family = lib.func(
  "int tidesdb_create_column_family(tidesdb_t *db, const char *name, const tidesdb_column_family_config_t *config)",
);
export const tidesdb_drop_column_family = lib.func(
  "int tidesdb_drop_column_family(tidesdb_t *db, const char *name)",
);
export const tidesdb_rename_column_family = lib.func(
  "int tidesdb_rename_column_family(tidesdb_t *db, const char *old_name, const char *new_name)",
);
export const tidesdb_clone_column_family = lib.func(
  "int tidesdb_clone_column_family(tidesdb_t *db, const char *src_name, const char *dst_name)",
);
export const tidesdb_get_column_family = lib.func(
  "tidesdb_column_family_t *tidesdb_get_column_family(tidesdb_t *db, const char *name)",
);
export const tidesdb_list_column_families = lib.func(
  "int tidesdb_list_column_families(tidesdb_t *db, _Out_ void **names, _Out_ int *count)",
);
export const tidesdb_cf_update_runtime_config = lib.func(
  "int tidesdb_cf_update_runtime_config(tidesdb_t *db, tidesdb_column_family_t *cf, const tidesdb_column_family_config_t *new_config, int persist_to_disk)",
);
export const tidesdb_cf_set_commit_hook = lib.func(
  "int tidesdb_cf_set_commit_hook(tidesdb_t *db, tidesdb_column_family_t *cf, tidesdb_commit_hook_fn *fn, void *ctx)",
);

// Transactions
export const tidesdb_txn_begin = lib.func(
  "int tidesdb_txn_begin(tidesdb_t *db, _Out_ tidesdb_txn_t **txn)",
);
export const tidesdb_txn_begin_with_isolation = lib.func(
  "int tidesdb_txn_begin_with_isolation(tidesdb_t *db, int isolation, _Out_ tidesdb_txn_t **txn)",
);
export const tidesdb_snapshot_create = lib.func(
  "int tidesdb_snapshot_create(tidesdb_t *db, _Out_ tidesdb_snapshot_t **snapshot)",
);
export const tidesdb_snapshot_release = lib.func(
  "void tidesdb_snapshot_release(tidesdb_snapshot_t *snapshot)",
);
export const tidesdb_snapshot_seq = lib.func(
  "uint64_t tidesdb_snapshot_seq(const tidesdb_snapshot_t *snapshot)",
);
export const tidesdb_txn_begin_at_snapshot = lib.func(
  "int tidesdb_txn_begin_at_snapshot(tidesdb_t *db, tidesdb_snapshot_t *snapshot, _Out_ tidesdb_txn_t **txn)",
);
export const tidesdb_txn_begin_at_seq = lib.func(
  "int tidesdb_txn_begin_at_seq(tidesdb_t *db, uint64_t seq, _Out_ tidesdb_txn_t **txn)",
);
export const tidesdb_oldest_readable_seq = lib.func(
  "uint64_t tidesdb_oldest_readable_seq(const tidesdb_t *db)",
);
export const tidesdb_txn_begin_cf = lib.func(
  "int tidesdb_txn_begin_cf(tidesdb_t *db, tidesdb_column_family_t *cf, _Out_ tidesdb_txn_t **txn)",
);
export const tidesdb_txn_put = lib.func(
  `int tidesdb_txn_put(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, const uint8_t *value, size_t value_size, ${TIME_T} ttl)`,
);
export const tidesdb_txn_get = lib.func(
  "int tidesdb_txn_get(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, _Out_ void **value, _Out_ size_t *value_size)",
);
export const tidesdb_txn_get_ttl = lib.func(
  `int tidesdb_txn_get_ttl(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, _Out_ ${TIME_T} *ttl)`,
);
export const tidesdb_txn_get_latest = lib.func(
  "int tidesdb_txn_get_latest(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, _Out_ void **value, _Out_ size_t *value_size, _Out_ uint64_t *seq)",
);
export const tidesdb_txn_set_write_base = lib.func(
  "int tidesdb_txn_set_write_base(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, uint64_t base)",
);
export const tidesdb_txn_get_notrack = lib.func(
  "int tidesdb_txn_get_notrack(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size, _Out_ void **value, _Out_ size_t *value_size)",
);
export const tidesdb_txn_read_snapshot = lib.func(
  "uint64_t tidesdb_txn_read_snapshot(const tidesdb_txn_t *txn)",
);
export const tidesdb_txn_contains = lib.func(
  "int tidesdb_txn_contains(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size)",
);
export const tidesdb_txn_delete_range = lib.func(
  "int tidesdb_txn_delete_range(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *lo, size_t lo_size, const uint8_t *hi, size_t hi_size)",
);
export const tidesdb_txn_delete_prefix = lib.func(
  "int tidesdb_txn_delete_prefix(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *prefix, size_t prefix_size)",
);
export const tidesdb_txn_delete = lib.func(
  "int tidesdb_txn_delete(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size)",
);
export const tidesdb_txn_single_delete = lib.func(
  "int tidesdb_txn_single_delete(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key, size_t key_size)",
);
export const tidesdb_txn_commit = lib.func(
  "int tidesdb_txn_commit(tidesdb_txn_t *txn)",
);
export const tidesdb_txn_rollback = lib.func(
  "int tidesdb_txn_rollback(tidesdb_txn_t *txn)",
);
export const tidesdb_txn_set_timeout = lib.func(
  "int tidesdb_txn_set_timeout(tidesdb_txn_t *txn, int64_t seconds)",
);
export const tidesdb_txn_request_abort = lib.func(
  "void tidesdb_txn_request_abort(tidesdb_txn_t *txn)",
);

// Two-phase commit
export const tidesdb_txn_prepare = lib.func(
  "int tidesdb_txn_prepare(tidesdb_txn_t *txn, const uint8_t *xid, size_t xid_size)",
);
export const tidesdb_txn_commit_prepared = lib.func(
  "int tidesdb_txn_commit_prepared(tidesdb_txn_t *txn)",
);
export const tidesdb_txn_rollback_prepared = lib.func(
  "int tidesdb_txn_rollback_prepared(tidesdb_txn_t *txn)",
);
export const tidesdb_recover_prepared = lib.func(
  "int tidesdb_recover_prepared(tidesdb_t *db, void *out, int max, _Out_ int *out_count)",
);
export const tidesdb_txn_state = lib.func(
  "int tidesdb_txn_state(const tidesdb_txn_t *txn, _Out_ int *out_state)",
);
export const tidesdb_txn_reset = lib.func(
  "int tidesdb_txn_reset(tidesdb_txn_t *txn, int isolation)",
);
export const tidesdb_txn_free = lib.func(
  "void tidesdb_txn_free(tidesdb_txn_t *txn)",
);

// Savepoints
export const tidesdb_txn_savepoint = lib.func(
  "int tidesdb_txn_savepoint(tidesdb_txn_t *txn, const char *name)",
);
export const tidesdb_txn_rollback_to_savepoint = lib.func(
  "int tidesdb_txn_rollback_to_savepoint(tidesdb_txn_t *txn, const char *name)",
);
export const tidesdb_txn_release_savepoint = lib.func(
  "int tidesdb_txn_release_savepoint(tidesdb_txn_t *txn, const char *name)",
);

// Iterators
export const tidesdb_iter_new = lib.func(
  "int tidesdb_iter_new(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, _Out_ tidesdb_iter_t **iter)",
);
export const tidesdb_iter_new_range = lib.func(
  "int tidesdb_iter_new_range(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *lower, size_t lower_size, const uint8_t *upper, size_t upper_size, _Out_ tidesdb_iter_t **iter)",
);
export const tidesdb_iter_seek = lib.func(
  "int tidesdb_iter_seek(tidesdb_iter_t *iter, const uint8_t *key, size_t key_size)",
);
export const tidesdb_iter_seek_for_prev = lib.func(
  "int tidesdb_iter_seek_for_prev(tidesdb_iter_t *iter, const uint8_t *key, size_t key_size)",
);
export const tidesdb_iter_seek_to_first = lib.func(
  "int tidesdb_iter_seek_to_first(tidesdb_iter_t *iter)",
);
export const tidesdb_iter_seek_to_last = lib.func(
  "int tidesdb_iter_seek_to_last(tidesdb_iter_t *iter)",
);
export const tidesdb_iter_next = lib.func(
  "int tidesdb_iter_next(tidesdb_iter_t *iter)",
);
export const tidesdb_iter_prev = lib.func(
  "int tidesdb_iter_prev(tidesdb_iter_t *iter)",
);
export const tidesdb_iter_valid = lib.func(
  "int tidesdb_iter_valid(tidesdb_iter_t *iter)",
);
export const tidesdb_iter_key = lib.func(
  "int tidesdb_iter_key(tidesdb_iter_t *iter, _Out_ void **key, _Out_ size_t *key_size)",
);
export const tidesdb_iter_value = lib.func(
  "int tidesdb_iter_value(tidesdb_iter_t *iter, _Out_ void **value, _Out_ size_t *value_size)",
);
export const tidesdb_iter_ttl = lib.func(
  `int tidesdb_iter_ttl(tidesdb_iter_t *iter, _Out_ ${TIME_T} *ttl)`,
);
export const tidesdb_iter_key_value = lib.func(
  "int tidesdb_iter_key_value(tidesdb_iter_t *iter, _Out_ void **key, _Out_ size_t *key_size, _Out_ void **value, _Out_ size_t *value_size)",
);
export const tidesdb_iter_free = lib.func(
  "void tidesdb_iter_free(tidesdb_iter_t *iter)",
);

// Maintenance
export const tidesdb_compact = lib.func(
  "int tidesdb_compact(tidesdb_t *db, tidesdb_column_family_t *cf)",
);
export const tidesdb_compact_range = lib.func(
  "int tidesdb_compact_range(tidesdb_t *db, tidesdb_column_family_t *cf, const uint8_t *start_key, size_t start_key_size, const uint8_t *end_key, size_t end_key_size)",
);
export const tidesdb_flush_memtable = lib.func(
  "int tidesdb_flush_memtable(tidesdb_t *db)",
);
export const tidesdb_is_flushing = lib.func(
  "int tidesdb_is_flushing(tidesdb_t *db)",
);
export const tidesdb_is_compacting = lib.func(
  "int tidesdb_is_compacting(tidesdb_column_family_t *cf)",
);
export const tidesdb_sync_wal = lib.func("int tidesdb_sync_wal(tidesdb_t *db)");
export const tidesdb_backup = lib.func(
  "int tidesdb_backup(tidesdb_t *db, const char *dir)",
);
export const tidesdb_checkpoint = lib.func(
  "int tidesdb_checkpoint(tidesdb_t *db)",
);

// Statistics
export const tidesdb_get_cf_stats = lib.func(
  "int tidesdb_get_cf_stats(tidesdb_column_family_t *cf, _Out_ tidesdb_cf_stats_t *stats)",
);
export const tidesdb_cf_estimate_cardinality = lib.func(
  "int tidesdb_cf_estimate_cardinality(tidesdb_column_family_t *cf, _Out_ uint64_t *out_estimate)",
);
export const tidesdb_get_db_stats = lib.func(
  "int tidesdb_get_db_stats(tidesdb_t *db, _Out_ tidesdb_db_stats_t *stats)",
);
export const tidesdb_get_klog_encoding_stats = lib.func(
  "int tidesdb_get_klog_encoding_stats(tidesdb_t *db, void *out, size_t max, _Out_ size_t *out_count)",
);
export const tidesdb_get_vlog_encoding_stats = lib.func(
  "int tidesdb_get_vlog_encoding_stats(tidesdb_t *db, void *out, size_t max, _Out_ size_t *out_count)",
);
export const tidesdb_get_cache_stats = lib.func(
  "int tidesdb_get_cache_stats(tidesdb_t *db, _Out_ tidesdb_cache_stats_t *stats)",
);
export const tidesdb_stall_reason_name = lib.func(
  "const char *tidesdb_stall_reason_name(int reason)",
);
export const tidesdb_get_stall_stats = lib.func(
  "int tidesdb_get_stall_stats(tidesdb_t *db, _Out_ tidesdb_stall_stats_t *stats)",
);
export const tidesdb_io_class_name = lib.func(
  "const char *tidesdb_io_class_name(int cls)",
);
export const tidesdb_get_io_stats = lib.func(
  "int tidesdb_get_io_stats(tidesdb_t *db, _Out_ tidesdb_io_stats_t *stats)",
);
export const tidesdb_range_stats = lib.func(
  "int tidesdb_range_stats(tidesdb_t *db, tidesdb_column_family_t *cf, const uint8_t *key_a, size_t key_a_size, const uint8_t *key_b, size_t key_b_size, _Out_ tidesdb_range_stats_t *out)",
);

// Memory management
export const tidesdb_free = lib.func("void tidesdb_free(void *ptr)");

/**
 * Copy `size` bytes out of a buffer the library allocated for the caller,
 * then release it with tidesdb_free.
 */
export function takeBuffer(ptr: unknown, size: number): Buffer {
  if (!ptr) return Buffer.alloc(0);
  try {
    return size > 0
      ? Buffer.from(koffi.decode(ptr, "uint8_t", size) as number[])
      : Buffer.alloc(0);
  } finally {
    tidesdb_free(ptr);
  }
}

/**
 * Copy `size` bytes from a pointer the library still owns.
 */
export function copyBytes(ptr: unknown, size: number): Buffer {
  if (!ptr || size <= 0) return Buffer.alloc(0);
  return Buffer.from(koffi.decode(ptr, "uint8_t", size) as number[]);
}

/**
 * Convert a 64-bit integer koffi returned (a number, or a bigint when it does
 * not fit in a double) to a bigint.
 */
export function toBigInt(value: unknown): bigint {
  if (typeof value === "bigint") return value;
  return BigInt((value as number | undefined) ?? 0);
}

/**
 * Convert a 64-bit integer koffi returned to a number.
 */
export function toNumber(value: unknown): number {
  if (typeof value === "bigint") return Number(value);
  return (value as number | undefined) ?? 0;
}

export { koffi };
