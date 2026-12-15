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
  tidesdb_default_config,
  tidesdb_default_column_family_config,
  TDB_MAX_CF_NAME_LEN,
  TDB_ENCODING_PIPELINE_MAX,
  toNumber,
} from "./ffi";
import { TidesDBError } from "./error";
import {
  Config,
  ColumnFamilyConfig,
  CompressionAlgorithm,
  ErrorCode,
  IsolationLevel,
  LogLevel,
  SyncMode,
} from "./types";

/**
 * Overlay the fields of `over` that are set onto `base`, so a field passed as
 * undefined keeps the base value rather than erasing it.
 */
export function mergeDefined<T extends object>(base: T, over: Partial<T>): T {
  const out = { ...base };
  for (const [k, v] of Object.entries(over)) {
    if (v !== undefined) (out as Record<string, unknown>)[k] = v;
  }
  return out;
}

/**
 * Refuse an isolation level outside the enum with `ErrInvalidArgs` before it
 * reaches the library, which would otherwise report it as a failed allocation.
 */
export function checkIsolationLevel(level: IsolationLevel): void {
  if (
    !Number.isInteger(level) ||
    level < IsolationLevel.ReadUncommitted ||
    level > IsolationLevel.Serializable
  ) {
    throw new TidesDBError(
      ErrorCode.ErrInvalidArgs,
      `invalid isolation level ${level}`,
    );
  }
}

/**
 * Default database configuration. Sourced from the C library so binding
 * defaults track the upstream library rather than hardcoded constants.
 */
export function defaultConfig(): Required<Omit<Config, "dbPath">> {
  const c = tidesdb_default_config() as Record<string, unknown>;
  return {
    numFlushThreads: c.num_flush_threads as number,
    numCompactionThreads: c.num_compaction_threads as number,
    logLevel: c.log_level as LogLevel,
    blockCacheSize: toNumber(c.block_cache_size),
    maxOpenSSTables: toNumber(c.max_open_sstables),
    logToFile: (c.log_to_file as number) !== 0,
    logTruncationAt: toNumber(c.log_truncation_at),
    memtableWriteBufferSize: toNumber(c.memtable_write_buffer_size),
    memtableSkipListMaxLevel: c.memtable_skip_list_max_level as number,
    memtableSkipListProbability: c.memtable_skip_list_probability as number,
    memtableSyncMode: c.memtable_sync_mode as SyncMode,
    memtableSyncIntervalUs: toNumber(c.memtable_sync_interval_us),
    valueSeparationThreshold: toNumber(c.value_separation_threshold),
    vlogSegmentSize: toNumber(c.vlog_segment_size),
    memtableL0QueueStallThreshold: c.memtable_l0_queue_stall_threshold as number,
    memtableIdleFlushSeconds: c.memtable_idle_flush_seconds as number,
    txnTimeoutSeconds: toNumber(c.txn_timeout_seconds),
  };
}

/**
 * Default column family configuration, sourced from the C library.
 */
export function defaultColumnFamilyConfig(): ColumnFamilyConfig {
  return decodeCfConfigStruct(
    tidesdb_default_column_family_config() as Record<string, unknown>,
  );
}

/**
 * Marshal a database configuration, merged over the library defaults, into
 * the C `tidesdb_config_t` struct shape koffi expects.
 */
export function buildConfigStruct(config: Config): Record<string, unknown> {
  const c = mergeDefined<Config>(defaultConfig() as Config, config);
  return {
    db_path: c.dbPath,
    num_flush_threads: c.numFlushThreads,
    num_compaction_threads: c.numCompactionThreads,
    log_level: c.logLevel,
    block_cache_size: c.blockCacheSize,
    max_open_sstables: c.maxOpenSSTables,
    log_to_file: c.logToFile ? 1 : 0,
    log_truncation_at: c.logTruncationAt,
    memtable_write_buffer_size: c.memtableWriteBufferSize,
    memtable_skip_list_max_level: c.memtableSkipListMaxLevel,
    memtable_skip_list_probability: c.memtableSkipListProbability,
    memtable_sync_mode: c.memtableSyncMode,
    memtable_sync_interval_us: c.memtableSyncIntervalUs,
    value_separation_threshold: c.valueSeparationThreshold,
    vlog_segment_size: c.vlogSegmentSize,
    memtable_l0_queue_stall_threshold: c.memtableL0QueueStallThreshold,
    memtable_idle_flush_seconds: c.memtableIdleFlushSeconds,
    txn_timeout_seconds: c.txnTimeoutSeconds,
  };
}

/**
 * Resolve the encoding pipeline a configuration asks for. A
 * `compressionAlgorithm` replaces the pipeline with that one stage, or clears
 * it for `NoCompression`.
 */
function resolvePipeline(c: ColumnFamilyConfig): CompressionAlgorithm[] {
  if (c.compressionAlgorithm !== undefined) {
    return c.compressionAlgorithm === CompressionAlgorithm.NoCompression
      ? []
      : [c.compressionAlgorithm];
  }
  return (c.encodingPipeline ?? []).filter(
    (a) => a !== CompressionAlgorithm.NoCompression,
  );
}

/**
 * Marshal a complete ColumnFamilyConfig into the C
 * `tidesdb_column_family_config_t` struct shape koffi expects. The name field
 * is informational, since the library takes the name from its own argument.
 */
export function buildCfConfigStruct(
  c: ColumnFamilyConfig,
  name: string,
): Record<string, unknown> {
  const pipeline = resolvePipeline(c);
  if (pipeline.length > TDB_ENCODING_PIPELINE_MAX) {
    throw new TidesDBError(
      ErrorCode.ErrInvalidArgs,
      `encoding pipeline has more than ${TDB_ENCODING_PIPELINE_MAX} stages`,
    );
  }
  const pipelineArr = new Array(TDB_ENCODING_PIPELINE_MAX).fill(0);
  pipeline.forEach((id, i) => {
    pipelineArr[i] = id;
  });

  const nameArr = new Array(TDB_MAX_CF_NAME_LEN).fill(0);
  const nameBytes = Buffer.from(name, "utf8");
  for (let i = 0; i < Math.min(nameBytes.length, TDB_MAX_CF_NAME_LEN - 1); i++) {
    nameArr[i] = nameBytes[i];
  }

  return {
    name: nameArr,
    level_size_ratio: c.levelSizeRatio,
    min_levels: c.minLevels,
    dividing_level_offset: c.dividingLevelOffset,
    keep_values_inline: c.keepValuesInline ? 1 : 0,
    btree_klog_block_size: c.btreeKlogBlockSize,
    encoding_pipeline: pipelineArr,
    encoding_count: pipeline.length,
    enable_bloom_filter: c.enableBloomFilter ? 1 : 0,
    bloom_fpr: c.bloomFpr,
    default_isolation_level: c.defaultIsolationLevel,
    l1_file_count_trigger: c.l1FileCountTrigger,
    tombstone_density_trigger: c.tombstoneDensityTrigger,
    tombstone_density_min_entries: c.tombstoneDensityMinEntries,
    commit_hook_fn: null,
    commit_hook_ctx: null,
  };
}

/**
 * Decode a C `tidesdb_column_family_config_t` struct (as returned by koffi)
 * into a ColumnFamilyConfig. The pipeline is reported as `encodingPipeline`.
 */
export function decodeCfConfigStruct(
  d: Record<string, unknown>,
): ColumnFamilyConfig {
  const count = d.encoding_count as number;
  return {
    levelSizeRatio: toNumber(d.level_size_ratio),
    minLevels: d.min_levels as number,
    dividingLevelOffset: d.dividing_level_offset as number,
    keepValuesInline: (d.keep_values_inline as number) !== 0,
    btreeKlogBlockSize: toNumber(d.btree_klog_block_size),
    encodingPipeline: (d.encoding_pipeline as number[])
      .slice(0, count)
      .map((id) => id as CompressionAlgorithm),
    enableBloomFilter: (d.enable_bloom_filter as number) !== 0,
    bloomFpr: d.bloom_fpr as number,
    defaultIsolationLevel: d.default_isolation_level as IsolationLevel,
    l1FileCountTrigger: d.l1_file_count_trigger as number,
    tombstoneDensityTrigger: d.tombstone_density_trigger as number,
    tombstoneDensityMinEntries: toNumber(d.tombstone_density_min_entries),
  };
}
