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

import * as fs from "fs";
import * as path from "path";
import {
  koffi,
  TidesDBConfigStruct,
  ColumnFamilyConfigStruct,
  CommitOpStruct,
  CfStatsStruct,
  CacheStatsStruct,
  EncodingStatsStruct,
  DbStatsStruct,
  PreparedTxnStruct,
  StallStatStruct,
  StallStatsStruct,
  IoStatStruct,
  IoStatsStruct,
  RangeStatsStruct,
} from "./ffi";

// Sizes and field offsets of the public structs as the C compiler lays them out
// on 64-bit targets, printed by tools/struct-layout.c into
// tools/struct-layout.json. koffi marshals these structs in place, so every
// figure must match.
const C_LAYOUT: Record<
  string,
  { size: number; fields: Record<string, number> }
> = JSON.parse(
  fs.readFileSync(
    path.join(__dirname, "..", "tools", "struct-layout.json"),
    "utf8",
  ),
);

const STRUCTS: Record<string, ReturnType<typeof koffi.struct>> = {
  tidesdb_config_t: TidesDBConfigStruct,
  tidesdb_column_family_config_t: ColumnFamilyConfigStruct,
  tidesdb_commit_op_t: CommitOpStruct,
  tidesdb_cf_stats_t: CfStatsStruct,
  tidesdb_cache_stats_t: CacheStatsStruct,
  tidesdb_encoding_stats_t: EncodingStatsStruct,
  tidesdb_db_stats_t: DbStatsStruct,
  tidesdb_prepared_txn_t: PreparedTxnStruct,
  tidesdb_stall_stat_t: StallStatStruct,
  tidesdb_stall_stats_t: StallStatsStruct,
  tidesdb_io_stat_t: IoStatStruct,
  tidesdb_io_stats_t: IoStatsStruct,
  tidesdb_range_stats_t: RangeStatsStruct,
};

describe("struct layouts match db.h", () => {
  test("every C struct has a koffi mirror", () => {
    expect(Object.keys(STRUCTS).sort()).toEqual(Object.keys(C_LAYOUT).sort());
  });

  for (const [name, layout] of Object.entries(C_LAYOUT)) {
    test(`${name} size and field offsets`, () => {
      const type = STRUCTS[name];
      expect(Object.keys(koffi.introspect(type).members ?? {})).toEqual(
        Object.keys(layout.fields),
      );
      expect(koffi.sizeof(type)).toBe(layout.size);
      for (const [field, offset] of Object.entries(layout.fields)) {
        expect([field, koffi.offsetof(type, field)]).toEqual([field, offset]);
      }
    });
  }
});
