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
  tidesdb_snapshot_release,
  tidesdb_snapshot_seq,
  toBigInt,
} from './ffi';

// Opaque pointer type for snapshot
type SnapshotPtr = unknown;

/**
 * A named point in time that transactions can read at, created with
 * `TidesDB.createSnapshot()`.
 *
 * While a snapshot lives, the versions it resolves to are kept from
 * compaction, which costs the same as a long-running transaction. Release it
 * as soon as the point in time is no longer wanted, and only after every
 * transaction begun at it has been freed.
 */
export class Snapshot {
  private _snap: SnapshotPtr | null;

  constructor(snap: SnapshotPtr) {
    this._snap = snap;
  }

  /**
   * Get the internal pointer (for internal use).
   */
  get ptr(): SnapshotPtr {
    if (!this._snap) throw new Error('Snapshot has been released');
    return this._snap;
  }

  /**
   * The sequence the snapshot reads at.
   */
  get seq(): bigint {
    return toBigInt(tidesdb_snapshot_seq(this.ptr));
  }

  /**
   * Release the snapshot and the reclamation floor it holds.
   */
  release(): void {
    if (this._snap) {
      tidesdb_snapshot_release(this._snap);
      this._snap = null;
    }
  }
}
