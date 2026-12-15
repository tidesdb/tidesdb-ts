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
  tidesdb_txn_put,
  tidesdb_txn_get,
  tidesdb_txn_get_notrack,
  tidesdb_txn_get_ttl,
  tidesdb_txn_get_latest,
  tidesdb_txn_set_write_base,
  tidesdb_txn_contains,
  tidesdb_txn_read_snapshot,
  tidesdb_txn_delete,
  tidesdb_txn_single_delete,
  tidesdb_txn_delete_range,
  tidesdb_txn_delete_prefix,
  tidesdb_txn_commit,
  tidesdb_txn_rollback,
  tidesdb_txn_set_timeout,
  tidesdb_txn_request_abort,
  tidesdb_txn_prepare,
  tidesdb_txn_commit_prepared,
  tidesdb_txn_rollback_prepared,
  tidesdb_txn_state,
  tidesdb_txn_reset,
  tidesdb_txn_free,
  tidesdb_txn_savepoint,
  tidesdb_txn_rollback_to_savepoint,
  tidesdb_txn_release_savepoint,
  tidesdb_iter_new,
  tidesdb_iter_new_range,
  takeBuffer,
  toBigInt,
  toNumber,
} from './ffi';
import { checkResult } from './error';
import { checkIsolationLevel } from './config';
import { ColumnFamily } from './column-family';
import { Iterator } from './iterator';
import { ErrorCode, IsolationLevel, LatestValue, TxnState } from './types';

// Opaque pointer type for transaction
type TxnPtr = unknown;

/**
 * Represents a transaction in TidesDB. Every read and write goes through one,
 * and writes are buffered until `commit()`. A transaction may span several
 * column families and commits them atomically. Free it with `free()`, which
 * rolls it back if it is still open.
 */
export class Transaction {
  private _txn: TxnPtr | null;

  constructor(txn: TxnPtr) {
    this._txn = txn;
  }

  private ptr(): TxnPtr {
    if (!this._txn) throw new Error('Transaction has been freed');
    return this._txn;
  }

  /**
   * Put a key-value pair into the column family.
   * @param cf Column family to write to.
   * @param key Key as Buffer, must not be empty.
   * @param value Value as Buffer. An empty value is stored as present and is
   *              distinct from an absent key.
   * @param ttl How long the entry lives, in seconds from now. Zero or negative
   *            never expires. The engine stores the absolute deadline.
   */
  put(cf: ColumnFamily, key: Buffer, value: Buffer, ttl: number = 0): void {
    const result = tidesdb_txn_put(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      value,
      value.length,
      ttl,
    );
    checkResult(result, 'failed to put key-value pair');
  }

  /**
   * Get a value from the column family at the transaction snapshot, recording
   * the read for conflict detection. Throws `ErrNotFound` when the key is
   * absent, deleted or expired.
   * @param cf Column family to read from.
   * @param key Key as Buffer.
   * @returns Value as Buffer.
   */
  get(cf: ColumnFamily, key: Buffer): Buffer {
    const valuePtrOut: unknown[] = [null];
    const valueSizeOut: number[] = [0];

    const result = tidesdb_txn_get(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      valuePtrOut,
      valueSizeOut,
    );
    checkResult(result, 'failed to get value');

    return takeBuffer(valuePtrOut[0], valueSizeOut[0]);
  }

  /**
   * Get a value like `get()`, without recording the read for conflict
   * detection. Meant for existence probes, such as uniqueness checks, that
   * should not make the commit conflict.
   * @param cf Column family to read from.
   * @param key Key as Buffer.
   * @returns Value as Buffer.
   */
  getNoTrack(cf: ColumnFamily, key: Buffer): Buffer {
    const valuePtrOut: unknown[] = [null];
    const valueSizeOut: number[] = [0];

    const result = tidesdb_txn_get_notrack(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      valuePtrOut,
      valueSizeOut,
    );
    checkResult(result, 'failed to get value');

    return takeBuffer(valuePtrOut[0], valueSizeOut[0]);
  }

  /**
   * Check whether a key exists at the transaction snapshot, without recording
   * the read for conflict detection.
   * @param cf Column family to read from.
   * @param key Key as Buffer.
   * @returns true if the key is present.
   */
  contains(cf: ColumnFamily, key: Buffer): boolean {
    const result = tidesdb_txn_contains(this.ptr(), cf.ptr, key, key.length);
    if (result === ErrorCode.ErrNotFound) return false;
    checkResult(result, 'failed to check key');
    return true;
  }

  /**
   * Get a key's absolute expiry, including the transaction's own pending
   * writes. Throws `ErrNotFound` when the key is absent, deleted or expired.
   * @param cf Column family to read from.
   * @param key Key as Buffer, must not be empty.
   * @returns The expiry in Unix seconds, or null when the key never expires.
   */
  getTtl(cf: ColumnFamily, key: Buffer): number | null {
    const ttlOut: unknown[] = [0];

    const result = tidesdb_txn_get_ttl(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      ttlOut,
    );
    checkResult(result, 'failed to get ttl');

    const ttl = toNumber(ttlOut[0]);
    return ttl < 0 ? null : ttl;
  }

  /**
   * Read the newest committed version of a key instead of the snapshot's, for
   * a caller that holds its own lock on the key. The transaction's own write is
   * returned as in `get()`. Below `IsolationLevel.Snapshot` this is `get()`
   * with a sequence of 0.
   * @param cf Column family to read from.
   * @param key Key as Buffer, must not be empty.
   * @returns The value, null when the key is absent, and the sequence to pass
   *          to `setWriteBase()`.
   */
  getLatest(cf: ColumnFamily, key: Buffer): LatestValue {
    const valuePtrOut: unknown[] = [null];
    const valueSizeOut: number[] = [0];
    const seqOut: unknown[] = [0];

    const result = tidesdb_txn_get_latest(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      valuePtrOut,
      valueSizeOut,
      seqOut,
    );
    if (result === ErrorCode.ErrNotFound) {
      return { value: null, seq: toBigInt(seqOut[0]) };
    }
    checkResult(result, 'failed to get latest value');

    return {
      value: takeBuffer(valuePtrOut[0], valueSizeOut[0]),
      seq: toBigInt(seqOut[0]),
    };
  }

  /**
   * After writing a key from a `getLatest()` read, check the write at commit
   * against versions committed after `base` instead of after the snapshot.
   * Also valid for a key every writer commits together with such a key, such
   * as a row's index entries. The lowest base for a key is kept, it is capped
   * at the first `getLatest()` of the key, and a rollback to a savepoint drops
   * the bases noted after it. Below `IsolationLevel.Snapshot` this does
   * nothing. A base above what has committed throws `ErrInvalidArgs`, and
   * `ErrMemory` aborts the transaction.
   * @param cf Column family of the key.
   * @param key Key as Buffer, must not be empty.
   * @param base The sequence from `getLatest()`.
   */
  setWriteBase(cf: ColumnFamily, key: Buffer, base: bigint): void {
    const result = tidesdb_txn_set_write_base(
      this.ptr(),
      cf.ptr,
      key,
      key.length,
      base,
    );
    checkResult(result, 'failed to set write base');
  }

  /**
   * The sequence ceiling this transaction's reads filter at. The maximum
   * uint64 for `ReadUncommitted`, the current sequence for `ReadCommitted`,
   * and the sequence frozen at begin for `RepeatableRead` and stronger.
   */
  readSnapshot(): bigint {
    return toBigInt(tidesdb_txn_read_snapshot(this.ptr()));
  }

  /**
   * Delete a key from the column family.
   * @param cf Column family to delete from.
   * @param key Key as Buffer.
   */
  delete(cf: ColumnFamily, key: Buffer): void {
    const result = tidesdb_txn_delete(this.ptr(), cf.ptr, key, key.length);
    checkResult(result, 'failed to delete key');
  }

  /**
   * Single-delete a key from the column family.
   *
   * Writes a tombstone with the same read semantics as delete(), but lets compaction
   * drop the put and the tombstone together. The caller promises the key has been
   * put at most once since its previous single-delete (or since it was created).
   * The engine does not verify this; violating the contract can leave older puts
   * visible after the single-delete. When in doubt, prefer delete().
   *
   * @param cf Column family to delete from.
   * @param key Key as Buffer.
   */
  singleDelete(cf: ColumnFamily, key: Buffer): void {
    const result = tidesdb_txn_single_delete(this.ptr(), cf.ptr, key, key.length);
    checkResult(result, 'failed to single-delete key');
  }

  /**
   * Delete every key in `[lo, hi)`. It costs one entry however many keys it
   * covers and deletes keys written before it, not only the keys present now;
   * a newer write inside the range survives it. At `Snapshot` and above the
   * commit conflicts when any key in the range was written after the
   * transaction's snapshot.
   * @param cf Column family to delete from.
   * @param lo Inclusive lower bound, non-empty and at most 256 bytes.
   * @param hi Exclusive upper bound, at most 256 bytes, or null for the end of
   *           the family.
   */
  deleteRange(cf: ColumnFamily, lo: Buffer, hi: Buffer | null): void {
    const result = tidesdb_txn_delete_range(
      this.ptr(),
      cf.ptr,
      lo,
      lo.length,
      hi,
      hi ? hi.length : 0,
    );
    checkResult(result, 'failed to delete range');
  }

  /**
   * Delete every key that begins with `prefix`, with the same semantics as
   * `deleteRange()`.
   * @param cf Column family to delete from.
   * @param prefix The prefix, non-empty and at most 256 bytes.
   */
  deletePrefix(cf: ColumnFamily, prefix: Buffer): void {
    const result = tidesdb_txn_delete_prefix(
      this.ptr(),
      cf.ptr,
      prefix,
      prefix.length,
    );
    checkResult(result, 'failed to delete prefix');
  }

  /**
   * Commit the transaction. Throws `ErrConflict` when another transaction
   * committed a conflicting write first, and `ErrLocked` when a backup held
   * commits past its wait bound. Either way the transaction has ended, so the
   * whole transaction is what is retried.
   */
  commit(): void {
    const result = tidesdb_txn_commit(this.ptr());
    checkResult(result, 'failed to commit transaction');
  }

  /**
   * Rollback the transaction.
   */
  rollback(): void {
    const result = tidesdb_txn_rollback(this.ptr());
    checkResult(result, 'failed to rollback transaction');
  }

  /**
   * Bound how long this transaction may stay active, overriding
   * `Config.txnTimeoutSeconds`. The deadline is measured from this call, so
   * calling it again extends it. The transaction is not aborted in the
   * background: its next operation notices and throws `ErrTxnExpired`.
   * @param seconds Seconds from now, or <= 0 to clear any timeout.
   */
  setTimeout(seconds: number): void {
    const result = tidesdb_txn_set_timeout(this.ptr(), seconds);
    checkResult(result, 'failed to set timeout');
  }

  /**
   * Ask that this transaction be aborted. Only a flag is set: the next
   * operation on the transaction, its commit included, aborts it and throws
   * `ErrTxnAborted`, distinct from the engine's own `ErrConflict`. A prepared
   * transaction is not affected, and a resolved one ignores the request.
   */
  requestAbort(): void {
    tidesdb_txn_request_abort(this.ptr());
  }

  /**
   * Two-phase commit phase one. Runs the commit's conflict checks and durably
   * logs the write batch under `xid`, leaving the writes invisible until
   * `commitPrepared()` or `rollbackPrepared()`. Like `commit()`, an
   * `ErrConflict` or `ErrLocked` here has ended the transaction.
   * @param xid The transaction id to record, non-empty.
   */
  prepare(xid: Buffer | string): void {
    const buf = typeof xid === 'string' ? Buffer.from(xid) : xid;
    const result = tidesdb_txn_prepare(this.ptr(), buf, buf.length);
    checkResult(result, 'failed to prepare transaction');
  }

  /**
   * Two-phase commit phase two, committing a prepared transaction. A transient
   * failure, `ErrLocked` behind a backup included, leaves it prepared so the
   * call can be retried.
   */
  commitPrepared(): void {
    const result = tidesdb_txn_commit_prepared(this.ptr());
    checkResult(result, 'failed to commit prepared transaction');
  }

  /**
   * Two-phase commit phase two, rolling back a prepared transaction.
   */
  rollbackPrepared(): void {
    const result = tidesdb_txn_rollback_prepared(this.ptr());
    checkResult(result, 'failed to rollback prepared transaction');
  }

  /**
   * The transaction's lifecycle state.
   */
  state(): TxnState {
    const stateOut: number[] = [0];
    const result = tidesdb_txn_state(this.ptr(), stateOut);
    checkResult(result, 'failed to get transaction state');
    return stateOut[0] as TxnState;
  }

  /**
   * Create a savepoint within the transaction.
   * @param name Name of the savepoint.
   */
  savepoint(name: string): void {
    const result = tidesdb_txn_savepoint(this.ptr(), name);
    checkResult(result, 'failed to create savepoint');
  }

  /**
   * Rollback the transaction to a savepoint, keeping that savepoint and
   * discarding any created after it. Throws `ErrNotFound` for an unknown name.
   * @param name Name of the savepoint.
   */
  rollbackToSavepoint(name: string): void {
    const result = tidesdb_txn_rollback_to_savepoint(this.ptr(), name);
    checkResult(result, 'failed to rollback to savepoint');
  }

  /**
   * Release a savepoint without rolling back. Throws `ErrNotFound` for an
   * unknown name.
   * @param name Name of the savepoint.
   */
  releaseSavepoint(name: string): void {
    const result = tidesdb_txn_release_savepoint(this.ptr(), name);
    checkResult(result, 'failed to release savepoint');
  }

  /**
   * Create a new iterator for a column family.
   * @param cf Column family to iterate over.
   * @returns A new Iterator instance.
   */
  newIterator(cf: ColumnFamily): Iterator {
    const iterPtrOut: unknown[] = [null];
    const result = tidesdb_iter_new(this.ptr(), cf.ptr, iterPtrOut);
    checkResult(result, 'failed to create iterator');

    return new Iterator(iterPtrOut[0]);
  }

  /**
   * Create an iterator that only opens the sstables overlapping
   * `[lower, upper]`, which is much cheaper than `newIterator()` for a narrow
   * scan of a large family. The range is a promise, not a fence: results are
   * only defined inside it, so seek inside it and stop at the bound yourself.
   * @param cf Column family to iterate over.
   * @param lower Range start, inclusive.
   * @param upper Range end, inclusive for choosing sstables.
   * @returns A new Iterator instance.
   */
  newRangeIterator(cf: ColumnFamily, lower: Buffer, upper: Buffer): Iterator {
    const iterPtrOut: unknown[] = [null];
    const result = tidesdb_iter_new_range(
      this.ptr(),
      cf.ptr,
      lower,
      lower.length,
      upper,
      upper.length,
      iterPtrOut,
    );
    checkResult(result, 'failed to create range iterator');

    return new Iterator(iterPtrOut[0]);
  }

  /**
   * Discard the transaction's state, committed or not, and begin it again at
   * a new isolation level and a fresh snapshot. This also restores the
   * database's default timeout, clears any pending abort request, and detaches
   * the iterators still open under it.
   * @param isolation New isolation level for the reset transaction.
   */
  reset(isolation: IsolationLevel): void {
    checkIsolationLevel(isolation);
    const result = tidesdb_txn_reset(this.ptr(), isolation);
    checkResult(result, 'failed to reset transaction');
  }

  /**
   * Free the transaction resources, rolling it back if it is still open. A
   * prepared transaction freed without being resolved stays in doubt on disk
   * and is listed by `TidesDB.recoverPrepared()` after the next open.
   */
  free(): void {
    if (this._txn) {
      tidesdb_txn_free(this._txn);
      this._txn = null;
    }
  }
}
