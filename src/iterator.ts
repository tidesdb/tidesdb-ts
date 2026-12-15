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
  tidesdb_iter_seek_to_first,
  tidesdb_iter_seek_to_last,
  tidesdb_iter_seek,
  tidesdb_iter_seek_for_prev,
  tidesdb_iter_valid,
  tidesdb_iter_next,
  tidesdb_iter_prev,
  tidesdb_iter_key,
  tidesdb_iter_value,
  tidesdb_iter_ttl,
  tidesdb_iter_key_value,
  tidesdb_iter_free,
  takeBuffer,
  toNumber,
} from './ffi';
import { checkResult } from './error';
import { ErrorCode } from './types';

// Opaque pointer type for iterator
type IterPtr = unknown;

/**
 * Iterator for traversing key-value pairs in a column family at its
 * transaction's snapshot.
 *
 * Positioning calls never throw for running off either end of the range;
 * they leave the iterator invalid instead, so check `isValid()`. Any call may
 * throw a `TidesDBError` with `ErrLocked` when contention kept a source from
 * being read. The position did not move, and the call should be retried.
 *
 * At `RepeatableRead` and `Serializable` the interval an iterator covered is
 * recorded for conflict detection when it is freed, so free it before
 * committing. Freeing or resetting the transaction detaches the iterator,
 * after which only `free()` is useful.
 */
export class Iterator {
  private _iter: IterPtr | null;

  constructor(iter: IterPtr) {
    this._iter = iter;
  }

  private ptr(): IterPtr {
    if (!this._iter) throw new Error('Iterator has been freed');
    return this._iter;
  }

  private static checkPosition(result: number, context: string): void {
    if (result !== ErrorCode.ErrNotFound) checkResult(result, context);
  }

  /**
   * Position the iterator at the first key.
   */
  seekToFirst(): void {
    const result = tidesdb_iter_seek_to_first(this.ptr());
    Iterator.checkPosition(result, 'failed to seek to first');
  }

  /**
   * Position the iterator at the last key.
   */
  seekToLast(): void {
    const result = tidesdb_iter_seek_to_last(this.ptr());
    Iterator.checkPosition(result, 'failed to seek to last');
  }

  /**
   * Position the iterator at the first key >= target key.
   */
  seek(key: Buffer): void {
    const result = tidesdb_iter_seek(this.ptr(), key, key.length);
    Iterator.checkPosition(result, 'failed to seek');
  }

  /**
   * Position the iterator at the last key <= target key.
   */
  seekForPrev(key: Buffer): void {
    const result = tidesdb_iter_seek_for_prev(this.ptr(), key, key.length);
    Iterator.checkPosition(result, 'failed to seek for prev');
  }

  /**
   * Check if the iterator is positioned at a valid entry.
   */
  isValid(): boolean {
    if (!this._iter) return false;
    return tidesdb_iter_valid(this._iter) !== 0;
  }

  /**
   * Move the iterator to the next entry. Leaves it invalid past the end.
   */
  next(): void {
    const result = tidesdb_iter_next(this.ptr());
    Iterator.checkPosition(result, 'failed to move to next');
  }

  /**
   * Move the iterator to the previous entry. Leaves it invalid before the start.
   */
  prev(): void {
    const result = tidesdb_iter_prev(this.ptr());
    Iterator.checkPosition(result, 'failed to move to prev');
  }

  /**
   * Get the current key. Throws `ErrNotFound` when the iterator is not valid.
   */
  key(): Buffer {
    const keyPtrOut: unknown[] = [null];
    const keySizeOut: number[] = [0];

    const result = tidesdb_iter_key(this.ptr(), keyPtrOut, keySizeOut);
    checkResult(result, 'failed to get key');

    return takeBuffer(keyPtrOut[0], keySizeOut[0]);
  }

  /**
   * Get the current value. Throws `ErrNotFound` when the iterator is not valid.
   */
  value(): Buffer {
    const valuePtrOut: unknown[] = [null];
    const valueSizeOut: number[] = [0];

    const result = tidesdb_iter_value(this.ptr(), valuePtrOut, valueSizeOut);
    checkResult(result, 'failed to get value');

    return takeBuffer(valuePtrOut[0], valueSizeOut[0]);
  }

  /**
   * Get the current entry's absolute expiry in Unix seconds, without another
   * lookup.
   * @returns The expiry, or null when the entry never expires.
   */
  ttl(): number | null {
    const ttlOut: unknown[] = [0];

    const result = tidesdb_iter_ttl(this.ptr(), ttlOut);
    checkResult(result, 'failed to get ttl');

    const ttl = toNumber(ttlOut[0]);
    return ttl < 0 ? null : ttl;
  }

  /**
   * Get the current key and value in a single call.
   * More efficient than calling key() and value() separately.
   * @returns Object with key and value Buffers.
   */
  keyValue(): { key: Buffer; value: Buffer } {
    const keyPtrOut: unknown[] = [null];
    const keySizeOut: number[] = [0];
    const valuePtrOut: unknown[] = [null];
    const valueSizeOut: number[] = [0];

    const result = tidesdb_iter_key_value(
      this.ptr(),
      keyPtrOut,
      keySizeOut,
      valuePtrOut,
      valueSizeOut,
    );
    checkResult(result, 'failed to get key-value');

    const key = takeBuffer(keyPtrOut[0], keySizeOut[0]);
    const value = takeBuffer(valuePtrOut[0], valueSizeOut[0]);
    return { key, value };
  }

  /**
   * Free the iterator resources.
   */
  free(): void {
    if (this._iter) {
      tidesdb_iter_free(this._iter);
      this._iter = null;
    }
  }
}
