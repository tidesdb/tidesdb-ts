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

import { tidesdb_strerror } from './ffi';
import { ErrorCode } from './types';

/**
 * TidesDB error class. The message is the library's own description of the
 * code (`tidesdb_strerror`), prefixed with the context of the failed call.
 */
export class TidesDBError extends Error {
  public readonly code: ErrorCode;
  public readonly context: string;

  constructor(code: ErrorCode, context: string = '') {
    const message = TidesDBError.getErrorMessage(code);
    super(context ? `${context}: ${message}` : message);
    this.name = 'TidesDBError';
    this.code = code;
    this.context = context;
  }

  /**
   * Whether the operation failed to transient contention (`ErrLocked`) and
   * should simply be retried. Nothing was written and nothing is wrong with
   * the database. A commit or prepare that failed this way has already ended
   * its transaction, so what is retried there is the whole transaction.
   */
  get isRetryable(): boolean {
    return this.code === ErrorCode.ErrLocked;
  }

  private static getErrorMessage(code: ErrorCode): string {
    return tidesdb_strerror(code) as string;
  }
}

/**
 * Check result code and throw error if not success.
 */
export function checkResult(code: number, context: string = ''): void {
  if (code !== ErrorCode.Success) {
    throw new TidesDBError(code as ErrorCode, context);
  }
}
