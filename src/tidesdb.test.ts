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
import * as os from "os";
import * as path from "path";
import {
  TidesDB,
  ColumnFamily,
  Transaction,
  IsolationLevel,
  CompressionAlgorithm,
  SyncMode,
  LogLevel,
  TxnState,
  StallReason,
  IoClass,
  TidesDBError,
  ErrorCode,
  CommitOp,
  defaultConfig,
  defaultColumnFamilyConfig,
  TDB_MAX_RANGE_BOUND_SIZE,
} from "./index";

// os.tmpdir() honours TMPDIR, so test data lands wherever the caller points it.
function createTempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), "tidesdb-test-"));
}

function removeTempDir(dir: string): void {
  fs.rmSync(dir, { recursive: true, force: true });
}

function sleep(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

const b = (s: string): Buffer => Buffer.from(s);

function errorCode(fn: () => unknown): ErrorCode | undefined {
  try {
    fn();
  } catch (e) {
    if (e instanceof TidesDBError) return e.code;
    throw e;
  }
  return undefined;
}

function putCommit(
  db: TidesDB,
  cf: ColumnFamily,
  pairs: Array<[string, string]>,
): void {
  const txn = db.beginTransaction();
  for (const [k, v] of pairs) txn.put(cf, b(k), b(v));
  txn.commit();
  txn.free();
}

function readValue(db: TidesDB, cf: ColumnFamily, key: string): string | null {
  const txn = db.beginTransaction();
  try {
    return txn.get(cf, b(key)).toString();
  } catch (e) {
    if (e instanceof TidesDBError && e.code === ErrorCode.ErrNotFound) {
      return null;
    }
    throw e;
  } finally {
    txn.free();
  }
}

function scanKeys(txn: Transaction, cf: ColumnFamily): string[] {
  const iter = txn.newIterator(cf);
  const keys: string[] = [];
  iter.seekToFirst();
  while (iter.isValid()) {
    keys.push(iter.key().toString());
    iter.next();
  }
  iter.free();
  return keys;
}

describe("TidesDB", () => {
  let tempDir: string;
  let db: TidesDB;

  beforeEach(() => {
    tempDir = createTempDir();
    db = TidesDB.open({
      dbPath: tempDir,
      numFlushThreads: 2,
      numCompactionThreads: 2,
      logLevel: LogLevel.Warn,
    });
  });

  afterEach(() => {
    try {
      db.close();
    } catch {
      // Ignore close errors in cleanup
    }
    removeTempDir(tempDir);
  });

  function reopen(): void {
    db.close();
    db = TidesDB.open({ dbPath: tempDir, logLevel: LogLevel.Warn });
  }

  describe("Database Operations", () => {
    test("open and close", () => {
      expect(db).toBeDefined();
      db.close();
    });

    test("close is idempotent", () => {
      db.close();
      expect(() => db.close()).not.toThrow();
    });

    test("operations after close throw", () => {
      db.close();
      expect(() => db.beginTransaction()).toThrow("Database has been closed");
    });

    test("create and drop column family", () => {
      db.createColumnFamily("test_cf");
      const cf = db.getColumnFamily("test_cf");
      expect(cf.name).toBe("test_cf");
      expect(db.listColumnFamilies()).toContain("test_cf");

      db.dropColumnFamily("test_cf");
      expect(db.listColumnFamilies()).not.toContain("test_cf");
      expect(errorCode(() => db.getColumnFamily("test_cf"))).toBe(
        ErrorCode.ErrNotFound,
      );
    });

    test("list column families returns every name", () => {
      expect(db.listColumnFamilies()).toEqual([]);
      db.createColumnFamily("a");
      db.createColumnFamily("b");
      db.createColumnFamily("c");
      expect(db.listColumnFamilies().sort()).toEqual(["a", "b", "c"]);
    });

    test("get non-existent column family throws", () => {
      expect(errorCode(() => db.getColumnFamily("nonexistent"))).toBe(
        ErrorCode.ErrNotFound,
      );
    });

    test("creating an existing column family throws ErrExists", () => {
      db.createColumnFamily("dup");
      expect(errorCode(() => db.createColumnFamily("dup"))).toBe(
        ErrorCode.ErrExists,
      );
    });

    test("dropping a missing column family throws ErrNotFound", () => {
      expect(errorCode(() => db.dropColumnFamily("missing"))).toBe(
        ErrorCode.ErrNotFound,
      );
    });

    test("a second open of the same directory throws ErrLocked", () => {
      const code = errorCode(() =>
        TidesDB.open({ dbPath: tempDir, logLevel: LogLevel.None }),
      );
      expect(code).toBe(ErrorCode.ErrLocked);
    });

    test("data survives close and reopen", () => {
      db.createColumnFamily("test_cf");
      putCommit(db, db.getColumnFamily("test_cf"), [["k", "v"]]);
      reopen();
      expect(readValue(db, db.getColumnFamily("test_cf"), "k")).toBe("v");
    });
  });

  describe("Transaction Operations", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("put and get", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key"), b("value"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "key")).toBe("value");
    });

    test("get of a missing key throws ErrNotFound", () => {
      const txn = db.beginTransaction();
      expect(errorCode(() => txn.get(cf, b("missing")))).toBe(
        ErrorCode.ErrNotFound,
      );
      txn.free();
    });

    test("an empty value is present, not absent", () => {
      putCommit(db, cf, [["empty", ""]]);
      const txn = db.beginTransaction();
      expect(txn.get(cf, b("empty")).length).toBe(0);
      expect(txn.contains(cf, b("empty"))).toBe(true);
      txn.free();
    });

    test("a transaction reads its own writes", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      expect(txn.get(cf, b("k")).toString()).toBe("v");
      txn.delete(cf, b("k"));
      expect(errorCode(() => txn.get(cf, b("k")))).toBe(ErrorCode.ErrNotFound);
      txn.free();
    });

    test("delete", () => {
      putCommit(db, cf, [["key", "value"]]);

      const deleteTxn = db.beginTransaction();
      deleteTxn.delete(cf, b("key"));
      deleteTxn.commit();
      deleteTxn.free();

      expect(readValue(db, cf, "key")).toBeNull();
    });

    test("singleDelete makes prior put unreadable", () => {
      putCommit(db, cf, [["once", "value"]]);

      const delTxn = db.beginTransaction();
      delTxn.singleDelete(cf, b("once"));
      delTxn.commit();
      delTxn.free();

      expect(readValue(db, cf, "once")).toBeNull();
    });

    test("singleDelete on non-existent key is allowed", () => {
      const txn = db.beginTransaction();
      txn.singleDelete(cf, b("never-existed"));
      txn.commit();
      txn.free();
    });

    test("singleDelete works alongside puts in the same transaction", () => {
      putCommit(db, cf, [["a", "1"]]);

      const txn = db.beginTransaction();
      txn.put(cf, b("b"), b("2"));
      txn.singleDelete(cf, b("a"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "a")).toBeNull();
      expect(readValue(db, cf, "b")).toBe("2");
    });

    test("rollback", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key"), b("value"));
      txn.rollback();
      txn.free();

      expect(readValue(db, cf, "key")).toBeNull();
    });

    test("free without commit rolls back", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key"), b("value"));
      txn.free();
      expect(readValue(db, cf, "key")).toBeNull();
    });

    test("multiple operations in one transaction", () => {
      const txn = db.beginTransaction();
      for (let i = 0; i < 10; i++) {
        txn.put(cf, b(`key${i}`), b(`value${i}`));
      }
      txn.commit();
      txn.free();

      for (let i = 0; i < 10; i++) {
        expect(readValue(db, cf, `key${i}`)).toBe(`value${i}`);
      }
    });

    test("a transaction commits several column families atomically", () => {
      db.createColumnFamily("other");
      const other = db.getColumnFamily("other");

      const txn = db.beginTransaction();
      txn.put(cf, b("u1"), b("alice"));
      txn.put(other, b("o1"), b("u1"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "u1")).toBe("alice");
      expect(readValue(db, other, "o1")).toBe("u1");
    });

    test("an empty key is rejected", () => {
      const txn = db.beginTransaction();
      expect(errorCode(() => txn.put(cf, b(""), b("v")))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.free();
    });

    test("operations on a freed transaction throw", () => {
      const txn = db.beginTransaction();
      txn.free();
      expect(() => txn.put(cf, b("k"), b("v"))).toThrow(
        "Transaction has been freed",
      );
    });
  });

  describe("Non-tracking Reads", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
      putCommit(db, cf, [["k", "v1"]]);
    });

    test("getNoTrack returns the value", () => {
      const txn = db.beginTransaction();
      expect(txn.getNoTrack(cf, b("k")).toString()).toBe("v1");
      expect(errorCode(() => txn.getNoTrack(cf, b("missing")))).toBe(
        ErrorCode.ErrNotFound,
      );
      txn.free();
    });

    test("contains reports presence and absence", () => {
      const txn = db.beginTransaction();
      expect(txn.contains(cf, b("k"))).toBe(true);
      expect(txn.contains(cf, b("missing"))).toBe(false);
      txn.free();
    });

    test("a tracked read conflicts at repeatable read, a non-tracked one does not", () => {
      const run = (read: (t: Transaction) => void): ErrorCode | undefined => {
        const txn = db.beginTransactionWithIsolation(
          IsolationLevel.RepeatableRead,
        );
        read(txn);
        putCommit(db, cf, [["k", "changed"]]);
        txn.put(cf, b("other"), b("x"));
        const code = errorCode(() => txn.commit());
        txn.free();
        return code;
      };

      expect(run((t) => t.get(cf, b("k")))).toBe(ErrorCode.ErrConflict);
      expect(run((t) => t.getNoTrack(cf, b("k")))).toBeUndefined();
      expect(run((t) => t.contains(cf, b("k")))).toBeUndefined();
    });
  });

  describe("TTL", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("ttl is relative seconds and getTtl reports the absolute expiry", () => {
      const before = Math.floor(Date.now() / 1000);
      const txn = db.beginTransaction();
      txn.put(cf, b("session"), b("token"), 60);
      txn.put(cf, b("forever"), b("v"));
      txn.put(cf, b("negative"), b("v"), -1);
      txn.commit();
      txn.free();

      const read = db.beginTransaction();
      const expiry = read.getTtl(cf, b("session"));
      expect(expiry).not.toBeNull();
      expect(expiry!).toBeGreaterThanOrEqual(before + 59);
      expect(expiry!).toBeLessThanOrEqual(before + 62);
      expect(read.getTtl(cf, b("forever"))).toBeNull();
      expect(read.getTtl(cf, b("negative"))).toBeNull();
      expect(errorCode(() => read.getTtl(cf, b("missing")))).toBe(
        ErrorCode.ErrNotFound,
      );
      read.free();
    });

    test("getTtl sees the transaction's own pending write", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"), 120);
      expect(txn.getTtl(cf, b("k"))).not.toBeNull();
      txn.free();
    });

    test("an expired key reads as absent", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("short"), b("v"), 1);
      txn.put(cf, b("long"), b("v"), 3600);
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "short")).toBe("v");
      // the engine checks expiry against a one-second clock
      sleep(3500);
      expect(readValue(db, cf, "short")).toBeNull();
      expect(readValue(db, cf, "long")).toBe("v");
    });

    test("iterator ttl reports the current entry's expiry", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("a"), b("v"), 600);
      txn.put(cf, b("b"), b("v"));
      txn.commit();
      txn.free();

      const read = db.beginTransaction();
      const iter = read.newIterator(cf);
      iter.seekToFirst();
      expect(iter.key().toString()).toBe("a");
      expect(iter.ttl()).toBeGreaterThan(Math.floor(Date.now() / 1000));
      iter.next();
      expect(iter.key().toString()).toBe("b");
      expect(iter.ttl()).toBeNull();
      iter.next();
      expect(iter.isValid()).toBe(false);
      expect(errorCode(() => iter.ttl())).toBe(ErrorCode.ErrNotFound);
      iter.free();
      read.free();
    });
  });

  describe("Range and Prefix Deletes", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
      putCommit(db, cf, [
        ["a", "1"],
        ["b", "2"],
        ["c", "3"],
        ["d", "4"],
        ["user:1", "x"],
        ["user:2", "y"],
        ["users", "z"],
      ]);
    });

    test("deleteRange removes [lo, hi)", () => {
      const txn = db.beginTransaction();
      txn.deleteRange(cf, b("b"), b("d"));
      txn.commit();
      txn.free();

      const read = db.beginTransaction();
      expect(scanKeys(read, cf)).toEqual(["a", "d", "user:1", "user:2", "users"]);
      read.free();
    });

    test("deleteRange with no upper bound runs to the end", () => {
      const txn = db.beginTransaction();
      txn.deleteRange(cf, b("c"), null);
      txn.commit();
      txn.free();

      const read = db.beginTransaction();
      expect(scanKeys(read, cf)).toEqual(["a", "b"]);
      read.free();
    });

    test("deletePrefix removes every key under the prefix", () => {
      const txn = db.beginTransaction();
      txn.deletePrefix(cf, b("user:"));
      txn.commit();
      txn.free();

      const read = db.beginTransaction();
      expect(scanKeys(read, cf)).toEqual(["a", "b", "c", "d", "users"]);
      read.free();
    });

    test("a later write inside a deleted range survives", () => {
      const txn = db.beginTransaction();
      txn.deleteRange(cf, b("a"), b("z"));
      txn.put(cf, b("b"), b("new"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "b")).toBe("new");
      expect(readValue(db, cf, "a")).toBeNull();
    });

    test("invalid bounds are rejected", () => {
      const txn = db.beginTransaction();
      const tooLong = Buffer.alloc(TDB_MAX_RANGE_BOUND_SIZE + 1, 0x61);
      expect(errorCode(() => txn.deleteRange(cf, b(""), b("z")))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => txn.deleteRange(cf, tooLong, null))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => txn.deletePrefix(cf, b("")))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => txn.deletePrefix(cf, tooLong))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.free();
    });
  });

  describe("Savepoints", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("savepoint and rollback to savepoint", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key1"), b("value1"));
      txn.savepoint("sp1");
      txn.put(cf, b("key2"), b("value2"));
      txn.rollbackToSavepoint("sp1");
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "key1")).toBe("value1");
      expect(readValue(db, cf, "key2")).toBeNull();
    });

    test("release savepoint keeps the writes", () => {
      const txn = db.beginTransaction();
      txn.savepoint("sp");
      txn.put(cf, b("k"), b("v"));
      txn.releaseSavepoint("sp");
      expect(errorCode(() => txn.rollbackToSavepoint("sp"))).toBe(
        ErrorCode.ErrNotFound,
      );
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("unknown savepoints throw ErrNotFound", () => {
      const txn = db.beginTransaction();
      expect(errorCode(() => txn.rollbackToSavepoint("nope"))).toBe(
        ErrorCode.ErrNotFound,
      );
      expect(errorCode(() => txn.releaseSavepoint("nope"))).toBe(
        ErrorCode.ErrNotFound,
      );
      txn.free();
    });
  });

  describe("Iterator", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
      putCommit(db, cf, [
        ["key1", "value1"],
        ["key2", "value2"],
        ["key3", "value3"],
        ["key4", "value4"],
        ["key5", "value5"],
      ]);
    });

    test("forward iteration", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);
      iter.seekToFirst();

      let count = 0;
      while (iter.isValid()) {
        expect(iter.key().toString()).toBe(`key${count + 1}`);
        expect(iter.value().toString()).toBe(`value${count + 1}`);
        count++;
        iter.next();
      }
      expect(count).toBe(5);

      iter.free();
      txn.free();
    });

    test("backward iteration", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);
      iter.seekToLast();

      const keys: string[] = [];
      while (iter.isValid()) {
        keys.push(iter.key().toString());
        iter.prev();
      }
      expect(keys).toEqual(["key5", "key4", "key3", "key2", "key1"]);

      iter.free();
      txn.free();
    });

    test("seek and seekForPrev", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);

      iter.seek(b("key25"));
      expect(iter.key().toString()).toBe("key3");

      iter.seekForPrev(b("key25"));
      expect(iter.key().toString()).toBe("key2");

      iter.free();
      txn.free();
    });

    test("positioning past either end leaves the iterator invalid", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);

      expect(() => iter.seek(b("zzz"))).not.toThrow();
      expect(iter.isValid()).toBe(false);
      expect(errorCode(() => iter.key())).toBe(ErrorCode.ErrNotFound);

      expect(() => iter.seekForPrev(b("a"))).not.toThrow();
      expect(iter.isValid()).toBe(false);

      iter.free();
      txn.free();
    });

    test("an empty column family iterates nothing", () => {
      db.createColumnFamily("empty");
      const txn = db.beginTransaction();
      const iter = txn.newIterator(db.getColumnFamily("empty"));
      expect(() => iter.seekToFirst()).not.toThrow();
      expect(iter.isValid()).toBe(false);
      expect(() => iter.seekToLast()).not.toThrow();
      expect(iter.isValid()).toBe(false);
      iter.free();
      txn.free();
    });

    test("keyValue returns both key and value", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);
      iter.seekToFirst();

      let count = 0;
      while (iter.isValid()) {
        const kv = iter.keyValue();
        expect(kv.key.equals(iter.key())).toBe(true);
        expect(kv.value.equals(iter.value())).toBe(true);
        count++;
        iter.next();
      }
      expect(count).toBe(5);

      iter.free();
      txn.free();
    });

    test("an iterator sees the transaction's own uncommitted writes", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key0"), b("value0"));
      txn.delete(cf, b("key3"));
      expect(scanKeys(txn, cf)).toEqual(["key0", "key1", "key2", "key4", "key5"]);
      txn.free();
    });

    test("a freed iterator is invalid and throws on use", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);
      iter.free();
      expect(iter.isValid()).toBe(false);
      expect(() => iter.seekToFirst()).toThrow("Iterator has been freed");
      txn.free();
    });

    test("resetting the transaction detaches an open iterator", () => {
      const txn = db.beginTransaction();
      const iter = txn.newIterator(cf);
      iter.seekToFirst();
      expect(iter.isValid()).toBe(true);

      txn.reset(IsolationLevel.ReadCommitted);
      expect(iter.isValid()).toBe(false);
      expect(errorCode(() => iter.seekToFirst())).toBe(ErrorCode.ErrInvalidArgs);
      expect(errorCode(() => iter.key())).toBe(ErrorCode.ErrInvalidArgs);
      iter.free();
      txn.free();
    });

    test("range iterator scans inside its bounds", () => {
      db.createColumnFamily("ranged");
      const ranged = db.getColumnFamily("ranged");
      const pairs: Array<[string, string]> = [];
      for (let i = 0; i < 50; i++) {
        pairs.push([`k${String(i).padStart(3, "0")}`, `v${i}`]);
      }
      putCommit(db, ranged, pairs);
      db.flushMemtable();

      const txn = db.beginTransaction();
      const iter = txn.newRangeIterator(ranged, b("k010"), b("k019"));
      iter.seek(b("k010"));
      const keys: string[] = [];
      while (iter.isValid()) {
        const key = iter.key().toString();
        if (key > "k019") break;
        keys.push(key);
        iter.next();
      }
      expect(keys.length).toBe(10);
      expect(keys[0]).toBe("k010");
      expect(keys[9]).toBe("k019");
      iter.free();
      txn.free();
    });
  });

  describe("Isolation Levels", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("begin transaction with every isolation level", () => {
      const levels = [
        IsolationLevel.ReadUncommitted,
        IsolationLevel.ReadCommitted,
        IsolationLevel.RepeatableRead,
        IsolationLevel.Snapshot,
        IsolationLevel.Serializable,
      ];

      for (const level of levels) {
        const txn = db.beginTransactionWithIsolation(level);
        txn.put(cf, b(`k${level}`), b("v"));
        txn.commit();
        txn.free();
        expect(readValue(db, cf, `k${level}`)).toBe("v");
      }
    });

    test("an invalid isolation level is rejected", () => {
      expect(
        errorCode(() =>
          db.beginTransactionWithIsolation(99 as IsolationLevel),
        ),
      ).toBe(ErrorCode.ErrInvalidArgs);
    });

    test("readSnapshot follows the isolation level", () => {
      const ru = db.beginTransactionWithIsolation(
        IsolationLevel.ReadUncommitted,
      );
      expect(ru.readSnapshot()).toBe(2n ** 64n - 1n);
      ru.free();

      const rc = db.beginTransaction();
      const rr = db.beginTransactionWithIsolation(IsolationLevel.RepeatableRead);
      const rcBefore = rc.readSnapshot();
      const rrBefore = rr.readSnapshot();
      putCommit(db, cf, [["k", "v"]]);
      expect(rc.readSnapshot()).toBeGreaterThan(rcBefore);
      expect(rr.readSnapshot()).toBe(rrBefore);
      rc.free();
      rr.free();
    });

    test("repeatable read does not see later commits", () => {
      putCommit(db, cf, [["k", "v1"]]);
      const rr = db.beginTransactionWithIsolation(IsolationLevel.RepeatableRead);
      const rc = db.beginTransactionWithIsolation(IsolationLevel.ReadCommitted);
      putCommit(db, cf, [["k", "v2"]]);
      expect(rr.get(cf, b("k")).toString()).toBe("v1");
      expect(rc.get(cf, b("k")).toString()).toBe("v2");
      rr.free();
      rc.free();
    });

    test("beginTransactionCf uses the column family's default isolation", () => {
      db.createColumnFamily("rr", {
        defaultIsolationLevel: IsolationLevel.RepeatableRead,
      });
      const rrCf = db.getColumnFamily("rr");
      const txn = db.beginTransactionCf(rrCf);
      const seq = txn.readSnapshot();
      putCommit(db, rrCf, [["k", "v"]]);
      expect(txn.readSnapshot()).toBe(seq);
      expect(txn.contains(rrCf, b("k"))).toBe(false);
      txn.free();
    });

    test("snapshot isolation refuses a write-write conflict", () => {
      putCommit(db, cf, [["counter", "0"]]);
      const t1 = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      const t2 = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      t1.put(cf, b("counter"), b("1"));
      t2.put(cf, b("counter"), b("2"));
      t1.commit();
      expect(errorCode(() => t2.commit())).toBe(ErrorCode.ErrConflict);
      t1.free();
      t2.free();
      expect(readValue(db, cf, "counter")).toBe("1");
      expect(db.getDbStats().txnConflicts).toBeGreaterThanOrEqual(1);
    });
  });

  describe("Latest Reads and Write Base", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
      putCommit(db, cf, [["row", "v1"]]);
    });

    // A snapshot transaction that read "row" before another commit wrote it.
    function staleWriter(): Transaction {
      const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      expect(txn.get(cf, b("row")).toString()).toBe("v1");
      return txn;
    }

    test("getLatest returns the newest committed version and a sequence", () => {
      const txn = staleWriter();
      putCommit(db, cf, [["row", "v2"]]);

      expect(txn.get(cf, b("row")).toString()).toBe("v1");
      const latest = txn.getLatest(cf, b("row"));
      expect(latest.value!.toString()).toBe("v2");
      expect(typeof latest.seq).toBe("bigint");
      expect(latest.seq).toBeGreaterThan(0n);
      expect(latest.seq).toBeLessThanOrEqual(db.getDbStats().globalSeq);
      txn.free();
    });

    test("getLatest of an absent key returns null with a sequence", () => {
      const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      const latest = txn.getLatest(cf, b("missing"));
      expect(latest.value).toBeNull();
      expect(typeof latest.seq).toBe("bigint");
      txn.free();
    });

    test("getLatest returns the transaction's own write", () => {
      const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      txn.put(cf, b("row"), b("mine"));
      expect(txn.getLatest(cf, b("row")).value!.toString()).toBe("mine");
      txn.free();
    });

    test("below snapshot isolation getLatest is a get with sequence 0", () => {
      const txn = db.beginTransaction();
      const latest = txn.getLatest(cf, b("row"));
      expect(latest.value!.toString()).toBe("v1");
      expect(latest.seq).toBe(0n);
      txn.free();
    });

    test("without a write base the stale snapshot commit conflicts", () => {
      const txn = staleWriter();
      putCommit(db, cf, [["row", "v2"]]);
      txn.put(cf, b("row"), b("v3"));
      expect(errorCode(() => txn.commit())).toBe(ErrorCode.ErrConflict);
      txn.free();
      expect(readValue(db, cf, "row")).toBe("v2");
    });

    test("a snapshot commit succeeds after setWriteBase where it would otherwise conflict", () => {
      const txn = staleWriter();
      putCommit(db, cf, [["row", "v2"]]);

      const latest = txn.getLatest(cf, b("row"));
      expect(latest.value!.toString()).toBe("v2");
      txn.put(cf, b("row"), b("v3"));
      txn.setWriteBase(cf, b("row"), latest.seq);
      expect(() => txn.commit()).not.toThrow();
      txn.free();

      expect(readValue(db, cf, "row")).toBe("v3");
    });

    test("a commit later than the write base still conflicts", () => {
      const txn = staleWriter();
      putCommit(db, cf, [["row", "v2"]]);

      const latest = txn.getLatest(cf, b("row"));
      putCommit(db, cf, [["row", "v2b"]]);
      txn.put(cf, b("row"), b("v3"));
      txn.setWriteBase(cf, b("row"), latest.seq);
      expect(errorCode(() => txn.commit())).toBe(ErrorCode.ErrConflict);
      txn.free();

      expect(readValue(db, cf, "row")).toBe("v2b");
    });

    test("a write base above what has committed is refused", () => {
      const txn = staleWriter();
      txn.getLatest(cf, b("row"));
      txn.put(cf, b("row"), b("v3"));
      const above = db.getDbStats().globalSeq + 1000n;
      expect(errorCode(() => txn.setWriteBase(cf, b("row"), above))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.free();
    });

    test("getLatest and setWriteBase reject an empty key", () => {
      const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
      expect(errorCode(() => txn.getLatest(cf, b("")))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => txn.setWriteBase(cf, b(""), 0n))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.free();
    });
  });

  describe("Snapshots and Point-in-Time Reads", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
      putCommit(db, cf, [["k", "old"]]);
    });

    test("a transaction begun at a snapshot reads as of the snapshot", () => {
      const snap = db.createSnapshot();
      expect(typeof snap.seq).toBe("bigint");
      expect(snap.seq).toBeGreaterThan(0n);

      putCommit(db, cf, [
        ["k", "new"],
        ["added", "x"],
      ]);

      const txn = db.beginTransactionAtSnapshot(snap);
      expect(txn.get(cf, b("k")).toString()).toBe("old");
      expect(txn.contains(cf, b("added"))).toBe(false);
      expect(txn.readSnapshot()).toBe(snap.seq);
      txn.free();
      snap.release();

      expect(readValue(db, cf, "k")).toBe("new");
    });

    test("min snapshot sequence reflects a held snapshot", () => {
      const snap = db.createSnapshot();
      const txn = db.beginTransactionAtSnapshot(snap);
      putCommit(db, cf, [["k", "new"]]);
      expect(db.getDbStats().minSnapshotSeq).toBeLessThanOrEqual(snap.seq);
      txn.free();
      snap.release();
    });

    test("a released snapshot throws on use", () => {
      const snap = db.createSnapshot();
      snap.release();
      expect(() => snap.seq).toThrow("Snapshot has been released");
      expect(() => snap.release()).not.toThrow();
    });

    test("beginTransactionAtSeq reads at a held sequence", () => {
      const holder = db.beginTransactionWithIsolation(
        IsolationLevel.RepeatableRead,
      );
      const seq = holder.readSnapshot();

      putCommit(db, cf, [["k", "new"]]);
      expect(db.oldestReadableSeq()).toBeLessThanOrEqual(seq);

      const at = db.beginTransactionAtSeq(seq);
      expect(at.get(cf, b("k")).toString()).toBe("old");
      at.free();
      holder.free();
    });

    test("oldestReadableSeq is a bigint", () => {
      expect(typeof db.oldestReadableSeq()).toBe("bigint");
    });
  });

  describe("Transaction Lifecycle", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("state follows the transaction", () => {
      const txn = db.beginTransaction();
      expect(txn.state()).toBe(TxnState.Active);
      txn.put(cf, b("k"), b("v"));
      txn.commit();
      expect(txn.state()).toBe(TxnState.Committed);
      txn.free();

      const rolled = db.beginTransaction();
      rolled.rollback();
      expect(rolled.state()).toBe(TxnState.Aborted);
      rolled.free();
    });

    test("requestAbort fails the next operation with ErrTxnAborted", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.requestAbort();
      expect(errorCode(() => txn.commit())).toBe(ErrorCode.ErrTxnAborted);
      expect(txn.state()).toBe(TxnState.Aborted);
      txn.free();
      expect(readValue(db, cf, "k")).toBeNull();
    });

    test("requestAbort on a committed transaction does nothing", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.commit();
      txn.requestAbort();
      expect(txn.state()).toBe(TxnState.Committed);
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("setTimeout expires the transaction", () => {
      const txn = db.beginTransaction();
      txn.setTimeout(1);
      txn.put(cf, b("k"), b("v"));
      // deadlines are checked against the engine's one-second clock
      sleep(3500);
      expect(errorCode(() => txn.commit())).toBe(ErrorCode.ErrTxnExpired);
      txn.free();
      expect(readValue(db, cf, "k")).toBeNull();
    });

    test("setTimeout with zero clears the timeout", () => {
      const txn = db.beginTransaction();
      txn.setTimeout(3600);
      txn.setTimeout(0);
      txn.put(cf, b("k"), b("v"));
      txn.commit();
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("setTimeout on a resolved transaction is rejected", () => {
      const txn = db.beginTransaction();
      txn.commit();
      expect(errorCode(() => txn.setTimeout(5))).toBe(ErrorCode.ErrInvalidArgs);
      txn.free();
    });

    test("database txnTimeoutSeconds expires a transaction", () => {
      db.close();
      db = TidesDB.open({
        dbPath: tempDir,
        logLevel: LogLevel.Warn,
        txnTimeoutSeconds: 1,
      });
      const tcf = db.getColumnFamily("test_cf");
      const txn = db.beginTransaction();
      txn.put(tcf, b("k"), b("v"));
      sleep(3500);
      expect(errorCode(() => txn.commit())).toBe(ErrorCode.ErrTxnExpired);
      txn.free();
    });
  });

  describe("Transaction Reset", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("reset after commit and reuse", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("key1"), b("value1"));
      txn.commit();

      txn.reset(IsolationLevel.ReadCommitted);
      txn.put(cf, b("key2"), b("value2"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "key1")).toBe("value1");
      expect(readValue(db, cf, "key2")).toBe("value2");
    });

    test("reset after rollback and reuse", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("discarded"), b("value"));
      txn.rollback();

      txn.reset(IsolationLevel.ReadCommitted);
      txn.put(cf, b("kept"), b("value"));
      txn.commit();
      txn.free();

      expect(readValue(db, cf, "discarded")).toBeNull();
      expect(readValue(db, cf, "kept")).toBe("value");
    });

    test("reset with a different isolation level", () => {
      const txn = db.beginTransaction();
      txn.commit();
      txn.reset(IsolationLevel.RepeatableRead);
      const seq = txn.readSnapshot();
      putCommit(db, cf, [["k", "v"]]);
      expect(txn.readSnapshot()).toBe(seq);
      txn.free();
    });

    test("reset to an invalid isolation level is refused and leaves the transaction usable", () => {
      const txn = db.beginTransaction();
      expect(errorCode(() => txn.reset(7 as IsolationLevel))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.put(cf, b("k"), b("v"));
      txn.commit();
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("reset clears a pending abort request", () => {
      const txn = db.beginTransaction();
      txn.requestAbort();
      txn.reset(IsolationLevel.ReadCommitted);
      txn.put(cf, b("k"), b("v"));
      txn.commit();
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });
  });

  describe("Two-Phase Commit", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("prepare then commitPrepared makes the writes visible", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.prepare("xid-1");
      expect(txn.state()).toBe(TxnState.Prepared);
      expect(readValue(db, cf, "k")).toBeNull();

      txn.commitPrepared();
      expect(txn.state()).toBe(TxnState.Committed);
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("prepare then rollbackPrepared discards the writes", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.prepare(b("xid-2"));
      txn.rollbackPrepared();
      expect(txn.state()).toBe(TxnState.Aborted);
      txn.free();
      expect(readValue(db, cf, "k")).toBeNull();
    });

    test("commitPrepared on an unprepared transaction is rejected", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      expect(errorCode(() => txn.commitPrepared())).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => txn.rollbackPrepared())).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      txn.free();
    });

    test("an empty xid is rejected", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      expect(errorCode(() => txn.prepare(""))).toBe(ErrorCode.ErrInvalidArgs);
      txn.free();
    });

    test("a prepared transaction ignores requestAbort", () => {
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.prepare("xid-abort");
      txn.requestAbort();
      txn.commitPrepared();
      txn.free();
      expect(readValue(db, cf, "k")).toBe("v");
    });

    test("recoverPrepared lists in-doubt transactions after a reopen", () => {
      expect(db.recoverPrepared()).toEqual([]);

      const commitMe = db.beginTransaction();
      commitMe.put(cf, b("a"), b("1"));
      commitMe.prepare("xid-commit");
      commitMe.free();

      const rollMe = db.beginTransaction();
      rollMe.put(cf, b("b"), b("2"));
      rollMe.prepare("xid-rollback");
      rollMe.free();

      reopen();
      const rcf = db.getColumnFamily("test_cf");
      const prepared = db.recoverPrepared();
      expect(prepared.map((p) => p.xid.toString()).sort()).toEqual([
        "xid-commit",
        "xid-rollback",
      ]);
      for (const p of prepared) {
        expect(p.txn.state()).toBe(TxnState.Prepared);
        if (p.xid.toString() === "xid-commit") {
          p.txn.commitPrepared();
        } else {
          p.txn.rollbackPrepared();
        }
        p.txn.free();
      }

      expect(readValue(db, rcf, "a")).toBe("1");
      expect(readValue(db, rcf, "b")).toBeNull();

      reopen();
      expect(db.recoverPrepared()).toEqual([]);
    });
  });

  describe("Column Family Configuration", () => {
    test("defaults come from the library", () => {
      const cfg = defaultColumnFamilyConfig();
      expect(cfg.levelSizeRatio).toBeGreaterThan(1);
      expect(cfg.minLevels).toBeGreaterThan(0);
      expect(cfg.enableBloomFilter).toBe(true);
      expect(cfg.bloomFpr).toBeGreaterThan(0);
      expect(cfg.bloomFpr).toBeLessThan(1);
      expect(cfg.defaultIsolationLevel).toBe(IsolationLevel.ReadCommitted);
      expect(cfg.encodingPipeline).toEqual([]);
      expect(typeof cfg.keepValuesInline).toBe("boolean");
      expect(cfg.btreeKlogBlockSize).toBeGreaterThan(0);
      expect(cfg.tombstoneDensityTrigger).toBeGreaterThanOrEqual(0);
      expect(cfg.tombstoneDensityMinEntries).toBeGreaterThanOrEqual(0);
    });

    test("a custom config round-trips through getStats", () => {
      db.createColumnFamily("custom", {
        levelSizeRatio: 8,
        minLevels: 3,
        dividingLevelOffset: 2,
        keepValuesInline: true,
        btreeKlogBlockSize: 8192,
        enableBloomFilter: true,
        bloomFpr: 0.005,
        defaultIsolationLevel: IsolationLevel.Snapshot,
        l1FileCountTrigger: 6,
        tombstoneDensityTrigger: 0.3,
        tombstoneDensityMinEntries: 512,
      });
      const config = db.getColumnFamily("custom").getStats().config;
      expect(config).toEqual({
        levelSizeRatio: 8,
        minLevels: 3,
        dividingLevelOffset: 2,
        keepValuesInline: true,
        btreeKlogBlockSize: 8192,
        encodingPipeline: [],
        enableBloomFilter: true,
        bloomFpr: 0.005,
        defaultIsolationLevel: IsolationLevel.Snapshot,
        l1FileCountTrigger: 6,
        tombstoneDensityTrigger: 0.3,
        tombstoneDensityMinEntries: 512,
      });
    });

    test("an undefined field keeps the default", () => {
      db.createColumnFamily("partial", { bloomFpr: undefined });
      expect(db.getColumnFamily("partial").getStats().config.bloomFpr).toBe(
        defaultColumnFamilyConfig().bloomFpr,
      );
    });

    test("compressionAlgorithm sets a one-stage pipeline", () => {
      const available = [
        CompressionAlgorithm.SnappyCompression,
        CompressionAlgorithm.Lz4Compression,
        CompressionAlgorithm.ZstdCompression,
        CompressionAlgorithm.Lz4FastCompression,
      ].filter((a) => TidesDB.isCompressionAvailable(a));
      if (available.length === 0) return;

      const algo = available[0];
      db.createColumnFamily("compressed", { compressionAlgorithm: algo });
      const cfc = db.getColumnFamily("compressed");
      expect(cfc.getStats().config.encodingPipeline).toEqual([algo]);

      putCommit(db, cfc, [["k", "v".repeat(100)]]);
      db.flushMemtable();
      expect(readValue(db, cfc, "k")).toBe("v".repeat(100));

      cfc.updateRuntimeConfig({
        compressionAlgorithm: CompressionAlgorithm.NoCompression,
      });
      expect(cfc.getStats().config.encodingPipeline).toEqual([]);
    });

    test("an explicit pipeline round-trips", () => {
      if (!TidesDB.isCompressionAvailable(CompressionAlgorithm.Lz4Compression)) {
        return;
      }
      db.createColumnFamily("piped", {
        encodingPipeline: [CompressionAlgorithm.Lz4Compression],
      });
      expect(
        db.getColumnFamily("piped").getStats().config.encodingPipeline,
      ).toEqual([CompressionAlgorithm.Lz4Compression]);
    });

    test("a pipeline longer than eight stages is rejected", () => {
      const nine = new Array(9).fill(CompressionAlgorithm.Lz4Compression);
      expect(
        errorCode(() => db.createColumnFamily("long", { encodingPipeline: nine })),
      ).toBe(ErrorCode.ErrInvalidArgs);
    });

    test("an invalid config is rejected", () => {
      expect(
        errorCode(() => db.createColumnFamily("bad", { levelSizeRatio: 1 })),
      ).toBe(ErrorCode.ErrInvalidArgs);
      expect(
        errorCode(() =>
          db.createColumnFamily("bad2", { tombstoneDensityTrigger: 2 }),
        ),
      ).toBe(ErrorCode.ErrInvalidArgs);
    });

    test("updateRuntimeConfig changes only the given fields", () => {
      db.createColumnFamily("rt", { l1FileCountTrigger: 4, bloomFpr: 0.01 });
      const cf = db.getColumnFamily("rt");
      cf.updateRuntimeConfig({ l1FileCountTrigger: 8 });

      const config = cf.getStats().config;
      expect(config.l1FileCountTrigger).toBe(8);
      expect(config.bloomFpr).toBe(0.01);
    });

    test("updateRuntimeConfig persisted to disk survives a reopen", () => {
      db.createColumnFamily("persisted");
      db.getColumnFamily("persisted").updateRuntimeConfig(
        { bloomFpr: 0.02, levelSizeRatio: 12 },
        true,
      );
      reopen();
      const config = db.getColumnFamily("persisted").getStats().config;
      expect(config.bloomFpr).toBe(0.02);
      expect(config.levelSizeRatio).toBe(12);
    });

    test("updateRuntimeConfig validates", () => {
      db.createColumnFamily("val");
      expect(
        errorCode(() =>
          db.getColumnFamily("val").updateRuntimeConfig({ minLevels: 0 }),
        ),
      ).toBe(ErrorCode.ErrInvalidArgs);
    });
  });

  describe("Database Configuration", () => {
    test("defaultConfig is sourced from the library", () => {
      const cfg = defaultConfig();
      expect(cfg.numFlushThreads).toBeGreaterThan(0);
      expect(cfg.numCompactionThreads).toBeGreaterThan(0);
      expect(cfg.blockCacheSize).toBeGreaterThan(0);
      expect(cfg.maxOpenSSTables).toBeGreaterThan(0);
      expect(cfg.memtableWriteBufferSize).toBeGreaterThan(0);
      expect(cfg.memtableSyncMode).toBe(SyncMode.None);
      expect(cfg.valueSeparationThreshold).toBeGreaterThan(0);
      expect(cfg.vlogSegmentSize).toBeGreaterThan(0);
      expect(cfg.txnTimeoutSeconds).toBe(0);
      expect(typeof cfg.logToFile).toBe("boolean");
      expect(Object.values(LogLevel)).toContain(cfg.logLevel);
    });

    test("open with every database option set", () => {
      const dir = createTempDir();
      try {
        const custom = TidesDB.open({
          dbPath: dir,
          numFlushThreads: 1,
          numCompactionThreads: 1,
          logLevel: LogLevel.Error,
          blockCacheSize: 8 * 1024 * 1024,
          maxOpenSSTables: 128,
          logToFile: true,
          logTruncationAt: 1024 * 1024,
          memtableWriteBufferSize: 4 * 1024 * 1024,
          memtableSkipListMaxLevel: 10,
          memtableSkipListProbability: 0.25,
          memtableSyncMode: SyncMode.Interval,
          memtableSyncIntervalUs: 50000,
          valueSeparationThreshold: 512,
          vlogSegmentSize: 64 * 1024 * 1024,
          memtableL0QueueStallThreshold: 8,
          memtableIdleFlushSeconds: 0,
          txnTimeoutSeconds: 0,
        });
        custom.createColumnFamily("cf");
        putCommit(custom, custom.getColumnFamily("cf"), [["k", "v"]]);
        custom.syncWal();
        expect(readValue(custom, custom.getColumnFamily("cf"), "k")).toBe("v");
        custom.close();
        expect(fs.existsSync(path.join(dir, "LOG"))).toBe(true);
      } finally {
        removeTempDir(dir);
      }
    });

    test("sync mode full commits durably", () => {
      const dir = createTempDir();
      try {
        const full = TidesDB.open({
          dbPath: dir,
          logLevel: LogLevel.Warn,
          memtableSyncMode: SyncMode.Full,
        });
        full.createColumnFamily("cf");
        putCommit(full, full.getColumnFamily("cf"), [["k", "v"]]);
        full.close();
      } finally {
        removeTempDir(dir);
      }
    });
  });

  describe("Clone Column Family", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("source_cf");
      cf = db.getColumnFamily("source_cf");
      putCommit(db, cf, [
        ["key1", "value1"],
        ["key2", "value2"],
      ]);
    });

    test("clone column family copies data", () => {
      db.cloneColumnFamily("source_cf", "cloned_cf");
      const cloned = db.getColumnFamily("cloned_cf");
      expect(readValue(db, cloned, "key1")).toBe("value1");
      expect(readValue(db, cloned, "key2")).toBe("value2");
    });

    test("clone is independent from source", () => {
      db.cloneColumnFamily("source_cf", "cloned_cf");
      const cloned = db.getColumnFamily("cloned_cf");

      putCommit(db, cf, [["key3", "source"]]);
      putCommit(db, cloned, [["key4", "clone"]]);

      expect(readValue(db, cloned, "key3")).toBeNull();
      expect(readValue(db, cf, "key4")).toBeNull();
    });

    test("clone non-existent column family throws", () => {
      expect(errorCode(() => db.cloneColumnFamily("missing", "x"))).toBe(
        ErrorCode.ErrNotFound,
      );
    });

    test("clone to existing name throws", () => {
      db.createColumnFamily("existing_cf");
      expect(
        errorCode(() => db.cloneColumnFamily("source_cf", "existing_cf")),
      ).toBe(ErrorCode.ErrExists);
    });
  });

  describe("Rename Column Family", () => {
    test("rename column family and access with new name", () => {
      db.createColumnFamily("old_name");
      const handle = db.getColumnFamily("old_name");
      putCommit(db, handle, [["k", "v"]]);

      db.renameColumnFamily("old_name", "new_name");
      expect(errorCode(() => db.getColumnFamily("old_name"))).toBe(
        ErrorCode.ErrNotFound,
      );
      expect(readValue(db, db.getColumnFamily("new_name"), "k")).toBe("v");

      // the old handle still refers to the family
      expect(handle.name).toBe("old_name");
      expect(handle.getStats().name).toBe("new_name");
      expect(readValue(db, handle, "k")).toBe("v");
    });

    test("rename onto an existing name throws", () => {
      db.createColumnFamily("a");
      db.createColumnFamily("b");
      expect(errorCode(() => db.renameColumnFamily("a", "b"))).toBe(
        ErrorCode.ErrExists,
      );
    });
  });

  describe("Maintenance", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    function writeKeys(count: number, prefix = "key"): void {
      const txn = db.beginTransaction();
      for (let i = 0; i < count; i++) {
        txn.put(cf, b(`${prefix}${String(i).padStart(5, "0")}`), b(`value${i}`));
      }
      txn.commit();
      txn.free();
    }

    test("flushMemtable moves data into sstables", () => {
      writeKeys(100);
      expect(cf.getStats().unflushedKeyCount).toBeGreaterThan(0);
      db.flushMemtable();
      const stats = cf.getStats();
      expect(stats.numLevels).toBeGreaterThan(0);
      expect(stats.totalKeys).toBe(100);
      expect(stats.unflushedKeyCount).toBe(0);
      expect(readValue(db, cf, "key00042")).toBe("value42");
    });

    test("isFlushing and isCompacting return booleans", () => {
      expect(typeof db.isFlushing()).toBe("boolean");
      expect(typeof cf.isCompacting()).toBe("boolean");
    });

    test("compact merges sstables", () => {
      for (let round = 0; round < 3; round++) {
        writeKeys(50, `r${round}-`);
        db.flushMemtable();
      }
      cf.compact();
      expect(readValue(db, cf, "r1-00010")).toBe("value10");
      expect(cf.getStats().compactionCount).toBeGreaterThan(0);
    });

    test("compactRange over a narrow range succeeds", () => {
      writeKeys(100);
      db.flushMemtable();
      writeKeys(100);
      db.flushMemtable();
      cf.compactRange(b("key00010"), b("key00020"));
      expect(readValue(db, cf, "key00015")).toBe("value15");
      expect(readValue(db, cf, "key00090")).toBe("value90");
    });

    test("compactRange with both endpoints null or empty is rejected", () => {
      expect(errorCode(() => cf.compactRange(null, null))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
      expect(errorCode(() => cf.compactRange(b(""), b("")))).toBe(
        ErrorCode.ErrInvalidArgs,
      );
    });

    test("compactRange with one unbounded side", () => {
      writeKeys(50);
      db.flushMemtable();
      cf.compactRange(null, b("key00025"));
      cf.compactRange(b("key00025"), null);
      expect(readValue(db, cf, "key00030")).toBe("value30");
    });

    test("syncWal succeeds", () => {
      writeKeys(10);
      db.syncWal();
      expect(readValue(db, cf, "key00005")).toBe("value5");
    });

    test("checkpoint flushes the memtable", () => {
      writeKeys(20);
      db.checkpoint();
      expect(cf.getStats().unflushedKeyCount).toBe(0);
      expect(readValue(db, cf, "key00005")).toBe("value5");
    });

    test("backup writes an openable copy", () => {
      writeKeys(20);
      const backupDir = path.join(createTempDir(), "backup");
      try {
        db.backup(backupDir);
        const restored = TidesDB.open({
          dbPath: backupDir,
          logLevel: LogLevel.Warn,
        });
        expect(
          readValue(restored, restored.getColumnFamily("test_cf"), "key00007"),
        ).toBe("value7");
        restored.close();
      } finally {
        removeTempDir(path.dirname(backupDir));
      }
    });

    test("backup to a non-empty directory throws", () => {
      const dir = createTempDir();
      try {
        fs.writeFileSync(path.join(dir, "file"), "x");
        expect(errorCode(() => db.backup(dir))).toBe(ErrorCode.ErrIO);
      } finally {
        removeTempDir(dir);
      }
    });
  });

  describe("Statistics", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("column family stats on a fresh family", () => {
      const stats = cf.getStats();
      expect(stats.name).toBe("test_cf");
      expect(stats.numLevels).toBe(0);
      expect(stats.levelSizes).toEqual([]);
      expect(stats.totalKeys).toBe(0);
      expect(stats.totalTombstones).toBe(0);
      expect(stats.tombstoneRatio).toBe(0);
      expect(stats.maxSstDensityLevel).toBe(0);
    });

    test("column family stats after a flush", () => {
      const txn = db.beginTransaction();
      for (let i = 0; i < 100; i++) {
        txn.put(cf, b(`key${String(i).padStart(3, "0")}`), b(`value${i}`));
      }
      txn.commit();
      txn.free();
      db.flushMemtable();

      const stats = cf.getStats();
      expect(stats.numLevels).toBeGreaterThan(0);
      expect(stats.levelSizes.length).toBe(stats.numLevels);
      expect(stats.levelNumSSTables.length).toBe(stats.numLevels);
      expect(stats.levelKeyCounts.length).toBe(stats.numLevels);
      expect(stats.levelTombstoneCounts.length).toBe(stats.numLevels);
      expect(stats.levelNumSSTables.reduce((a, n) => a + n, 0)).toBeGreaterThan(0);
      expect(stats.levelKeyCounts.reduce((a, n) => a + n, 0)).toBe(100);
      expect(stats.totalKeys).toBe(100);
      expect(stats.totalDataSize).toBeGreaterThan(0);
      expect(stats.avgKeySize).toBeGreaterThan(0);
      expect(stats.avgValueSize).toBeGreaterThan(0);
      expect(stats.readAmp).toBeGreaterThan(0);
      expect(stats.btreeTotalNodes).toBeGreaterThan(0);
      expect(stats.btreeMaxHeight).toBeGreaterThan(0);
      expect(stats.flushBytesWritten).toBeGreaterThan(0);
      expect(stats.userBytesWritten).toBeGreaterThan(0);
      expect(stats.walBytesWritten).toBeGreaterThan(0);
      expect(stats.filterResidentBytes).toBeGreaterThanOrEqual(0);
    });

    test("tombstone stats are populated after deletes", () => {
      putCommit(db, cf, [
        ["a", "1"],
        ["b", "2"],
      ]);
      const txn = db.beginTransaction();
      txn.delete(cf, b("a"));
      txn.delete(cf, b("b"));
      txn.commit();
      txn.free();
      db.flushMemtable();

      const stats = cf.getStats();
      expect(stats.totalTombstones).toBeGreaterThan(0);
      expect(stats.tombstoneRatio).toBeGreaterThan(0);
      expect(stats.tombstoneRatio).toBeLessThanOrEqual(1);
      expect(stats.maxSstDensityLevel).toBeGreaterThan(0);
      expect(stats.levelTombstoneCounts.reduce((a, n) => a + n, 0)).toBe(
        stats.totalTombstones,
      );
    });

    test("estimateCardinality counts distinct keys", () => {
      expect(cf.estimateCardinality()).toBe(0);
      const txn = db.beginTransaction();
      for (let i = 0; i < 200; i++) txn.put(cf, b(`k${i}`), b("v"));
      txn.commit();
      txn.free();
      db.flushMemtable();
      const estimate = cf.estimateCardinality();
      expect(estimate).toBeGreaterThan(100);
      expect(estimate).toBeLessThan(400);
    });

    test("rangeStats describes a key range", () => {
      const txn = db.beginTransaction();
      for (let i = 0; i < 100; i++) {
        txn.put(cf, b(`k${String(i).padStart(3, "0")}`), b("v"));
      }
      txn.commit();
      txn.free();

      const inMemory = cf.rangeStats(b("k000"), b("k010"));
      expect(inMemory.estimatedKeys).toBe(10);
      expect(inMemory.keysExact).toBe(true);

      db.flushMemtable();
      const flushed = cf.rangeStats(b("k000"), b("k050"));
      expect(flushed.sstablesOverlapping).toBeGreaterThan(0);
      expect(flushed.estimatedKeys).toBeGreaterThan(0);
      expect(typeof flushed.keysExact).toBe("boolean");

      const empty = cf.rangeStats(b("x"), b("y"));
      expect(empty.estimatedKeys).toBe(0);
    });

    test("getDbStats reports database-level figures", () => {
      db.createColumnFamily("second");
      const before = db.getDbStats();
      putCommit(db, cf, [["k", "v"]]);
      const after = db.getDbStats();

      expect(after.numColumnFamilies).toBe(2);
      expect(typeof after.globalSeq).toBe("bigint");
      expect(after.globalSeq).toBeGreaterThan(before.globalSeq);
      expect(typeof after.minSnapshotSeq).toBe("bigint");
      expect(after.txnCommits).toBe(before.txnCommits + 1);
      expect(after.memtableBytes).toBeGreaterThan(0);
      expect(typeof after.isFlushing).toBe("boolean");
      expect(after.nextCfIndex).toBeGreaterThanOrEqual(2);
      expect(after.walBytesWritten).toBeGreaterThan(0);
      expect(after.userBytesWritten).toBeGreaterThan(0);
      expect(after.vlogSegmentCount).toBeGreaterThanOrEqual(0);
      expect(after.writeStallCeilingHits).toBe(0);
    });

    test("getDbStats counts active transactions", () => {
      const txn = db.beginTransaction();
      expect(db.getDbStats().activeTxnCount).toBeGreaterThanOrEqual(1);
      expect(db.getDbStats().txnMemoryBytes).toBeGreaterThanOrEqual(0);
      txn.free();
    });

    test("getDbStats flush and sstable counters move after a flush", () => {
      putCommit(db, cf, [["k", "v"]]);
      db.flushMemtable();
      const stats = db.getDbStats();
      expect(stats.flushCount).toBeGreaterThan(0);
      expect(stats.flushBytesWritten).toBeGreaterThan(0);
      expect(stats.totalSstableCount).toBeGreaterThan(0);
      expect(stats.totalDataSizeBytes).toBeGreaterThan(0);
      expect(stats.immutableMemtableCount).toBeGreaterThanOrEqual(0);
      expect(stats.compactionPendingCount).toBeGreaterThanOrEqual(0);
    });

    test("separated values show up in the value log stats", () => {
      const big = Buffer.alloc(8192, 0x41);
      const txn = db.beginTransaction();
      txn.put(cf, b("big"), big);
      txn.commit();
      txn.free();
      db.flushMemtable();

      const stats = db.getDbStats();
      expect(stats.vlogFileSize).toBeGreaterThan(0);
      expect(stats.vlogValueCount).toBeGreaterThan(0);
      expect(stats.vlogBytesWritten).toBeGreaterThan(0);

      const read = db.beginTransaction();
      expect(read.get(cf, b("big")).equals(big)).toBe(true);
      read.free();
    });

    test("getCacheStats", () => {
      const stats = db.getCacheStats();
      expect(typeof stats.enabled).toBe("boolean");
      expect(stats.totalEntries).toBeGreaterThanOrEqual(0);
      expect(stats.hitRate).toBeGreaterThanOrEqual(0);
      expect(stats.hitRate).toBeLessThanOrEqual(1);
      expect(stats.numPartitions).toBeGreaterThanOrEqual(0);
    });

    test("getStallStats reports every reason", () => {
      putCommit(db, cf, [["k", "v"]]);
      const stats = db.getStallStats();
      expect(stats.reasons.length).toBe(5);
      expect(stats.walAppend).toBe(stats.reasons[StallReason.WalAppend]);
      expect(stats.manifestCommit).toBe(stats.reasons[StallReason.ManifestCommit]);
      for (const r of stats.reasons) {
        expect(r.count).toBeGreaterThanOrEqual(0);
        expect(r.maxUs).toBeLessThanOrEqual(r.totalUs);
      }
      const names = [
        StallReason.WalAppend,
        StallReason.RotateLock,
        StallReason.RotateWork,
        StallReason.Admission,
        StallReason.ManifestCommit,
      ].map((r) => TidesDB.stallReasonName(r));
      expect(new Set(names).size).toBe(5);
      expect(TidesDB.stallReasonName(99 as StallReason)).toBe("unknown");
    });

    test("getIoStats reports every class", () => {
      putCommit(db, cf, [["k", "v"]]);
      db.flushMemtable();
      const stats = db.getIoStats();
      expect(stats.classes.length).toBe(3);
      expect(stats.sstable).toBe(stats.classes[IoClass.Sstable]);
      expect(stats.sstable.ops).toBeGreaterThan(0);
      expect(stats.sstable.bytes).toBeGreaterThan(0);
      expect(stats.wal.bytes).toBeGreaterThanOrEqual(0);
      expect(stats.vlog.ops).toBeGreaterThanOrEqual(0);
      const names = [IoClass.Sstable, IoClass.Wal, IoClass.Vlog].map((c) =>
        TidesDB.ioClassName(c),
      );
      expect(new Set(names).size).toBe(3);
      expect(TidesDB.ioClassName(99 as IoClass)).toBe("unknown");
    });

    test("encoding stats report the chains written", () => {
      expect(db.getKlogEncodingStats()).toEqual([]);
      const txn = db.beginTransaction();
      for (let i = 0; i < 50; i++) txn.put(cf, b(`k${i}`), b("v".repeat(64)));
      txn.put(cf, b("big"), Buffer.alloc(8192, 0x42));
      txn.commit();
      txn.free();
      db.flushMemtable();

      const klog = db.getKlogEncodingStats();
      expect(klog.length).toBeGreaterThan(0);
      expect(klog[0].ids).toEqual([]);
      expect(klog[0].itemCount).toBeGreaterThan(0);
      expect(klog[0].logicalBytes).toBeGreaterThan(0);
      expect(klog[0].storedBytes).toBeGreaterThan(0);

      const vlog = db.getVlogEncodingStats();
      expect(vlog.length).toBeGreaterThan(0);
      expect(vlog[0].itemCount).toBeGreaterThan(0);
    });

    test("encoding stats name the pipeline that wrote the data", () => {
      if (!TidesDB.isCompressionAvailable(CompressionAlgorithm.ZstdCompression)) {
        return;
      }
      db.createColumnFamily("zstd", {
        compressionAlgorithm: CompressionAlgorithm.ZstdCompression,
      });
      const zcf = db.getColumnFamily("zstd");
      const txn = db.beginTransaction();
      for (let i = 0; i < 50; i++) txn.put(zcf, b(`k${i}`), b("v".repeat(64)));
      txn.commit();
      txn.free();
      db.flushMemtable();

      const chains = db.getKlogEncodingStats().map((e) => e.ids);
      expect(chains).toContainEqual([CompressionAlgorithm.ZstdCompression]);
    });
  });

  describe("Commit Hook (Change Data Capture)", () => {
    let cf: ColumnFamily;

    beforeEach(() => {
      db.createColumnFamily("test_cf");
      cf = db.getColumnFamily("test_cf");
    });

    test("commit hook fires on put", () => {
      const captured: CommitOp[] = [];
      let seq = 0n;
      cf.setCommitHook((ops, commitSeq) => {
        captured.push(...ops);
        seq = commitSeq;
        return 0;
      });

      putCommit(db, cf, [["key1", "value1"]]);

      expect(captured.length).toBe(1);
      expect(captured[0].key.toString()).toBe("key1");
      expect(captured[0].value!.toString()).toBe("value1");
      expect(captured[0].rangeEnd).toBeNull();
      expect(captured[0].isDelete).toBe(false);
      expect(captured[0].ttl).toBe(-1);
      expect(typeof seq).toBe("bigint");
      expect(seq).toBeGreaterThan(0n);

      cf.clearCommitHook();
    });

    test("commit hook fires on delete", () => {
      putCommit(db, cf, [["key1", "value1"]]);

      const captured: CommitOp[] = [];
      cf.setCommitHook((ops) => {
        captured.push(...ops);
        return 0;
      });

      const txn = db.beginTransaction();
      txn.delete(cf, b("key1"));
      txn.commit();
      txn.free();

      expect(captured.length).toBe(1);
      expect(captured[0].key.toString()).toBe("key1");
      expect(captured[0].value).toBeNull();
      expect(captured[0].rangeEnd).toBeNull();
      expect(captured[0].isDelete).toBe(true);

      cf.clearCommitHook();
    });

    test("commit hook reports the absolute expiry of a ttl put", () => {
      const captured: CommitOp[] = [];
      cf.setCommitHook((ops) => {
        captured.push(...ops);
        return 0;
      });
      const now = Math.floor(Date.now() / 1000);
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"), 100);
      txn.commit();
      txn.free();

      expect(captured[0].ttl).toBeGreaterThanOrEqual(now + 99);
      expect(captured[0].ttl).toBeLessThanOrEqual(now + 102);
      cf.clearCommitHook();
    });

    test("commit hook reports range and prefix deletes with their upper bound", () => {
      const captured: CommitOp[] = [];
      cf.setCommitHook((ops) => {
        captured.push(...ops);
        return 0;
      });

      const txn = db.beginTransaction();
      txn.deleteRange(cf, b("b"), b("d"));
      txn.deletePrefix(cf, b("user:"));
      txn.deleteRange(cf, b("x"), null);
      txn.commit();
      txn.free();

      expect(captured.length).toBe(3);
      const range = captured.find((op) => op.key.toString() === "b")!;
      expect(range.isDelete).toBe(true);
      expect(range.value).toBeNull();
      expect(range.rangeEnd!.toString()).toBe("d");
      const prefix = captured.find((op) => op.key.toString() === "user:")!;
      expect(prefix.rangeEnd!.toString()).toBe("user;");
      const open = captured.find((op) => op.key.toString() === "x")!;
      expect(open.isDelete).toBe(true);
      expect(open.rangeEnd).toBeNull();

      cf.clearCommitHook();
    });

    test("commit hook receives multiple ops in one batch", () => {
      const batches: CommitOp[][] = [];
      cf.setCommitHook((ops) => {
        batches.push(ops);
        return 0;
      });

      putCommit(db, cf, [
        ["a", "1"],
        ["b", "2"],
        ["c", "3"],
      ]);

      expect(batches.length).toBe(1);
      expect(batches[0].map((op) => op.key.toString()).sort()).toEqual([
        "a",
        "b",
        "c",
      ]);

      cf.clearCommitHook();
    });

    test("commit hook only sees its own column family", () => {
      db.createColumnFamily("other");
      const other = db.getColumnFamily("other");
      const captured: CommitOp[] = [];
      cf.setCommitHook((ops) => {
        captured.push(...ops);
        return 0;
      });

      const txn = db.beginTransaction();
      txn.put(cf, b("mine"), b("1"));
      txn.put(other, b("theirs"), b("2"));
      txn.commit();
      txn.free();

      expect(captured.map((op) => op.key.toString())).toEqual(["mine"]);
      cf.clearCommitHook();
    });

    test("clearCommitHook stops notifications", () => {
      let callCount = 0;
      cf.setCommitHook(() => {
        callCount++;
        return 0;
      });

      putCommit(db, cf, [["key1", "value1"]]);
      expect(callCount).toBe(1);

      cf.clearCommitHook();
      putCommit(db, cf, [["key2", "value2"]]);
      expect(callCount).toBe(1);
    });

    test("setCommitHook replaces the previous hook", () => {
      let first = 0;
      let second = 0;
      cf.setCommitHook(() => {
        first++;
        return 0;
      });
      cf.setCommitHook(() => {
        second++;
        return 0;
      });
      putCommit(db, cf, [["k", "v"]]);
      expect(first).toBe(0);
      expect(second).toBe(1);
      cf.clearCommitHook();
    });

    test("a hook set through one handle is cleared through another", () => {
      let calls = 0;
      cf.setCommitHook(() => {
        calls++;
        return 0;
      });
      db.getColumnFamily("test_cf").clearCommitHook();
      putCommit(db, cf, [["k", "v"]]);
      expect(calls).toBe(0);
    });

    test("a throwing hook does not undo the commit", () => {
      cf.setCommitHook(() => {
        throw new Error("boom");
      });
      putCommit(db, cf, [["k", "v"]]);
      expect(readValue(db, cf, "k")).toBe("v");
      cf.clearCommitHook();
    });

    test("the hook fires on commitPrepared", () => {
      const captured: CommitOp[] = [];
      cf.setCommitHook((ops) => {
        captured.push(...ops);
        return 0;
      });
      const txn = db.beginTransaction();
      txn.put(cf, b("k"), b("v"));
      txn.prepare("xid-hook");
      expect(captured.length).toBe(0);
      txn.commitPrepared();
      txn.free();
      expect(captured.length).toBe(1);
      cf.clearCommitHook();
    });

    test("commit sequence numbers are monotonically increasing", () => {
      const seqs: bigint[] = [];
      cf.setCommitHook((_ops, commitSeq) => {
        seqs.push(commitSeq);
        return 0;
      });

      for (let i = 0; i < 5; i++) {
        putCommit(db, cf, [[`key${i}`, `value${i}`]]);
      }

      expect(seqs.length).toBe(5);
      for (let i = 1; i < seqs.length; i++) {
        expect(seqs[i]).toBeGreaterThan(seqs[i - 1]);
      }

      cf.clearCommitHook();
    });

    test("a hook left installed is released on close", () => {
      cf.setCommitHook(() => 0);
      expect(() => db.close()).not.toThrow();
    });
  });

  describe("Error Codes", () => {
    test("error codes match db.h", () => {
      expect(ErrorCode.Success).toBe(0);
      expect(ErrorCode.ErrMemory).toBe(-1);
      expect(ErrorCode.ErrInvalidArgs).toBe(-2);
      expect(ErrorCode.ErrNotFound).toBe(-3);
      expect(ErrorCode.ErrIO).toBe(-4);
      expect(ErrorCode.ErrCorruption).toBe(-5);
      expect(ErrorCode.ErrExists).toBe(-6);
      expect(ErrorCode.ErrConflict).toBe(-7);
      expect(ErrorCode.ErrTooLarge).toBe(-8);
      expect(ErrorCode.ErrMemoryLimit).toBe(-9);
      expect(ErrorCode.ErrInvalidDB).toBe(-10);
      expect(ErrorCode.ErrUnknown).toBe(-11);
      expect(ErrorCode.ErrLocked).toBe(-12);
      expect(ErrorCode.ErrReadonly).toBe(-13);
      expect(ErrorCode.ErrTxnExpired).toBe(-14);
      expect(ErrorCode.ErrNoSpace).toBe(-15);
      expect(ErrorCode.ErrTxnAborted).toBe(-16);
      expect(ErrorCode.ErrTooOld).toBe(-17);
      expect(ErrorCode.ErrRootExecution).toBe(-18);
    });

    test("every code has a distinct library message", () => {
      const codes = Object.values(ErrorCode).filter(
        (v): v is number => typeof v === "number",
      );
      const messages = codes.map((c) => TidesDB.strerror(c));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);
      expect(new Set(messages).size).toBe(codes.length);
      expect(TidesDB.strerror(-999).length).toBeGreaterThan(0);
    });

    test("TidesDBError carries the code, context and library message", () => {
      const err = new TidesDBError(ErrorCode.ErrNotFound, "lookup");
      expect(err.code).toBe(ErrorCode.ErrNotFound);
      expect(err.context).toBe("lookup");
      expect(err.message).toBe(
        `lookup: ${TidesDB.strerror(ErrorCode.ErrNotFound)}`,
      );
      expect(err.name).toBe("TidesDBError");
      expect(err).toBeInstanceOf(Error);
    });

    test("only ErrLocked is retryable", () => {
      expect(new TidesDBError(ErrorCode.ErrLocked).isRetryable).toBe(true);
      expect(new TidesDBError(ErrorCode.ErrConflict).isRetryable).toBe(false);
      expect(new TidesDBError(ErrorCode.ErrNotFound).isRetryable).toBe(false);
    });
  });

  describe("Library Utilities", () => {
    test("raiseOpenFileLimit reports a positive ceiling", () => {
      expect(TidesDB.raiseOpenFileLimit(0)).toBeGreaterThan(0);
    });

    test("raiseOpenFileLimit toward a target returns an effective ceiling", () => {
      const current = TidesDB.raiseOpenFileLimit(0);
      expect(TidesDB.raiseOpenFileLimit(current)).toBeGreaterThanOrEqual(
        current,
      );
    });

    test("isCompressionAvailable returns booleans for every algorithm", () => {
      expect(
        TidesDB.isCompressionAvailable(CompressionAlgorithm.NoCompression),
      ).toBe(true);
      for (const algo of [
        CompressionAlgorithm.SnappyCompression,
        CompressionAlgorithm.Lz4Compression,
        CompressionAlgorithm.ZstdCompression,
        CompressionAlgorithm.Lz4FastCompression,
      ]) {
        expect(typeof TidesDB.isCompressionAvailable(algo)).toBe("boolean");
      }
    });
  });
});
