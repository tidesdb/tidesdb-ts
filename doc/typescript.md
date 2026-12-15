---
title: TidesDB TypeScript API Reference
description: TypeScript API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-ts/blob/master/doc/typescript.md).

<hr/>

</div>

## Getting Started

The `tidesdb` npm package provides TypeScript bindings for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. It loads the TidesDB shared library at runtime through [koffi](https://koffi.dev), so no native addon is compiled at install time. This release (package 0.8.0) binds **TidesDB 10.3.0**.

### Versioning

| Package | TidesDB |
|---------|---------|
| 0.7.x | 9.x |
| 0.8.x | 10.x, at least 10.3.0 |

The package binds every function of the TidesDB 10.3.0 public header. Loading an older TidesDB 10 library, or a TidesDB 9 library, fails when the package is imported, because koffi cannot find the functions the binding declares.

### Prerequisites

- Node.js 16 or newer, on a 64-bit platform
- The TidesDB 10.3.0 shared library, built and installed as below

TidesDB refuses to run as root on POSIX systems: opening a database from a process running as root fails with `ErrorCode.ErrRootExecution`.

### Building TidesDB

**Debian/Ubuntu**
```bash
sudo apt install build-essential cmake pkg-config libzstd-dev liblz4-dev libsnappy-dev
git clone --branch v10.3.0 --depth 1 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF
cmake --build build
sudo cmake --install build
sudo ldconfig
```

**macOS**
```bash
brew install cmake zstd lz4 snappy
git clone --branch v10.3.0 --depth 1 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF -DCMAKE_PREFIX_PATH="$(brew --prefix)"
cmake --build build
sudo cmake --install build
```

**Windows (MSYS2 MinGW64)**

TidesDB builds a static library on Windows unless asked otherwise, and the binding needs the DLL, so pass `-DBUILD_SHARED_LIBS=ON`:

```bash
pacman -S mingw-w64-x86_64-gcc mingw-w64-x86_64-cmake mingw-w64-x86_64-ninja \
          mingw-w64-x86_64-pkgconf mingw-w64-x86_64-zstd mingw-w64-x86_64-lz4
git clone --branch v10.3.0 --depth 1 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON \
      -DTIDESDB_BUILD_TESTS=OFF -DTIDESDB_WITH_SNAPPY=OFF
cmake --build build
cmake --install build --prefix /mingw64
```

Each codec is optional (`-DTIDESDB_WITH_SNAPPY`, `-DTIDESDB_WITH_LZ4`, `-DTIDESDB_WITH_ZSTD`, all `ON` by default). A codec left out of the build is reported unavailable by `TidesDB.isCompressionAvailable`.

### Installing the Package

```bash
npm install tidesdb
```

### Locating the Library

The binding loads `libtidesdb.so` on Linux and the BSDs, `libtidesdb.dylib` on macOS and `libtidesdb.dll` on Windows, through the platform's normal library search. If TidesDB is not installed in a standard location, point the loader at it:

```bash
# Linux
export LD_LIBRARY_PATH=/opt/tidesdb/lib:$LD_LIBRARY_PATH
# macOS
export DYLD_LIBRARY_PATH=/opt/tidesdb/lib:$DYLD_LIBRARY_PATH
# Windows (PowerShell)
$env:PATH = "C:\msys64\mingw64\bin;$env:PATH"
```

Make sure no older TidesDB library sits earlier on the search path.

## Upgrading from TidesDB 9 (package 0.7.x)

TidesDB 10 is a new major version. It cannot open a database written by TidesDB 9, and there is no migration tool: to keep your data, read it out with a program using package 0.7.x against TidesDB 9 and write it into a new database with a program using package 0.8.x against TidesDB 10.

Both versions load a library exporting the same `tidesdb_*` symbols, so run the export and the import as two separate programs, for example one that writes every key and value to a file and one that reads that file:

```typescript
// Importer, using tidesdb 0.8.x
import { TidesDB } from 'tidesdb';

function importPairs(pairs: Iterable<[Buffer, Buffer]>): void {
  const db = TidesDB.open({ dbPath: './mydb-v10' });
  db.createColumnFamily('my_cf');
  const cf = db.getColumnFamily('my_cf');

  const txn = db.beginTransaction();
  for (const [key, value] of pairs) {
    txn.put(cf, key, value);
  }
  txn.commit();
  txn.free();
  db.close();
}
```

For large data sets, commit in batches rather than in one transaction. Package 0.7.x cannot read a key's expiry back, so keys written with a TTL come across as permanent unless your application knows their lifetimes and writes them with a `ttl`.

### Migrating from 0.7.x

The API changed with the engine. TidesDB 10 has no object store (S3), replica mode, custom comparators or INI configuration files, so the binding has none either.

**Removed**

| 0.7.x | Notes |
|-------|-------|
| `TidesDB.init()`, `TidesDB.finalize()` | The library needs no process-wide setup |
| `registerComparator`, `getComparator`, `BuiltinComparator`, `ColumnFamilyConfig.comparatorName` | Keys are always ordered byte-wise |
| `ObjectStoreConfig`, `S3Config`, `ObjStoreBackend`, `defaultObjectStoreConfig`, `Config.objectStoreFsPath`, `Config.objectStoreConfig`, `promoteToPrimary` | No object store or replica mode |
| `purge()`, `ColumnFamily.purgeColumnFamily()` | Use `flushMemtable`, `compact` or `checkpoint` |
| `cancelBackgroundWork()` | Background work stops at `close()` |
| `deleteColumnFamily(cf)` | Use `dropColumnFamily(name)` |
| `ColumnFamily.rangeCost` | Use `ColumnFamily.rangeStats` |
| `Stats` | Replaced by `CfStats` |
| `Config` fields `maxMemoryUsage`, `maxConcurrentFlushes`, `finishCompactionsOnClose`, `unifiedMemtable` | The memtable is always shared by every column family |
| `ColumnFamilyConfig` fields `writeBufferSize`, `klogValueThreshold`, `enableBlockIndexes`, `indexSampleRatio`, `blockIndexPrefixLen`, `syncMode`, `syncIntervalUs`, `skipListMaxLevel`, `skipListProbability`, `minDiskSpace`, `useBtree`, `objectLazyCompaction`, `objectPrefetchCompaction` | Memtable, sync and value-separation settings moved to `Config`; the btree is the only key-log format |
| `ErrorCode.ErrBusy`, `ErrorCode.ErrPrecondition` | Codes -14 and -15 now mean `ErrTxnExpired` and `ErrNoSpace` |
| `LogLevel.Debug`, `LogLevel.Fatal` | See the new values below |

**Moved**

| 0.7.x | 0.8.x |
|-------|-------|
| `cf.flushMemtable()` | `db.flushMemtable()` |
| `cf.isFlushing()` | `db.isFlushing()` |
| `cf.syncWal()` | `db.syncWal()` |
| `Config.unifiedMemtableWriteBufferSize`, `...SkipListMaxLevel`, `...SkipListProbability`, `...SyncMode`, `...SyncIntervalUs` | `Config.memtableWriteBufferSize`, `memtableSkipListMaxLevel`, `memtableSkipListProbability`, `memtableSyncMode`, `memtableSyncIntervalUs` |
| `defaultConfig`, `defaultColumnFamilyConfig` | Still exported from the package root; now read every value from the C library |

**Changed**

| API | Change |
|-----|--------|
| `txn.put(cf, key, value, ttl)` | `ttl` is how long the entry lives in **seconds from now**, default `0`; zero or negative never expires. It was an absolute Unix time with `-1` for never |
| `db.checkpoint()` | Takes no directory. It is a durability barrier; use `backup(dir)` for a copy |
| `LogLevel` | `None = 0`, `Trace = 1`, `Info = 2`, `Warn = 3`, `Error = 4` |
| `ColumnFamilyConfig.compressionAlgorithm` | Shorthand for a one-stage `encodingPipeline`; read back through `encodingPipeline` |
| `cf.getStats()` | Returns `CfStats`, with `name`, `config`, per-level tombstone counts, `unflushedKeyCount` and `filterResidentBytes`; memtable figures moved to `DbStats` |
| `db.getDbStats()` | `DbStats` rebuilt for TidesDB 10; `globalSeq` and `minSnapshotSeq` are `bigint` |
| `CommitOp` | Adds `rangeEnd` for range and prefix deletes; `ttl` is the absolute expiry, `-1` for never |
| `CommitHookCallback` | `commitSeq` is a `bigint` |
| Iterator positioning | `seekToFirst`, `seekToLast`, `seek`, `seekForPrev`, `next` and `prev` no longer throw when they run off either end; check `isValid()` |
| `TidesDBError.message` | Uses the library's own message (`tidesdb_strerror`) |
| `txn.reset(level)` | Also restores the database's default timeout and clears a pending abort request |
| `ColumnFamily` | A handle keeps referring to its family after a rename |

**Added**

| API | Description |
|-----|-------------|
| `beginTransactionCf(cf)` | Begin at the family's `defaultIsolationLevel` |
| `createSnapshot()`, `Snapshot`, `beginTransactionAtSnapshot(snap)` | Point-in-time reads |
| `beginTransactionAtSeq(seq)`, `oldestReadableSeq()`, `txn.readSnapshot()` | Reads at a sequence number |
| `txn.getNoTrack`, `txn.contains`, `txn.getTtl` | Untracked reads and expiry lookup |
| `txn.getLatest`, `txn.setWriteBase` | Locking-read support at `Snapshot` isolation |
| `txn.deleteRange`, `txn.deletePrefix` | Range and prefix deletes |
| `txn.setTimeout`, `txn.requestAbort`, `txn.state()`, `TxnState` | Transaction lifecycle |
| `txn.prepare`, `txn.commitPrepared`, `txn.rollbackPrepared`, `db.recoverPrepared()` | Two-phase commit |
| `txn.newRangeIterator`, `iter.ttl()`, `iter.keyValue()` | Iterators |
| `cf.updateRuntimeConfig`, `cf.estimateCardinality`, `cf.rangeStats` | Column families |
| `getStallStats`, `getIoStats`, `getKlogEncodingStats`, `getVlogEncodingStats`, `stallReasonName`, `ioClassName` | Statistics |
| `TidesDB.strerror`, `TidesDBError.isRetryable` | Errors |
| `ErrTxnExpired`, `ErrNoSpace`, `ErrTxnAborted`, `ErrTooOld`, `ErrRootExecution` | Error codes -14 to -18 |
| `Config.valueSeparationThreshold`, `vlogSegmentSize`, `memtableL0QueueStallThreshold`, `memtableIdleFlushSeconds`, `txnTimeoutSeconds` | Database settings |
| `ColumnFamilyConfig.keepValuesInline`, `btreeKlogBlockSize`, `encodingPipeline`, `l1FileCountTrigger` | Column family settings |

## Usage

### Opening and Closing a Database

```typescript
import { TidesDB, LogLevel, SyncMode } from 'tidesdb';

const db = TidesDB.open({
  dbPath: './mydb',
  numFlushThreads: 2,
  numCompactionThreads: 2,
  logLevel: LogLevel.Warn,
  blockCacheSize: 64 * 1024 * 1024,
  maxOpenSSTables: 256,
  memtableWriteBufferSize: 64 * 1024 * 1024,
  memtableSyncMode: SyncMode.Interval,
  memtableSyncIntervalUs: 100_000,
});

// ...

db.close();
```

Only `dbPath` is required. Every other field takes its value from the C library's defaults (`tidesdb_default_config()`), and a field set to `undefined` keeps the default. See the [Database Configuration Reference](#database-configuration-reference) for every field.

A database directory can be open in only one handle at a time. Opening it again, from this process or another, fails with `ErrorCode.ErrLocked`:

```typescript
import { TidesDB, TidesDBError, ErrorCode } from 'tidesdb';

try {
  TidesDB.open({ dbPath: './mydb' });
} catch (e) {
  if (e instanceof TidesDBError && e.code === ErrorCode.ErrLocked) {
    console.log('already open');
  }
}
```

Free every transaction and iterator before `close()`. `close()` is idempotent; any other call on a closed database throws.

### Column Families

Column families are isolated key spaces with their own configuration. They share the database's memtable, write-ahead log, value log and block cache.

#### Creating and Getting

```typescript
import { IsolationLevel } from 'tidesdb';

db.createColumnFamily('users');

db.createColumnFamily('orders', {
  levelSizeRatio: 10,
  enableBloomFilter: true,
  bloomFpr: 0.01,
  defaultIsolationLevel: IsolationLevel.Snapshot,
});

const users = db.getColumnFamily('users');
console.log(users.name);
```

`createColumnFamily` throws `ErrExists` if the name is taken. `getColumnFamily` throws `ErrNotFound` if it does not exist. Fields left out of the configuration take the library defaults.

#### Listing

```typescript
for (const name of db.listColumnFamilies()) {
  console.log(name);
}
```

#### Renaming

```typescript
db.renameColumnFamily('old_name', 'new_name');
```

The family is renamed in place, so existing handles stay valid and keep referring to it, but `ColumnFamily.name` keeps reporting the name the handle was looked up by. `cf.getStats().name` reports the current name.

#### Cloning

```typescript
db.cloneColumnFamily('users', 'users_copy');
const copy = db.getColumnFamily('users_copy');
```

The clone is a point-in-time copy: everything written to the source before the call is included; later writes to the source are not. Cloning a missing source throws `ErrNotFound`; cloning onto an existing name throws `ErrExists`. The clone flushes the memtable first and throws `ErrLocked` if the flush queue does not drain in time; retry it. A commit hook on the source is not copied.

#### Dropping

```typescript
db.dropColumnFamily('scratch');
```

Dropping a column family deletes all of its data and cannot be undone. Every handle to the family, and every transaction or iterator that has used one, must not be used afterwards. The family's commit hook is cleared.

### Reading and Writing

All reads and writes go through a transaction. Writes are buffered until `commit()`. Call `free()` on every transaction when done with it; freeing an uncommitted transaction rolls it back.

#### Writing Data

```typescript
const cf = db.getColumnFamily('my_cf');

const txn = db.beginTransaction();
txn.put(cf, Buffer.from('key'), Buffer.from('value'));
txn.put(cf, Buffer.from('empty'), Buffer.alloc(0)); // empty values are allowed
txn.commit();
txn.free();
```

Keys must be non-empty (an empty key is rejected with `ErrInvalidArgs`). An empty value is allowed and is distinct from an absent key: reads return it as an empty `Buffer`.

#### Writing with TTL

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('session:abc'), Buffer.from('token'), 60); // lives 60 seconds
txn.commit();
txn.free();
```

The `ttl` argument is how long the entry lives, in seconds from now. Zero (the default) or a negative value never expires. The engine converts it to an absolute deadline when the write is buffered and stores that. Once the deadline passes, the committed key reads as absent.

#### Reading Data

```typescript
import { TidesDBError, ErrorCode } from 'tidesdb';

const txn = db.beginTransaction();

const value = txn.get(cf, Buffer.from('key'));
console.log(value.toString());

try {
  txn.get(cf, Buffer.from('missing'));
} catch (e) {
  if (e instanceof TidesDBError && e.code === ErrorCode.ErrNotFound) {
    console.log('not found');
  } else {
    throw e;
  }
}

txn.free();
```

`get` throws `ErrNotFound` when the key is absent, deleted or expired. A transaction reads its own uncommitted writes, including its own deletes and range deletes.

| Method | Returns | Conflict tracking |
|--------|---------|-------------------|
| `get(cf, key)` | `Buffer` | Records the read for conflict detection |
| `getNoTrack(cf, key)` | `Buffer` | Does not record the read |
| `contains(cf, key)` | `boolean` (`false` when absent) | Does not record the read |
| `getTtl(cf, key)` | `number \| null`: absolute expiry in Unix seconds; `null` = never expires; throws `ErrNotFound` if the key is absent | Records the read for conflict detection |

Reads are only recorded at `RepeatableRead` and `Serializable`; at weaker levels nothing is tracked. `getNoTrack` and `contains` are meant for existence probes, such as uniqueness checks, that should not add to the transaction's read set.

```typescript
const txn = db.beginTransaction();
if (!txn.contains(cf, Buffer.from('user:42'))) {
  console.log('free');
}
const expiresAt = txn.getTtl(cf, Buffer.from('session:abc'));
if (expiresAt !== null) {
  console.log(`expires at unix time ${expiresAt}`);
}
txn.free();
```

### Reading the Latest Version

At `Snapshot` isolation a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can instead read the newest committed version and have the write checked from there.

| Method | Returns | Notes |
|--------|---------|-------|
| `getLatest(cf, key)` | `{ value: Buffer \| null, seq: bigint }` | The newest committed value (`null` when absent) and the sequence to pass to `setWriteBase`. The transaction's own write is returned as in `get`. Below `Snapshot` this is `get` with a sequence of `0n` |
| `setWriteBase(cf, key, base)` | `void` | Checks the write of `key` at commit against versions committed after `base` instead of after the snapshot. Below `Snapshot` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `getLatest` of the key, and a rollback to a savepoint drops the bases noted after it. A base is also valid for a key every writer commits together with such a key, such as a row's index entries. A base above what has committed throws `ErrInvalidArgs`. A commit later than the base still conflicts.

```typescript
const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
// the caller already holds its own lock on row:7
const key = Buffer.from('row:7');
const { value, seq } = txn.getLatest(cf, key);
const next = value === null ? 1 : value[0] + 1;
txn.put(cf, key, Buffer.from([next]));
txn.setWriteBase(cf, key, seq);
txn.commit();
txn.free();
```

#### Deleting Data

```typescript
const txn = db.beginTransaction();
txn.delete(cf, Buffer.from('key'));
txn.commit();
txn.free();
```

#### Single-Delete

`singleDelete` writes a tombstone that reads the same as `delete`, but lets compaction drop the put and the tombstone together:

```typescript
const txn = db.beginTransaction();
txn.singleDelete(cf, Buffer.from('once'));
txn.commit();
txn.free();
```

:::caution[Contract]
You promise the key was put **at most once** since its previous single-delete (or since it was created). The engine does not verify this; breaking the contract can leave older puts visible. When in doubt, use `delete`.
:::

#### Range and Prefix Deletes

```typescript
const txn = db.beginTransaction();

// every key in [b, d)
txn.deleteRange(cf, Buffer.from('b'), Buffer.from('d'));

// every key from x to the end of the family
txn.deleteRange(cf, Buffer.from('x'), null);

// every key beginning with user:
txn.deletePrefix(cf, Buffer.from('user:'));

txn.commit();
txn.free();
```

A range or prefix delete costs one entry however many keys it covers. It covers keys written before it, not merely the keys present when it is called, and a newer write inside the range survives it. The lower bound (or prefix) must be non-empty, each bound is at most `TDB_MAX_RANGE_BOUND_SIZE` (256) bytes, and an upper bound must be non-empty and greater than the lower bound; otherwise the call throws `ErrInvalidArgs`. Pass `null` for no upper bound.

#### Multi-Column-Family Transactions

A transaction can write to several column families and commits them atomically:

```typescript
const users = db.getColumnFamily('users');
const orders = db.getColumnFamily('orders');

const txn = db.beginTransaction();
txn.put(users, Buffer.from('u1'), Buffer.from('alice'));
txn.put(orders, Buffer.from('o1'), Buffer.from('u1'));
txn.commit();
txn.free();
```

#### Rollback

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('k'), Buffer.from('v'));
txn.rollback(); // nothing is written
txn.free();
```

Freeing a transaction without committing also rolls it back.

### Transactions

#### Isolation Levels

```typescript
import { IsolationLevel } from 'tidesdb';

const txn = db.beginTransactionWithIsolation(IsolationLevel.Serializable);
```

| Level | Behavior |
|-------|----------|
| `IsolationLevel.ReadUncommitted` | Every version is visible, including sequences still in progress |
| `IsolationLevel.ReadCommitted` | The newest committed version, re-read on every operation (default) |
| `IsolationLevel.RepeatableRead` | Frozen snapshot; commit validates that every key read is unchanged and that no key appeared inside a scanned range |
| `IsolationLevel.Snapshot` | Frozen snapshot; commit claims each written key first-committer-wins |
| `IsolationLevel.Serializable` | Both of the checks above |

`beginTransaction()` uses `ReadCommitted`. `beginTransactionCf(cf)` uses the column family's configured `defaultIsolationLevel`:

```typescript
db.createColumnFamily('rr', { defaultIsolationLevel: IsolationLevel.RepeatableRead });
const rr = db.getColumnFamily('rr');
const txn = db.beginTransactionCf(rr); // RepeatableRead
```

A value outside `IsolationLevel` is rejected with `ErrInvalidArgs`.

#### Handling Conflicts

`commit()` throws `ErrConflict` when another transaction committed a conflicting write first. Even at `ReadCommitted`, a commit is refused with `ErrConflict` if it writes a key that a prepared but not yet resolved two-phase transaction read. Retry the whole transaction:

```typescript
for (;;) {
  const txn = db.beginTransactionWithIsolation(IsolationLevel.Snapshot);
  try {
    const n = txn.contains(cf, Buffer.from('counter'))
      ? txn.get(cf, Buffer.from('counter')).readBigUInt64BE()
      : 0n;
    const next = Buffer.alloc(8);
    next.writeBigUInt64BE(n + 1n);
    txn.put(cf, Buffer.from('counter'), next);
    txn.commit();
    break;
  } catch (e) {
    if (e instanceof TidesDBError && (e.code === ErrorCode.ErrConflict || e.isRetryable)) {
      continue;
    }
    throw e;
  } finally {
    txn.free();
  }
}
```

`DbStats.txnConflicts` counts commits and prepares refused with a conflict.

#### Retrying ErrLocked

`ErrLocked` is transient contention: nothing was written, so retry. It never means absence or data loss. `TidesDBError.isRetryable` is true for it.

A `backup` briefly holds commits so that it cuts between complete transactions. A `commit()` or `prepare()` held past the wait bound throws `ErrLocked` and **has already aborted its transaction**, as a conflict does, so the whole transaction is what is retried, from `begin`. A `commitPrepared()` held the same way leaves the transaction prepared, and `commitPrepared()` can simply be called again.

#### Savepoints

Savepoints allow partial rollback within a transaction:

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('key1'), Buffer.from('value1'));

txn.savepoint('sp1');
txn.put(cf, Buffer.from('key2'), Buffer.from('value2'));

// key2 is discarded, key1 remains
txn.rollbackToSavepoint('sp1');

txn.savepoint('sp2');
txn.releaseSavepoint('sp2'); // forget it without rolling back

txn.put(cf, Buffer.from('key3'), Buffer.from('value3'));
txn.commit(); // writes key1 and key3
txn.free();
```

Rolling back to or releasing a savepoint that does not exist throws `ErrNotFound`. Rolling back to a savepoint keeps that savepoint and discards any created after it.

#### Transaction Reset

`reset` discards a transaction's state, committed or not, and begins it again at a new isolation level and a fresh snapshot. It also restores the database's default timeout and clears any pending abort request. The `Transaction` object is reused, but the engine allocates a new transaction internally, so this is a convenience, not an optimisation. Iterators still open on the transaction are detached by the reset.

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('a'), Buffer.from('1'));
txn.commit();

txn.reset(IsolationLevel.Serializable);
txn.put(cf, Buffer.from('b'), Buffer.from('2'));
txn.commit();
txn.free();
```

#### Transaction State

```typescript
import { TxnState } from 'tidesdb';

const txn = db.beginTransaction();
console.log(txn.state() === TxnState.Active); // true
txn.put(cf, Buffer.from('k'), Buffer.from('v'));
txn.commit();
console.log(txn.state() === TxnState.Committed); // true
txn.free();
```

| `TxnState` | Meaning |
|------------|---------|
| `Active` | Buffering writes, not yet resolved |
| `Prepared` | Durably prepared under an xid, awaiting commit or rollback |
| `Committed` | Committed and applied |
| `Aborted` | Rolled back, aborted or expired |

#### Timeouts

A transaction can be bounded in time, either for every transaction with `Config.txnTimeoutSeconds`, or for one transaction with `setTimeout`, which overrides the database default:

```typescript
const txn = db.beginTransaction();
txn.setTimeout(5); // seconds, measured from this call
txn.put(cf, Buffer.from('k'), Buffer.from('v'));

// ... later ...
try {
  txn.commit();
} catch (e) {
  if (e instanceof TidesDBError && e.code === ErrorCode.ErrTxnExpired) {
    console.log('took too long');
  } else {
    throw e;
  }
} finally {
  txn.free();
}
```

The transaction is not aborted in the background: its next operation notices the deadline and throws `ErrTxnExpired` (until then `state()` still reports `Active`). `setTimeout(0)` removes the timeout altogether; it does not fall back to `Config.txnTimeoutSeconds`. Setting a timeout on a transaction that is already resolved throws `ErrInvalidArgs`.

:::note[Timing]
Deadlines are checked against the engine's one-second clock, so expiry can land up to about two seconds after the nominal deadline.
:::

#### Aborting a Transaction

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('k'), Buffer.from('v'));
txn.requestAbort();
txn.commit(); // throws ErrTxnAborted
```

`requestAbort` only sets a flag: the next operation on the transaction (including `commit`) aborts it and throws `ErrTxnAborted`, which is distinct from the engine's own `ErrConflict`. A transaction that has already prepared is not affected, and aborting a committed transaction does nothing. It is the one transaction call the C library allows from another thread, which is how a coordinator (such as a replication layer) cancels a victim.

### Snapshots and Point-in-Time Reads

#### Snapshots

A `Snapshot` names a point in time that transactions can read at:

```typescript
const snap = db.createSnapshot();
console.log(`snapshot at sequence ${snap.seq}`);

// ... more writes happen ...

const old = db.beginTransactionAtSnapshot(snap);
const value = old.get(cf, Buffer.from('k')); // value as of the snapshot
old.free();
snap.release();
```

The transaction runs at `RepeatableRead` with its snapshot pinned to the snapshot's sequence. It is not read-only: writes are accepted, and its commit validates its reads against that older point in time, so it is likely to conflict if anything it read has changed since. Release the snapshot only after every transaction begun at it is freed. `release()` is idempotent; reading `seq` after it throws.

:::caution[Cost]
While a snapshot lives, the versions it can see are protected from compaction, which costs the same as a long-running transaction. Release it as soon as the point in time is no longer needed.
:::

#### Reading at a Sequence Number

Every transaction reads below a sequence ceiling, returned as a `bigint` by `readSnapshot()`:

- `2n ** 64n - 1n` for `ReadUncommitted`
- the current sequence for `ReadCommitted`
- the sequence frozen at begin for `RepeatableRead` and stronger

That sequence can be used later to begin a transaction that reads at the same point (a `RepeatableRead` transaction, like one begun at a `Snapshot`):

```typescript
// hold the point in time open with a repeatable read transaction
const holder = db.beginTransactionWithIsolation(IsolationLevel.RepeatableRead);
const seq = holder.readSnapshot();

// ... more writes happen ...

console.log(db.oldestReadableSeq() <= seq); // true
const at = db.beginTransactionAtSeq(seq);
const value = at.get(cf, Buffer.from('k'));
at.free();
holder.free();
```

`beginTransactionAtSeq` throws `ErrTooOld` once compaction has discarded the versions that sequence resolves to. A sequence stays readable only while an open transaction or a `Snapshot` holds it. `oldestReadableSeq()` is the oldest sequence it still accepts; it only rises while the database is open. It is not persisted: after a reopen it starts again from 0, so do not keep sequence numbers across a restart and expect `ErrTooOld` to protect you. A sequence above the current one is treated as the current one.

Sequence numbers are 64-bit and are always `bigint` in this binding.

### Two-Phase Commit

`prepare` runs the commit's conflict checks and durably logs the write batch under a transaction id (`xid`), leaving the writes invisible until `commitPrepared` or `rollbackPrepared`:

```typescript
const txn = db.beginTransaction();
txn.put(cf, Buffer.from('k'), Buffer.from('v'));

txn.prepare('xid-1'); // a string or a Buffer
console.log(txn.state() === TxnState.Prepared); // true

// ... coordinator decides ...
txn.commitPrepared(); // or: txn.rollbackPrepared();
txn.free();
```

`commitPrepared` or `rollbackPrepared` on a transaction that was not prepared throws `ErrInvalidArgs`. A transient I/O failure in `commitPrepared` leaves the transaction prepared so the call can be retried. The xid must be non-empty.

#### Recovering Prepared Transactions

Freeing a prepared transaction without resolving it leaves it in doubt on disk. After the next open, `recoverPrepared()` lists every such transaction as a `PreparedTransaction { xid: Buffer, txn: Transaction }`, with `txn` in the `Prepared` state:

```typescript
const db = TidesDB.open({ dbPath: './mydb' });

// shouldCommit stands for your coordinator's decision for this xid
for (const p of db.recoverPrepared()) {
  if (shouldCommit(p.xid)) {
    p.txn.commitPrepared();
  } else {
    p.txn.rollbackPrepared();
  }
  p.txn.free();
}
```

:::caution[Resolve each entry once]
The set is fixed when the database opens: calling `recoverPrepared` again before reopening lists the same transactions, including ones already resolved. Resolve each entry once; committing a stale entry applies its batch again, over any newer writes.
:::

### Iterating Over Data

Iterators are bidirectional cursors over a column family at the transaction's snapshot. Positioning calls (`seekToFirst`, `seekToLast`, `seek`, `seekForPrev`, `next`, `prev`) succeed when they run off either end; check `isValid()` to see whether the iterator is on an entry. Call `free()` on every iterator when done with it.

#### Forward Iteration

```typescript
const txn = db.beginTransaction();
const iter = txn.newIterator(cf);

iter.seekToFirst();
while (iter.isValid()) {
  const { key, value } = iter.keyValue();
  console.log(`${key} = ${value}`);
  iter.next();
}

iter.free();
txn.free();
```

#### Backward Iteration

```typescript
const iter = txn.newIterator(cf);
iter.seekToLast();
while (iter.isValid()) {
  console.log(iter.key().toString());
  iter.prev();
}
iter.free();
```

#### Seek Operations

```typescript
const iter = txn.newIterator(cf);

// first key >= user:
const prefix = Buffer.from('user:');
iter.seek(prefix);
while (iter.isValid()) {
  const key = iter.key();
  if (!key.subarray(0, prefix.length).equals(prefix)) break;
  console.log(key.toString());
  iter.next();
}

// last key <= m
iter.seekForPrev(Buffer.from('m'));
if (iter.isValid()) {
  console.log(iter.key().toString());
}

iter.free();
```

#### Iterator Methods

| Method | Description |
|--------|-------------|
| `seekToFirst()` | Position at the first key |
| `seekToLast()` | Position at the last key |
| `seek(key)` | Position at the first key >= `key` |
| `seekForPrev(key)` | Position at the last key <= `key` |
| `next()` / `prev()` | Move to the next / previous entry |
| `isValid()` | Whether the iterator is on an entry |
| `key()` | `Buffer`, the current key |
| `value()` | `Buffer`, the current value |
| `keyValue()` | `{ key: Buffer, value: Buffer }`, both in one call |
| `ttl()` | `number \| null`, the current entry's absolute expiry in Unix seconds, `null` if it never expires |
| `free()` | Release the iterator |

Calling `key()`, `value()`, `keyValue()` or `ttl()` when the iterator is not valid throws `ErrNotFound`. A positioning call may throw `ErrLocked` when file descriptor pressure kept a source from being read; retry the call.

#### Range Iterators

`newRangeIterator(cf, lower, upper)` only opens the sstables overlapping `[lower, upper]` (both bounds inclusive; the memtables are always included), which is much cheaper than `newIterator` for a narrow scan of a large family:

```typescript
const txn = db.beginTransaction();
const upper = Buffer.from('k019');
const iter = txn.newRangeIterator(cf, Buffer.from('k010'), upper);

iter.seek(Buffer.from('k010'));
while (iter.isValid()) {
  const key = iter.key();
  if (Buffer.compare(key, upper) > 0) break; // stop at the upper bound yourself
  console.log(key.toString());
  iter.next();
}

iter.free();
txn.free();
```

:::caution[A promise, not a fence]
The range is a promise, not a fence: results are only defined inside it, and seeking or stepping outside it may report a key that exists as absent. Seek inside the range and stop at the bound yourself.
:::

#### Iterators and Commit

Free an iterator before its transaction commits. At `RepeatableRead` and `Serializable`, a scan is what records the scanned range for conflict detection, and the range is recorded when the iterator is freed, so an iterator still open at commit has not added its range yet. The other levels record nothing.

An iterator may outlive its transaction. Freeing or resetting the transaction detaches every iterator still open under it: `isValid()` then reports `false`, every other call throws `ErrInvalidArgs`, and `free()` is all that is left to do with it.

### Commit Hooks (Change Data Capture)

A commit hook is a callback that receives every committed batch for a column family:

```typescript
import { CommitOp } from 'tidesdb';

const log: CommitOp[] = [];

cf.setCommitHook((ops, commitSeq) => {
  for (const op of ops) {
    if (op.isDelete) {
      console.log(`[${commitSeq}] delete ${op.key}${op.rangeEnd ? ` to ${op.rangeEnd}` : ''}`);
    } else {
      console.log(`[${commitSeq}] put ${op.key} = ${op.value} (expires ${op.ttl})`);
    }
  }
  log.push(...ops);
  return 0; // non-zero reports a failure
});

// ... commits ...

cf.clearCommitHook();
```

`CommitOp` fields:

| Field | Type | Description |
|-------|------|-------------|
| `key` | `Buffer` | The key, or the inclusive lower bound of a range delete |
| `value` | `Buffer \| null` | The value; `null` for every kind of delete |
| `rangeEnd` | `Buffer \| null` | The exclusive upper bound of a range or prefix delete (every key in `[key, rangeEnd)` was deleted); `null` otherwise |
| `ttl` | `number` | Absolute expiry in Unix seconds as the engine stored it (not the relative `ttl` passed to `put`); `-1` if it never expires |
| `isDelete` | `boolean` | Whether this is a delete (point, range or prefix) |

How each write arrives:

| Write | `key` | `value` | `rangeEnd` | `isDelete` |
|-------|-------|---------|------------|------------|
| `put` | the key | the value | `null` | `false` |
| `delete`, `singleDelete` | the key | `null` | `null` | `true` |
| `deleteRange(lo, hi)` | `lo` | `null` | `hi` | `true` |
| `deletePrefix(p)` | `p` | `null` | the first key past `p`, e.g. `user;` for `user:` | `true` |
| `deleteRange(lo, null)` | `lo` | `null` | `null` | `true` |

A consumer replicating the hook's ops applies a range delete as "delete every key in `[key, rangeEnd)`".

Behavior:

- The hook fires synchronously on the committing call, after every `commit` (and every `commitPrepared`) that touches the family, with the family's whole batch, once the commit is logged, applied and visible. It is not a durability signal: under `SyncMode.None` or `SyncMode.Interval` the write-ahead log may not be on disk yet.
- Each commit gets a larger `commitSeq` (a `bigint`) than the one before it.
- A range delete with no upper bound (and a prefix delete of a prefix made only of `0xFF` bytes, which has no key past it) arrives exactly like a point delete of its lower bound: the C library passes nothing that tells them apart. A `singleDelete` arrives like a `delete`.
- A non-zero return is logged by the engine but does not undo the commit. A thrown exception is caught and counts as a failure.
- The hook belongs to the column family, not the handle: a hook set through one handle is cleared through any other. It stays installed until it is replaced, cleared, the family is dropped, or the database closes. `setCommitHook` replaces any existing hook.
- `updateRuntimeConfig` leaves the hook in place.

## Maintenance

### Memtable Flush

The memtable is shared by every column family, so flushing is a database operation:

```typescript
db.flushMemtable(); // rotate and flush; waits for the queue to drain
if (db.isFlushing()) {
  console.log('a flush is in progress');
}
```

`flushMemtable` throws `ErrLocked` if the flush queue has not drained after its wait bound; the flush itself carries on. `isFlushing` is true while an immutable memtable is queued or being flushed.

### Compaction

```typescript
// one forced compaction pass, merging even when no trigger is due
try {
  cf.compact();
} catch (e) {
  if (e instanceof TidesDBError && e.isRetryable) {
    console.log('a compaction is already running');
  } else {
    throw e;
  }
}

// compact every sstable overlapping [a, n)
cf.compactRange(Buffer.from('a'), Buffer.from('n'));

// from m to the end
cf.compactRange(Buffer.from('m'), null);

if (cf.isCompacting()) {
  console.log('compaction in progress');
}
```

Both calls run synchronously, and both throw `ErrLocked` without waiting if the family is already compacting or being reconfigured or renamed; retry later. `compactRange` also throws `ErrLocked` if the sstable layout changes while it plans, and does nothing (successfully) when fewer than two sstables overlap the range. `compactRange(null, null)` is rejected with `ErrInvalidArgs`; use `compact()` instead. `isCompacting` reports the same claim, so it is also true during a runtime configuration update or a rename.

### WAL Sync

```typescript
db.syncWal();
```

Forces an fsync of the write-ahead log, for explicit durability control under `SyncMode.None` or `SyncMode.Interval`.

### Checkpoint

```typescript
db.checkpoint();
```

`checkpoint` is a durability barrier: it flushes the memtable to L1, then forces the value log, write-ahead log and manifest to disk regardless of the configured sync mode. It does not write a copy anywhere; use `backup` for that.

### Backup

```typescript
db.backup('./mydb-backup');

// the backup is a regular database directory
const restored = TidesDB.open({ dbPath: './mydb-backup' });
```

Writes a consistent, directly openable copy of the database into the directory, which must be absent or empty. A non-empty directory is refused with `ErrIO`; the parent directory must already exist.

The backup cuts between complete transactions, so it briefly holds commits. A commit or a prepare held past the wait bound throws `ErrLocked` and has aborted its transaction, as a conflict does, so the whole transaction is what is retried. A `commitPrepared` held the same way leaves the transaction prepared and can be called again.

### Runtime Configuration Updates

```typescript
cf.updateRuntimeConfig({ l1FileCountTrigger: 8, bloomFpr: 0.005 }, true); // true = persist to the manifest
```

Every `ColumnFamilyConfig` field can be changed at runtime, since keys are always ordered byte-wise and sstables stay mergeable. The fields you pass are merged over the family's current configuration (`cf.getStats().config`), so the rest are kept. With `persistToDisk = true` the configuration is written to the manifest; with `false` (the default) it lasts until the database is reopened, unless a later `renameColumnFamily` writes the family's manifest entry, which then saves the in-memory configuration too.

The update throws `ErrLocked` without waiting if the family is compacting or under another reconfiguration or rename. The new configuration is validated as on create; `ErrInvalidArgs` means one of: `levelSizeRatio` below 2, `minLevels` of 0 or less, `bloomFpr` outside `(0, 1)` with bloom filters enabled, `tombstoneDensityTrigger` outside `[0, 1]`, more than eight pipeline stages, or a codec this build does not support.

### Open File Limit

```typescript
const ceiling = TidesDB.raiseOpenFileLimit(8192);
console.log(`open-file ceiling is now ${ceiling}`);
const db = TidesDB.open({ dbPath: './mydb', maxOpenSSTables: 4096 });
```

TidesDB reads the process's open-file ceiling at open and lowers `maxOpenSSTables` to fit it. `raiseOpenFileLimit(desired)` raises the ceiling toward `desired` and returns the ceiling in effect afterwards; call it before `TidesDB.open`. Passing `0` or a negative value only reports the current ceiling. A failed or partial raise is not an error.

## Statistics

64-bit counters are returned as `number`. They are exact up to `Number.MAX_SAFE_INTEGER`; sequence numbers are `bigint`.

### Column Family Statistics

```typescript
const stats = cf.getStats();

console.log(`levels: ${stats.numLevels}`);
console.log(`keys: ${stats.totalKeys} (unflushed: ${stats.unflushedKeyCount})`);
console.log(`data size: ${stats.totalDataSize} bytes`);
console.log(`read amp: ${stats.readAmp.toFixed(2)}`);
console.log(`tombstone ratio: ${stats.tombstoneRatio.toFixed(2)}`);

stats.levelSizes.forEach((size, i) => {
  console.log(
    `L${i + 1}: ${size} bytes, ${stats.levelNumSSTables[i]} sstables, ${stats.levelKeyCounts[i]} keys`,
  );
});

console.log(stats.config);
```

`CfStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `name` | `string` | The family's current name (reflects renames, unlike `ColumnFamily.name`) |
| `numLevels` | `number` | Deepest level that currently holds an sstable (0 for a family with nothing flushed) |
| `config` | `ColumnFamilyConfig` | A copy of the column family configuration |
| `levelSizes` | `number[]` | On-disk size of each level; index 0 is L1 |
| `levelNumSSTables` | `number[]` | Sstable count of each level |
| `levelKeyCounts` | `number[]` | Key count of each level |
| `levelTombstoneCounts` | `number[]` | Tombstone count of each level |
| `totalKeys` | `number` | Sum of each sstable's distinct key count (a key present in several sstables counts once per sstable) |
| `totalDataSize` | `number` | The family's own on-disk size (sum of its key logs); separated values are counted in `DbStats.vlogFileSize` |
| `avgKeySize` | `number` | Average key length in bytes |
| `avgValueSize` | `number` | Average value length in bytes |
| `readAmp` | `number` | Point-lookup read amplification (sstables a worst-case get may probe) |
| `btreeTotalNodes` | `number` | Total btree nodes |
| `btreeMaxHeight` | `number` | Maximum btree height |
| `btreeAvgHeight` | `number` | Average btree height |
| `totalTombstones` | `number` | Total tombstones across every sstable |
| `tombstoneRatio` | `number` | `totalTombstones / totalKeys` |
| `maxSstDensity` | `number` | Worst per-sstable tombstone density observed |
| `maxSstDensityLevel` | `number` | 1-based level of `maxSstDensity`, 0 if none |
| `walBytesWritten` | `number` | This family's attributed share of write-ahead log bytes |
| `flushBytesWritten` | `number` | On-disk bytes this family's flushes wrote |
| `compactionBytesWritten` | `number` | On-disk bytes this family's compactions wrote |
| `compactionBytesRead` | `number` | On-disk bytes this family's compactions read |
| `userBytesWritten` | `number` | Logical key+value bytes committed to this family |
| `compactionCount` | `number` | Compactions this family has run |
| `unflushedKeyCount` | `number` | Distinct keys still only in the shared memtables |
| `filterResidentBytes` | `number` | Memory held by this family's bloom filter directories outside the block cache |

The `level*` arrays all have `numLevels` entries (empty when nothing is flushed); a level between L1 and the deepest one that holds nothing shows as zeros. Memtable figures are database-level and live in `DbStats`.

### Cardinality and Range Statistics

```typescript
const distinct = cf.estimateCardinality();
console.log(`about ${distinct} distinct keys`);

const rs = cf.rangeStats(Buffer.from('k000'), Buffer.from('k100')); // [keyA, keyB)
console.log(
  `${rs.sstablesOverlapping} sorted runs, ${rs.estimatedKeys} keys (${rs.keysExact ? 'exact' : 'estimated'})`,
);
```

`rangeStats` describes the key range `[keyA, keyB)` for a query planner. `RangeStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `sstablesOverlapping` | `number` | Sstables overlapping the range, counting each one even when several share a level |
| `estimatedKeys` | `number` | Live keys the range holds |
| `keysExact` | `boolean` | Whether `estimatedKeys` was counted exactly rather than estimated |

### Database Statistics

```typescript
const s = db.getDbStats();
console.log(`column families: ${s.numColumnFamilies}`);
console.log(`sequence: ${s.globalSeq}`);
console.log(`commits: ${s.txnCommits} conflicts: ${s.txnConflicts}`);
console.log(`memtable: ${s.memtableBytes} bytes, flushing: ${s.isFlushing}`);
console.log(`sstables: ${s.totalSstableCount}, open: ${s.numOpenSstables}`);
console.log(`vlog: ${s.vlogFileSize} bytes in ${s.vlogSegmentCount} segments`);
```

`DbStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `numColumnFamilies` | `number` | Number of column families |
| `immutableMemtableCount` | `number` | Immutable memtables awaiting flush (the L0 queue depth) |
| `compactionPendingCount` | `number` | Compaction jobs queued |
| `totalSstableCount` | `number` | Total sstables across every column family and level |
| `totalDataSizeBytes` | `number` | On-disk key-log bytes across every column family |
| `numOpenSstables` | `number` | Currently open sstable file handles |
| `globalSeq` | `bigint` | Current global sequence number (the MVCC clock) |
| `minSnapshotSeq` | `bigint` | Oldest frozen snapshot any live transaction holds |
| `activeTxnCount` | `number` | Live registered transactions (read committed and stronger) |
| `txnMemoryBytes` | `number` | Bytes held by in-flight transactions |
| `txnCommits` | `number` | Transactions committed since open |
| `txnConflicts` | `number` | Commits and prepares refused with a conflict since open |
| `memtableBytes` | `number` | Memory the active memtable occupies |
| `isFlushing` | `boolean` | Whether an immutable memtable is queued or flushing |
| `nextCfIndex` | `number` | Next column family id to be assigned |
| `walGeneration` | `number` | Generation of the active write-ahead log |
| `flushCount` | `number` | Sstables flushed across every column family |
| `compactionCount` | `number` | Compactions run across every column family |
| `flushBytesWritten` | `number` | Flush output bytes |
| `compactionBytesWritten` | `number` | Compaction output bytes |
| `compactionBytesRead` | `number` | Compaction input bytes |
| `walBytesWritten` | `number` | Framed write-ahead log bytes, measured at the append |
| `userBytesWritten` | `number` | Logical committed bytes |
| `vlogFileSize` | `number` | Total value-log file size |
| `vlogValueCount` | `number` | Values currently indexed in the value log |
| `vlogUsedBytes` | `number` | Uncompressed length the indexed values represent |
| `vlogStoredBytes` | `number` | On-disk length of the indexed values |
| `vlogLiveBytes` | `number` | Value-log bytes the live sstables still reference |
| `vlogSegmentCount` | `number` | Open value-log segment files |
| `vlogBytesWritten` | `number` | Value-log bytes ever appended, reclamation rewrites included |
| `vlogDeadBytes` | `number` | Value-log bytes beyond what live values account for |
| `vlogReclaimCalls` | `number` | Value-log reclaims attempted |
| `vlogReclaimPasses` | `number` | Value-log reclaim passes that drained a segment |
| `vlogSegmentsRetired` | `number` | Value-log segment files a reclaim has unlinked |
| `vlogSegmentsDrainable` | `number` | Sealed segments worth draining |
| `writesThrottled` | `number` | Commits the L0 admission policy made dwell |
| `writesBlocked` | `number` | Commits the L0 admission policy made wait for the flush queue |
| `writeStallUs` | `number` | Total microseconds commits were held in L0 admission |
| `writeStallCeilingHits` | `number` | Commits admitted only because the admission wait ceiling expired |

### Cache Statistics

```typescript
const c = db.getCacheStats();
if (c.enabled) {
  console.log(
    `${c.totalEntries} entries, ${c.totalBytes} bytes, hit rate ${(c.hitRate * 100).toFixed(1)}% ` +
      `(${c.hits} hits / ${c.misses} misses), ${c.numPartitions} partitions`,
  );
}
```

| Field | Type | Description |
|-------|------|-------------|
| `enabled` | `boolean` | Whether the cache is enabled |
| `totalEntries` | `number` | Number of cached entries |
| `totalBytes` | `number` | Bytes used by the cache |
| `hits` | `number` | Cache hits |
| `misses` | `number` | Cache misses |
| `hitRate` | `number` | `hits / (hits + misses)`, 0 before any lookup |
| `numPartitions` | `number` | Number of cache shards |

### Stall Statistics

`getStallStats` reports where writers have been made to wait since the database opened. Each reason is a `StallStat { count, totalUs, maxUs }` (number of waits, summed wait in microseconds, longest single wait in microseconds):

```typescript
import { StallReason } from 'tidesdb';

const stalls = db.getStallStats();
stalls.reasons.forEach((stat, reason) => {
  console.log(
    `${TidesDB.stallReasonName(reason as StallReason)}: ${stat.count} waits, ${stat.totalUs} us total, ${stat.maxUs} us max`,
  );
});
console.log(`admission waits: ${stalls.admission.count}`);
```

| `StallStats` field | `StallReason` | Description |
|--------------------|---------------|-------------|
| `walAppend` | `WalAppend` | Waiting on the write-ahead log (staging space or, under a syncing mode, the write) |
| `rotateLock` | `RotateLock` | Waiting to take the rotation lock while another committer rotated |
| `rotateWork` | `RotateWork` | Performing a memtable rotation on everyone's behalf |
| `admission` | `Admission` | Held by write admission because the unflushed backlog was too deep |
| `manifestCommit` | `ManifestCommit` | Inside a manifest commit |

`reasons` holds the same entries indexed by `StallReason`. `TidesDB.stallReasonName(reason)` returns the library's stable short name, or `unknown` for a value outside the enum.

### I/O Statistics

`getIoStats` reports what each class of file asked of the device since the database opened. Each class is an `IoStat { ops, bytes, totalUs, maxUs }` (writes issued, bytes written, summed time inside those writes, slowest single write; times in microseconds):

```typescript
import { IoClass } from 'tidesdb';

const io = db.getIoStats();
io.classes.forEach((stat, cls) => {
  console.log(`${TidesDB.ioClassName(cls as IoClass)}: ${stat.ops} writes, ${stat.bytes} bytes, ${stat.maxUs} us max`);
});
```

| `IoStats` field | `IoClass` | Description |
|-----------------|-----------|-------------|
| `sstable` | `Sstable` | Key logs, written by flush and compaction |
| `wal` | `Wal` | The write-ahead log |
| `vlog` | `Vlog` | Value log segments |

`classes` holds the same entries indexed by `IoClass`. `TidesDB.ioClassName(cls)` returns the library's stable short name, or `unknown`.

### Encoding Statistics

`getKlogEncodingStats` reports what each encoding chain achieved on the key logs, one entry per chain the live sstables were written with. `getVlogEncodingStats` does the same for the separated values in the value log.

```typescript
import { CompressionAlgorithm } from 'tidesdb';

for (const e of db.getKlogEncodingStats()) {
  const chain = e.ids.map((id) => CompressionAlgorithm[id]);
  const ratio = e.storedBytes > 0 ? e.logicalBytes / e.storedBytes : 0;
  console.log(`${chain}: ${e.logicalBytes} -> ${e.storedBytes} bytes over ${e.itemCount} items, ratio ${ratio.toFixed(2)}`);
}
```

| `EncodingStats` field | Type | Description |
|-----------------------|------|-------------|
| `ids` | `number[]` | Encoding ids in the order applied; empty when stored verbatim. Ids 1 to 4 are `CompressionAlgorithm` values |
| `logicalBytes` | `number` | Size of the data before encoding |
| `storedBytes` | `number` | Size of the data on disk |
| `itemCount` | `number` | Values for the value log, sstables for the key logs |

## Configuration

### Sync Modes

The write-ahead log is shared, so durability is set once per database with `Config.memtableSyncMode`:

```typescript
const db = TidesDB.open({
  dbPath: './mydb',
  memtableSyncMode: SyncMode.Interval,
  memtableSyncIntervalUs: 100_000, // 100 ms
});
```

| `SyncMode` | Behavior |
|------------|----------|
| `SyncMode.None` | Nothing at commit; fastest, a crash of the process or the machine may lose commits (default) |
| `SyncMode.Full` | fsync every commit; slowest, no commit loss on crash |
| `SyncMode.Interval` | fsync on a background interval (`memtableSyncIntervalUs`); only a machine crash can lose the last interval |

Under `None` or `Interval`, call `db.syncWal()` or `db.checkpoint()` to force durability at a point of your choosing.

### Compression

Compression is configured per column family as an **encoding pipeline**: up to eight stages applied in order to key-log nodes and separated values. The default pipeline is empty, which stores data verbatim (no compression).

```typescript
import { CompressionAlgorithm } from 'tidesdb';

// one stage
db.createColumnFamily('a', { compressionAlgorithm: CompressionAlgorithm.Lz4Compression });

// explicit pipeline
db.createColumnFamily('b', { encodingPipeline: [CompressionAlgorithm.ZstdCompression] });

// no compression (clears the pipeline)
db.createColumnFamily('c', { compressionAlgorithm: CompressionAlgorithm.NoCompression });
```

| `CompressionAlgorithm` | Id |
|------------------------|----|
| `NoCompression` | 0 |
| `SnappyCompression` | 1 |
| `Lz4Compression` | 2 |
| `ZstdCompression` | 3 |
| `Lz4FastCompression` | 4 |

When both are given, `compressionAlgorithm` wins over `encodingPipeline`. `NoCompression` entries in a pipeline are skipped, and a pipeline of more than eight stages is rejected with `ErrInvalidArgs`. Configurations read back (`cf.getStats().config`) report the pipeline in `encodingPipeline`.

Every algorithm is always defined, but a codec is only usable when the C library was built with it. Check before choosing one:

```typescript
const algo = TidesDB.isCompressionAvailable(CompressionAlgorithm.ZstdCompression)
  ? CompressionAlgorithm.ZstdCompression
  : CompressionAlgorithm.NoCompression;
db.createColumnFamily('logs', { compressionAlgorithm: algo });
```

### Log Levels

| `LogLevel` | Emits |
|------------|-------|
| `LogLevel.None` | Nothing |
| `LogLevel.Trace` | Highly detailed messages for technical debugging, and everything below |
| `LogLevel.Info` | Engine status and operations, and everything below (default) |
| `LogLevel.Warn` | Non-imminent errors that require awareness, and errors |
| `LogLevel.Error` | Failed operations only |

Logs go to stderr unless `logToFile: true` is set, in which case they go to `<dbPath>/LOG`. Logging is process-wide: the level is set by the most recently opened database, and the last database opened with `logToFile` owns the log file until it closes. `logTruncationAt` only applies with `logToFile`.

## Database Configuration Reference

`Config` holds the settings shared by every column family: the memtable, write-ahead log, value log, block cache and worker pool. `defaultConfig()` returns every field except `dbPath` as the C library sets it.

A numeric field set to `0` is resolved to the library default at open for the thread counts, `blockCacheSize`, `maxOpenSSTables`, `valueSeparationThreshold`, `vlogSegmentSize`, `memtableWriteBufferSize` and the memtable skip-list settings.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `dbPath` | `string` | required | Path to the database directory |
| `numFlushThreads` | `number` | 2 | Number of flush worker threads |
| `numCompactionThreads` | `number` | 2 | Number of compaction worker threads |
| `logLevel` | `LogLevel` | `Info` | Minimum severity to log (process-wide; the last database opened sets it) |
| `blockCacheSize` | `number` | 64 MiB | Size in bytes of the block cache for hot sstable blocks |
| `maxOpenSSTables` | `number` | 1024 | Maximum concurrently open sstable file handles; lowered at open to fit the process's open-file ceiling (see `raiseOpenFileLimit`) |
| `logToFile` | `boolean` | `false` | Write the log to `<dbPath>/LOG` instead of stderr (process-wide sink) |
| `logTruncationAt` | `number` | 0 | Size in bytes past which the log file is truncated (0 = never; only with `logToFile`) |
| `memtableWriteBufferSize` | `number` | 64 MiB | Memory the active memtable may occupy before it is rotated (0 = auto) |
| `memtableSkipListMaxLevel` | `number` | 12 | Memtable skip list max level (0 = default) |
| `memtableSkipListProbability` | `number` | 0.25 | Memtable skip list level probability (0 = default) |
| `memtableSyncMode` | `SyncMode` | `None` | Durability mode for the write-ahead log |
| `memtableSyncIntervalUs` | `number` | 1,000,000 (1 s) | fsync interval in microseconds for `SyncMode.Interval` |
| `valueSeparationThreshold` | `number` | 1024 | Values at or above this size go to the shared value log (0 = default). Keep it at or under a quarter of a column family's `btreeKlogBlockSize` |
| `vlogSegmentSize` | `number` | 256 MiB | Size at which the value log seals a segment and opens a new one (0 = default) |
| `memtableL0QueueStallThreshold` | `number` | 16 | Immutable-memtable queue depth at which writes stall for backpressure (0 = never) |
| `memtableIdleFlushSeconds` | `number` | 30 | Seconds the active memtable may sit unwritten before it is rotated (0 = never) |
| `txnTimeoutSeconds` | `number` | 0 | Seconds a transaction may stay active before its next operation expires it (0 = no timeout); override per transaction with `setTimeout` |

The defaults listed are those of TidesDB 10.3.0 and are read from the library at runtime.

## Column Family Configuration Reference

Every field is optional. `defaultColumnFamilyConfig()` returns the C library's defaults, and every field can be changed at runtime with `ColumnFamily.updateRuntimeConfig`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `levelSizeRatio` | `number` | 10 | Target size ratio between successive levels |
| `minLevels` | `number` | 1 | Floor on the level count |
| `dividingLevelOffset` | `number` | 1 | How far above the largest level the dividing level sits |
| `keepValuesInline` | `boolean` | `false` | Keep every value in the key log regardless of the database's `valueSeparationThreshold` |
| `btreeKlogBlockSize` | `number` | 4096 | Target btree key-log node size in bytes (0 = let the btree choose its own, larger, default) |
| `encodingPipeline` | `CompressionAlgorithm[]` | `[]` | Encodings applied in order to key-log nodes and separated values, at most 8 stages; empty stores data verbatim |
| `compressionAlgorithm` | `CompressionAlgorithm` | | One-stage pipeline shorthand; `NoCompression` clears it. Not reported back |
| `enableBloomFilter` | `boolean` | `true` | Build bloom filters for point-get pruning |
| `bloomFpr` | `number` | 0.01 | Target bloom filter false-positive rate |
| `defaultIsolationLevel` | `IsolationLevel` | `ReadCommitted` | Isolation level for transactions begun with `beginTransactionCf` |
| `l1FileCountTrigger` | `number` | 4 | L1 sstable count that triggers compaction (0 = this trigger is off) |
| `tombstoneDensityTrigger` | `number` | 0.5 | Tombstone density in `[0, 1]` at or above which an sstable escalates compaction (0 = disabled) |
| `tombstoneDensityMinEntries` | `number` | 4096 | Minimum entries for an sstable to be judged by the density trigger (0 = no minimum) |

## Error Handling

Every failing call throws a `TidesDBError`.

```typescript
import { TidesDBError, ErrorCode } from 'tidesdb';

try {
  txn.get(cf, Buffer.from('key'));
} catch (e) {
  if (!(e instanceof TidesDBError)) throw e;
  switch (e.code) {
    case ErrorCode.ErrNotFound:
      console.log('not found');
      break;
    case ErrorCode.ErrNoSpace:
      console.error('disk full; retry once space is freed');
      break;
    default:
      if (e.isRetryable) {
        // ErrLocked, retry
      } else {
        console.error(e.message);
      }
  }
}
```

### `TidesDBError`

| Member | Description |
|--------|-------------|
| `code` | The `ErrorCode` |
| `context` | What the binding was doing, such as `failed to commit transaction` |
| `message` | `"<context>: <library message>"`, the message coming from `tidesdb_strerror` |
| `isRetryable` | `true` for `ErrLocked`; transient contention that should be retried |

`TidesDB.strerror(code)` returns the library's message for any code, including codes this binding does not know.

### `ErrorCode`

| Member | C code | Meaning |
|--------|--------|---------|
| `Success` | 0 | Success |
| `ErrMemory` | -1 | Memory allocation failed |
| `ErrInvalidArgs` | -2 | Invalid arguments provided |
| `ErrNotFound` | -3 | Key or resource not found |
| `ErrIO` | -4 | I/O error occurred |
| `ErrCorruption` | -5 | Data corruption detected |
| `ErrExists` | -6 | Resource already exists |
| `ErrConflict` | -7 | Another transaction committed a conflicting write first; retry the transaction |
| `ErrTooLarge` | -8 | A value does not fit the space that has to hold it |
| `ErrMemoryLimit` | -9 | Memory limit exceeded |
| `ErrInvalidDB` | -10 | Invalid database handle, or the database is closing |
| `ErrUnknown` | -11 | Unknown error |
| `ErrLocked` | -12 | Transient contention: nothing was written, retry. Never means absence or data loss. Also returned when opening a directory another handle has open. A commit or a prepare that returns it behind a backup has ended its transaction, so the whole transaction is retried; a `commitPrepared` stays prepared |
| `ErrReadonly` | -13 | Read-only database; defined by TidesDB 10 but not returned by any operation |
| `ErrTxnExpired` | -14 | The transaction outlived its timeout and was aborted |
| `ErrNoSpace` | -15 | The device or filesystem is out of space; retrying succeeds once space is freed |
| `ErrTxnAborted` | -16 | The transaction was aborted with `requestAbort` |
| `ErrTooOld` | -17 | The requested point in time is no longer reconstructable |
| `ErrRootExecution` | -18 | The database was opened by a process running as root, refused on POSIX systems |

## Complete Example

```typescript
import {
  TidesDB,
  CompressionAlgorithm,
  IsolationLevel,
  LogLevel,
  SyncMode,
} from 'tidesdb';

const db = TidesDB.open({
  dbPath: './example_db',
  logLevel: LogLevel.Warn,
  memtableSyncMode: SyncMode.Interval,
  memtableSyncIntervalUs: 100_000,
});

try {
  const algo = TidesDB.isCompressionAvailable(CompressionAlgorithm.Lz4Compression)
    ? CompressionAlgorithm.Lz4Compression
    : CompressionAlgorithm.NoCompression;
  db.createColumnFamily('users', { compressionAlgorithm: algo, bloomFpr: 0.01 });
  const cf = db.getColumnFamily('users');

  // write
  const w = db.beginTransaction();
  w.put(cf, Buffer.from('user:1'), Buffer.from('Alice'));
  w.put(cf, Buffer.from('user:2'), Buffer.from('Bob'));
  w.put(cf, Buffer.from('session:abc'), Buffer.from('temp'), 30);
  w.commit();
  w.free();

  // read
  const r = db.beginTransactionWithIsolation(IsolationLevel.RepeatableRead);
  console.log(`user:1 = ${r.get(cf, Buffer.from('user:1'))}`);

  // scan
  const prefix = Buffer.from('user:');
  const iter = r.newIterator(cf);
  iter.seek(prefix);
  while (iter.isValid()) {
    const { key, value } = iter.keyValue();
    if (!key.subarray(0, prefix.length).equals(prefix)) break;
    console.log(`  ${key} = ${value}`);
    iter.next();
  }
  iter.free();
  r.free();

  // maintenance and stats
  db.flushMemtable();
  const stats = cf.getStats();
  console.log(`levels: ${stats.numLevels}, keys: ${stats.totalKeys}`);
  console.log(`commits: ${db.getDbStats().txnCommits}`);
} finally {
  db.close();
}
```

## Threads and the Event Loop

Every call is synchronous: it runs on the calling thread and blocks the event loop until the C library returns. Flushes and compactions triggered by writes run on the library's own background threads and do not block, but `flushMemtable`, `compact`, `compactRange`, `checkpoint` and `backup` wait for their work to finish, and under `SyncMode.Full` every commit waits for the fsync. Keep long maintenance calls out of latency-sensitive request paths, or run the database in a worker thread.

A database directory can be open in only one handle at a time, so open the database in one thread (the main thread or a single worker) and route work to it. `TidesDB`, `ColumnFamily`, `Transaction`, `Snapshot` and `Iterator` objects wrap native pointers and cannot be passed between worker threads. Use each transaction and its iterators from one thread at a time.

## Utility Functions

### `TidesDB.raiseOpenFileLimit(desired)`

`(desired: number) => number`. See [Open File Limit](#open-file-limit).

### `TidesDB.isCompressionAvailable(algorithm)`

`(algorithm: CompressionAlgorithm) => boolean`. Whether the loaded library was built with the codec. `NoCompression` is always available.

### `TidesDB.strerror(code)`

`(code: number) => string`. The library's message for an error code.

### `TidesDB.stallReasonName(reason)` and `TidesDB.ioClassName(cls)`

Stable short names for a `StallReason` or an `IoClass`, for logging and stats tables; `unknown` for a value outside the enum.

### Constants

| Constant | Value | Meaning |
|----------|-------|---------|
| `TDB_MAX_CF_NAME_LEN` | 128 | Maximum column family name length in bytes, including the terminator |
| `TDB_ENCODING_PIPELINE_MAX` | 8 | Maximum stages in an encoding pipeline |
| `TDB_MAX_RANGE_BOUND_SIZE` | 256 | Maximum size of a range or prefix delete bound |
| `TDB_MAX_LEVELS` | 8 | Width of the per-level arrays in the C stats struct |
| `TDB_MAX_ENCODING_CHAINS` | 16 | Most encoding chains an encoding stats call reports |
| `TDB_STALL_COUNT` | 5 | Number of `StallReason` values |
| `TDB_IO_COUNT` | 3 | Number of `IoClass` values |

## Testing

```bash
npm install
# point the loader at TidesDB 10.3.0 if it is not installed system-wide
export LD_LIBRARY_PATH=/path/to/tidesdb/lib
npm test

# a single test
npx jest -t "Write Base"

# type check
npx tsc --noEmit
```

The tests create their databases under the system temporary directory; set `TMPDIR` to put them elsewhere. `src/layout.test.ts` checks every koffi struct against `tools/struct-layout.json`, the sizes and offsets `tools/struct-layout.c` prints for the C header. Regenerate the file when the header changes:

```bash
cc -I/path/to/tidesdb/include tools/struct-layout.c -o struct-layout
./struct-layout > tools/struct-layout.json
```
