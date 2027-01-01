# SQLite performance

This page records which SQLite settings help Synapse, how that was measured, and what was
not measured. It is about small servers which run as a single process. SQLite is still
[not recommended for production](../setup/installation.md#using-postgresql).

## Conclusion

* **`synchronous: NORMAL` is the only setting with a large effect.** It cut the time spent
  committing by two thirds, and reads during a burst of new events were about a quarter
  faster. The price is durability: after a power failure or operating system crash, the
  most recent transactions can be lost even though Synapse had acknowledged them. The
  default is still `FULL`; choosing `NORMAL` is up to the operator.
* **A page cache of 8 MB to 32 MB removes 69% to 77% of SQLite's read calls**, for about
  10 MB of memory. This did not measurably reduce CPU time, as the operating system
  already had the file in memory. Expect more from it when that is not the case.
* **Reads do queue behind writes, but it only dominates during bursts.** Waiting for writes
  was 17% of the time of a read at 3 to 4 new events per second, and 63% when 8 senders
  sent as fast as they could.
* The other settings either made no measurable difference or have a cost which outweighs
  it.

These settings are PRAGMAs that apply to a single connection. SQLite does not store them in
the database file and Python's `sqlite3.connect()` cannot set them, so they needed a code
change: the
[`sqlite_options`](../usage/configuration/config_documentation.md#database) section of the
database config.

## Recommended configuration

For a small server with its database on a local NVMe disk:

```yaml
database:
  name: sqlite3
  args:
    database: /data/homeserver.db
  sqlite_options:
    cache_size: 32M
    journal_size_limit: 64M
    # Faster, but a power failure can undo the most recent transactions.
    #synchronous: NORMAL
```

## Query planner statistics

SQLite chooses an index from statistics about the data, which it only collects when told
to. Synapse does this by itself, with
[`PRAGMA optimize`](https://www.sqlite.org/pragma.html#pragma_optimize): for all tables
when it starts, and once a day for the tables it has used since. Nothing has to be
configured.

* This only updates tables without statistics, or which have grown or shrunk a lot.
* The first time, it took 1.0 to 1.4 seconds for a 1.2 GB database in memory, and about 6
  seconds for one on a laptop's SSD. Other queries have to wait while it runs. Later starts
  took a few milliseconds. It reads a limited number of rows per index, so this should not
  become much longer for larger databases, but that was not measured.
* With SQLite before 3.46, `PRAGMA optimize` cannot check all tables at the start. The
  first statistics are then collected after a day.

## Settings

The changes below are relative to the default settings, as the median of the rounds with
the lowest and highest round in brackets. "No difference" means that the rounds disagreed
about whether it was better or worse.

| Setting | How to change it | Measured effect | Risk |
|---|---|---|---|
| `synchronous: NORMAL` | `sqlite_options` | Commit time per event -67% [-80, -45]; reads in a burst -27% [-37, -17] | Loses recent transactions on power failure, see [below](#what-synchronous-normal-can-lose) |
| `cache_size` | `sqlite_options` | Read calls -69% [-78, -64] with 8 MB, -77% [-81, -69] with 32 MB, -80% [-84, -60] with 64 MB. CPU time: no difference | Memory: +6% with 32 MB when reading, +31% with 64 MB in the mixed workload |
| `wal_autocheckpoint: 4000` | `sqlite_options` | Bytes written -21% [-50, -17]. Time: no difference | Larger write-ahead log, longer recovery, and more to lose with `NORMAL` |
| `journal_size_limit` | `sqlite_options` | Not about speed. After a 20 MB transaction the log file stayed at 20 MB; with a limit of 4 MB it shrank to that | None known |
| `mmap_size` (256 MB) | Not available | Read calls -83% [-90, -74]. CPU time: no difference | Memory +42%. A disk read error [crashes the process](https://www.sqlite.org/mmap.html) |
| `temp_store: MEMORY` | Not available | No difference | Unbounded memory use by large sorts |
| `cached_statements: 512` | `args`, already possible | No difference | |
| `timeout` (`busy_timeout`) | `args`, already possible | Not measured. It has no effect unless another process uses the database, and defaults to 5 seconds | |
| `isolation_level: IMMEDIATE` | `args`, already possible | Not measured. There is nobody to compete with for the write lock on a single connection | |
| `caches.global_factor` x4 | [`caches`](../usage/configuration/config_documentation.md#caches), already possible | No difference: this workload mostly reads things for the first time | Memory |
| `ANALYZE` | Not needed, see [above](#query-planner-statistics) | Read calls -33% [-35, -18]; CPU time -9% [-27, -1] | The statistics become outdated as the database grows |
| `page_size` (16 KB) | Stored in the file; needs `VACUUM` outside of WAL mode | Read calls -27% [-29, -17], but bytes written +30% [+28, +56] | `VACUUM` rewrites the whole file |
| `auto_vacuum` | Stored in the file; needs `VACUUM` | Not measured | `synapse_port_db` refuses to run, as this changes rowids |
| `state` store in a second file | `databases`, but only supported for PostgreSQL | Time of SQL when reading +66% [+25, +139], as two threads compete. Writes: no difference | Must not be combined with `NORMAL`, see below |
| `cp_max` above 1 | Overridden by Synapse | Not measured, as it is [not safe](#why-there-is-only-one-connection) | Silent data loss |

### Where the time goes

Per event sent by a local user, with the default settings (5 rounds of 50 events):

| | `FULL` | `NORMAL` |
|---|---|---|
| Total | 34.1 ms [28.3 - 44.5] | 30.8 ms [22.3 - 33.0] |
| In transactions, including the next two rows | 21.2 ms [15.4 - 22.1] | 12.2 ms [9.8 - 14.5] |
| Executing SQL | 4.6 ms [3.7 - 5.1] | 4.0 ms [3.8 - 5.8] |
| Committing | 11.8 ms [8.6 - 15.4] | 3.9 ms [3.1 - 4.8] |
| Median commit | 0.48 ms [0.46 - 0.65] | 0.05 ms [0.04 - 0.05] |

Sending an event takes 10 commits, only one of which persists the event. The others are for
cross-process locks (4), the stream position, staging push actions, marking state groups as
in use (2) and room participation. This process caused 4.7 MB [3.0 - 6.4] of disk writes
per event.

The cost of a commit on its own, without Synapse, was 0.80 ms [0.75 - 0.84] with `FULL` and
0.030 ms [0.028 - 0.031] with `NORMAL` (7 rounds of 500 commits).

### Do reads queue behind writes?

One client reads (a mix of sync, `/messages` and room state) while others send events.
Times are the mean per read, over 4 rounds of 36 reads:

| Load | Setting | Total | Waiting for writes | Events sent |
|---|---|---|---|---|
| No writes | `FULL` | 123 ms [116 - 138] | 3 ms | |
| Steady | `FULL` | 125 ms [107 - 138] | 21 ms (17% [16 - 19]) | 3.4 /s |
| Steady | `NORMAL` | 107 ms [69 - 121] | 12 ms (11% [9 - 16]) | 4.0 /s |
| Burst | `FULL` | 512 ms [408 - 521] | 319 ms (63% [62 - 63]) | 8.9 /s |
| Burst | `NORMAL` | 355 ms [326 - 384] | 164 ms (48% [44 - 50]) | 13.1 /s |

The waiting time is the most that a pool of read-only connections could save. It would save
less in practice, as Python threads also compete with each other: see the effect of a second
connection in the `state` row above. Such a pool is therefore not worth its complexity for
a server which receives a few events per second, and `NORMAL` already removes about half of
the wait. It could be worth a prototype for servers which regularly have bursts, such as
when joining large rooms.

The first read to move to it would be
`get_last_event_pos_in_room_before_stream_ordering`. It used the most database time of any
transaction in the read workload, at 12 of about 46 ms per read, over 29 calls. It is a
single statement which does not write, and is bounded by a stream token that was handed out
after the events up to it were committed. An audit still has to check how it behaves while
history is purged. Combining those calls into one query would help without a pool, and
should be tried first.

## What `synchronous: NORMAL` can lose

In WAL mode, SQLite with `synchronous=FULL` flushes the write-ahead log on each commit. With
`NORMAL` it only does so
[before a checkpoint](https://www.sqlite.org/wal.html#performance_considerations), which by
default is once the log has grown to 1000 pages.

* **Lost**: after a power failure or operating system crash, any number of the most recent
  transactions since the log was last flushed. SQLite sets no time limit on this. Earlier
  transactions are never lost without the later ones, so the database goes back to an
  earlier, valid state.
* **Not lost**: anything, if only Synapse crashes, or its container is killed.
* **Not corrupted**: SQLite documents that
  [WAL mode is safe from corruption with `NORMAL`](https://www.sqlite.org/pragma.html#pragma_synchronous).

For Synapse, this means that clients may have been told that a message was sent when it is
gone, and that other servers will not send events or encryption keys again which they
believe were delivered. Encrypted messages can become undecryptable as a result. Clients can
also hold sync tokens from the future, which Synapse detects and limits to the current
position.

Do not use `NORMAL` when the `state` store is in its own SQLite file. Each file can go back
to a different point. Events could then refer to state groups which no longer exist, and
whose IDs Synapse will use again for other state: on SQLite, the next ID is the highest one
in the table plus one. This was concluded from the source code and not reproduced.

## Why there is only one connection

Synapse overrides `cp_min` and `cp_max` with 1 for SQLite. Raising it is not safe:

* Python's `sqlite3` module only begins a transaction before a statement that writes. The
  `SELECT`s before it each see the latest data, even with `isolation_level: IMMEDIATE`. With
  two connections, a transaction that reads a value and then updates it can overwrite a
  change made in between. This was reproduced: of two increments, one was lost without an
  error.
* `Sqlite3Engine.lock_table` does nothing, and the engine reports itself as
  `single_threaded`. Both rely on there being one connection.
* Each connection to `:memory:` gets a database of its own.
* It requires a version of SQLite without the WAL-reset bug.

### The WAL-reset bug

SQLite before 3.51.3 has [a bug](https://www.sqlite.org/wal.html#walresetbug) which can
corrupt a database in WAL mode. The fix was also made in 3.50.7 and 3.44.6. It needs two
connections to the same file which write or checkpoint at the same moment.

| Setup | Affected? |
|---|---|
| Synapse | No, it only has one connection once it has started |
| `databases` with two SQLite files | No, there is one connection to each file |
| `sqlite3 homeserver.db .backup` | No, as long as it only reads |
| Litestream | Possibly: it makes [checkpoints of its own](https://litestream.io/tips/) while Synapse writes |

The Docker image is based on `python:3.13-slim-trixie`, which uses Debian's SQLite. In
December 2026 that is 3.46.1-7+deb13u2, and its changelog does not mention a fix. Ubuntu's
package has had the fix since 3.46.1-9ubuntu0.4, so the version number alone is not enough
to tell.

## How this was measured

`scripts-dev/sqlite_benchmark.py` uses Synapse's own handlers, schema and connection pool on
a database file:

```sh
scripts-dev/sqlite_benchmark.py prepare fixture.db
scripts-dev/sqlite_benchmark.py run fixture.db --workloads read --reads 90 --output read.json
scripts-dev/sqlite_benchmark.py run fixture.db --workloads write --writes 50
scripts-dev/sqlite_benchmark.py run fixture.db --workloads mixed --reads 36 --rounds 4 \
    --variants default,cache-64M,normal
scripts-dev/sqlite_benchmark.py commit some-directory
```

Be careful with the write and mixed workloads on a disk that you care about. These runs wrote
7.7 GB and 17.6 GB.

* **Database**: 159 MB, with 30 rooms, one of which has 500 members, and 9000 messages. The
  seed was 1.
* **Machine**: Linux 7.0 on a 32-thread server with ext4 on an NVMe SSD, Python 3.14.4,
  SQLite 3.46.1 (source ID `2024-08-13 09:16:08 c9c2ab54...alt1`, from Ubuntu).
  Synapse was at commit `e0e45bdcd` plus the change which adds `sqlite_options`.
* **PRAGMAs in effect by default**: `journal_mode=wal`, `synchronous=2` (`FULL`),
  `foreign_keys=1`, `page_size=4096`, `auto_vacuum=0`, `cache_size=-2000`, `mmap_size=0`,
  `temp_store=0`, `wal_autocheckpoint=1000`, `journal_size_limit=-1`, `busy_timeout=5000`.
* **Protocol**: each round ran all of the variants once in random order. Changes were
  calculated within a round.

### Limits

* The machine was shared and busy, with a load average between 17 and 57. Absolute times are
  pessimistic. Changes in the wall-clock time of the read workload varied by 20% to 50% or
  more between rounds, so they are **unusable** and not reported. That workload was
  repeated, in memory, to compare CPU time and read calls.
* The runs were short: seconds rather than minutes, with 4 to 7 rounds.
* The database fitted in the operating system's cache. Behaviour with a cold cache, or with a
  tight memory limit on the container, was not measured.
* Only local users sent events. Federation, joining large remote rooms, media and
  encryption were not covered, nor were databases of several gigabytes.
* No power failure was tested. The statements about what is lost come from SQLite's
  documentation.
* There was no comparison with PostgreSQL, no soak test, and no full run of the unit tests or
  Complement.

## Other proposals

These ideas for improving SQLite support were checked against the source code, SQLite's
documentation and the measurements above.

| Proposal | Verdict |
|---|---|
| Synapse limits SQLite to one connection, and `cp_max` in the config cannot change that | Confirmed |
| Enable WAL mode | Already done, on every new connection |
| Reads wait for writes | Confirmed, see [above](#do-reads-queue-behind-writes) |
| Add a pool of two readers | Tested with a prototype, in 5 paired rounds. With 80 active users the median time to send fell from 1.0 to 0.6 seconds. With 40 users it rose from 65 to 158 ms, and was worse in all 5 rounds. It used more CPU time, as Python threads compete for one core. Not worth it |
| Require the fix for the WAL-reset bug before using several connections | Confirmed |
| Readers need an explicit transaction for a consistent view | Confirmed: without one, two `SELECT`s can see different data |
| Page cache of 8 MB or 32 MB | Confirmed for read calls, not for CPU time |
| Memory mapping of 256 MB | Not worth it: no faster, and it uses more memory |
| Temporary data in memory | No difference found |
| Longer busy timeout | Not useful with one connection |
| Scheduled checkpoints instead of automatic ones | Not tested. The slowest commit in each round took 18 to 73 ms, but it was not established that checkpoints caused this |
| A journal size limit does not cap a log which is still in use | Confirmed by the documentation |
| Keep `synchronous=NORMAL` out of the primary results | Followed: it is not the default, and its results are listed separately |
| Batch more events in each transaction | Unlikely to help much when sending. Synapse already merges the events waiting for the same room, up to 100 per transaction, and 9 of the 10 commits are for something else |
| Add or remove indexes | Two changes to `event_push_actions`. The index for counting highlights covered all push actions. Two overlapping indexes were replaced by one that can count unread messages by itself: in 5 paired rounds, the median time to send fell from 289 to 65 ms with 40 active users, and from 3.6 to 1.0 seconds with 80 |
| Look up users in the user directory's search table by index | Not proposed, but found when joining large rooms: each update looked at every user in the table. With 55,000 users, finding one took 7.8 ms, and takes 0.07 ms with the full-text index |
| Change how often full state is stored | Not tested. Chains of state groups are normally kept below 100 deltas |
| Keep events and state in one database | Confirmed: SQLite [does not commit atomically](https://www.sqlite.org/lang_attach.html) across files in WAL mode |
| Long paired runs, a 24-hour soak, fault injection, and tests of upgrading and porting | Not done |
