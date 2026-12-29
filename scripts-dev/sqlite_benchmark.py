#!/usr/bin/env python
#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""Measures how SQLite settings affect Synapse's storage layer.

Run from the root of the repository, in an environment which can run the unit tests:

    scripts-dev/sqlite_benchmark.py prepare fixture.db
    scripts-dev/sqlite_benchmark.py run fixture.db --output results.json
    scripts-dev/sqlite_benchmark.py commit some-directory

`prepare` fills a database through Synapse's own handlers. `run` makes a copy of it, and
uses a homeserver with the real (threaded) connection pool to read, to write, and to do
both at once. Each round runs every variant once, in random order. To avoid wearing out
disks, the copy is used again by the next run: it only grows by a few hundred events.

`commit` compares the cost of a commit with `synchronous` set to `FULL` and `NORMAL`. It
only needs the Python standard library.
"""

import argparse
import json
import os
import platform
import random
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
from collections import defaultdict
from functools import partial
from pathlib import Path
from time import perf_counter, thread_time
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Coroutine, NamedTuple

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

if TYPE_CHECKING:
    from synapse.server import HomeServer
    from synapse.storage.database import DatabasePool
    from synapse.types import Requester

SERVER_NAME = "bench"

WORKLOADS = ("read", "write", "mixed")

# The settings to compare. The keys of each variant are:
#   options: `sqlite_options` for the database config
#   pragmas: PRAGMAs to run on each connection, for those which Synapse has no option for
#   args: extra `args` for the database config
#   caches: the `caches` section of the homeserver config
#   prepare_sql: SQL to run against the copy of the database before Synapse opens it
#   split: whether to put the `state` data store in a database of its own
VARIANTS: dict[str, dict[str, Any]] = {
    "default": {},
    "cache-8M": {"options": {"cache_size": "8M"}},
    "cache-32M": {"options": {"cache_size": "32M"}},
    "cache-64M": {"options": {"cache_size": "64M"}},
    "mmap-256M": {"pragmas": {"mmap_size": 256 * 1024 * 1024}},
    "temp-memory": {"pragmas": {"temp_store": "MEMORY"}},
    "checkpoint-4000": {"options": {"wal_autocheckpoint": 4000}},
    "statements-512": {"args": {"cached_statements": 512}},
    "synapse-caches-x4": {"caches": {"global_factor": 2.0}},
    "analyze": {"prepare_sql": "ANALYZE;"},
    "page-16K": {
        "prepare_sql": "PRAGMA journal_mode = DELETE; PRAGMA page_size = 16384; VACUUM;"
    },
    "split-state": {"split": True},
    "normal": {"options": {"synchronous": "NORMAL"}},
    "cache-64M+normal": {"options": {"cache_size": "64M", "synchronous": "NORMAL"}},
}

PRAGMAS = (
    "journal_mode",
    "synchronous",
    "foreign_keys",
    "page_size",
    "page_count",
    "auto_vacuum",
    "cache_size",
    "mmap_size",
    "temp_store",
    "wal_autocheckpoint",
    "journal_size_limit",
    "busy_timeout",
)

FIXTURE_ROOMS = 30
FIXTURE_MEMBERS = 10
FIXTURE_LARGE_ROOM_MEMBERS = 500
FIXTURE_MESSAGES = 9000


# The names of the logging contexts which do database work for a reader. Events are
# fetched by a background process, which in our workloads is only used by reads.
READER_CONTEXTS = ("benchread", "fetch_events")


class DatabaseOperation(NamedTuple):
    """A single use of the connection, usually for one transaction."""

    context: str
    database: str
    submitted: float
    started: float
    finished: float
    # The CPU time used by the database thread. Unlike the times above, this does not
    # depend much on what else the machine is doing.
    cpu: float


class Timings:
    """Where the database thread spends its time."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.operations: list[DatabaseOperation] = []
        self.sql: dict[str, float] = defaultdict(float)
        self.commits: list[float] = []


TIMINGS = Timings()


def union_length(intervals: list[tuple[float, float]]) -> float:
    """The total length covered by some intervals, which may overlap each other."""
    total = 0.0
    covered_until = 0.0
    for start, end in sorted(intervals):
        if end > covered_until:
            total += end - max(start, covered_until)
            covered_until = end
    return total


def blocked_by_writes(reader_operations: list[DatabaseOperation]) -> float:
    """How long a read waited for the connection while it was used for something else."""
    return union_length(
        [
            (max(r.submitted, w.started), min(r.started, w.finished))
            for r in reader_operations
            for w in TIMINGS.operations
            if w.context not in READER_CONTEXTS
            and w.database == r.database
            and w.started < r.started
            and w.finished > r.submitted
        ]
    )


def current_operation() -> str:
    from synapse.logging.context import current_context

    # Strip the unique suffix of background processes.
    return str(current_context()).split("-", 1)[0]


class TimedCursor(sqlite3.Cursor):
    """Times statements, including the rows which SQLite only computes when fetched."""

    def _timed(self, func: Callable, *args: Any) -> Any:
        start = perf_counter()
        try:
            return func(*args)
        finally:
            TIMINGS.sql[self.operation] += perf_counter() - start

    def __init__(self, connection: sqlite3.Connection) -> None:
        super().__init__(connection)
        self.operation = current_operation()

    def execute(self, *args: Any) -> Any:
        return self._timed(super().execute, *args)

    def executemany(self, *args: Any) -> Any:
        return self._timed(super().executemany, *args)

    def fetchone(self) -> Any:
        return self._timed(super().fetchone)

    def fetchmany(self, *args: Any) -> Any:
        return self._timed(super().fetchmany, *args)

    def fetchall(self) -> Any:
        return self._timed(super().fetchall)

    def __next__(self) -> Any:
        return self._timed(super().__next__)


class TimedConnection(sqlite3.Connection):
    """Times commits, including any checkpoint they do. Ignores empty commits."""

    pragmas: dict[str, Any] = {}

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        for name, value in self.pragmas.items():
            self.execute(f"PRAGMA {name} = {value}")

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return super().cursor(TimedCursor)

    def commit(self) -> None:
        if not self.in_transaction:
            return super().commit()
        start = perf_counter()
        super().commit()
        TIMINGS.commits.append(perf_counter() - start)


def make_homeserver(databases: dict[str, Any], caches: dict[str, Any]) -> "HomeServer":
    """Make a homeserver which uses the global reactor and a real connection pool."""
    from unittest.mock import Mock

    from twisted.internet import reactor

    from synapse.config.homeserver import HomeServerConfig
    from synapse.storage.database import DatabasePool

    from tests.server import TestHomeServer
    from tests.utils import default_config

    config_dict = default_config(server_name=SERVER_NAME)
    # Undo the settings which turn off caching in unit tests.
    del config_dict["event_cache_size"]
    config_dict["caches"] = caches
    config_dict["databases"] = databases
    config = HomeServerConfig()
    config.parse_config_dict(config_dict, "", "")
    config.caches.resize_all_caches()

    # Record when each database operation waits for the connection, and when it runs.
    orig_run_with_connection = DatabasePool.runWithConnection

    def run_with_connection(
        self: "DatabasePool", func: Callable, *args: Any, **kwargs: Any
    ) -> Any:
        context = current_operation()
        submitted = perf_counter()

        def timed(*args: Any, **kwargs: Any) -> Any:
            started = perf_counter()
            started_cpu = thread_time()
            try:
                return func(*args, **kwargs)
            finally:
                TIMINGS.operations.append(
                    DatabaseOperation(
                        context,
                        self.name(),
                        submitted,
                        started,
                        perf_counter(),
                        thread_time() - started_cpu,
                    )
                )

        return orig_run_with_connection(self, timed, *args, **kwargs)

    DatabasePool.runWithConnection = run_with_connection  # type: ignore[method-assign]

    hs = TestHomeServer(SERVER_NAME, config=config, reactor=reactor)  # type: ignore[arg-type]
    hs.tls_server_context_factory = Mock()
    hs.setup()
    return hs


def run_in_reactor(main: Callable[[], Coroutine[Any, Any, Any]]) -> Any:
    """Run a coroutine in the global reactor and return its result."""
    from twisted.internet import reactor
    from twisted.internet.defer import ensureDeferred
    from twisted.python.failure import Failure

    from synapse.logging.context import LoggingContext

    result: list[Any] = []

    async def in_context() -> Any:
        with LoggingContext(name="setup", server_name=SERVER_NAME):
            return await main()

    def start() -> None:
        d = ensureDeferred(in_context())
        d.addBoth(result.append)
        d.addBoth(lambda _: reactor.stop())

    reactor.callWhenRunning(start)
    reactor.run()
    if isinstance(result[0], Failure):
        result[0].raiseException()
    return result[0]


def requester_for(localpart: str) -> "Requester":
    from synapse.types import create_requester

    return create_requester(f"@{localpart}:{SERVER_NAME}", device_id="BENCH")


async def send_message(hs: "HomeServer", room_id: str, body: str) -> None:
    requester = requester_for("user0")
    await hs.get_event_creation_handler().create_and_send_nonmember_event(
        requester,
        {
            "type": "m.room.message",
            "room_id": room_id,
            "sender": requester.user.to_string(),
            "content": {"msgtype": "m.text", "body": body},
        },
        ratelimit=False,
    )


def random_body(rng: random.Random) -> str:
    """Text which has a realistic number of distinct words for the search index."""
    return " ".join(f"w{int(rng.paretovariate(0.6)) % 50000}" for _ in range(60))


async def fill_database(hs: "HomeServer", seed: int, messages: int) -> None:
    from synapse.types import UserID

    rng = random.Random(seed)
    store = hs.get_datastores().main

    # Instantiate everything that registers background updates, and then run them, as
    # they create some of the indexes.
    hs.start_background_tasks()
    await store.db_pool.updates.run_background_updates(sleep=False)

    for i in range(FIXTURE_LARGE_ROOM_MEMBERS):
        await hs.get_registration_handler().register_user(localpart=f"user{i}")

    rooms = []
    for i in range(FIXTURE_ROOMS):
        room_id, _, _ = await hs.get_room_creation_handler().create_room(
            requester_for("user0"),
            {"preset": "public_chat", "name": f"Room {i}"},
            ratelimit=False,
        )
        rooms.append(room_id)
        # The first room is much larger than the others.
        for j in range(1, FIXTURE_MEMBERS if i else FIXTURE_LARGE_ROOM_MEMBERS):
            requester = requester_for(f"user{j}")
            await hs.get_room_member_handler().update_membership(
                requester,
                UserID.from_string(requester.user.to_string()),
                room_id,
                "join",
                ratelimit=False,
            )

    for i in range(messages):
        room_id = rng.choice(rooms)
        await send_message(hs, room_id, random_body(rng))
        if i % 20 == 0:
            requester = requester_for("user0")
            await hs.get_event_creation_handler().create_and_send_nonmember_event(
                requester,
                {
                    "type": "m.room.topic",
                    "state_key": "",
                    "room_id": room_id,
                    "sender": requester.user.to_string(),
                    "content": {"topic": f"Topic {i}"},
                },
                ratelimit=False,
            )


def prepare(args: argparse.Namespace) -> None:
    path = str(args.fixture.resolve())
    if os.path.exists(path):
        sys.exit(f"{path} already exists")

    async def main() -> None:
        hs = make_homeserver(
            {"master": {"name": "sqlite3", "args": {"database": path}}}, {}
        )
        await hs.get_datastores().main.db_pool.execute(
            "unsafe_but_fast", "PRAGMA synchronous = OFF"
        )
        await fill_database(hs, args.seed, args.messages)

    run_in_reactor(main)
    truncate_wal(path)
    print(f"{path}: {os.path.getsize(path) / 1e6:.0f} MB")


class Workload:
    """The operations to time, which are the same for each variant."""

    def __init__(self, hs: "HomeServer", seed: int):
        self.hs = hs
        self.rng = random.Random(seed)

    async def setup(self) -> None:
        execute = self.hs.get_datastores().main.db_pool.execute
        rows = await execute(
            "bench_events",
            "SELECT event_id, room_id, stream_ordering FROM events"
            " WHERE type = 'm.room.message' ORDER BY stream_ordering",
        )
        self.events: list[tuple[Any, ...]] = rows
        self.rooms = sorted({room_id for _, room_id, _ in self.events})

    def reads(self, count: int) -> list[tuple[str, Callable[[], Awaitable[object]]]]:
        kinds = [
            ("sync", self.sync),
            ("messages", self.messages),
            ("state", self.state),
        ]
        reads: list[tuple[str, Callable[[], Awaitable[object]]]] = []
        for i in range(count):
            name, func = kinds[i % len(kinds)]
            reads.append((name, partial(func, *self.rng.choice(self.events))))
        return reads

    async def sync(self, event_id: str, room_id: str, stream_ordering: int) -> object:
        """An incremental sync by a client which was last online at the given event."""
        from synapse.api.filtering import Filtering
        from synapse.handlers.sync import SyncConfig
        from synapse.types import RoomStreamToken, StreamKeyType

        requester = requester_for("user0")
        now = self.hs.get_event_sources().get_current_token()
        return await self.hs.get_sync_handler().wait_for_sync_for_user(
            requester,
            SyncConfig(
                user=requester.user,
                filter_collection=Filtering(self.hs).DEFAULT_FILTER_COLLECTION,
                is_guest=False,
                device_id=requester.device_id,
                use_state_after=False,
            ),
            # Don't share responses between requests.
            request_key=("bench", perf_counter()),
            since_token=now.copy_and_replace(
                StreamKeyType.ROOM, RoomStreamToken(stream=stream_ordering)
            ),
        )

    async def messages(
        self, event_id: str, room_id: str, stream_ordering: int
    ) -> object:
        """Scroll back through a room, starting from the given event."""
        from synapse.api.constants import Direction
        from synapse.streams.config import PaginationConfig
        from synapse.types import RoomStreamToken, StreamKeyType

        now = self.hs.get_event_sources().get_current_token()
        return await self.hs.get_pagination_handler().get_messages(
            requester_for("user0"),
            room_id,
            PaginationConfig(
                from_token=now.copy_and_replace(
                    StreamKeyType.ROOM, RoomStreamToken(stream=stream_ordering)
                ),
                to_token=None,
                direction=Direction.BACKWARDS,
                limit=50,
            ),
        )

    async def state(self, event_id: str, room_id: str, stream_ordering: int) -> object:
        """Look up the state of the room at the given event."""
        return await self.hs.get_storage_controllers().state.get_state_for_event(
            event_id
        )

    async def run_reads(
        self,
        reads: list[tuple[str, Callable[[], Awaitable[object]]]],
        think_time_ms: int = 0,
    ) -> dict[str, Any]:
        from synapse.logging.context import LoggingContext
        from synapse.util.duration import Duration

        latencies: dict[str, list[float]] = defaultdict(list)
        blocked = 0.0
        own = 0.0
        cpu = 0.0
        TIMINGS.reset()
        read_calls = process_io("syscr")
        for name, func in reads:
            if think_time_ms:
                await self.hs.get_clock().sleep(Duration(milliseconds=think_time_ms))
            start = perf_counter()
            with LoggingContext(name="benchread", server_name=SERVER_NAME):
                await func()
            latencies[name].append(perf_counter() - start)
            operations = [
                o
                for o in TIMINGS.operations
                if o.context in READER_CONTEXTS and o.submitted >= start
            ]
            blocked += blocked_by_writes(operations)
            own += union_length([(o.started, o.finished) for o in operations])
            cpu += sum(o.cpu for o in operations)

        all_latencies = sorted(x for v in latencies.values() for x in v)
        result = {
            "read_ms": 1000 * statistics.mean(all_latencies),
            "read_p50_ms": 1000 * percentile(all_latencies, 0.5),
            "read_p95_ms": 1000 * percentile(all_latencies, 0.95),
            "read_blocked_by_writes_ms": 1000 * blocked / len(reads),
            "read_in_transactions_ms": 1000 * own / len(reads),
            "read_sql_ms": 1000
            * sum(TIMINGS.sql[c] for c in READER_CONTEXTS)
            / len(reads),
            "read_db_cpu_ms": 1000 * cpu / len(reads),
            # Mostly pages which were not in SQLite's cache.
            "read_syscalls": (process_io("syscr") - read_calls) / len(reads),
        }
        for name, values in latencies.items():
            result[f"{name}_ms"] = 1000 * statistics.mean(values)
        return result

    async def run_writes(self, count: int) -> dict[str, Any]:
        messages = [
            (self.rng.choice(self.rooms), random_body(self.rng)) for _ in range(count)
        ]
        TIMINGS.reset()
        written = process_io("write_bytes")
        latencies = []
        for room_id, body in messages:
            start = perf_counter()
            await send_message(self.hs, room_id, body)
            latencies.append(perf_counter() - start)
        latencies.sort()
        commits = sorted(TIMINGS.commits)
        in_transactions = union_length(
            [(o.started, o.finished) for o in TIMINGS.operations]
        )
        return {
            "write_ms": 1000 * statistics.mean(latencies),
            "write_p50_ms": 1000 * percentile(latencies, 0.5),
            "write_p95_ms": 1000 * percentile(latencies, 0.95),
            "write_in_transactions_ms": 1000 * in_transactions / count,
            "write_sql_ms": 1000 * sum(TIMINGS.sql.values()) / count,
            "write_commit_ms": 1000 * sum(commits) / count,
            "write_db_cpu_ms": 1000 * sum(o.cpu for o in TIMINGS.operations) / count,
            "commits_per_event": len(commits) / count,
            "commit_p50_ms": 1000 * percentile(commits, 0.5),
            "commit_p95_ms": 1000 * percentile(commits, 0.95),
            "commit_max_ms": 1000 * commits[-1],
            "write_kB_per_event": (process_io("write_bytes") - written) / count / 1000,
        }

    async def run_mixed(
        self, reads: int, writers: int, interval_ms: int
    ) -> dict[str, Any]:
        """Read from one client while others send messages.

        Args:
            reads: The number of reads to do.
            writers: The number of messages to send at the same time.
            interval_ms: How long each writer waits between two messages.
        """
        from twisted.internet.defer import gatherResults

        from synapse.logging.context import (
            LoggingContext,
            make_deferred_yieldable,
            run_in_background,
        )
        from synapse.util.duration import Duration

        done = False
        sent = 0
        read_ops = self.reads(reads)

        async def write(rng: random.Random) -> None:
            nonlocal sent
            with LoggingContext(name="benchwrite", server_name=SERVER_NAME):
                while not done:
                    await send_message(
                        self.hs, rng.choice(self.rooms), random_body(rng)
                    )
                    sent += 1
                    if interval_ms:
                        await self.hs.get_clock().sleep(
                            Duration(milliseconds=interval_ms)
                        )

        tasks = [
            run_in_background(write, random.Random(self.rng.random()))
            for _ in range(writers)
        ]
        start = perf_counter()
        result = await self.run_reads(read_ops, think_time_ms=10)
        duration = perf_counter() - start
        done = True
        result["sent_per_s"] = sent / duration
        await make_deferred_yieldable(gatherResults(tasks))
        return result


def percentile(sorted_values: list[float], fraction: float) -> float:
    return sorted_values[
        min(len(sorted_values) - 1, int(len(sorted_values) * fraction))
    ]


def process_io(field: str) -> int:
    """Get one of the I/O counters of this process. They are only known on Linux."""
    try:
        with open("/proc/self/io") as f:
            fields = dict(line.split(": ") for line in f)
    except FileNotFoundError:
        return 0
    return int(fields[field])


def worker(args: argparse.Namespace) -> None:
    """Run every workload once against a single variant, and print the results."""
    variant = VARIANTS[args.variant]
    path = str(args.fixture.resolve())
    TimedConnection.pragmas = variant.get("pragmas", {})

    def database(database_path: str, stores: list[str]) -> dict[str, Any]:
        return {
            "name": "sqlite3",
            "data_stores": stores,
            "args": {
                "database": database_path,
                "factory": TimedConnection,
                **variant.get("args", {}),
            },
            "sqlite_options": dict(variant.get("options", {})),
        }

    if variant.get("split"):
        databases = {
            "main": database(path, ["main"]),
            "state": database(path + ".state", ["state"]),
        }
    else:
        databases = {"master": database(path, ["main", "state"])}

    async def main() -> dict[str, Any]:
        from synapse.storage.database import LoggingDatabaseConnection

        hs = make_homeserver(databases, variant.get("caches", {}))

        def get_info(conn: LoggingDatabaseConnection) -> dict[str, Any]:
            txn = conn.cursor()
            info = {}
            for pragma in PRAGMAS:
                txn.execute(f"PRAGMA {pragma}")
                info[pragma] = (txn.fetchone() or (None,))[0]
            return info

        db_pool = hs.get_datastores().main.db_pool
        pragmas = await db_pool.runWithConnection(get_info)

        workload = Workload(hs, args.seed)
        await workload.setup()
        results = {}
        if "read" in args.workloads:
            results["read"] = await workload.run_reads(workload.reads(args.reads))
        if "write" in args.workloads:
            results["write"] = await workload.run_writes(args.writes)
        if "mixed" in args.workloads:
            # A client which reads while the server is otherwise idle, while there is a
            # steady trickle of new events, and while they arrive as fast as possible.
            results["idle"] = await workload.run_mixed(args.reads, 0, 0)
            results["steady"] = await workload.run_mixed(args.reads, 1, 100)
            results["burst"] = await workload.run_mixed(args.reads, 8, 0)
        results["process"] = {
            "max_rss_MB": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            / (1e6 if sys.platform == "darwin" else 1e3),
            "wal_MB": os.path.getsize(path + "-wal") / 1e6,
            "written_MB": process_io("write_bytes") / 1e6,
        }
        return {"pragmas": pragmas, "results": results}

    print(json.dumps(run_in_reactor(main)))


def environment() -> dict[str, Any]:
    conn = sqlite3.connect(":memory:")
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True
    )
    return {
        "commit": commit.stdout.strip() or None,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "sqlite_version": sqlite3.sqlite_version,
        "sqlite_source_id": conn.execute("SELECT sqlite_source_id()").fetchone()[0],
        "compile_options": [r[0] for r in conn.execute("PRAGMA compile_options")],
        "load_average": os.getloadavg(),
    }


def truncate_wal(path: str) -> None:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


def make_copy(fixture: Path, directory: str, variant: dict[str, Any]) -> str:
    """Copy the fixture for a variant, and return the path of the copy."""
    path = os.path.join(directory, "homeserver.db")
    shutil.copyfile(fixture, path)
    if prepare_sql := variant.get("prepare_sql"):
        conn = sqlite3.connect(path)
        conn.executescript(prepare_sql)
        conn.close()
    if variant.get("split"):
        shutil.copyfile(fixture, path + ".state")
    return path


def run(args: argparse.Namespace) -> None:
    with tempfile.TemporaryDirectory(dir=args.fixture.resolve().parent) as directory:
        run_variants(args, directory)


def run_variants(args: argparse.Namespace, directory: str) -> None:
    names = args.variants.split(",") if args.variants else list(VARIANTS)
    rng = random.Random(args.seed)
    # Variants which need the same changes to the database share a copy of it.
    copies: dict[tuple[Any, Any], str] = {}
    output: dict[str, Any] = {
        "environment": environment(),
        "seed": args.seed,
        "reads": args.reads,
        "writes": args.writes,
        "workloads": args.workloads,
        "fixture_bytes": args.fixture.stat().st_size,
        "rounds": [],
    }
    for i in range(args.rounds):
        order = rng.sample(names, len(names))
        round_results = {}
        for name in order:
            variant = VARIANTS[name]
            key = (variant.get("prepare_sql"), variant.get("split"))
            if key not in copies:
                copies[key] = make_copy(
                    args.fixture, tempfile.mkdtemp(dir=directory), variant
                )
            process = subprocess.run(
                [sys.executable, __file__, "worker", copies[key]]
                + [f"--variant={name}", f"--seed={args.seed + i}"]
                + [f"--reads={args.reads}", f"--writes={args.writes}"]
                + ["--workloads", *args.workloads],
                stdout=subprocess.PIPE,
                check=True,
            )
            round_results[name] = json.loads(process.stdout)
            # Don't let the write-ahead log of this variant affect the next one.
            truncate_wal(copies[key])
            if variant.get("split"):
                truncate_wal(copies[key] + ".state")
            print(f"round {i + 1}: {name}", file=sys.stderr)
        output["rounds"].append(round_results)
        # Save after each round, so that an interrupted run is still of use.
        if args.output:
            args.output.write_text(json.dumps(output, indent=2))
    report(output)


def report(output: dict[str, Any]) -> None:
    """Print the median and range of each metric, and of its change from the first variant.

    The change is calculated within each round, as the load on the machine may be
    different from one round to the next.
    """
    rounds = output["rounds"]
    names = [n for n in VARIANTS if n in rounds[0]]
    base = names[0]
    for workload, metrics in rounds[0][base]["results"].items():
        for metric in metrics:
            print(f"\n{workload}: {metric}")
            for name in names:
                values = [r[name]["results"][workload][metric] for r in rounds]
                line = (
                    f"  {name:18} {statistics.median(values):9.2f}"
                    f"  [{min(values):.2f} - {max(values):.2f}]"
                )
                bases = [r[base]["results"][workload][metric] for r in rounds]
                if name != base and all(bases):
                    changes = [100 * (v / b - 1) for v, b in zip(values, bases)]
                    line += (
                        f"  {statistics.median(changes):+6.1f}%"
                        f"  [{min(changes):+.1f} - {max(changes):+.1f}]"
                    )
                print(line)


def commit(args: argparse.Namespace) -> None:
    """Time commits which each write a few pages, as Synapse's do."""
    print(json.dumps(environment()))
    rng = random.Random(args.seed)
    written = process_io("write_bytes")
    results: dict[str, list[float]] = defaultdict(list)
    for i in range(args.rounds):
        for mode in rng.sample(("FULL", "NORMAL"), 2):
            with tempfile.TemporaryDirectory(dir=args.directory) as tmp:
                conn = sqlite3.connect(os.path.join(tmp, "commit.db"))
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute(f"PRAGMA synchronous = {mode}")
                conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, v BLOB)")
                conn.execute("CREATE INDEX t_k ON t (k)")
                conn.commit()
                times = []
                for _ in range(args.commits):
                    conn.execute(
                        "INSERT INTO t (k, v) VALUES (?, ?)",
                        (rng.randbytes(16).hex(), rng.randbytes(2000)),
                    )
                    start = perf_counter()
                    conn.commit()
                    times.append(1000 * (perf_counter() - start))
                conn.close()
            times.sort()
            results[mode].append(statistics.mean(times))
            print(
                f"round {i + 1} {mode:6} mean {statistics.mean(times):.3f} ms,"
                f" p50 {percentile(times, 0.5):.3f}, p95 {percentile(times, 0.95):.3f},"
                f" max {times[-1]:.3f}"
            )
    for mode, means in results.items():
        print(
            f"{mode}: median of the means {statistics.median(means):.3f} ms per commit"
            f" [{min(means):.3f} - {max(means):.3f}]"
        )
    print(f"{(process_io('write_bytes') - written) / 1e6:.0f} MB written")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    subparsers = parser.add_subparsers(required=True)

    p = subparsers.add_parser("prepare")
    p.add_argument("fixture", type=Path)
    p.add_argument("--messages", type=int, default=FIXTURE_MESSAGES)
    p.set_defaults(func=prepare)

    p = subparsers.add_parser("run")
    p.add_argument("fixture", type=Path)
    p.add_argument("--variants", help="comma-separated; the first is the baseline")
    p.add_argument("--rounds", type=int, default=5)
    p.add_argument("--output", type=Path, help="where to write the raw results")
    p.set_defaults(func=run)

    w = subparsers.add_parser("worker")
    w.add_argument("fixture", type=Path)
    w.add_argument("--variant", choices=VARIANTS, required=True)
    w.set_defaults(func=worker)

    for q in (p, w):
        q.add_argument("--reads", type=int, default=150)
        q.add_argument("--writes", type=int, default=50)
        q.add_argument(
            "--workloads", nargs="+", choices=WORKLOADS, default=list(WORKLOADS)
        )

    p = subparsers.add_parser("commit")
    p.add_argument("directory", type=Path)
    p.add_argument("--rounds", type=int, default=7)
    p.add_argument("--commits", type=int, default=500)
    p.set_defaults(func=commit)

    for q in subparsers.choices.values():
        q.add_argument("--seed", type=int, default=1)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
