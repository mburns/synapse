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
import os
import sqlite3
import tempfile
from contextlib import closing

from synapse.config.database import DatabaseConnectionConfig
from synapse.storage.database import make_conn
from synapse.storage.engines import create_engine
from synapse.types import JsonDict

from tests import unittest

PRAGMAS = (
    "synchronous",
    "cache_size",
    "wal_autocheckpoint",
    "journal_size_limit",
)


class SqliteOptionsTestCase(unittest.TestCase):
    """Test that `sqlite_options` take effect on connections to a database file."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = os.path.join(directory.name, "homeserver.db")

    def _get_pragmas(self, conn: sqlite3.Connection) -> dict[str, object]:
        return {
            pragma: conn.execute(f"PRAGMA {pragma}").fetchone()[0] for pragma in PRAGMAS
        }

    def _get_synapse_pragmas(self, extra_config: JsonDict) -> dict[str, object]:
        config = DatabaseConnectionConfig(
            "master",
            {"name": "sqlite3", "args": {"database": self.path}, **extra_config},
        )
        with closing(
            make_conn(
                db_config=config,
                engine=create_engine(config.config),
                default_txn_name="test",
                server_name="test_server",
            )
        ) as db_conn:
            assert isinstance(db_conn.conn, sqlite3.Connection)
            return self._get_pragmas(db_conn.conn)

    def test_options_are_applied(self) -> None:
        self.assertEqual(
            self._get_synapse_pragmas(
                {
                    "sqlite_options": {
                        "synchronous": "NORMAL",
                        "cache_size": "64M",
                        "wal_autocheckpoint": 2000,
                        "journal_size_limit": "32M",
                    }
                }
            ),
            {
                "synchronous": 1,
                # Negative numbers are in KiB.
                "cache_size": -64 * 1024,
                "wal_autocheckpoint": 2000,
                "journal_size_limit": 32 * 1024 * 1024,
            },
        )

    def test_defaults_are_unchanged(self) -> None:
        """Without any options, we use whichever defaults SQLite was built with."""
        pragmas = self._get_synapse_pragmas({})

        # The database now uses WAL, for which SQLite can have a different default.
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(pragmas, self._get_pragmas(conn))
