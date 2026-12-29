#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2023 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
# Originally licensed under the Apache License, Version 2.0:
# <http://www.apache.org/licenses/LICENSE-2.0>.
#
# [This file includes modifications made by New Vector Limited]
#
#

import yaml
from parameterized import parameterized

from synapse.config._base import ConfigError, RootConfig
from synapse.config.database import DatabaseConfig, DatabaseConnectionConfig

from tests import unittest


class DatabaseConfigTestCase(unittest.TestCase):
    def test_database_configured_correctly(self) -> None:
        conf = yaml.safe_load(
            DatabaseConfig(RootConfig()).generate_config_section(
                data_dir_path="/data_dir_path"
            )
        )

        expected_database_conf = {
            "name": "sqlite3",
            "args": {"database": "/data_dir_path/homeserver.db"},
        }

        self.assertEqual(conf["database"], expected_database_conf)

    def test_sqlite_options(self) -> None:
        """Sizes are parsed, and options which are not given are left out."""
        config = DatabaseConnectionConfig(
            "master",
            {
                "name": "sqlite3",
                "sqlite_options": {
                    "synchronous": "NORMAL",
                    "cache_size": "64M",
                    "journal_size_limit": 1000,
                    "wal_autocheckpoint": None,
                },
            },
        )
        self.assertEqual(
            config.config["sqlite_options"],
            {
                "synchronous": "NORMAL",
                "cache_size": 64 * 1024 * 1024,
                "journal_size_limit": 1000,
            },
        )

    @parameterized.expand(
        [
            ("unknown_option", {"journal_mode": "OFF"}),
            ("unsafe_synchronous", {"synchronous": "OFF"}),
            ("sql", {"synchronous": "NORMAL; DROP TABLE events"}),
            ("sql_in_size", {"journal_size_limit": "1; DROP TABLE events"}),
            ("size_not_a_number", {"journal_size_limit": True}),
            # `cache_size` is in bytes, unlike the PRAGMA.
            ("cache_size_in_kib", {"cache_size": -64000}),
            ("cache_size_in_pages", {"cache_size": 16000}),
            ("checkpoints_disabled", {"wal_autocheckpoint": 0}),
            ("not_a_mapping", ["synchronous"]),
        ]
    )
    def test_invalid_sqlite_options(self, _name: str, options: object) -> None:
        with self.assertRaises(ConfigError):
            DatabaseConnectionConfig(
                "master", {"name": "sqlite3", "sqlite_options": options}
            )

    def test_sqlite_options_rejected_for_postgres(self) -> None:
        with self.assertRaises(ConfigError):
            DatabaseConnectionConfig(
                "master",
                {"name": "psycopg2", "sqlite_options": {"synchronous": "NORMAL"}},
            )
