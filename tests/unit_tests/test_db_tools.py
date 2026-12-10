"""Tests for db_tools module."""

import pandas as pd


def test_import_db_tools() -> None:
    """db_tools should be importable without any optional deps installed."""
    from fusetools import db_tools

    assert hasattr(db_tools, "Postgres")
    assert hasattr(db_tools, "Generic")


def test_dump_sql(tmp_path: object) -> None:
    """_dump_sql should write SQL string to file."""
    import os
    import tempfile

    from fusetools.db_tools import _dump_sql

    with tempfile.TemporaryDirectory() as tmpdir:
        filepath = os.path.join(tmpdir, "test.sql")
        _dump_sql("SELECT 1", filepath)
        with open(filepath) as f:
            assert f.read() == "SELECT 1"


def test_make_groupby() -> None:
    """make_groupby should generate a GROUP BY clause."""
    from fusetools.db_tools import Generic

    sql = "SELECT col1 as dim1, col2 as dim2, --SPLIT sum(col3) as metric1"
    result = Generic.make_groupby(sql, "--SPLIT")
    assert "GROUP BY" in result
    assert "dim1" in result
    assert "dim2" in result


def test_make_db_cols() -> None:
    """make_db_cols should normalize column names for database standards."""
    from fusetools.db_tools import Generic

    df = pd.DataFrame({"Test #Col": [1], "Another%Val": [2], "Normal": [3]})
    result = Generic.make_db_cols(df)
    assert "test_numcol" in result.columns
    assert "anotherpctval" in result.columns
    assert "normal" in result.columns


def test_make_db_schema() -> None:
    """make_db_schema should create a mapping of pandas types to SQL types."""
    from fusetools.db_tools import Generic

    df = pd.DataFrame(
        {
            "int_col": [1, 2, 3],
            "float_col": [1.1, 2.2, 3.3],
            "str_col": ["a", "b", "c"],
        }
    )
    schema = Generic.make_db_schema(df)
    assert "col" in schema.columns
    assert "dtype_final" in schema.columns
    assert len(schema) == 3


# MARK: - Postgres Timeout Defaults


class _FakeOperationalError(Exception):
    pass


def _install_fake_psycopg2(monkeypatch, calls):  # type: ignore[no-untyped-def]
    import sys
    import types

    class FakeConn:
        def cursor(self) -> str:
            return "cursor"

    def connect(**kwargs):  # type: ignore[no-untyped-def]
        calls.append(kwargs)
        return FakeConn()

    module = types.SimpleNamespace(connect=connect, OperationalError=_FakeOperationalError)
    monkeypatch.setitem(sys.modules, "psycopg2", module)


def _install_fake_sqlalchemy(monkeypatch, calls):  # type: ignore[no-untyped-def]
    import sys
    import types

    def create_engine(url, **kwargs):  # type: ignore[no-untyped-def]
        calls.append({"url": url, **kwargs})
        return "engine"

    monkeypatch.setitem(sys.modules, "sqlalchemy", types.SimpleNamespace(create_engine=create_engine))


PG_ARGS = {"host": "h", "db": "d", "usr": "u", "pwd": "p", "port": 5432}


def test_con_postgres_sets_default_timeouts(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from fusetools.db_tools import Postgres

    calls: list = []
    _install_fake_psycopg2(monkeypatch, calls)

    cursor, _ = Postgres.con_postgres(**PG_ARGS)

    assert cursor == "cursor"
    assert calls[0]["options"] == "-c lock_timeout=30000 -c statement_timeout=600000"


def test_con_postgres_overrides_and_disables_timeouts(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from fusetools.db_tools import Postgres

    calls: list = []
    _install_fake_psycopg2(monkeypatch, calls)

    Postgres.con_postgres(**PG_ARGS, lock_timeout_ms=5_000, statement_timeout_ms=None)
    Postgres.con_postgres(**PG_ARGS, lock_timeout_ms=0, statement_timeout_ms=3_600_000)

    assert calls[0]["options"] == "-c lock_timeout=5000 -c statement_timeout=0"
    assert calls[1]["options"] == "-c lock_timeout=0 -c statement_timeout=3600000"


def test_con_postgres_rejects_bad_timeout_before_connecting(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    import pytest

    from fusetools.db_tools import Postgres

    calls: list = []
    _install_fake_psycopg2(monkeypatch, calls)

    for bad in ("30s", -1, 1.5, True):
        with pytest.raises(ValueError):
            Postgres.con_postgres(**PG_ARGS, statement_timeout_ms=bad)
    assert calls == []


def test_eng_postgres_sets_default_and_override_timeouts(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from fusetools.db_tools import Postgres

    calls: list = []
    _install_fake_sqlalchemy(monkeypatch, calls)

    Postgres.eng_postgres(usr="u", pwd="p", port="5432", db="d", ssl_str="?sslmode=require", host="h")
    Postgres.eng_postgres(usr="u", pwd="p", port="5432", db="d", statement_timeout_ms=None)

    assert calls[0]["url"] == "postgresql://u:p@h:5432/d?sslmode=require"
    assert calls[0]["connect_args"] == {"options": "-c lock_timeout=30000 -c statement_timeout=600000"}
    assert calls[1]["connect_args"] == {"options": "-c lock_timeout=30000 -c statement_timeout=0"}
