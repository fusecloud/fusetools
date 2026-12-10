"""Regression tests for the security audit fixes (SQL text, file paths, tokens, transfers)."""

from __future__ import annotations

import os
import pickle
import stat
import sys
import types
from typing import Any

import pandas as pd
import pytest

from fusetools import db_tools
from fusetools._safe_paths import safe_join, write_private_file
from fusetools.db_tools import Postgres, PostgresETL, _pg_ident, _pg_literal

# MARK: - Fakes


class Recorder:
    """Records every chained call, such as service.users().messages().get(...).execute()."""

    def __init__(self, result: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.result = result

    def __getattr__(self, name: str) -> Any:
        def call(*_args: Any, **kwargs: Any) -> Any:
            self.calls.append((name, kwargs))
            return self.result if name == "execute" else self

        return call


class FakeCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))


class FakeConn:
    def __init__(self) -> None:
        self.cur = FakeCursor()

    def cursor(self) -> FakeCursor:
        return self.cur

    def commit(self) -> None:
        pass


def _install_module(monkeypatch: pytest.MonkeyPatch, name: str, **attrs: Any) -> types.ModuleType:
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    monkeypatch.setitem(sys.modules, name, module)
    return module


# MARK: - Postgres SQL text


def test_pg_literal_escapes_quotes_and_backslashes() -> None:
    assert _pg_literal("x'; DROP TABLE t; --") == "E'x''; DROP TABLE t; --'"
    assert _pg_literal("a\\'b") == "E'a\\\\''b'"
    assert _pg_literal('say "hi"') == "E'say \"hi\"'"
    assert _pg_literal(None) == "NULL"
    assert _pg_literal(True) == "TRUE"
    assert _pg_literal(3) == "3"
    assert _pg_literal(1.5) == "1.5"
    assert _pg_literal(float("nan")) == "'NaN'"
    with pytest.raises(ValueError):
        _pg_literal("a\x00b")


def test_pg_ident_accepts_plain_and_quoted_names_only() -> None:
    for name in ("col", "public.tbl", '"Mixed Case"', "a$1"):
        assert _pg_ident(name) == name
    for bad in ("a b", "x); DROP TABLE t; --", "1col", '"un"closed"', ""):
        with pytest.raises(ValueError):
            _pg_ident(bad)


def test_upsert_val_pg_keeps_values_inside_literals() -> None:
    sql = PostgresETL.upsert_val_pg(["id", "name"], [1, "x'; DROP TABLE t; --"], "public.tbl", "id")
    assert "VALUES\n        (1, E'x''; DROP TABLE t; --')" in sql
    assert "name=E'x''; DROP TABLE t; --'" in sql
    with pytest.raises(ValueError):
        PostgresETL.upsert_val_pg(["id"], [1], "tbl", "id); DROP TABLE t; --")


def test_insert_val_pg_renders_literals() -> None:
    sql = PostgresETL.insert_val_pg(["a", "b"], ["it's", None], "tbl")
    assert "E'it''s', NULL" in sql
    with pytest.raises(ValueError):
        PostgresETL.insert_val_pg(["a) VALUES (1); --"], [1], "tbl")


def test_df_inserts_reject_unsafe_column_names(monkeypatch: pytest.MonkeyPatch) -> None:
    batches: list[str] = []
    extras = types.SimpleNamespace(execute_batch=lambda _cur, stmt, _rows: batches.append(stmt))
    _install_module(monkeypatch, "psycopg2", extras=extras)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)
    conn = FakeConn()

    PostgresETL.insert_df_pg(pd.DataFrame({"a": [1]}), "tbl", conn, conn.cur, schema_name="public")
    assert batches == ["INSERT INTO public.tbl (a) VALUES(%s)"]

    bad = pd.DataFrame({"a) VALUES (1); DROP TABLE t; --": [1]})
    for call in (
        lambda: PostgresETL.insert_df_pg(bad, "tbl", conn, conn.cur),
        lambda: PostgresETL.upsert_df_pg(bad, "tbl", conn, conn.cur, constraint_col="a"),
        lambda: PostgresETL.insert_pg(conn.cur, conn, bad, "tbl"),
    ):
        with pytest.raises(ValueError):
            call()


def test_delete_from_pg_binds_the_value() -> None:
    conn = FakeConn()
    PostgresETL.delete_from_pg("tbl", conn, conn.cur, date_col="dt", date_val="2026-01-01' OR '1'='1")
    assert conn.cur.executed == [("DELETE FROM tbl WHERE dt = %s", ("2026-01-01' OR '1'='1",))]


def test_get_pg_columns_and_tbls_bind_names(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(pd, "read_sql_query", lambda **kwargs: calls.append(kwargs))

    PostgresETL.get_pg_columns("t'x", conn=None, schema_name="s")
    PostgresETL.get_pg_tbls(conn=None, schema_name="s'x")

    assert calls[0]["params"] == ("s", "t'x") and "'" not in calls[0]["sql"]
    assert calls[1]["params"] == ("s'x",) and "'" not in calls[1]["sql"]


# MARK: - Postgres TLS


def test_con_postgres_requires_tls_for_remote_hosts(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []
    connect = lambda **kwargs: calls.append(kwargs) or FakeConn()  # noqa: E731
    _install_module(monkeypatch, "psycopg2", connect=connect, OperationalError=RuntimeError)

    Postgres.con_postgres(host="db.example.com", db="d", usr="u", pwd="p")
    Postgres.con_postgres(host="localhost", db="d", usr="u", pwd="p")
    Postgres.con_postgres(host="db.example.com", db="d", usr="u", pwd="p", sslmode="verify-full", sslrootcert="/ca.pem")

    assert calls[0]["sslmode"] == "require"
    assert "sslmode" not in calls[1]
    assert calls[2]["sslmode"] == "verify-full" and calls[2]["sslrootcert"] == "/ca.pem"


def test_eng_postgres_requires_tls_unless_ssl_str_sets_it(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []
    _install_module(monkeypatch, "sqlalchemy", create_engine=lambda url, **kwargs: calls.append(kwargs))

    Postgres.eng_postgres(usr="u", pwd="p", port="5432", db="d", host="db.example.com")
    Postgres.eng_postgres(usr="u", pwd="p", port="5432", db="d", host="db.example.com", ssl_str="?sslmode=disable")

    assert calls[0]["connect_args"]["sslmode"] == "require"
    assert "sslmode" not in calls[1]["connect_args"]
    assert db_tools._pg_default_sslmode("/var/run/postgresql") is None


# MARK: - File paths


def test_safe_join_keeps_names_inside_the_directory(tmp_path: Any) -> None:
    base = os.path.realpath(tmp_path)
    assert safe_join(tmp_path, "../../.ssh/authorized_keys") == os.path.join(base, "authorized_keys")
    assert safe_join(tmp_path, "dir\\..\\evil.txt") == os.path.join(base, "evil.txt")
    for bad in ("", "..", "a/..", "x\x00y"):
        with pytest.raises(ValueError):
            safe_join(tmp_path, bad)
    os.symlink("/etc/hosts", tmp_path / "link")
    with pytest.raises(ValueError):
        safe_join(tmp_path, "link")


def test_download_email_attachment_writes_inside_sav_dir(tmp_path: Any) -> None:
    from fusetools.gsuite_tools import GMail

    message = {"payload": {"parts": [{"filename": "../../escape.txt", "body": {"data": "aGk="}}]}}
    GMail.download_email_attachment(Recorder(message), "m1", sav_dir=str(tmp_path) + "/")

    assert (tmp_path / "escape.txt").read_bytes() == b"hi"
    assert not (tmp_path.parent.parent / "escape.txt").exists()


def test_download_bucket_objects_uses_safe_names(tmp_path: Any) -> None:
    from fusetools.cloud_tools import GCP

    saved: list[str] = []
    blob = types.SimpleNamespace(name="../../token.json", download_to_filename=saved.append)
    GCP.download_bucket_objects([blob], str(tmp_path))
    assert saved == [os.path.join(os.path.realpath(tmp_path), "token.json")]


# MARK: - OAuth tokens


def test_pickled_token_is_refused_by_default(tmp_path: Any) -> None:
    from fusetools.gsuite_tools import _load_user_token

    token = tmp_path / "token.pickle"
    token.write_bytes(pickle.dumps({"not": "credentials"}))

    with pytest.raises(ValueError, match="pickled token"):
        _load_user_token(str(token), ["scope"])
    assert _load_user_token(str(token), ["scope"], allow_legacy_pickle=True) == ({"not": "credentials"}, True)


def test_json_token_is_loaded_without_pickle(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools.gsuite_tools import _load_user_token

    loaded: list[Any] = []
    credentials = types.SimpleNamespace(from_authorized_user_file=lambda path, scopes: loaded.append((path, scopes)) or "creds")
    _install_module(monkeypatch, "google.oauth2.credentials", Credentials=credentials)
    token = tmp_path / "token.json"
    token.write_text('{"refresh_token": "r"}')

    assert _load_user_token(str(token), ["scope"]) == ("creds", False)
    assert loaded == [(str(token), ["scope"])]


def test_write_private_file_is_owner_only(tmp_path: Any) -> None:
    path = tmp_path / "token.json"
    path.write_text("old")
    os.chmod(path, 0o644)
    write_private_file(str(path), "{}")
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert path.read_text() == "{}"


# MARK: - Google Sheets and Drive


def _fake_build(monkeypatch: pytest.MonkeyPatch, service: Recorder) -> None:
    discovery = _install_module(monkeypatch, "apiclient.discovery", build=lambda *_a, **_k: service)
    _install_module(monkeypatch, "apiclient", discovery=discovery)


def test_update_google_sheet_val_writes_text_unless_formula(monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools.gsuite_tools import GSheets

    service = Recorder({"ok": True})
    _fake_build(monkeypatch, service)

    def cell_value() -> Any:
        body = [kw for name, kw in service.calls if name == "batchUpdate"][-1]["body"]
        return body["requests"]["updateCells"]["rows"][0]["values"][0]["userEnteredValue"]

    GSheets.update_google_sheet_val("s", 0, '=IMPORTXML("https://evil")', 0, 0, credentials=None)
    assert cell_value() == {"stringValue": '=IMPORTXML("https://evil")'}
    GSheets.update_google_sheet_val("s", 0, 5, 0, 0, credentials=None)  # type: ignore[arg-type]
    assert cell_value() == {"numberValue": 5}
    GSheets.update_google_sheet_val("s", 0, "=SUM(A1:A2)", 0, 0, credentials=None, is_formula=True)
    assert cell_value() == {"formulaValue": "=SUM(A1:A2)"}


def test_drive_folder_id_is_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools.gsuite_tools import GDrive

    service = Recorder({"files": []})
    _fake_build(monkeypatch, service)

    with pytest.raises(ValueError):
        GDrive.get_all_google_items(credentials=None, folder_id="x' or name contains '")
    GDrive.get_all_google_items(credentials=None, folder_id="abc_DEF-123")
    assert [kw["q"] for name, kw in service.calls if name == "list"] == ["'abc_DEF-123' in parents"]


# MARK: - AWS


def test_sqs_receive_loops_stop_at_max_total(monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools.cloud_tools import AWS

    message = types.SimpleNamespace(body="m")
    queue = types.SimpleNamespace(receive_messages=lambda **_k: [message] * 10)
    client = types.SimpleNamespace(receive_message=lambda **_k: {"Messages": [{}] * 10})
    resource = types.SimpleNamespace(get_queue_by_name=lambda **_k: queue)
    _install_module(monkeypatch, "boto3", resource=lambda *_a, **_k: resource, client=lambda *_a, **_k: client)

    assert len(AWS.get_sqs_messages("p", "s", "r", "q", max_total=25)) == 25
    assert len(AWS.get_sqs_messages2("p", "s", "r", "url", max_total=25)) == 25


def test_cloudfront_link_defaults_to_https() -> None:
    import inspect

    from fusetools.cloud_tools import AWS

    assert inspect.signature(AWS.create_cloudfront_s3_link).parameters["protocol_schema"].default == "https"


# MARK: - Transfers


class FakeChild:
    def __init__(self, record: dict[str, Any]) -> None:
        self.record = record

    def expect(self, *_a: Any, **_k: Any) -> None:
        pass

    def sendline(self, line: str) -> None:
        self.record["sent"] = line
        self.record["attrs"] = {k: v for k, v in vars(self).items() if k != "record"}


def test_scp_uses_argv_and_does_not_log_the_password(monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools.transfer_tools import SSH

    record: dict[str, Any] = {}

    def spawn(cmd: str, args: list[str], **_k: Any) -> FakeChild:
        record["argv"] = [cmd, *args]
        return FakeChild(record)

    _install_module(monkeypatch, "pexpect", spawn=spawn, EOF=object())
    SSH.ssh_transfer_files("/tmp/a b", "/srv/x", "user", "host", "secret")

    assert record["argv"] == ["scp", "-rp", "--", "/tmp/a b", "user@host:/srv/x"]
    assert record["attrs"] == {"logfile_read": sys.stdout}
    with pytest.raises(ValueError):
        SSH.ssh_transfer_files("-oProxyCommand=touch /tmp/pwn", "/srv/x", "user", "host", "secret")


def test_winscp_quotes_paths_and_rejects_newlines(monkeypatch: pytest.MonkeyPatch) -> None:
    from fusetools import transfer_tools
    from fusetools.transfer_tools import SFTP

    scripts: list[str] = []

    class FakePopen:
        returncode = 0

        def __init__(self, *_a: Any, **_k: Any) -> None:
            pass

        def communicate(self, script: str) -> tuple[str, str]:
            scripts.append(script)
            return "", ""

    monkeypatch.setattr(transfer_tools, "Popen", FakePopen)
    SFTP.winscp_sftp_connect("put", "winscp.exe", "sftp://h", "key", "C:\\in", "/out", 'a "b".csv')
    assert scripts[0].splitlines()[-1] == 'put "C:\\in\\a ""b"".csv" "/out\\a ""b"".csv"'

    with pytest.raises(ValueError):
        SFTP.winscp_sftp_connect("put", "winscp.exe", "sftp://h", "key", "C:\\in", "/out", "a.csv\nrm *")
