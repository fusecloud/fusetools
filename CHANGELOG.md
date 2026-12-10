# Changelog

All notable changes to fusetools are documented here.

## [1.1.0] — 2026-12-10

Fixes from a full security audit. Some defaults change; see "Breaking" below.

### Breaking
- OAuth user tokens (`GMail.create_service`, `GDrive.authorize_credentials`) are
  stored as JSON (`token.json`, mode 0600) instead of a pickle. A pickled token
  is refused, because loading a pickle can run code. Pass
  `allow_legacy_pickle=True` once to convert an existing token, or sign in again.
- `GSheets.update_google_sheet_val` writes the value as a literal number,
  boolean or text. Pass `is_formula=True` to write a formula.
- `Postgres.con_postgres` and `Postgres.eng_postgres` use `sslmode=require`
  for remote hosts, so a connection never falls back to plaintext. Local hosts
  and sockets keep the libpq default. New `sslmode` and `sslrootcert` arguments
  allow `verify-full`; an `sslmode` in `ssl_str` still wins.
- `AWS.create_cloudfront_s3_link` builds `https` URLs by default.
- `AWS.get_sqs_messages` and `get_sqs_messages2` stop after `max_total`
  messages (default 1000); pass `None` for no limit.
- Table, schema and column names given to the Postgres helpers must be plain
  identifiers (letters, digits, `_`, `$`) or double-quoted ones; other names
  raise `ValueError` instead of being put into SQL.

### Security
- `PostgresETL.insert_val_pg` and `upsert_val_pg` render values as escaped SQL
  literals instead of Python `repr`, so a value can no longer end the string
  and run its own SQL.
- `delete_from_pg`, `get_pg_columns` and `get_pg_tbls` bind their filter
  values as query parameters (`run_query_pg` takes `params`).
- `GMail.download_email_attachment` and `GCP.download_bucket_objects` save
  each file under its base name inside the target directory, so a sender or
  bucket writer cannot write elsewhere (for example over a token file).
- `GDrive.get_all_google_items` checks `folder_id` against the Drive ID format
  before building the search query.
- `SSH.ssh_transfer_files` runs scp with an argument list and `--`, rejects
  values that start with `-`, and logs only scp's output, not the password.
- `SFTP.winscp_sftp_connect` quotes paths in the WinSCP script and rejects
  control characters, so a value cannot add script commands.
- Release publishing runs in the protected `pypi` environment. CI and release
  installs use `uv sync --locked`, the build backend is pinned
  (`hatchling==1.31.0`), and the lockfile moves certifi to 2026.11.20, which
  drops the distrusted emSign roots.

### Changed
- `Postgres.con_postgres` and `Postgres.eng_postgres` now set session
  `lock_timeout` (30s) and `statement_timeout` (10min) on every connection.
  Without them a statement queued behind a lock, or a runaway query, waits
  until the process is killed. 30s is far longer than an ordinary lock wait;
  10min clears ordinary ETL statements while still ending stuck ones.
- Both methods take `lock_timeout_ms` and `statement_timeout_ms` keyword
  arguments (milliseconds). Pass a larger value for backfills, migrations and
  other long work, or `None`/`0` to disable a limit. Invalid values raise
  `ValueError` before connecting.

## [1.0.2] — 2026-07-11

### Changed
- Synced the import-time `fusetools.__version__` value with the published
  package metadata.

## [1.0.1] — 2026-07-11

### Changed
- Lowered package metadata to support Python 3.11+.
- Hardened Google Sheets request handling for read/write/delete/metadata calls:
  shared retries now log sanitized error detail and raise the final exception
  after retry exhaustion instead of silently returning `None`.
- Restored `GSheets.update_google_sheet_df` support for `value_input_option`
  and `INSERT_ROWS` append behavior.

## [1.0.0] — 2026-03-21

### Changed
- Replaced `setup.py` / `requirements.txt` with `pyproject.toml` (hatchling)
- Pruned 21 unused modules down to 5 core modules: `cloud_tools`, `db_tools`, `gsuite_tools`, `transfer_tools`, `logging_tools`
- Merged `db_conn_tools` + `db_etl_tools` into single `db_tools` module
- All optional dependencies are now lazy-imported inside methods
- `pandas` is the only required core dependency
- Optional deps organized into extras: `aws`, `firebase`, `gcp`, `gsuite`, `db`, `transfer`, `all`
- Removed `colorama` — plain print replaces `Fore.RED`
- Removed `selenium` / `Web` class from `transfer_tools`
- Added type hints and `# MARK: -` section comments throughout
- Added `py.typed` marker for PEP 561 compliance

### Added
- `pyproject.toml` with hatchling build backend and optional dependency extras
- `uv.lock` for reproducible installs
- `Makefile` with `test`, `lint`, `format` targets
- `.pre-commit-config.yaml` (ruff, mypy)
- GitHub Actions CI (lint + unit tests on push/PR to master)
- GitHub Actions release workflow (build → PyPI publish → GitHub release on `v*` tags)
- Unit tests (13 tests across all 5 modules)
- Integration test stubs
- `.env.example` for integration test configuration
