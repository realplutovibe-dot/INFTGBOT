import asyncio
import base64
import collections
import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any

import duckdb
import gradio as gr
import httpx
import telebot
from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel, Field

from hosting import _self_and_external_ping_loop

# ── Ring Buffer & Admin Log Handler ───────────────────────────────────────────
_LOG_BUFFER: collections.deque[str] = collections.deque(maxlen=300)
_LOG_LOCK = threading.Lock()


class MemoryRingLogHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            with _LOG_LOCK:
                _LOG_BUFFER.append(msg)
        except Exception:
            pass


_formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
_ring_handler = MemoryRingLogHandler()
_ring_handler.setFormatter(_formatter)

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
root_logger = logging.getLogger()
if not any(isinstance(h, MemoryRingLogHandler) for h in root_logger.handlers):
    root_logger.addHandler(_ring_handler)

logger = logging.getLogger("icmr_service")


def record_admin_log(event: str) -> None:
    logger.info("[ADMIN_AUDIT] %s", event)


def get_recent_logs(limit: int = 25) -> list[str]:
    safe_limit = max(1, min(100, limit))
    with _LOG_LOCK:
        items = list(_LOG_BUFFER)
    return items[-safe_limit:]


def log_bot_activity(
    event_type: str,
    user_id: int | None,
    username: str,
    detail: str,
) -> None:
    uname_clean = (username or "").lstrip("@").strip()
    ts = int(time.time())
    try:
        state_exec(
            "INSERT INTO activity_logs (event_type, user_id, username, detail, created_at) VALUES (?, ?, ?, ?, ?)",
            (event_type.upper(), user_id, uname_clean, detail, ts),
            commit=True,
            sync_github=False,
        )
    except Exception as exc:
        logger.debug("Activity log insert skipped/failed: %s", exc)


def format_activity_logs(limit: int = 20, event_filter: str | None = None) -> str:
    safe_limit = max(1, min(50, limit))
    if event_filter:
        rows = state_exec(
            "SELECT event_type, user_id, username, detail, created_at FROM activity_logs WHERE event_type = ? ORDER BY id DESC LIMIT ?",
            (event_filter.upper(), safe_limit),
            fetch="all",
        )
    else:
        rows = state_exec(
            "SELECT event_type, user_id, username, detail, created_at FROM activity_logs ORDER BY id DESC LIMIT ?",
            (safe_limit,),
            fetch="all",
        )
    if not rows:
        return "No bot activity events recorded yet."
    lines: list[str] = []
    for r in reversed(rows):
        t_str = time.strftime("%H:%M:%S", time.gmtime(int(r["created_at"])))
        u_tag = f"@{r['username']}" if r["username"] else (f"id:{r['user_id']}" if r["user_id"] else "system")
        lines.append(f"[{t_str}] {r['event_type']} | {u_tag} | {r['detail']}")
    return "\n".join(lines)


# ── Configuration (100% Environment-Driven) ──────────────────────────────────
DEFAULT_BUCKETS_RAW = os.environ.get(
    "ICMR_HF_BUCKETS",
    "HiTeckGroup/Hiteckgroop,zxzengzo/truecaller",
).strip()
HF_BUCKETS: list[str] = [
    b.strip() for b in DEFAULT_BUCKETS_RAW.split(",") if b.strip()
]
if not HF_BUCKETS:
    HF_BUCKETS = ["HiTeckGroup/Hiteckgroop", "zxzengzo/truecaller"]

HF_BUCKET_ID = HF_BUCKETS[0]
HF_INDEX_BASE = os.environ.get(
    "ICMR_HF_INDEX_BASE",
    f"hf://buckets/{HF_BUCKET_ID}",
).rstrip("/")
INDEX_SOURCE = os.environ.get("ICMR_INDEX_SOURCE", "multi-bucket").strip().lower()

# Keep free-tier Render resource footprint tight (low RAM, low concurrent threads)
PARALLELISM = max(1, min(2, int(os.environ.get("ICMR_PARALLEL", "1"))))
THREADS_PER_CONN = max(1, min(2, int(os.environ.get("ICMR_THREADS_PER_CONN", "1"))))
APP_PORT = os.environ.get("PORT", "8000")

DUPLICATE_CAP = 2
TOTAL_RECORDS = 2_504_793_870
NUM_INDEX_SHARDS = 7
SEARCH_TIME_BUDGET_SECONDS = max(3.0, float(os.environ.get("ICMR_SEARCH_BUDGET_SEC", "12.0")))
MAX_CONSECUTIVE_SHARD_ERRORS = max(2, int(os.environ.get("ICMR_MAX_SHARD_ERRORS", "5")))

BUCKET_PHONE_SHARDS: dict[str, list[str]] = {
    "HiTeckGroup/Hiteckgroop": [
        f"hf://buckets/HiTeckGroup/Hiteckgroop/idx_phone.{i}.parquet" for i in range(7)
    ],
    "zxzengzo/truecaller": [
        "hf://buckets/zxzengzo/truecaller/idx_phone.parquet",
        *[
            f"hf://buckets/zxzengzo/truecaller/idx_phone.{i}.parquet"
            for i in [3, 4, 5, 6, 7, 8, 9, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31]
        ],
    ],
}

BUCKET_AADHAR_SHARDS: dict[str, list[str]] = {
    "HiTeckGroup/Hiteckgroop": [
        f"hf://buckets/HiTeckGroup/Hiteckgroop/idx_aadhar.{i}.parquet" for i in range(7)
    ],
}

SEARCH_FIELDS = [
    "name",
    "fathersName",
    "phoneNumber",
    "aadharNumber",
    "otherNumber",
    "address",
    "district",
    "pincode",
    "state",
    "town",
    "source",
    "dataset_bucket",
]
NUMBER_FIELDS = ["phoneNumber", "aadharNumber", "otherNumber"]
VALID_MODES = {"exact", "contains"}

REMOTE_INDEXES: dict[str, list[str]] = {
    "phone": [
        path
        for b in HF_BUCKETS
        for path in BUCKET_PHONE_SHARDS.get(b, [f"hf://buckets/{b}/idx_phone.parquet"])
    ],
    "aadhar": [
        path
        for b in HF_BUCKETS
        for path in BUCKET_AADHAR_SHARDS.get(b, [])
    ],
}

# Telegram & Bot State Configuration (Zero Hardcoded Secrets/Channels/Usernames)
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
BOT_USERNAME = os.environ.get("BOT_USERNAME", "").strip().lstrip("@")
DEFAULT_CHANNELS_RAW = os.environ.get("FORCE_CHANNELS", "").strip()
ADMIN_IDS: set[int] = {
    int(x.strip())
    for x in os.environ.get("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
}
DEFAULT_SIGNUP_CREDITS = max(0, int(os.environ.get("DEFAULT_SIGNUP_CREDITS", "5")))
TG_RESULTS_LIMIT = max(1, min(10, int(os.environ.get("TG_RESULTS_LIMIT", "3"))))
STATE_DB_PATH = os.environ.get("BOT_STATE_DB", "/tmp/bot_state.sqlite3").strip()

# Separate GitHub Auto-Backup Configuration
GITHUB_BACKUP_ENABLED = os.environ.get("GITHUB_BACKUP_ENABLED", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()
GITHUB_BACKUP_REPO = os.environ.get("GITHUB_BACKUP_REPO", "").strip()
GITHUB_BACKUP_BRANCH = os.environ.get("GITHUB_BACKUP_BRANCH", "main").strip() or "main"
GITHUB_BACKUP_PATH = (
    os.environ.get("GITHUB_BACKUP_PATH", "backups/bot_state.sqlite3").strip().lstrip("/")
)
GITHUB_BACKUP_DEBOUNCE_SECONDS = max(
    3, int(os.environ.get("GITHUB_BACKUP_DEBOUNCE_SECONDS", "10"))
)

# ── DuckDB Connection Pool (HuggingFace Bucket Parquet) ──────────────────────
_conns: list[duckdb.DuckDBPyConnection] = []
_conns_lock = threading.Lock()
_thread_local = threading.local()
executor = ThreadPoolExecutor(max_workers=PARALLELISM, thread_name_prefix="duckdb_worker")
_LAST_INDEX_ERROR: str = ""


def _idx_ready(kind: str) -> bool:
    return kind in REMOTE_INDEXES and bool(REMOTE_INDEXES[kind])


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _build_parquet_reader_expr(urls: list[str]) -> str:
    quoted_urls = ", ".join(_sql_str(u) for u in urls)
    return f"read_parquet([{quoted_urls}], union_by_name=true)"


def _new_conn() -> duckdb.DuckDBPyConnection:
    global _LAST_INDEX_ERROR
    os.makedirs("/tmp/duckdb_extensions", exist_ok=True)
    # Pass enable_external_access=True at creation time (never toggle after database is running)
    # Cap memory_limit so free-tier Render never OOMs during Parquet metadata/row-group reads
    con = duckdb.connect(
        database=":memory:",
        config={
            "enable_external_access": True,
            "home_directory": "/tmp",
            "extension_directory": "/tmp/duckdb_extensions",
            "threads": THREADS_PER_CONN,
            "memory_limit": os.environ.get("DUCKDB_MEMORY_LIMIT", "256MB"),
            "preserve_insertion_order": False,
        },
    )
    for ext in ("parquet", "httpfs"):
        try:
            con.execute(f"LOAD {ext};")
        except Exception:
            con.execute(f"INSTALL {ext}; LOAD {ext};")

    for kind, urls in REMOTE_INDEXES.items():
        if not urls:
            continue
        view_name = f"people_{kind}"
        reader_expr = _build_parquet_reader_expr(urls)
        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM {reader_expr}")

    _LAST_INDEX_ERROR = ""
    return con


def _bucket_label_from_path(path: str) -> str:
    prefix = "hf://buckets/"
    if path.startswith(prefix):
        rest = path[len(prefix):]
        parts = rest.split("/")
        if len(parts) >= 2:
            return f"{parts[0]}/{parts[1]}"
    return HF_BUCKET_ID


def _query_single_shard_exact(
    shard_url: str,
    column_name: str,
    exact_value: str,
    shard_limit: int,
) -> list[dict[str, Any]]:
    escaped = _escape_sql_literal(exact_value)
    bucket_name = _bucket_label_from_path(shard_url)
    quoted_url = _sql_str(shard_url)
    sql = (
        f"SELECT *, {_sql_str(bucket_name)} AS dataset_bucket "
        f"FROM read_parquet({quoted_url}) "
        f"WHERE CAST({column_name} AS VARCHAR) = '{escaped}' "
        f"LIMIT {int(shard_limit)}"
    )
    columns, rows = _query_duckdb_with_retry(sql)
    out: list[dict[str, Any]] = []
    for r in rows:
        item = dict(zip(columns, r))
        if not item.get("source"):
            item["source"] = bucket_name
        out.append(item)
    return out


def _reset_thread_conn(slot: int) -> duckdb.DuckDBPyConnection:
    with _conns_lock:
        if slot < len(_conns):
            try:
                _conns[slot].close()
            except Exception:
                pass
            _conns[slot] = _new_conn()
            return _conns[slot]
        while len(_conns) <= slot:
            _conns.append(_new_conn())
        return _conns[slot]


def _thread_slot() -> int:
    slot = getattr(_thread_local, "slot", None)
    if slot is None:
        with _conns_lock:
            slot = len(_conns)
            _thread_local.slot = slot
    return slot


def _get_conn(force_refresh: bool = False) -> duckdb.DuckDBPyConnection:
    slot = _thread_slot()
    if force_refresh:
        return _reset_thread_conn(slot)
    with _conns_lock:
        while len(_conns) <= slot:
            _conns.append(_new_conn())
        return _conns[slot]


def _query_duckdb_with_retry(sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    global _LAST_INDEX_ERROR
    con = _get_conn(force_refresh=False)
    try:
        rows = con.execute(sql).fetchall()
        columns = [col[0] for col in con.description] if con.description else []
        _LAST_INDEX_ERROR = ""
        return columns, rows
    except Exception as exc:
        err_str = str(exc)
        # Only reset the DuckDB connection if the connection/catalog itself broke, not for missing/schema-mismatched shards
        if any(k in err_str.lower() for k in ("catalog", "connection", "out of memory", "io error", "http")):
            try:
                _get_conn(force_refresh=True)
            except Exception:
                pass
        raise exc


# ── Deduplication & Linked Identifiers ───────────────────────────────────────
def _person_key(row: dict[str, Any]) -> tuple[str, str]:
    phone = str(row.get("phoneNumber") or "").strip()
    aadhar = str(row.get("aadharNumber") or "").strip()
    if phone or aadhar:
        return (phone, aadhar)
    name = str(row.get("name") or "").strip()
    father = str(row.get("fathersName") or "").strip()
    return (name, father)


def _connected_numbers(row: dict[str, Any]) -> list[dict[str, str]]:
    connected: list[dict[str, str]] = []
    seen: set[str] = set()
    for field in NUMBER_FIELDS:
        raw = row.get(field)
        if raw is None:
            continue
        value = str(raw).strip()
        if not value or value in seen:
            continue
        seen.add(value)
        connected.append({"field": field, "value": value})
    return connected


def _cap_duplicates(rows: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    seen_counts: dict[tuple[str, str], int] = {}
    output: list[dict[str, Any]] = []
    for row in rows:
        key = _person_key(row)
        count = seen_counts.get(key, 0)
        if count < DUPLICATE_CAP:
            seen_counts[key] = count + 1
            record = dict(row)
            record["connected_numbers"] = _connected_numbers(record)
            output.append(record)
            if len(output) >= limit:
                break
    return output


# ── DuckDB Search Engine (Separate Phone & Aadhaar Queries) ──────────────────
def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _escape_like_pattern(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace("'", "''")
        .replace("%", "\\%")
        .replace("_", "\\_")
    )


def _search_phone_index(phone: str, limit: int = 10) -> dict[str, Any]:
    global _LAST_INDEX_ERROR
    cleaned = "".join(ch for ch in phone.strip() if ch.isdigit())
    if len(cleaned) > 10 and cleaned.startswith("91"):
        cleaned = cleaned[-10:]
    if not cleaned or not _idx_ready("phone"):
        return {
            "field": "phoneNumber",
            "value": phone,
            "mode": "exact",
            "count": 0,
            "results": [],
        }

    target_raw = max(2, limit * DUPLICATE_CAP)
    per_shard_limit = max(2, min(target_raw + 2, 15))
    collected: list[dict[str, Any]] = []
    shard_errors: list[str] = []
    consecutive_errors = 0
    deadline = time.monotonic() + SEARCH_TIME_BUDGET_SECONDS

    for shard_url in REMOTE_INDEXES["phone"]:
        if len(collected) >= target_raw:
            break
        if time.monotonic() >= deadline:
            break
        if consecutive_errors >= MAX_CONSECUTIVE_SHARD_ERRORS and not collected:
            break
        try:
            shard_rows = _query_single_shard_exact(
                shard_url=shard_url,
                column_name="phoneNumber",
                exact_value=cleaned,
                shard_limit=per_shard_limit,
            )
            consecutive_errors = 0
            if shard_rows:
                collected.extend(shard_rows)
        except Exception as exc:
            consecutive_errors += 1
            shard_errors.append(f"{shard_url.split('/')[-1]}: {type(exc).__name__}")

    if shard_errors:
        _LAST_INDEX_ERROR = "; ".join(shard_errors[:3])
        if not collected:
            logger.warning("Phone lookup %s had shard errors: %s", cleaned, _LAST_INDEX_ERROR)

    results = _cap_duplicates(collected, limit=limit)
    return {
        "field": "phoneNumber",
        "value": cleaned,
        "mode": "exact",
        "buckets_queried": HF_BUCKETS,
        "count": len(results),
        "results": results,
    }


def _search_aadhar_index(aadhar: str, limit: int = 10) -> dict[str, Any]:
    global _LAST_INDEX_ERROR
    cleaned = "".join(ch for ch in aadhar.strip() if ch.isdigit())
    if not cleaned or not _idx_ready("aadhar"):
        return {
            "field": "aadharNumber",
            "value": aadhar,
            "mode": "exact",
            "count": 0,
            "results": [],
        }

    target_raw = max(2, limit * DUPLICATE_CAP)
    per_shard_limit = max(2, min(target_raw + 2, 15))
    collected: list[dict[str, Any]] = []
    shard_errors: list[str] = []
    consecutive_errors = 0
    deadline = time.monotonic() + SEARCH_TIME_BUDGET_SECONDS

    for shard_url in REMOTE_INDEXES["aadhar"]:
        if len(collected) >= target_raw:
            break
        if time.monotonic() >= deadline:
            break
        if consecutive_errors >= MAX_CONSECUTIVE_SHARD_ERRORS and not collected:
            break
        try:
            shard_rows = _query_single_shard_exact(
                shard_url=shard_url,
                column_name="aadharNumber",
                exact_value=cleaned,
                shard_limit=per_shard_limit,
            )
            consecutive_errors = 0
            if shard_rows:
                collected.extend(shard_rows)
        except Exception as exc:
            consecutive_errors += 1
            shard_errors.append(f"{shard_url.split('/')[-1]}: {type(exc).__name__}")

    if shard_errors:
        _LAST_INDEX_ERROR = "; ".join(shard_errors[:3])
        if not collected:
            logger.warning("Aadhaar lookup %s had shard errors: %s", cleaned, _LAST_INDEX_ERROR)

    results = _cap_duplicates(collected, limit=limit)
    return {
        "field": "aadharNumber",
        "value": cleaned,
        "mode": "exact",
        "buckets_queried": HF_BUCKETS,
        "count": len(results),
        "results": results,
    }


def _run_field_search(
    field: str,
    value: str,
    mode: str = "exact",
    limit: int = 10,
) -> dict[str, Any]:
    if field not in SEARCH_FIELDS:
        raise ValueError(f"Unsupported search field: {field}")
    if mode not in VALID_MODES:
        raise ValueError(f"Unsupported search mode: {mode}")

    cleaned = value.strip()
    if not cleaned:
        return {"field": field, "value": value, "mode": mode, "count": 0, "results": []}

    if mode == "exact":
        if field == "phoneNumber":
            return _search_phone_index(cleaned, limit=limit)
        if field == "aadharNumber":
            return _search_aadhar_index(cleaned, limit=limit)
        return {"field": field, "value": value, "mode": mode, "count": 0, "results": []}

    if field == "name" or not _idx_ready("phone"):
        return {"field": field, "value": value, "mode": mode, "count": 0, "results": []}

    raw_limit = limit * DUPLICATE_CAP + 20
    pattern = _escape_like_pattern(cleaned)
    sql = (
        f"SELECT * FROM people_phone "
        f"WHERE {field} ILIKE '%{pattern}%' ESCAPE '\\' "
        f"LIMIT {raw_limit}"
    )

    columns, rows = _query_duckdb_with_retry(sql)
    results = _cap_duplicates([dict(zip(columns, r)) for r in rows], limit=limit)
    return {
        "field": field,
        "value": value,
        "mode": mode,
        "count": len(results),
        "results": results,
    }


def _unified_search(q: str, limit: int = 10) -> dict[str, Any]:
    digits = "".join(ch for ch in q.strip() if ch.isdigit())
    if len(digits) < 8:
        return {"query": q.strip(), "searched_fields": [], "count": 0, "results": []}

    if len(digits) == 12:
        res = _search_aadhar_index(digits, limit=limit)
        return {
            "query": digits,
            "searched_fields": ["aadharNumber"],
            "count": res["count"],
            "results": res["results"],
        }

    res = _search_phone_index(digits, limit=limit)
    return {
        "query": digits,
        "searched_fields": ["phoneNumber"],
        "count": res["count"],
        "results": res["results"],
    }


# ── Local Embedded Bot State Store + Asynchronous GitHub Repo Auto-Sync ─────
_state_lock = threading.Lock()
_github_sync_lock = threading.Lock()
_github_timer: threading.Timer | None = None
_LAST_GITHUB_SYNC: str = "Never"


def _github_backup_configured() -> bool:
    return bool(GITHUB_BACKUP_ENABLED and GITHUB_TOKEN and GITHUB_BACKUP_REPO)


def _push_db_to_github_now() -> tuple[bool, str]:
    global _LAST_GITHUB_SYNC
    if not _github_backup_configured():
        return False, "GitHub backup not configured"

    state_dir = os.path.dirname(STATE_DB_PATH) or "/tmp"
    os.makedirs(state_dir, exist_ok=True)
    snapshot_path = f"{STATE_DB_PATH}.gh_snapshot"

    try:
        with _state_lock:
            src_conn = sqlite3.connect(STATE_DB_PATH, check_same_thread=False)
            try:
                if os.path.exists(snapshot_path):
                    os.remove(snapshot_path)
                dst_conn = sqlite3.connect(snapshot_path, check_same_thread=False)
                try:
                    src_conn.backup(dst_conn)
                finally:
                    dst_conn.close()
            finally:
                src_conn.close()

        with open(snapshot_path, "rb") as f:
            encoded_content = base64.b64encode(f.read()).decode("ascii")
    finally:
        if os.path.exists(snapshot_path):
            try:
                os.remove(snapshot_path)
            except Exception:
                pass

    api_url = (
        f"https://api.github.com/repos/{GITHUB_BACKUP_REPO}/contents/{GITHUB_BACKUP_PATH}"
    )
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    sha: str | None = None
    try:
        with httpx.Client(timeout=15.0) as client:
            get_resp = client.get(
                api_url,
                headers=headers,
                params={"ref": GITHUB_BACKUP_BRANCH},
            )
            if get_resp.status_code == 200:
                sha = (get_resp.json() or {}).get("sha")

            payload: dict[str, Any] = {
                "message": f"chore(state): auto-sync bot database [{int(time.time())}]",
                "content": encoded_content,
                "branch": GITHUB_BACKUP_BRANCH,
            }
            if sha:
                payload["sha"] = sha

            put_resp = client.put(api_url, headers=headers, json=payload)
            if put_resp.status_code in {200, 201}:
                _LAST_GITHUB_SYNC = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
                logger.info(
                    "Auto-synced database snapshot to GitHub (%s:%s).",
                    GITHUB_BACKUP_REPO,
                    GITHUB_BACKUP_PATH,
                )
                return True, f"Synced to {GITHUB_BACKUP_REPO}/{GITHUB_BACKUP_PATH}"
            err_msg = f"GitHub API status {put_resp.status_code}: {put_resp.text[:180]}"
            logger.warning("GitHub auto-sync failed: %s", err_msg)
            return False, err_msg
    except Exception as exc:
        logger.warning("GitHub auto-sync error: %s", exc)
        return False, str(exc)


def _restore_db_from_github_if_missing() -> None:
    if not _github_backup_configured():
        return
    if os.path.exists(STATE_DB_PATH) and os.path.getsize(STATE_DB_PATH) > 0:
        return

    api_url = (
        f"https://api.github.com/repos/{GITHUB_BACKUP_REPO}/contents/{GITHUB_BACKUP_PATH}"
    )
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    try:
        with httpx.Client(timeout=15.0) as client:
            resp = client.get(api_url, headers=headers, params={"ref": GITHUB_BACKUP_BRANCH})
            if resp.status_code != 200:
                return
            data = resp.json() or {}
            b64_data = data.get("content")
            if not b64_data:
                return
            raw_bytes = base64.b64decode(b64_data.replace("\n", ""))
            state_dir = os.path.dirname(STATE_DB_PATH) or "/tmp"
            os.makedirs(state_dir, exist_ok=True)
            with _state_lock:
                with open(STATE_DB_PATH, "wb") as f:
                    f.write(raw_bytes)
        logger.info(
            "Restored bot state database from GitHub (%s:%s).",
            GITHUB_BACKUP_REPO,
            GITHUB_BACKUP_PATH,
        )
    except Exception as exc:
        logger.warning("Could not restore state DB from GitHub: %s", exc)


def schedule_github_backup(immediate: bool = False) -> None:
    global _github_timer
    if not _github_backup_configured():
        return

    def _worker() -> None:
        with _github_sync_lock:
            _push_db_to_github_now()

    if immediate:
        t = threading.Thread(target=_worker, name="gh_sync_immediate", daemon=True)
        t.start()
        return

    with _github_sync_lock:
        if _github_timer is not None:
            _github_timer.cancel()
        timer = threading.Timer(GITHUB_BACKUP_DEBOUNCE_SECONDS, _worker)
        timer.daemon = True
        _github_timer = timer
        timer.start()


def _get_state_conn() -> sqlite3.Connection:
    state_dir = os.path.dirname(STATE_DB_PATH) or "/tmp"
    os.makedirs(state_dir, exist_ok=True)
    conn = sqlite3.connect(STATE_DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _init_state_db() -> None:
    _restore_db_from_github_if_missing()
    with _state_lock:
        conn = _get_state_conn()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT DEFAULT '',
                    full_name TEXT DEFAULT '',
                    balance INTEGER NOT NULL DEFAULT 5,
                    premium INTEGER NOT NULL DEFAULT 0,
                    referrals INTEGER NOT NULL DEFAULT 0,
                    verified INTEGER NOT NULL DEFAULT 0,
                    searches_count INTEGER NOT NULL DEFAULT 0,
                    joined_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS banned_users (
                    user_id INTEGER PRIMARY KEY,
                    reason TEXT DEFAULT '',
                    banned_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS protected_targets (
                    target_value TEXT PRIMARY KEY,
                    target_type TEXT NOT NULL,
                    note TEXT DEFAULT '',
                    added_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS force_channels (
                    channel_username TEXT PRIMARY KEY,
                    added_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS redeem_codes (
                    code TEXT PRIMARY KEY,
                    credits INTEGER NOT NULL,
                    limit_total INTEGER NOT NULL,
                    used_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS redeemed_by (
                    user_id INTEGER NOT NULL,
                    code TEXT NOT NULL,
                    PRIMARY KEY (user_id, code)
                );
                CREATE TABLE IF NOT EXISTS bot_config (
                    cfg_key TEXT PRIMARY KEY,
                    cfg_value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS activity_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    user_id INTEGER,
                    username TEXT DEFAULT '',
                    detail TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                );
                """
            )
            cols = {r[1] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
            if "full_name" not in cols:
                conn.execute("ALTER TABLE users ADD COLUMN full_name TEXT DEFAULT ''")
            if "premium" not in cols:
                conn.execute("ALTER TABLE users ADD COLUMN premium INTEGER NOT NULL DEFAULT 0")
            if "referrals" not in cols:
                conn.execute("ALTER TABLE users ADD COLUMN referrals INTEGER NOT NULL DEFAULT 0")

            if DEFAULT_CHANNELS_RAW:
                for ch in DEFAULT_CHANNELS_RAW.split(","):
                    cleaned = ch.strip()
                    if cleaned:
                        if not cleaned.startswith("@"):
                            cleaned = f"@{cleaned}"
                        conn.execute(
                            "INSERT OR IGNORE INTO force_channels (channel_username, added_at) VALUES (?, ?)",
                            (cleaned, int(time.time())),
                        )
            conn.commit()
        finally:
            conn.close()


def state_exec(
    sql: str,
    params: tuple[Any, ...] = (),
    fetch: str | None = None,
    commit: bool = False,
    sync_github: bool = False,
) -> Any:
    with _state_lock:
        conn = _get_state_conn()
        try:
            cur = conn.execute(sql, params)
            if fetch == "one":
                res = cur.fetchone()
            elif fetch == "all":
                res = cur.fetchall()
            else:
                res = cur.rowcount
            if commit:
                conn.commit()
        finally:
            conn.close()
    if commit and sync_github:
        schedule_github_backup()
    return res


# ── Telegram Bot Setup & Resolved Bot Username ───────────────────────────────
bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML") if BOT_TOKEN else None
_RESOLVED_BOT_USERNAME: str = BOT_USERNAME


def _get_bot_username() -> str:
    global _RESOLVED_BOT_USERNAME
    if _RESOLVED_BOT_USERNAME:
        return _RESOLVED_BOT_USERNAME
    if bot is not None:
        try:
            me = bot.get_me()
            if me and me.username:
                _RESOLVED_BOT_USERNAME = me.username.lstrip("@")
                return _RESOLVED_BOT_USERNAME
        except Exception:
            pass
    return ""


def _bot_footer_line() -> str:
    uname = _get_bot_username()
    if uname:
        return f"VIA @{uname}"
    return "VERIFIED SEARCH SERVICE"


# ── Bot State Helpers ────────────────────────────────────────────────────────
def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def is_maintenance_mode() -> bool:
    row = state_exec(
        "SELECT cfg_value FROM bot_config WHERE cfg_key = 'maintenance'",
        fetch="one",
    )
    return bool(row and row["cfg_value"] == "1")


def set_maintenance_mode(enabled: bool) -> None:
    state_exec(
        """INSERT INTO bot_config (cfg_key, cfg_value) VALUES ('maintenance', ?)
           ON CONFLICT(cfg_key) DO UPDATE SET cfg_value = excluded.cfg_value""",
        ("1" if enabled else "0",),
        commit=True,
        sync_github=True,
    )


def get_or_create_user(
    user_id: int,
    username: str = "",
    full_name: str = "",
) -> tuple[dict[str, Any], bool]:
    existing = state_exec("SELECT * FROM users WHERE user_id = ?", (user_id,), fetch="one")
    if existing is None:
        state_exec(
            """INSERT INTO users (user_id, username, full_name, balance, premium, referrals, verified, searches_count, joined_at)
               VALUES (?, ?, ?, ?, 0, 0, 0, 0, ?)""",
            (user_id, username or "", full_name or "", DEFAULT_SIGNUP_CREDITS, int(time.time())),
            commit=True,
            sync_github=True,
        )
        row = state_exec("SELECT * FROM users WHERE user_id = ?", (user_id,), fetch="one")
        return dict(row), True

    updates: list[str] = []
    params: list[Any] = []
    if username and existing["username"] != username:
        updates.append("username = ?")
        params.append(username)
    if full_name and existing["full_name"] != full_name:
        updates.append("full_name = ?")
        params.append(full_name)
    if updates:
        params.append(user_id)
        state_exec(
            f"UPDATE users SET {', '.join(updates)} WHERE user_id = ?",
            tuple(params),
            commit=True,
            sync_github=True,
        )
        refreshed = state_exec("SELECT * FROM users WHERE user_id = ?", (user_id,), fetch="one")
        return dict(refreshed), False

    return dict(existing), False


def set_premium_status(user_id: int, enabled: bool) -> dict[str, Any]:
    get_or_create_user(user_id)
    state_exec(
        "UPDATE users SET premium = ? WHERE user_id = ?",
        (1 if enabled else 0, user_id),
        commit=True,
        sync_github=True,
    )
    row = state_exec("SELECT * FROM users WHERE user_id = ?", (user_id,), fetch="one")
    return dict(row) if row else {}


def update_balance(user_id: int, delta: int) -> int:
    get_or_create_user(user_id)
    state_exec(
        "UPDATE users SET balance = MAX(0, balance + ?) WHERE user_id = ?",
        (delta, user_id),
        commit=True,
        sync_github=True,
    )
    row = state_exec("SELECT balance FROM users WHERE user_id = ?", (user_id,), fetch="one")
    return int(row["balance"]) if row else 0


def increment_search_stat(user_id: int) -> None:
    state_exec(
        "UPDATE users SET searches_count = searches_count + 1 WHERE user_id = ?",
        (user_id,),
        commit=True,
        sync_github=True,
    )


def is_banned(user_id: int) -> tuple[bool, str]:
    if is_admin(user_id):
        return False, ""
    row = state_exec("SELECT reason FROM banned_users WHERE user_id = ?", (user_id,), fetch="one")
    if row:
        return True, row["reason"] or "Policy violation"
    return False, ""


def is_protected_target(value: str) -> tuple[bool, str]:
    digits = "".join(ch for ch in value.strip() if ch.isdigit())
    if len(digits) > 10 and digits.startswith("91"):
        digits = digits[-10:]
    row = state_exec(
        "SELECT note FROM protected_targets WHERE target_value = ?",
        (digits,),
        fetch="one",
    )
    if row:
        return True, row["note"] or "Protected record"
    return False, ""


def get_force_channels() -> list[str]:
    rows = state_exec(
        "SELECT channel_username FROM force_channels ORDER BY added_at ASC",
        fetch="all",
    )
    return [r["channel_username"] for r in rows] if rows else []


def check_user_channels(user_id: int) -> tuple[bool, list[str]]:
    if is_admin(user_id) or bot is None:
        return True, []
    channels = get_force_channels()
    if not channels:
        return True, []

    missing: list[str] = []
    for ch in channels:
        try:
            member = bot.get_chat_member(ch, user_id)
            status = getattr(member, "status", "")
            if status not in {"creator", "administrator", "member", "restricted"}:
                missing.append(ch)
        except Exception as exc:
            err_text = str(exc).lower()
            # If Telegram explicitly reports the user is not a member / left / kicked, require joining
            if "user not found" in err_text or "member list is inaccessible" in err_text:
                missing.append(ch)
            else:
                logger.warning("Channel membership check failed for %s in %s: %s", user_id, ch, exc)
                missing.append(ch)

    if missing:
        state_exec(
            "UPDATE users SET verified = 0 WHERE user_id = ? AND verified != 0",
            (user_id,),
            commit=True,
            sync_github=True,
        )
    return len(missing) == 0, missing


def esc(val: Any) -> str:
    if val is None or str(val).strip() == "":
        return "N/A"
    return str(val).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ── Keyboards (Professional In-Chat Inline Buttons + Clean Reply Menu) ──────
BTN_PHONE_SEARCH = "📱 Phone Lookup"
BTN_AADHAR_SEARCH = "🆔 Aadhaar Lookup"
BTN_PROFILE = "👤 My Profile"
BTN_REDEEM = "🎟 Redeem Code"
BTN_HELP = "📘 Guide"
BTN_ADMIN_MENU = "⚙️ Admin Console"
BTN_CANCEL = "✖ Cancel"


def main_reply_keyboard(user_id: int) -> telebot.types.ReplyKeyboardMarkup:
    kb = telebot.types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    kb.add(
        telebot.types.KeyboardButton(BTN_PHONE_SEARCH),
        telebot.types.KeyboardButton(BTN_AADHAR_SEARCH),
    )
    kb.add(
        telebot.types.KeyboardButton(BTN_PROFILE),
        telebot.types.KeyboardButton(BTN_REDEEM),
    )
    if is_admin(user_id):
        kb.add(
            telebot.types.KeyboardButton(BTN_HELP),
            telebot.types.KeyboardButton(BTN_ADMIN_MENU),
        )
    else:
        kb.add(telebot.types.KeyboardButton(BTN_HELP))
    return kb


def cancel_reply_keyboard() -> telebot.types.ReplyKeyboardMarkup:
    kb = telebot.types.ReplyKeyboardMarkup(resize_keyboard=True, one_time_keyboard=True)
    kb.add(telebot.types.KeyboardButton(BTN_CANCEL))
    return kb


def quick_services_inline(is_user_admin: bool = False) -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        telebot.types.InlineKeyboardButton("📞 Indian Number", callback_data="act:phone"),
        telebot.types.InlineKeyboardButton("🪪 Aadhaar Lookup", callback_data="act:aadhar"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("👤 My Profile", callback_data="act:profile"),
        telebot.types.InlineKeyboardButton("💰 My Credits", callback_data="act:balance"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("🎁 Refer & Earn", callback_data="act:refer"),
        telebot.types.InlineKeyboardButton("👑 Premium", callback_data="act:premium"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("🎟 Redeem Code", callback_data="act:redeem"),
        telebot.types.InlineKeyboardButton("📘 Help", callback_data="act:help"),
    )
    if is_user_admin:
        kb.add(
            telebot.types.InlineKeyboardButton("⚙️ Admin Panel", callback_data="act:admin"),
            telebot.types.InlineKeyboardButton("📡 Ping", callback_data="act:ping"),
        )
    else:
        kb.add(
            telebot.types.InlineKeyboardButton("💬 Contact Admin", callback_data="act:contact_admin"),
        )
    return kb


def force_join_inline(missing_channels: list[str]) -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=1)
    for ch in missing_channels:
        handle = ch.lstrip("@")
        kb.add(
            telebot.types.InlineKeyboardButton(
                f"Join {ch}",
                url=f"https://t.me/{handle}",
            )
        )
    kb.add(
        telebot.types.InlineKeyboardButton(
            "Verify Membership",
            callback_data="act:verify",
        )
    )
    return kb


def admin_inline_menu() -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        telebot.types.InlineKeyboardButton("📊 System Stats", callback_data="adm:stats"),
        telebot.types.InlineKeyboardButton("🧾 Activity Log", callback_data="adm:activity"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("➕ Add Credits", callback_data="adm:ui_addcr"),
        telebot.types.InlineKeyboardButton("➖ Remove Credits", callback_data="adm:ui_remcr"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("👑 Set Premium", callback_data="adm:ui_prem"),
        telebot.types.InlineKeyboardButton("🎟 Gen Code", callback_data="adm:ui_code"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("📢 Channels", callback_data="adm:channels"),
        telebot.types.InlineKeyboardButton("🛡 Protected IDs", callback_data="adm:protected"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("🚫 Ban User", callback_data="adm:ui_ban"),
        telebot.types.InlineKeyboardButton("✅ Unban User", callback_data="adm:ui_unban"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("🛠 Maintenance", callback_data="adm:ui_maint"),
        telebot.types.InlineKeyboardButton("📡 Ping", callback_data="adm:ping"),
    )
    kb.add(
        telebot.types.InlineKeyboardButton("☁️ Sync GitHub DB", callback_data="adm:sync"),
        telebot.types.InlineKeyboardButton("📜 Runtime Logs", callback_data="adm:logs"),
    )
    return kb


# ── Professional Welcome & Profile Card Formatter ───────────────────────────
def format_welcome_card(user: dict[str, Any], admin_flag: bool) -> str:
    uid = user["user_id"]
    uname_raw = (user.get("username") or "").strip()
    uname_disp = f"@{uname_raw}" if uname_raw else "Not set"
    name_disp = (user.get("full_name") or "").strip() or "Member"

    is_prem = bool(user.get("premium")) or admin_flag
    prem_disp = "ACTIVE" if is_prem else "STANDARD"
    credits_disp = "UNLIMITED" if admin_flag else str(user.get("balance", 0))
    refs_disp = str(user.get("referrals", 0))
    searches_disp = str(user.get("searches_count", 0))
    role_disp = "ADMIN" if admin_flag else ("PREMIUM" if user.get("premium") else "USER")

    return (
        f"<b>⚡ INTELLIGENCE SEARCH PORTAL</b>\n"
        f"──────────────────────────────\n"
        f"Welcome, <b>{esc(name_disp)}</b> — precision index lookup across <b>2.5B+</b> records.\n\n"
        f"<b>USER INFORMATION</b>\n"
        f"<pre>"
        f"Username : {esc(uname_disp)}\n"
        f"User ID  : {uid}\n"
        f"Name     : {esc(name_disp)}\n"
        f"Role     : {role_disp}"
        f"</pre>\n"
        f"<b>ACCOUNT INFORMATION</b>\n"
        f"<pre>"
        f"Credits  : {credits_disp}\n"
        f"Tier     : {prem_disp}\n"
        f"Referrals: {refs_disp}\n"
        f"Searches : {searches_disp}"
        f"</pre>\n"
        f"<b>Quick Lookup (tap button or command):</b>\n"
        f"• <code>/phone &lt;10-digit&gt;</code>  |  <code>/aadhaar &lt;12-digit&gt;</code>"
    )


# ── High-Craft Search Report Formatter (Limited Emojis + ASCII + Bot Footer) ─
def format_search_report(
    search_type: str,
    query_value: str,
    results: list[dict[str, Any]],
    elapsed_ms: int,
    remaining_credits: str,
) -> str:
    header = (
        f"<b>🔍 {esc(search_type)} REPORT</b>\n"
        f"<pre>"
        f"TARGET  : {esc(query_value)}\n"
        f"MATCHES : {len(results)}  |  TIME : {elapsed_ms} ms\n"
        f"CREDITS : {esc(remaining_credits)}"
        f"</pre>\n"
    )

    if not results:
        return (
            header
            + "┌──────────────────────────────┐\n"
            + "│  NO MATCHING RECORDS FOUND   │\n"
            + "└──────────────────────────────┘\n"
            + f"<b>{_bot_footer_line()}</b>"
        )

    cards: list[str] = []
    for idx, row in enumerate(results, 1):
        name = esc(row.get("name"))
        father = esc(row.get("fathersName"))
        phone = esc(row.get("phoneNumber"))
        alt_phone = esc(row.get("otherNumber"))
        aadhar = esc(row.get("aadharNumber"))
        address = esc(row.get("address"))
        town = esc(row.get("town"))
        district = esc(row.get("district"))
        state = esc(row.get("state"))
        pincode = esc(row.get("pincode"))
        dataset_bucket = esc(row.get("dataset_bucket") or row.get("source") or HF_BUCKET_ID)

        location_parts = [p for p in (town, district, state) if p != "N/A"]
        location_str = ", ".join(location_parts) if location_parts else "N/A"
        if pincode != "N/A":
            location_str = f"{location_str} ({pincode})"

        linked_list = [
            c["value"]
            for c in (row.get("connected_numbers") or [])
            if c.get("value")
            and c["value"]
            not in {str(row.get("phoneNumber") or ""), str(row.get("aadharNumber") or "")}
        ]
        linked_str = ", ".join(linked_list) if linked_list else alt_phone

        card = (
            f"<b>RECORD [{idx:02d}/{len(results):02d}]</b>\n"
            f"──────────────────────────────\n"
            f"<b>Name</b>      : <code>{name}</code>\n"
            f"<b>Father</b>    : <code>{father}</code>\n"
            f"<b>Mobile</b>    : <code>{phone}</code>\n"
            f"<b>Aadhaar</b>   : <code>{aadhar}</code>\n"
            f"<b>Linked</b>    : <code>{esc(linked_str)}</code>\n"
            f"<b>Region</b>    : <code>{esc(location_str)}</code>\n"
            f"<b>Address</b>   : <code>{address}</code>\n"
            f"<b>Dataset</b>   : <code>{dataset_bucket}</code>"
        )
        cards.append(card)

    body = "\n\n".join(cards)
    footer = f"\n──────────────────────────────\n<b>{_bot_footer_line()}</b>"
    return header + body + footer


# ── Telegram Bot Handlers ────────────────────────────────────────────────────
if bot is not None:

    def _guard_access(user_id: int, chat_id: int) -> bool:
        banned, reason = is_banned(user_id)
        if banned:
            bot.send_message(
                chat_id,
                f"<b>ACCESS RESTRICTED</b>\n"
                f"──────────────────────────────\n"
                f"Your account is suspended.\n"
                f"<b>Reason:</b> <code>{esc(reason)}</code>",
            )
            return False

        if is_maintenance_mode() and not is_admin(user_id):
            bot.send_message(
                chat_id,
                "<b>SYSTEM MAINTENANCE</b>\n"
                "──────────────────────────────\n"
                "The search service is temporarily undergoing maintenance. Please check back shortly.",
            )
            return False

        joined, missing = check_user_channels(user_id)
        if not joined:
            bot.send_message(
                chat_id,
                "<b>CHANNEL VERIFICATION REQUIRED</b>\n"
                "──────────────────────────────\n"
                "Join the required channel(s) below to unlock search access, then tap <b>Verify Membership</b>.",
                reply_markup=force_join_inline(missing),
            )
            return False

        return True

    # ── Core User Commands ───────────────────────────────────────────────────
    @bot.message_handler(commands=["start"])
    def handle_start(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        uname = message.from_user.username or ""
        full_name = (
            f"{message.from_user.first_name or ''} {message.from_user.last_name or ''}".strip()
        )
        user, is_new = get_or_create_user(uid, uname, full_name)

        if is_new:
            log_bot_activity("JOIN", uid, uname, f"joined (id={uid})")
            parts_start = (message.text or "").split(maxsplit=1)
            if len(parts_start) == 2 and parts_start[1].strip().isdigit():
                ref_uid = int(parts_start[1].strip())
                if ref_uid != uid:
                    ref_exists = state_exec("SELECT user_id FROM users WHERE user_id = ?", (ref_uid,), fetch="one")
                    if ref_exists:
                        state_exec(
                            "UPDATE users SET referrals = referrals + 1, balance = balance + 1 WHERE user_id = ?",
                            (ref_uid,),
                            commit=True,
                            sync_github=True,
                        )
                        log_bot_activity("REFERRAL", ref_uid, "", f"referred new user id={uid} (@{uname or 'none'})")
            record_admin_log(f"New user registered: id={uid}, username=@{uname or 'none'}")
            if ADMIN_IDS:
                tag = f"@{uname}" if uname else "N/A"
                for adm in ADMIN_IDS:
                    try:
                        bot.send_message(
                            adm,
                            f"<b>NEW USER REGISTERED</b>\n"
                            f"──────────────────────────────\n"
                            f"<b>User ID</b>  : <code>{uid}</code>\n"
                            f"<b>Username</b> : <code>{esc(tag)}</code>",
                        )
                    except Exception:
                        pass

        if not _guard_access(uid, message.chat.id):
            return

        bot.send_message(
            message.chat.id,
            format_welcome_card(user, is_admin(uid)),
            reply_markup=quick_services_inline(is_admin(uid)),
        )
        bot.send_message(
            message.chat.id,
            "Menu active:",
            reply_markup=main_reply_keyboard(uid),
        )

    @bot.message_handler(commands=["help"])
    def handle_help(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return

        text = (
            "<b>COMMAND & USAGE GUIDE</b>\n"
            "──────────────────────────────\n"
            "<b>1. Phone Number Search</b>\n"
            "   <code>/phone &lt;10-digit-number&gt;</code>\n"
            "   Queries the dedicated mobile index.\n\n"
            "<b>2. Aadhaar Number Search</b>\n"
            "   <code>/aadhaar &lt;12-digit-number&gt;</code>\n"
            "   Queries the dedicated Aadhaar index.\n\n"
            "<b>3. Account & Credits</b>\n"
            "   <code>/profile</code> or <code>/balance</code> — View account & credits\n"
            "   <code>/redeem &lt;CODE&gt;</code> — Claim voucher credits"
        )
        if is_admin(uid):
            text += (
                "\n\n<b>ADMIN COMMANDS</b>\n"
                "──────────────────────────────\n"
                "• <code>/admin</code> — Open Admin Console\n"
                "• <code>/stats</code> — System & user telemetry\n"
                "• <code>/logs [count]</code> — View recent audit logs\n"
                "• <code>/syncdb</code> — Trigger immediate GitHub DB sync\n"
                "• <code>/setpremium &lt;user_id&gt; &lt;on|off&gt;</code>\n"
                "• <code>/addcredits &lt;user_id&gt; &lt;amount&gt;</code>\n"
                "• <code>/removecredits &lt;user_id&gt; &lt;amount&gt;</code>\n"
                "• <code>/gencode &lt;CODE&gt; &lt;CREDITS&gt; &lt;LIMIT&gt;</code>\n"
                "• <code>/protect &lt;number&gt; [note]</code>\n"
                "• <code>/unprotect &lt;number&gt;</code>\n"
                "• <code>/protected</code> — List protected targets\n"
                "• <code>/addchannel &lt;@channel&gt;</code>\n"
                "• <code>/delchannel &lt;@channel&gt;</code>\n"
                "• <code>/channels</code> — List force-join channels\n"
                "• <code>/ban &lt;user_id&gt; [reason]</code>\n"
                "• <code>/unban &lt;user_id&gt;</code>\n"
                "• <code>/broadcast</code> — Send message to active users\n"
                "• <code>/maintenance &lt;on|off&gt;</code>"
            )
        bot.send_message(message.chat.id, text, reply_markup=main_reply_keyboard(uid))

    @bot.message_handler(commands=["profile", "balance"])
    def handle_profile(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return
        full_name = (
            f"{message.from_user.first_name or ''} {message.from_user.last_name or ''}".strip()
        )
        user, _ = get_or_create_user(uid, message.from_user.username or "", full_name)
        bot.send_message(
            message.chat.id,
            format_welcome_card(user, is_admin(uid)),
            reply_markup=quick_services_inline(is_admin(uid)),
        )

    @bot.message_handler(commands=["phone", "num"])
    def cmd_phone_search(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            msg = bot.send_message(
                message.chat.id,
                "<b>PHONE NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>10-digit mobile number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)
            return
        _execute_phone_lookup(uid, message.chat.id, parts[1])

    @bot.message_handler(commands=["aadhaar", "aadhar"])
    def cmd_aadhaar_search(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            msg = bot.send_message(
                message.chat.id,
                "<b>AADHAAR NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>12-digit Aadhaar number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)
            return
        _execute_aadhaar_lookup(uid, message.chat.id, parts[1])

    @bot.message_handler(commands=["redeem"])
    def cmd_redeem(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            msg = bot.send_message(
                message.chat.id,
                "<b>REDEEM VOUCHER CODE</b>\n"
                "──────────────────────────────\n"
                "Enter your redeem code below:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)
            return
        _apply_redeem_code(uid, message.chat.id, parts[1])

    # ── Admin-Only Commands ──────────────────────────────────────────────────
    @bot.message_handler(commands=["admin"])
    def cmd_admin(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        bot.send_message(
            message.chat.id,
            "<b>ADMINISTRATOR CONSOLE</b>\n"
            "──────────────────────────────\n"
            "Restricted to authorized administrators.",
            reply_markup=admin_inline_menu(),
        )

    def _scalar_count(sql: str, params: tuple[Any, ...] = ()) -> int:
        try:
            row = state_exec(sql, params, fetch="one")
            if row is None:
                return 0
            return int(row[0] or 0)
        except Exception:
            return 0

    @bot.message_handler(commands=["ping"])
    def cmd_ping(message: telebot.types.Message) -> None:
        t0 = time.perf_counter()
        _scalar_count("SELECT 1")
        ms = int((time.perf_counter() - t0) * 1000)
        bot.reply_to(
            message,
            f"<b>PONG</b>\n"
            f"──────────────────────────────\n"
            f"<pre>"
            f"LATENCY : {ms} ms\n"
            f"BUCKETS : {len(HF_BUCKETS)} active\n"
            f"STATUS  : ONLINE"
            f"</pre>",
        )

    @bot.message_handler(commands=["activity"])
    def cmd_activity(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        lim = 25
        if len(parts) == 2 and parts[1].strip().isdigit():
            lim = max(1, min(50, int(parts[1].strip())))
        txt = format_activity_logs(limit=lim)
        bot.send_message(
            message.chat.id,
            f"<b>BOT ACTIVITY LOG</b>\n"
            f"──────────────────────────────\n"
            f"<pre>{esc(txt)}</pre>",
        )

    @bot.message_handler(commands=["stats"])
    def cmd_stats(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        try:
            total_users = _scalar_count("SELECT COUNT(*) FROM users")
            total_searches = _scalar_count("SELECT COALESCE(SUM(searches_count), 0) FROM users")
            prem_users = _scalar_count("SELECT COALESCE(SUM(premium), 0) FROM users")
            total_refs = _scalar_count("SELECT COALESCE(SUM(referrals), 0) FROM users")
            banned_cnt = _scalar_count("SELECT COUNT(*) FROM banned_users")
            prot_cnt = _scalar_count("SELECT COUNT(*) FROM protected_targets")
            ch_cnt = _scalar_count("SELECT COUNT(*) FROM force_channels")
            code_cnt = _scalar_count("SELECT COUNT(*) FROM redeem_codes")
            maint = "ON" if is_maintenance_mode() else "OFF"
            gh_status = "ACTIVE" if _github_backup_configured() else "DISABLED"

            bot.send_message(
                message.chat.id,
                f"<b>SYSTEM TELEMETRY</b>\n"
                f"──────────────────────────────\n"
                f"<pre>"
                f"DATASET ROWS    : {TOTAL_RECORDS:,}\n"
                f"BUCKETS         : {len(HF_BUCKETS)}\n"
                f"TOTAL USERS     : {total_users}\n"
                f"PREMIUM USERS   : {prem_users}\n"
                f"TOTAL REFERRALS : {total_refs}\n"
                f"TOTAL QUERIES   : {total_searches}\n"
                f"BANNED USERS    : {banned_cnt}\n"
                f"PROTECTED IDs   : {prot_cnt}\n"
                f"FORCE CHANNELS  : {ch_cnt}\n"
                f"REDEEM CODES    : {code_cnt}\n"
                f"GITHUB BACKUP   : {gh_status}\n"
                f"LAST GH SYNC    : {_LAST_GITHUB_SYNC}\n"
                f"MAINTENANCE     : {maint}"
                f"</pre>",
            )
        except Exception as exc:
            logger.exception("cmd_stats failed")
            bot.reply_to(message, f"Failed to load stats: <code>{esc(str(exc))}</code>")

    @bot.message_handler(commands=["logs"])
    def cmd_logs(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        count = 20
        if len(parts) == 2 and parts[1].strip().isdigit():
            count = max(1, min(60, int(parts[1].strip())))
        lines = get_recent_logs(count)
        if not lines:
            bot.reply_to(message, "No log entries recorded yet.")
            return
        formatted = "\n".join(esc(line[-180:]) for line in lines)
        bot.send_message(
            message.chat.id,
            f"<b>RECENT SYSTEM LOGS ({len(lines)})</b>\n"
            f"──────────────────────────────\n"
            f"<pre>{formatted}</pre>",
        )

    @bot.message_handler(commands=["syncdb"])
    def cmd_syncdb(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        ok, info = _push_db_to_github_now()
        record_admin_log(f"Manual DB sync by admin {message.from_user.id}: ok={ok}, info={info}")
        bot.reply_to(
            message,
            f"<b>GITHUB DB SYNC</b>\n"
            f"──────────────────────────────\n"
            f"<b>Status</b> : <code>{'SUCCESS' if ok else 'FAILED'}</code>\n"
            f"<b>Detail</b> : <code>{esc(info)}</code>",
        )

    @bot.message_handler(commands=["setpremium"])
    def cmd_setpremium(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or parts[2].lower() not in {"on", "off", "1", "0"}:
            bot.reply_to(message, "Usage: <code>/setpremium &lt;user_id&gt; &lt;on|off&gt;</code>")
            return
        target_uid = int(parts[1])
        enabled = parts[2].lower() in {"on", "1"}
        set_premium_status(target_uid, enabled)
        record_admin_log(f"Admin {message.from_user.id} set premium={enabled} for user {target_uid}")
        bot.reply_to(
            message,
            f"<b>PREMIUM STATUS UPDATED</b>\n"
            f"──────────────────────────────\n"
            f"<b>User ID</b> : <code>{target_uid}</code>\n"
            f"<b>Premium</b> : <code>{'ACTIVE' if enabled else 'STANDARD'}</code>",
        )

    @bot.message_handler(commands=["addcredits"])
    def cmd_addcredits(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].lstrip("-").isdigit():
            bot.reply_to(message, "Usage: <code>/addcredits &lt;user_id&gt; &lt;amount&gt;</code>")
            return
        target_uid = int(parts[1])
        amount = int(parts[2])
        new_bal = update_balance(target_uid, amount)
        record_admin_log(f"Admin {message.from_user.id} adjusted credits for {target_uid} by {amount:+d}")
        bot.reply_to(
            message,
            f"<b>CREDITS UPDATED</b>\n"
            f"──────────────────────────────\n"
            f"<b>User ID</b>     : <code>{target_uid}</code>\n"
            f"<b>Adjustment</b>  : <code>{amount:+d}</code>\n"
            f"<b>New Balance</b> : <code>{new_bal}</code>",
        )

    @bot.message_handler(commands=["removecredits"])
    def cmd_removecredits(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
            bot.reply_to(message, "Usage: <code>/removecredits &lt;user_id&gt; &lt;amount&gt;</code>")
            return
        target_uid = int(parts[1])
        amount = int(parts[2])
        new_bal = update_balance(target_uid, -amount)
        record_admin_log(f"Admin {message.from_user.id} removed {amount} credits from {target_uid}")
        bot.reply_to(
            message,
            f"<b>CREDITS DEDUCTED</b>\n"
            f"──────────────────────────────\n"
            f"<b>User ID</b>     : <code>{target_uid}</code>\n"
            f"<b>Deducted</b>    : <code>-{amount}</code>\n"
            f"<b>New Balance</b> : <code>{new_bal}</code>",
        )

    @bot.message_handler(commands=["gencode"])
    def cmd_gencode(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
            bot.reply_to(message, "Usage: <code>/gencode &lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;</code>")
            return
        code = parts[1].upper()
        credits = int(parts[2])
        limit_total = int(parts[3])
        if credits <= 0 or limit_total <= 0:
            bot.reply_to(message, "Credits and max uses must be positive integers.")
            return
        state_exec(
            """INSERT INTO redeem_codes (code, credits, limit_total, used_count)
               VALUES (?, ?, ?, 0)
               ON CONFLICT(code) DO UPDATE SET
                 credits = excluded.credits,
                 limit_total = excluded.limit_total,
                 used_count = 0""",
            (code, credits, limit_total),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} created code {code} ({credits} cr, {limit_total} uses)")
        bot.reply_to(
            message,
            f"<b>VOUCHER CREATED</b>\n"
            f"──────────────────────────────\n"
            f"<b>Code</b>    : <code>{esc(code)}</code>\n"
            f"<b>Credits</b> : <code>{credits}</code>\n"
            f"<b>Uses</b>    : <code>{limit_total}</code>",
        )

    @bot.message_handler(commands=["protect"])
    def cmd_protect(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=2)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: <code>/protect &lt;phone_or_aadhaar&gt; [note]</code>")
            return
        digits = "".join(ch for ch in parts[1] if ch.isdigit())
        if len(digits) > 10 and digits.startswith("91"):
            digits = digits[-10:]
        if len(digits) not in {10, 12}:
            bot.reply_to(message, "Provide a valid 10-digit mobile number or 12-digit Aadhaar number.")
            return
        target_type = "AADHAAR" if len(digits) == 12 else "PHONE"
        note = parts[2].strip() if len(parts) > 2 else "Protected by administrator"
        state_exec(
            """INSERT INTO protected_targets (target_value, target_type, note, added_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(target_value) DO UPDATE SET note = excluded.note""",
            (digits, target_type, note, int(time.time())),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} protected {target_type} target")
        bot.reply_to(
            message,
            f"<b>TARGET PROTECTED</b>\n"
            f"──────────────────────────────\n"
            f"<b>Type</b>   : <code>{target_type}</code>\n"
            f"<b>Target</b> : <code>{digits}</code>\n"
            f"<b>Note</b>   : <code>{esc(note)}</code>",
        )

    @bot.message_handler(commands=["unprotect"])
    def cmd_unprotect(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: <code>/unprotect &lt;phone_or_aadhaar&gt;</code>")
            return
        digits = "".join(ch for ch in parts[1] if ch.isdigit())
        if len(digits) > 10 and digits.startswith("91"):
            digits = digits[-10:]
        removed = state_exec(
            "DELETE FROM protected_targets WHERE target_value = ?",
            (digits,),
            commit=True,
            sync_github=True,
        )
        if removed:
            record_admin_log(f"Admin {message.from_user.id} unprotected a target")
            bot.reply_to(message, f"Removed <code>{digits}</code> from protected list.")
        else:
            bot.reply_to(message, f"Target <code>{digits}</code> was not in protected list.")

    @bot.message_handler(commands=["protected"])
    def cmd_list_protected(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        rows = state_exec(
            "SELECT target_value, target_type, note FROM protected_targets ORDER BY added_at DESC LIMIT 50",
            fetch="all",
        )
        if not rows:
            bot.reply_to(message, "No protected numbers or Aadhaar IDs configured.")
            return
        lines = [
            f"• <code>{r['target_value']}</code> [{r['target_type']}] — {esc(r['note'])}"
            for r in rows
        ]
        bot.reply_to(
            message,
            "<b>PROTECTED TARGETS</b>\n"
            "──────────────────────────────\n" + "\n".join(lines),
        )

    @bot.message_handler(commands=["addchannel"])
    def cmd_addchannel(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: <code>/addchannel @ChannelUsername</code>")
            return
        ch = parts[1].strip()
        if not ch.startswith("@"):
            ch = f"@{ch}"
        if " " in ch or len(ch) < 3:
            bot.reply_to(message, "Invalid channel username format.")
            return
        state_exec(
            "INSERT OR IGNORE INTO force_channels (channel_username, added_at) VALUES (?, ?)",
            (ch, int(time.time())),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} added force channel {ch}")
        bot.reply_to(message, f"Force-join channel added: <code>{esc(ch)}</code>")

    @bot.message_handler(commands=["delchannel"])
    def cmd_delchannel(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: <code>/delchannel @ChannelUsername</code>")
            return
        ch = parts[1].strip()
        if not ch.startswith("@"):
            ch = f"@{ch}"
        removed = state_exec(
            "DELETE FROM force_channels WHERE channel_username = ?",
            (ch,),
            commit=True,
            sync_github=True,
        )
        if removed:
            record_admin_log(f"Admin {message.from_user.id} removed force channel {ch}")
            bot.reply_to(message, f"Removed force-join channel: <code>{esc(ch)}</code>")
        else:
            bot.reply_to(message, f"Channel <code>{esc(ch)}</code> not found.")

    @bot.message_handler(commands=["channels"])
    def cmd_list_channels(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        channels = get_force_channels()
        if not channels:
            bot.reply_to(message, "No force-join channels configured.")
            return
        lines = [f"• <code>{esc(ch)}</code>" for ch in channels]
        bot.reply_to(
            message,
            "<b>ACTIVE FORCE-JOIN CHANNELS</b>\n"
            "──────────────────────────────\n" + "\n".join(lines),
        )

    @bot.message_handler(commands=["ban"])
    def cmd_ban(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=2)
        if len(parts) < 2 or not parts[1].isdigit():
            bot.reply_to(message, "Usage: <code>/ban &lt;user_id&gt; [reason]</code>")
            return
        target_uid = int(parts[1])
        if is_admin(target_uid):
            bot.reply_to(message, "Cannot ban an administrator.")
            return
        reason = parts[2].strip() if len(parts) > 2 else "Administrative action"
        state_exec(
            """INSERT INTO banned_users (user_id, reason, banned_at)
               VALUES (?, ?, ?)
               ON CONFLICT(user_id) DO UPDATE SET reason = excluded.reason, banned_at = excluded.banned_at""",
            (target_uid, reason, int(time.time())),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} banned user {target_uid}: {reason}")
        bot.reply_to(
            message,
            f"<b>USER BANNED</b>\n"
            f"──────────────────────────────\n"
            f"<b>User ID</b> : <code>{target_uid}</code>\n"
            f"<b>Reason</b>  : <code>{esc(reason)}</code>",
        )

    @bot.message_handler(commands=["unban"])
    def cmd_unban(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or not parts[1].isdigit():
            bot.reply_to(message, "Usage: <code>/unban &lt;user_id&gt;</code>")
            return
        target_uid = int(parts[1])
        state_exec(
            "DELETE FROM banned_users WHERE user_id = ?",
            (target_uid,),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} unbanned user {target_uid}")
        bot.reply_to(message, f"User <code>{target_uid}</code> has been unbanned.")

    @bot.message_handler(commands=["maintenance"])
    def cmd_maintenance(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or parts[1].strip().lower() not in {"on", "off"}:
            bot.reply_to(message, "Usage: <code>/maintenance &lt;on|off&gt;</code>")
            return
        enabled = parts[1].strip().lower() == "on"
        set_maintenance_mode(enabled)
        record_admin_log(f"Admin {message.from_user.id} set maintenance={enabled}")
        bot.reply_to(message, f"Maintenance mode set to: <b>{'ON' if enabled else 'OFF'}</b>")

    @bot.message_handler(commands=["broadcast"])
    def cmd_broadcast(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        msg = bot.send_message(
            message.chat.id,
            "<b>BROADCAST DISPATCH</b>\n"
            "──────────────────────────────\n"
            "Send the message you want to broadcast to active users (or tap <b>Cancel</b>):",
            reply_markup=cancel_reply_keyboard(),
        )
        bot.register_next_step_handler(msg, _step_broadcast)

    def _step_broadcast(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        if (message.text or "").strip() == BTN_CANCEL:
            bot.send_message(message.chat.id, "Broadcast cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        rows = state_exec(
            "SELECT user_id FROM users WHERE user_id NOT IN (SELECT user_id FROM banned_users)",
            fetch="all",
        )
        targets = [r["user_id"] for r in rows] if rows else []
        sent = 0
        failed = 0
        for target_id in targets:
            try:
                bot.copy_message(target_id, message.chat.id, message.message_id)
                sent += 1
            except Exception:
                failed += 1
        record_admin_log(f"Admin {uid} broadcast sent={sent}, failed={failed}")
        bot.send_message(
            message.chat.id,
            f"<b>BROADCAST COMPLETE</b>\n"
            f"──────────────────────────────\n"
            f"<b>Delivered</b> : <code>{sent}</code>\n"
            f"<b>Failed</b>    : <code>{failed}</code>",
            reply_markup=main_reply_keyboard(uid),
        )

    # ── In-Chat Inline Button Callbacks (Strict Admin Guard) ──────────────────
    @bot.callback_query_handler(func=lambda call: True)
    def handle_callbacks(call: telebot.types.CallbackQuery) -> None:
        uid = call.from_user.id
        chat_id = call.message.chat.id
        data = call.data or ""

        if data == "act:verify":
            joined, missing = check_user_channels(uid)
            if not joined:
                bot.answer_callback_query(
                    call.id,
                    "Please join all required channels before verifying.",
                    show_alert=True,
                )
                return
            state_exec(
                "UPDATE users SET verified = 1 WHERE user_id = ?",
                (uid,),
                commit=True,
                sync_github=True,
            )
            bot.answer_callback_query(call.id, "Membership verified.")
            try:
                bot.edit_message_text(
                    "<b>VERIFICATION COMPLETE</b>\n"
                    "──────────────────────────────\n"
                    "Your access is now active. Use the menu below to begin.",
                    chat_id,
                    call.message.message_id,
                )
            except Exception:
                pass
            bot.send_message(chat_id, "Main Menu:", reply_markup=main_reply_keyboard(uid))
            return

        if not _guard_access(uid, chat_id):
            bot.answer_callback_query(call.id)
            return

        # Reject admin callbacks for non-admin users silently
        if data.startswith("adm:") or data == "act:admin":
            if not is_admin(uid):
                bot.answer_callback_query(call.id, "Restricted to administrators.", show_alert=True)
                return

        bot.answer_callback_query(call.id)

        if data == "act:phone":
            msg = bot.send_message(
                chat_id,
                "<b>PHONE NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>10-digit mobile number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)

        elif data == "act:aadhar":
            msg = bot.send_message(
                chat_id,
                "<b>AADHAAR NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>12-digit Aadhaar number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)

        elif data == "act:profile" or data == "act:balance":
            full_name = (
                f"{call.from_user.first_name or ''} {call.from_user.last_name or ''}".strip()
            )
            user, _ = get_or_create_user(uid, call.from_user.username or "", full_name)
            bot.send_message(
                chat_id,
                format_welcome_card(user, is_admin(uid)),
                reply_markup=quick_services_inline(is_admin(uid)),
            )

        elif data == "act:redeem":
            msg = bot.send_message(
                chat_id,
                "<b>REDEEM VOUCHER CODE</b>\n"
                "──────────────────────────────\n"
                "Enter your redeem code below:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)

        elif data == "act:help":
            handle_help(call.message)

        elif data == "act:admin" and is_admin(uid):
            bot.send_message(
                chat_id,
                "<b>ADMINISTRATOR CONSOLE</b>\n"
                "──────────────────────────────\n"
                "Restricted to authorized administrators.",
                reply_markup=admin_inline_menu(),
            )

        elif data == "adm:stats" and is_admin(uid):
            cmd_stats(call.message)

        elif data == "adm:logs" and is_admin(uid):
            lines = get_recent_logs(20)
            formatted = "\n".join(esc(line[-180:]) for line in lines) if lines else "No logs yet."
            bot.send_message(
                chat_id,
                f"<b>AUDIT LOGS</b>\n"
                f"──────────────────────────────\n"
                f"<pre>{formatted}</pre>",
            )

        elif data == "adm:sync" and is_admin(uid):
            ok, info = _push_db_to_github_now()
            bot.send_message(
                chat_id,
                f"<b>GITHUB DB SYNC</b>\n"
                f"──────────────────────────────\n"
                f"<b>Status</b> : <code>{'SUCCESS' if ok else 'FAILED'}</code>\n"
                f"<b>Detail</b> : <code>{esc(info)}</code>",
            )

        elif data == "adm:channels" and is_admin(uid):
            channels = get_force_channels()
            ch_list = (
                "\n".join(f"• <code>{esc(c)}</code>" for c in channels)
                if channels
                else "• None configured"
            )
            bot.send_message(
                chat_id,
                f"<b>FORCE-JOIN CHANNELS</b>\n"
                f"──────────────────────────────\n"
                f"{ch_list}\n\n"
                f"<code>/addchannel @Channel</code> | <code>/delchannel @Channel</code>",
            )

        elif data == "adm:protected" and is_admin(uid):
            rows = state_exec(
                "SELECT target_value, target_type, note FROM protected_targets ORDER BY added_at DESC LIMIT 25",
                fetch="all",
            )
            p_list = (
                "\n".join(f"• <code>{r['target_value']}</code> [{r['target_type']}]" for r in rows)
                if rows
                else "• None configured"
            )
            bot.send_message(
                chat_id,
                f"<b>PROTECTED TARGETS</b>\n"
                f"──────────────────────────────\n"
                f"{p_list}\n\n"
                f"<code>/protect &lt;number&gt; [note]</code> | <code>/unprotect &lt;number&gt;</code>",
            )

        elif data == "act:refer":
            b_uname = _get_bot_username()
            ref_link = f"https://t.me/{b_uname}?start={uid}" if b_uname else f"User ID: <code>{uid}</code>"
            u_rec, _ = get_or_create_user(uid)
            bot.send_message(
                chat_id,
                f"<b>REFER & EARN</b>\n"
                f"──────────────────────────────\n"
                f"<b>Total Referrals</b> : <code>{u_rec.get('referrals', 0)}</code>\n"
                f"<b>Invite Link</b>     : <code>{esc(ref_link)}</code>",
            )

        elif data == "act:premium":
            u_rec, _ = get_or_create_user(uid)
            tier = "ACTIVE" if (u_rec.get("premium") or is_admin(uid)) else "STANDARD"
            bot.send_message(
                chat_id,
                f"<b>PREMIUM MEMBERSHIP</b>\n"
                f"──────────────────────────────\n"
                f"<b>Current Tier</b> : <code>{tier}</code>\n"
                f"Contact an administrator to upgrade or manage credits.",
            )

        elif data == "act:contact_admin":
            bot.send_message(
                chat_id,
                "<b>CONTACT ADMINISTRATOR</b>\n"
                "──────────────────────────────\n"
                "Use <b>🎟 Redeem Code</b> if you have a voucher or reach out to your bot administrator.",
            )

        elif data in {"act:ping", "adm:ping"}:
            t0 = time.perf_counter()
            state_exec("SELECT 1", fetch="one")
            ms = int((time.perf_counter() - t0) * 1000)
            bot.send_message(
                chat_id,
                f"<b>PONG</b>\n"
                f"──────────────────────────────\n"
                f"<pre>"
                f"LATENCY : {ms} ms\n"
                f"BUCKETS : {', '.join(HF_BUCKETS)}\n"
                f"STATUS  : ONLINE"
                f"</pre>",
            )

        elif data == "adm:activity" and is_admin(uid):
            txt = format_activity_logs(limit=25)
            bot.send_message(
                chat_id,
                f"<b>BOT ACTIVITY LOG</b>\n"
                f"──────────────────────────────\n"
                f"<pre>{esc(txt)}</pre>",
            )

        elif data == "adm:ui_addcr" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>ADD USER CREDITS</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;user_id&gt; &lt;amount&gt;</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_add_credits)

        elif data == "adm:ui_remcr" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>REMOVE USER CREDITS</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;user_id&gt; &lt;amount&gt;</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_rem_credits)

        elif data == "adm:ui_prem" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>SET PREMIUM STATUS</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;user_id&gt; &lt;on|off&gt;</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_set_prem)

        elif data == "adm:ui_code" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>GENERATE VOUCHER CODE</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_gen_code)

        elif data == "adm:ui_ban" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>BAN USER</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;user_id&gt; [reason]</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_ban)

        elif data == "adm:ui_unban" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                "<b>UNBAN USER</b>\n"
                "──────────────────────────────\n"
                "Send: <code>&lt;user_id&gt;</code>",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_unban)

        elif data == "adm:ui_maint" and is_admin(uid):
            next_state = not is_maintenance_mode()
            set_maintenance_mode(next_state)
            record_admin_log(f"Admin {uid} toggled maintenance={next_state}")
            bot.send_message(
                chat_id,
                f"Maintenance mode set to: <b>{'ON' if next_state else 'OFF'}</b>",
                reply_markup=admin_inline_menu(),
            )

    # ── Step Handlers & Core Lookup Execution ────────────────────────────────
    def _step_adm_add_credits(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].lstrip("-").isdigit():
            bot.send_message(message.chat.id, "Invalid format. Expected: <code>&lt;user_id&gt; &lt;amount&gt;</code>", reply_markup=admin_inline_menu())
            return
        new_bal = update_balance(int(parts[0]), int(parts[1]))
        bot.send_message(message.chat.id, f"Updated user <code>{parts[0]}</code> balance -> <code>{new_bal}</code>", reply_markup=admin_inline_menu())

    def _step_adm_rem_credits(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            bot.send_message(message.chat.id, "Invalid format. Expected: <code>&lt;user_id&gt; &lt;amount&gt;</code>", reply_markup=admin_inline_menu())
            return
        new_bal = update_balance(int(parts[0]), -int(parts[1]))
        bot.send_message(message.chat.id, f"Deducted <code>{parts[1]}</code> from <code>{parts[0]}</code> -> balance <code>{new_bal}</code>", reply_markup=admin_inline_menu())

    def _step_adm_set_prem(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or parts[1].lower() not in {"on", "off", "1", "0"}:
            bot.send_message(message.chat.id, "Invalid format. Expected: <code>&lt;user_id&gt; &lt;on|off&gt;</code>", reply_markup=admin_inline_menu())
            return
        en = parts[1].lower() in {"on", "1"}
        set_premium_status(int(parts[0]), en)
        bot.send_message(message.chat.id, f"User <code>{parts[0]}</code> premium -> <code>{'ACTIVE' if en else 'STANDARD'}</code>", reply_markup=admin_inline_menu())

    def _step_adm_gen_code(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
            bot.send_message(message.chat.id, "Invalid format. Expected: <code>&lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;</code>", reply_markup=admin_inline_menu())
            return
        code = parts[0].upper()
        credits = int(parts[1])
        lim = int(parts[2])
        state_exec(
            "INSERT INTO redeem_codes (code, credits, limit_total, used_count) VALUES (?, ?, ?, 0) ON CONFLICT(code) DO UPDATE SET credits = excluded.credits, limit_total = excluded.limit_total, used_count = 0",
            (code, credits, lim),
            commit=True,
            sync_github=True,
        )
        bot.send_message(message.chat.id, f"Voucher <code>{esc(code)}</code> created (+{credits} cr, {lim} uses).", reply_markup=admin_inline_menu())

    def _step_adm_ban(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split(maxsplit=1)
        if not parts[0].isdigit() or is_admin(int(parts[0])):
            bot.send_message(message.chat.id, "Invalid user ID.", reply_markup=admin_inline_menu())
            return
        reason = parts[1].strip() if len(parts) > 1 else "Administrative action"
        state_exec(
            "INSERT INTO banned_users (user_id, reason, banned_at) VALUES (?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET reason = excluded.reason, banned_at = excluded.banned_at",
            (int(parts[0]), reason, int(time.time())),
            commit=True,
            sync_github=True,
        )
        bot.send_message(message.chat.id, f"Banned user <code>{parts[0]}</code>.", reply_markup=admin_inline_menu())

    def _step_adm_unban(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not is_admin(uid):
            return
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "Cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        if not txt.isdigit():
            bot.send_message(message.chat.id, "Send a valid numeric user ID.", reply_markup=admin_inline_menu())
            return
        state_exec("DELETE FROM banned_users WHERE user_id = ?", (int(txt),), commit=True, sync_github=True)
        bot.send_message(message.chat.id, f"Unbanned user <code>{txt}</code>.", reply_markup=admin_inline_menu())

    def _step_phone_search(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "Operation cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        _execute_phone_lookup(uid, message.chat.id, text)

    def _step_aadhaar_search(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "Operation cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        _execute_aadhaar_lookup(uid, message.chat.id, text)

    def _step_redeem_code(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "Operation cancelled.", reply_markup=main_reply_keyboard(uid))
            return
        _apply_redeem_code(uid, message.chat.id, text)

    def _apply_redeem_code(uid: int, chat_id: int, raw_code: str) -> None:
        code = raw_code.strip().upper()
        already = state_exec(
            "SELECT 1 FROM redeemed_by WHERE user_id = ? AND code = ?",
            (uid, code),
            fetch="one",
        )
        if already:
            bot.send_message(
                chat_id,
                "<b>VOUCHER ALREADY CLAIMED</b>\n"
                "──────────────────────────────\n"
                "You have already redeemed this code.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        row = state_exec(
            "SELECT code, credits, limit_total, used_count FROM redeem_codes WHERE code = ?",
            (code,),
            fetch="one",
        )
        if not row:
            bot.send_message(
                chat_id,
                "<b>INVALID VOUCHER CODE</b>\n"
                "──────────────────────────────\n"
                "The entered code does not exist.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        if row["used_count"] >= row["limit_total"]:
            bot.send_message(
                chat_id,
                "<b>VOUCHER EXPIRED</b>\n"
                "──────────────────────────────\n"
                "This code has reached its maximum redemption limit.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        state_exec(
            "UPDATE redeem_codes SET used_count = used_count + 1 WHERE code = ?",
            (code,),
            commit=True,
        )
        state_exec(
            "INSERT INTO redeemed_by (user_id, code) VALUES (?, ?)",
            (uid, code),
            commit=True,
        )
        new_bal = update_balance(uid, int(row["credits"]))
        bal_str = "UNLIMITED" if is_admin(uid) else str(new_bal)

        bot.send_message(
            chat_id,
            f"<b>VOUCHER REDEEMED</b>\n"
            f"──────────────────────────────\n"
            f"<pre>"
            f"CODE        : {esc(code)}\n"
            f"ADDED       : +{row['credits']} CREDITS\n"
            f"NEW BALANCE : {bal_str}"
            f"</pre>",
            reply_markup=main_reply_keyboard(uid),
        )

    def _execute_phone_lookup(uid: int, chat_id: int, raw_input: str) -> None:
        if not _guard_access(uid, chat_id):
            return

        digits = "".join(ch for ch in raw_input.strip() if ch.isdigit())
        if len(digits) > 10 and digits.startswith("91"):
            digits = digits[-10:]

        if len(digits) != 10:
            bot.send_message(
                chat_id,
                "<b>INVALID MOBILE NUMBER</b>\n"
                "──────────────────────────────\n"
                "Provide a valid <b>10-digit</b> mobile number (e.g., <code>9876543210</code>).",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        protected, _ = is_protected_target(digits)
        if protected and not is_admin(uid):
            bot.send_message(
                chat_id,
                "<b>PROTECTED RECORD</b>\n"
                "──────────────────────────────\n"
                "Queries on this number are restricted by policy.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        user, _ = get_or_create_user(uid)
        if not is_admin(uid) and user["balance"] < 1:
            bot.send_message(
                chat_id,
                "<b>INSUFFICIENT CREDITS</b>\n"
                "──────────────────────────────\n"
                "You need at least <b>1 credit</b> to run a lookup. Use <b>Redeem Code</b> to add credits.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        status_msg = bot.send_message(
            chat_id,
            f"<code>[QUERYING PHONE INDEX: {digits} ...]</code>",
        )
        t0 = time.perf_counter()
        try:
            res = _search_phone_index(digits, limit=TG_RESULTS_LIMIT)
        except Exception as exc:
            global _LAST_INDEX_ERROR
            _LAST_INDEX_ERROR = f"{type(exc).__name__}: {str(exc)[:220]}"
            logger.exception("Phone index query failed for %s", digits)
            err_detail = f"\n<b>Reason:</b> <code>{esc(_LAST_INDEX_ERROR)}</code>" if is_admin(uid) else ""
            bot.edit_message_text(
                f"<b>QUERY FAILED</b>\n──────────────────────────────\nAn internal error occurred while querying the index.{err_detail}",
                chat_id,
                status_msg.message_id,
            )
            return

        elapsed_ms = int((time.perf_counter() - t0) * 1000)
        results = res.get("results") or []

        if results and not is_admin(uid):
            rem = str(update_balance(uid, -1))
        else:
            rem = "UNLIMITED" if is_admin(uid) else str(user["balance"])

        increment_search_stat(uid)
        u_meta = state_exec("SELECT username FROM users WHERE user_id = ?", (uid,), fetch="one")
        u_name_log = (u_meta["username"] if u_meta else "") or ""
        log_bot_activity("SEARCH_PHONE", uid, u_name_log, f"searched phone {digits} ({len(results)} matches)")
        report = format_search_report("MOBILE NUMBER", digits, results, elapsed_ms, rem)

        try:
            bot.edit_message_text(report, chat_id, status_msg.message_id)
        except Exception:
            bot.send_message(chat_id, report)

        bot.send_message(
            chat_id,
            "Ready for next query:",
            reply_markup=main_reply_keyboard(uid),
        )

    def _execute_aadhaar_lookup(uid: int, chat_id: int, raw_input: str) -> None:
        if not _guard_access(uid, chat_id):
            return

        digits = "".join(ch for ch in raw_input.strip() if ch.isdigit())
        if len(digits) != 12:
            bot.send_message(
                chat_id,
                "<b>INVALID AADHAAR NUMBER</b>\n"
                "──────────────────────────────\n"
                "Provide a valid <b>12-digit</b> Aadhaar number (e.g., <code>123456789012</code>).",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        protected, _ = is_protected_target(digits)
        if protected and not is_admin(uid):
            bot.send_message(
                chat_id,
                "<b>PROTECTED RECORD</b>\n"
                "──────────────────────────────\n"
                "Queries on this Aadhaar number are restricted by policy.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        user, _ = get_or_create_user(uid)
        if not is_admin(uid) and user["balance"] < 1:
            bot.send_message(
                chat_id,
                "<b>INSUFFICIENT CREDITS</b>\n"
                "──────────────────────────────\n"
                "You need at least <b>1 credit</b> to run a lookup. Use <b>Redeem Code</b> to add credits.",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        status_msg = bot.send_message(
            chat_id,
            f"<code>[QUERYING AADHAAR INDEX: {digits} ...]</code>",
        )
        t0 = time.perf_counter()
        try:
            res = _search_aadhar_index(digits, limit=TG_RESULTS_LIMIT)
        except Exception as exc:
            _LAST_INDEX_ERROR = f"{type(exc).__name__}: {str(exc)[:220]}"
            logger.exception("Aadhaar index query failed")
            err_detail = f"\n<b>Reason:</b> <code>{esc(_LAST_INDEX_ERROR)}</code>" if is_admin(uid) else ""
            bot.edit_message_text(
                f"<b>QUERY FAILED</b>\n──────────────────────────────\nAn internal error occurred while querying the index.{err_detail}",
                chat_id,
                status_msg.message_id,
            )
            return

        elapsed_ms = int((time.perf_counter() - t0) * 1000)
        results = res.get("results") or []

        if results and not is_admin(uid):
            rem = str(update_balance(uid, -1))
        else:
            rem = "UNLIMITED" if is_admin(uid) else str(user["balance"])

        increment_search_stat(uid)
        report = format_search_report("AADHAAR NUMBER", digits, results, elapsed_ms, rem)

        try:
            bot.edit_message_text(report, chat_id, status_msg.message_id)
        except Exception:
            bot.send_message(chat_id, report)

        bot.send_message(
            chat_id,
            "Ready for next query:",
            reply_markup=main_reply_keyboard(uid),
        )

    # ── Reply Keyboard Router ────────────────────────────────────────────────
    @bot.message_handler(func=lambda m: True)
    def handle_text_menu(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        text = (message.text or "").strip()

        if text == BTN_CANCEL:
            bot.send_message(message.chat.id, "Ready.", reply_markup=main_reply_keyboard(uid))
            return

        if not _guard_access(uid, message.chat.id):
            return

        if text == BTN_PHONE_SEARCH:
            msg = bot.send_message(
                message.chat.id,
                "<b>PHONE NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>10-digit mobile number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)

        elif text == BTN_AADHAR_SEARCH:
            msg = bot.send_message(
                message.chat.id,
                "<b>AADHAAR NUMBER LOOKUP</b>\n"
                "──────────────────────────────\n"
                "Enter the <b>12-digit Aadhaar number</b> to query:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)

        elif text == BTN_PROFILE:
            handle_profile(message)

        elif text == BTN_REDEEM:
            msg = bot.send_message(
                message.chat.id,
                "<b>REDEEM VOUCHER CODE</b>\n"
                "──────────────────────────────\n"
                "Enter your redeem code below:",
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)

        elif text == BTN_HELP:
            handle_help(message)

        elif text == BTN_ADMIN_MENU and is_admin(uid):
            cmd_admin(message)

        else:
            bot.send_message(
                message.chat.id,
                "Use the menu buttons below or run:\n"
                "• <code>/phone &lt;10-digit-number&gt;</code>\n"
                "• <code>/aadhaar &lt;12-digit-number&gt;</code>",
                reply_markup=main_reply_keyboard(uid),
            )


def _configure_bot_commands() -> None:
    if bot is None:
        return
    try:
        bot.set_my_commands(
            [
                telebot.types.BotCommand("start", "Launch main portal & profile"),
                telebot.types.BotCommand("phone", "Search by 10-digit phone number"),
                telebot.types.BotCommand("aadhaar", "Search by 12-digit Aadhaar number"),
                telebot.types.BotCommand("profile", "View profile, tier & credits"),
                telebot.types.BotCommand("redeem", "Redeem a credit voucher code"),
                telebot.types.BotCommand("ping", "Check bot latency & bucket status"),
                telebot.types.BotCommand("help", "View command reference"),
            ]
        )
    except Exception as exc:
        logger.debug("Failed to register Telegram slash command menu: %s", exc)


def _start_telegram_polling() -> threading.Thread | None:
    if bot is None:
        logger.warning("BOT_TOKEN environment variable not set; Telegram bot polling disabled.")
        return None

    _get_bot_username()
    _configure_bot_commands()

    def _poll() -> None:
        logger.info("Starting Telegram bot polling thread (@%s).", _get_bot_username() or "unknown")
        while True:
            try:
                bot.infinity_polling(
                    timeout=30,
                    long_polling_timeout=30,
                    skip_pending=True,
                )
                break
            except Exception as exc:
                logger.error("Telegram polling error (retrying in 5s): %s", exc)
                threading.Event().wait(5)

    t = threading.Thread(target=_poll, name="telegram_bot_poller", daemon=True)
    t.start()
    return t


# ── Lifespan & Background Tasks ──────────────────────────────────────────────
@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    _init_state_db()
    _start_telegram_polling()
    ping_task = asyncio.create_task(_self_and_external_ping_loop())
    logger.info("ICMR + HITEK Search Service started on port %s.", APP_PORT)
    try:
        yield
    finally:
        ping_task.cancel()
        try:
            await ping_task
        except asyncio.CancelledError:
            pass

        if bot is not None:
            try:
                bot.stop_polling()
            except Exception:
                pass

        executor.shutdown(wait=False)
        with _conns_lock:
            for con in _conns:
                try:
                    con.close()
                except Exception:
                    pass
            _conns.clear()
        logger.info("Service shutdown completed.")


# ── FastAPI Application (Separate & Unified Endpoints + /health) ─────────────
class BatchQueryItem(BaseModel):
    field: str = Field(default="phoneNumber")
    value: str = Field(default="")
    mode: str = Field(default="exact")
    limit: int | None = Field(default=None, ge=1, le=1000)


class BatchRequest(BaseModel):
    queries: list[BatchQueryItem]
    limit: int = Field(default=10, ge=1, le=1000)


fastapi_app = FastAPI(
    title="ICMR + HITEK Search API",
    version="2.2.0",
    lifespan=lifespan,
)


@fastapi_app.get("/")
def root() -> dict[str, Any]:
    return {
        "app": "ICMR + HITEK Search API",
        "records": TOTAL_RECORDS,
        "bucket": HF_BUCKET_ID,
        "indexes": {
            "phone": _idx_ready("phone"),
            "aadhar": _idx_ready("aadhar"),
        },
        "telegram_bot": bot is not None,
        "github_backup_enabled": _github_backup_configured(),
        "index_source": INDEX_SOURCE,
        "endpoints": {
            "health": "/health",
            "phone": "/search/phone?number=...",
            "aadhaar": "/search/aadhaar?id=...",
            "unified": "/search?q=...",
            "parallel": "/search/parallel",
            "docs": "/docs",
        },
    }


@fastapi_app.api_route("/health", methods=["GET", "HEAD"])
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "uptime_ready": True,
        "raw_database_required": False,
        "bucket": HF_BUCKET_ID,
        "indexes": {
            "phone": _idx_ready("phone"),
            "aadhar": _idx_ready("aadhar"),
        },
        "telegram_active": bot is not None,
        "github_backup_enabled": _github_backup_configured(),
        "last_github_sync": _LAST_GITHUB_SYNC,
        "last_index_error": _LAST_INDEX_ERROR,
        "index_source": INDEX_SOURCE,
    }


@fastapi_app.get("/search/phone")
async def search_phone_endpoint(
    number: str = Query(..., description="10-digit mobile number"),
    limit: int = Query(default=10, ge=1, le=1000),
    pretty: bool = Query(default=True),
) -> Response:
    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(executor, _search_phone_index, number, limit)
    payload = {"success": bool(data["count"]), **data, "total": data["count"]}
    body = json.dumps(payload, indent=2 if pretty else None, ensure_ascii=False)
    return Response(content=body, media_type="application/json")


@fastapi_app.get("/search/aadhaar")
async def search_aadhaar_endpoint(
    id: str = Query(..., description="12-digit Aadhaar number"),
    limit: int = Query(default=10, ge=1, le=1000),
    pretty: bool = Query(default=True),
) -> Response:
    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(executor, _search_aadhar_index, id, limit)
    payload = {"success": bool(data["count"]), **data, "total": data["count"]}
    body = json.dumps(payload, indent=2 if pretty else None, ensure_ascii=False)
    return Response(content=body, media_type="application/json")


@fastapi_app.get("/search")
async def search(
    q: str | None = Query(default=None),
    mobile: str | None = Query(default=None),
    field: str | None = Query(default=None),
    mode: str = Query(default="exact"),
    limit: int = Query(default=10, ge=1, le=1000),
    pretty: bool = Query(default=True),
) -> Response:
    query_val = (q or mobile or "").strip()
    if not query_val:
        raise HTTPException(status_code=422, detail="Provide 'q' or 'mobile'.")

    loop = asyncio.get_running_loop()
    try:
        if field:
            data = await loop.run_in_executor(
                executor, _run_field_search, field, query_val, mode, limit
            )
        else:
            data = await loop.run_in_executor(
                executor, _unified_search, query_val, limit
            )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Search failed for query '%s'", query_val)
        raise HTTPException(status_code=500, detail="Internal search error.") from exc

    payload = {
        "success": bool(data["count"]),
        **data,
        "number": query_val,
        "total": data["count"],
    }
    body = json.dumps(payload, indent=2 if pretty else None, ensure_ascii=False)
    return Response(content=body, media_type="application/json")


@fastapi_app.post("/search/parallel")
async def search_parallel(req: BatchRequest) -> Response:
    if not req.queries:
        raise HTTPException(status_code=400, detail="'queries' must not be empty.")
    if len(req.queries) > 50:
        raise HTTPException(status_code=400, detail="Maximum 50 queries allowed per batch.")

    loop = asyncio.get_running_loop()

    async def _run_item(item: BatchQueryItem) -> dict[str, Any]:
        effective_limit = item.limit if item.limit is not None else req.limit
        try:
            return await loop.run_in_executor(
                executor,
                _run_field_search,
                item.field,
                item.value,
                item.mode,
                effective_limit,
            )
        except ValueError as exc:
            return {
                "field": item.field,
                "value": item.value,
                "mode": item.mode,
                "count": 0,
                "results": [],
                "error": str(exc),
            }

    try:
        results = await asyncio.gather(*(_run_item(item) for item in req.queries))
    except Exception as exc:
        logger.exception("Batch search failed.")
        raise HTTPException(status_code=500, detail="Internal batch search error.") from exc

    payload = {"searches": len(req.queries), "results": list(results)}
    body = json.dumps(payload, indent=2, ensure_ascii=False)
    return Response(content=body, media_type="application/json")


# ── Gradio Web UI (Separate Phone & Aadhaar Search Tabs) ─────────────────────
def _format_record_md(row: dict[str, Any]) -> str:
    lines: list[str] = []
    for field in SEARCH_FIELDS:
        val = row.get(field)
        if val is not None and str(val).strip():
            lines.append(f"- **{field}:** `{val}`")

    connected = row.get("connected_numbers") or []
    if connected:
        formatted_nums = ", ".join(f"{c['field']}={c['value']}" for c in connected)
        lines.append(f"- **connected:** `{formatted_nums}`")

    return "\n".join(lines)


def _render_ui_cards(label: str, query_val: str, data: dict[str, Any]) -> str:
    results = data.get("results") or []
    if not results:
        return f"**{label}:** `{query_val}`\n\nNo matching records found."
    header = f"**{label}:** `{query_val}`  |  **Matches:** `{len(results)}`\n\n---\n\n"
    cards = [f"### Record {i:02d}\n{_format_record_md(r)}" for i, r in enumerate(results, 1)]
    return header + "\n\n---\n\n".join(cards)


def search_phone_ui(number: str, limit: int) -> str:
    cleaned = "".join(ch for ch in (number or "").strip() if ch.isdigit())
    if len(cleaned) != 10:
        return "Please enter a valid **10-digit** mobile number."
    try:
        data = _search_phone_index(cleaned, int(limit))
        return _render_ui_cards("Mobile Number", cleaned, data)
    except Exception:
        logger.exception("Gradio phone search error")
        return "An internal error occurred while querying the phone index."


def search_aadhaar_ui(aadhar: str, limit: int) -> str:
    cleaned = "".join(ch for ch in (aadhar or "").strip() if ch.isdigit())
    if len(cleaned) != 12:
        return "Please enter a valid **12-digit** Aadhaar number."
    try:
        data = _search_aadhar_index(cleaned, int(limit))
        return _render_ui_cards("Aadhaar Number", cleaned, data)
    except Exception:
        logger.exception("Gradio Aadhaar search error")
        return "An internal error occurred while querying the Aadhaar index."


def build_ui() -> gr.Blocks:
    with gr.Blocks(title="ICMR + HITEK Search") as demo:
        gr.Markdown("# ICMR + HITEK Search Portal")
        gr.Markdown("Query **2.5 billion** records directly from HuggingFace remote Parquet indexes.")

        with gr.Tabs():
            with gr.Tab("Mobile Number Search"):
                with gr.Row():
                    phone_in = gr.Textbox(
                        label="10-Digit Mobile Number",
                        placeholder="e.g. 9876543210",
                        lines=1,
                        scale=3,
                    )
                    phone_limit = gr.Slider(
                        minimum=1, maximum=50, value=10, step=1, label="Max Results", scale=1
                    )
                phone_btn = gr.Button("Search Phone Index", variant="primary")
                phone_out = gr.Markdown()
                phone_btn.click(fn=search_phone_ui, inputs=[phone_in, phone_limit], outputs=phone_out)
                phone_in.submit(fn=search_phone_ui, inputs=[phone_in, phone_limit], outputs=phone_out)

            with gr.Tab("Aadhaar Number Search"):
                with gr.Row():
                    aadhar_in = gr.Textbox(
                        label="12-Digit Aadhaar Number",
                        placeholder="e.g. 123456789012",
                        lines=1,
                        scale=3,
                    )
                    aadhar_limit = gr.Slider(
                        minimum=1, maximum=50, value=10, step=1, label="Max Results", scale=1
                    )
                aadhar_btn = gr.Button("Search Aadhaar Index", variant="primary")
                aadhar_out = gr.Markdown()
                aadhar_btn.click(fn=search_aadhaar_ui, inputs=[aadhar_in, aadhar_limit], outputs=aadhar_out)
                aadhar_in.submit(fn=search_aadhaar_ui, inputs=[aadhar_in, aadhar_limit], outputs=aadhar_out)

        with gr.Accordion("REST API Endpoints", open=False):
            gr.Markdown(
                """
- `GET /health` — Uptime & service health check
- `GET /search/phone?number=<10-digit>` — Dedicated mobile index lookup
- `GET /search/aadhaar?id=<12-digit>` — Dedicated Aadhaar index lookup
- `GET /search?q=<number>` — Unified auto-routing lookup
- `POST /search/parallel` — Batch lookup (up to 50 queries)
- `GET /docs` — OpenAPI interactive documentation
"""
            )

    return demo


demo = build_ui()
try:
    app = gr.mount_gradio_app(fastapi_app, demo, path="/", theme=gr.themes.Soft())
except TypeError:
    app = gr.mount_gradio_app(fastapi_app, demo, path="/")
