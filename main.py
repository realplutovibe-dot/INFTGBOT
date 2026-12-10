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

PARALLELISM = max(1, min(2, int(os.environ.get("ICMR_PARALLEL", "1"))))
THREADS_PER_CONN = max(1, min(2, int(os.environ.get("ICMR_THREADS_PER_CONN", "1"))))
APP_PORT = os.environ.get("PORT", "8000")

DUPLICATE_CAP = 2
TOTAL_RECORDS = 2_504_793_870
NUM_INDEX_SHARDS = 7
SEARCH_TIME_BUDGET_SECONDS = max(8.0, min(18.0, float(os.environ.get("ICMR_SEARCH_BUDGET_SEC", "16.0"))))
SHARD_MAX_RETRIES = max(0, int(os.environ.get("ICMR_SHARD_RETRIES", "1")))
MAX_CONSECUTIVE_SHARD_ERRORS = max(4, int(os.environ.get("ICMR_MAX_SHARD_ERRORS", "8")))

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

    for pragma_sql in (
        "SET http_retries = 4;",
        "SET http_retry_wait_ms = 250;",
        "SET http_retry_backoff = 1.5;",
        "SET http_timeout = 30000;",
        "SET enable_http_metadata_cache = true;",
    ):
        try:
            con.execute(pragma_sql)
        except Exception:
            pass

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


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _escape_like_pattern(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace("'", "''")
        .replace("%", "\\%")
        .replace("_", "\\_")
    )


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
        if any(k in err_str.lower() for k in ("catalog", "connection", "out of memory", "io error", "http", "timeout", "ssl")):
            try:
                con = _get_conn(force_refresh=True)
                rows = con.execute(sql).fetchall()
                columns = [col[0] for col in con.description] if con.description else []
                _LAST_INDEX_ERROR = ""
                return columns, rows
            except Exception as retry_exc:
                raise retry_exc
        raise exc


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
        f"WHERE TRIM(CAST({column_name} AS VARCHAR)) = '{escaped}' "
        f"LIMIT {int(shard_limit)}"
    )
    last_exc: Exception | None = None
    for attempt in range(SHARD_MAX_RETRIES + 1):
        try:
            columns, rows = _query_duckdb_with_retry(sql)
            out: list[dict[str, Any]] = []
            for r in rows:
                item = dict(zip(columns, r))
                if not item.get("source"):
                    item["source"] = bucket_name
                out.append(item)
            return out
        except Exception as exc:
            last_exc = exc
            if attempt < SHARD_MAX_RETRIES:
                time.sleep(0.25 * (attempt + 1))
    if last_exc is not None:
        raise last_exc
    return []


def _warmup_duckdb_connections() -> None:
    try:
        con = _get_conn(force_refresh=False)
        con.execute("SELECT 1;").fetchall()
        if REMOTE_INDEXES.get("phone"):
            first_shard = _sql_str(REMOTE_INDEXES["phone"][0])
            con.execute(f"SELECT 1 FROM read_parquet({first_shard}) LIMIT 1;").fetchall()
        logger.info("DuckDB HTTPFS & HuggingFace bucket metadata warmed up successfully.")
    except Exception as exc:
        logger.warning("DuckDB warmup non-fatal notice: %s", exc)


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


def _record_signature(row: dict[str, Any]) -> tuple[str, ...]:
    return (
        str(row.get("name") or "").strip().lower(),
        str(row.get("fathersName") or "").strip().lower(),
        str(row.get("phoneNumber") or "").strip(),
        str(row.get("aadharNumber") or "").strip(),
        str(row.get("otherNumber") or "").strip(),
        str(row.get("address") or "").strip().lower(),
        str(row.get("pincode") or "").strip(),
        str(row.get("dataset_bucket") or row.get("source") or "").strip().lower(),
    )


def _cap_duplicates(rows: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    safe_limit = max(1, int(limit))
    seen_persons: dict[tuple[str, str], int] = {}
    seen_sigs: set[tuple[str, ...]] = set()
    output: list[dict[str, Any]] = []
    for row in rows:
        sig = _record_signature(row)
        if sig in seen_sigs:
            continue
        seen_sigs.add(sig)
        pkey = _person_key(row)
        pcount = seen_persons.get(pkey, 0)
        if pcount >= 1 and output and (
            str(row.get("name") or "").strip().lower() == str(output[-1].get("name") or "").strip().lower()
            and str(row.get("address") or "").strip().lower() == str(output[-1].get("address") or "").strip().lower()
        ):
            continue
        seen_persons[pkey] = pcount + 1
        record = dict(row)
        record["connected_numbers"] = _connected_numbers(record)
        output.append(record)
        if len(output) >= safe_limit:
            break
    return output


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
        if time.monotonic() >= deadline and collected:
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

    if not collected and shard_errors:
        _LAST_INDEX_ERROR = "; ".join(shard_errors[:3])
        logger.warning("Phone lookup %s retrying primary shards after transient error: %s", cleaned, _LAST_INDEX_ERROR)
        try:
            _get_conn(force_refresh=True)
        except Exception:
            pass
        for shard_url in REMOTE_INDEXES["phone"][:8]:
            if len(collected) >= target_raw:
                break
            try:
                shard_rows = _query_single_shard_exact(
                    shard_url=shard_url,
                    column_name="phoneNumber",
                    exact_value=cleaned,
                    shard_limit=per_shard_limit,
                )
                if shard_rows:
                    collected.extend(shard_rows)
            except Exception:
                continue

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
        if time.monotonic() >= deadline and collected:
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

    if not collected and shard_errors:
        _LAST_INDEX_ERROR = "; ".join(shard_errors[:3])
        logger.warning("Aadhaar lookup %s retrying shards after transient error: %s", cleaned, _LAST_INDEX_ERROR)
        try:
            _get_conn(force_refresh=True)
        except Exception:
            pass
        for shard_url in REMOTE_INDEXES["aadhar"]:
            if len(collected) >= target_raw:
                break
            try:
                shard_rows = _query_single_shard_exact(
                    shard_url=shard_url,
                    column_name="aadharNumber",
                    exact_value=cleaned,
                    shard_limit=per_shard_limit,
                )
                if shard_rows:
                    collected.extend(shard_rows)
            except Exception:
                continue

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


# ── Telegram Bot Setup & Resolved Bot Username (Used ONLY at Result Bottom) ─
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


def _safe_delete_msg(chat_id: int, message_id: int | None) -> None:
    if bot is None or not message_id:
        return
    try:
        bot.delete_message(chat_id, message_id)
    except Exception:
        pass


_PENDING_PROMPTS: dict[tuple[int, int], int] = {}
_PENDING_PROMPTS_LOCK = threading.Lock()


def _track_prompt(chat_id: int, user_id: int, message_id: int | None) -> None:
    if not message_id:
        return
    with _PENDING_PROMPTS_LOCK:
        old_id = _PENDING_PROMPTS.get((chat_id, user_id))
        _PENDING_PROMPTS[(chat_id, user_id)] = message_id
    if old_id and old_id != message_id:
        _safe_delete_msg(chat_id, old_id)


def _clear_pending_prompt(chat_id: int, user_id: int) -> None:
    with _PENDING_PROMPTS_LOCK:
        old_id = _PENDING_PROMPTS.pop((chat_id, user_id), None)
    if old_id:
        _safe_delete_msg(chat_id, old_id)


# ── Smooth Realistic Progress Bar (~13s Pacing, No Big Jumps) ───────────
def _render_smooth_bar(
    pct: int,
    stage_text: str,
    query_val: str,
    shards_scanned: int = 0,
    shards_total: int = 0,
    elapsed_sec: float = 0.0,
) -> str:
    clamped = max(1, min(100, pct))
    width = 16
    filled = width if clamped >= 100 else int((clamped / 100) * width)
    bar = "▰" * filled + "▱" * (width - filled)
    shard_info = (
        f"\n<b>Shards</b>   │ {shards_scanned}/{shards_total} ({elapsed_sec:.1f}s)"
        if shards_total > 0
        else f"\n<b>Elapsed</b>  │ {elapsed_sec:.1f}s"
    )
    return (
        f"<b>⚡ SEARCHING INDEX</b>\n"
        f"<blockquote>"
        f"<b>Target</b>   │ {esc(query_val)}\n"
        f"<b>Progress</b> │ {bar} <b>{clamped}%</b>\n"
        f"<b>Stage</b>    │ <i>{esc(stage_text)}</i>"
        f"{shard_info}"
        f"</blockquote>"
    )


def _run_lookup_with_live_progress(
    chat_id: int,
    query_val: str,
    search_fn,
    limit: int,
    total_shards: int = 0,
) -> tuple[dict[str, Any], int, Any]:
    status_msg = None
    if bot is not None:
        try:
            status_msg = bot.send_message(
                chat_id,
                _render_smooth_bar(
                    pct=4,
                    stage_text="Preparing shard query...",
                    query_val=query_val,
                    shards_scanned=0,
                    shards_total=total_shards,
                    elapsed_sec=0.0,
                ),
                reply_markup=main_reply_keyboard(chat_id),
            )
        except Exception as exc:
            logger.warning("Failed to send initial progress bar message: %s", exc)
            status_msg = None

    granular_steps = [
        (8, "Connecting to remote index..."),
        (13, "Inspecting Parquet metadata..."),
        (19, "Opening first shard group..."),
        (25, "Scanning phone/ID shards..."),
        (31, "Filtering exact row matches..."),
        (37, "Checking secondary shards..."),
        (43, "Reading matching row groups..."),
        (49, "Scanning remaining shards..."),
        (55, "Evaluating bucket partitions..."),
        (61, "Collecting candidate records..."),
        (67, "Merging shard results..."),
        (73, "Deduplicating entries..."),
        (79, "Linking connected numbers..."),
        (85, "Normalizing address fields..."),
        (90, "Building result payload..."),
        (94, "Finalizing response..."),
    ]

    t0 = time.perf_counter()
    done_event = threading.Event()
    outcome: dict[str, Any] = {}

    def _worker() -> None:
        try:
            outcome["data"] = search_fn(query_val, limit=limit)
        except Exception as exc:
            outcome["exc"] = exc
        finally:
            done_event.set()

    w_thread = threading.Thread(target=_worker, name="lookup_progress_worker", daemon=True)
    w_thread.start()

    step_interval = 13.0 / max(1, len(granular_steps))
    for idx_step, (pct, label) in enumerate(granular_steps, 1):
        if done_event.wait(timeout=step_interval):
            break
        elapsed_now = time.perf_counter() - t0
        est_shards = (
            min(total_shards, max(1, round((idx_step / len(granular_steps)) * total_shards)))
            if total_shards > 0
            else 0
        )
        if bot is not None and status_msg is not None:
            try:
                bot.edit_message_text(
                    _render_smooth_bar(
                        pct=pct,
                        stage_text=label,
                        query_val=query_val,
                        shards_scanned=est_shards,
                        shards_total=total_shards,
                        elapsed_sec=elapsed_now,
                    ),
                    chat_id,
                    status_msg.message_id,
                )
            except Exception:
                pass

    hard_wait_sec = max(45.0, SEARCH_TIME_BUDGET_SECONDS + 10.0)
    tick_pct = 94
    while not done_event.is_set():
        if done_event.wait(timeout=1.5):
            break
        elapsed_now = time.perf_counter() - t0
        if tick_pct < 99:
            tick_pct += 1
        if bot is not None and status_msg is not None:
            try:
                bot.edit_message_text(
                    _render_smooth_bar(
                        pct=tick_pct,
                        stage_text="Finishing remaining shard checks...",
                        query_val=query_val,
                        shards_scanned=total_shards if total_shards > 0 else 0,
                        shards_total=total_shards,
                        elapsed_sec=elapsed_now,
                    ),
                    chat_id,
                    status_msg.message_id,
                )
            except Exception:
                pass
        if elapsed_now >= hard_wait_sec:
            logger.warning("Lookup progress exceeded hard wait %.1fs for %s", hard_wait_sec, query_val)
            break

    elapsed_ms = int((time.perf_counter() - t0) * 1000)

    if "exc" in outcome:
        if bot is not None and status_msg is not None:
            try:
                bot.edit_message_text(
                    _render_smooth_bar(
                        pct=100,
                        stage_text="Query interrupted by error.",
                        query_val=query_val,
                        shards_scanned=0,
                        shards_total=total_shards,
                        elapsed_sec=elapsed_ms / 1000.0,
                    ),
                    chat_id,
                    status_msg.message_id,
                )
            except Exception:
                pass
        raise outcome["exc"]

    if "data" not in outcome:
        if bot is not None and status_msg is not None:
            try:
                bot.edit_message_text(
                    _render_smooth_bar(
                        pct=100,
                        stage_text="Timed out waiting for remote shards.",
                        query_val=query_val,
                        shards_scanned=0,
                        shards_total=total_shards,
                        elapsed_sec=elapsed_ms / 1000.0,
                    ),
                    chat_id,
                    status_msg.message_id,
                )
            except Exception:
                pass
        raise TimeoutError(f"Lookup timed out after {elapsed_ms} ms")

    if bot is not None and status_msg is not None:
        try:
            bot.edit_message_text(
                _render_smooth_bar(
                    pct=100,
                    stage_text="Scan complete — rendering results.",
                    query_val=query_val,
                    shards_scanned=total_shards if total_shards > 0 else 0,
                    shards_total=total_shards,
                    elapsed_sec=elapsed_ms / 1000.0,
                ),
                chat_id,
                status_msg.message_id,
            )
            time.sleep(0.2)
        except Exception:
            pass

    return outcome.get("data") or {"count": 0, "results": []}, elapsed_ms, status_msg


# ── Rich Boxed & Column Renderer (No Copyable Tags on Non-Result Messages) ─
def _box_rows(rows: list[tuple[str, str]], col_width: int = 12) -> str:
    lines = [
        f"<b>{esc(label):<{col_width}}</b> │ {esc(val)}"
        for label, val in rows
    ]
    return "<blockquote>" + "\n".join(lines) + "</blockquote>"


def render_panel(
    badge: str,
    title: str,
    subtitle: str = "",
    kv_rows: list[tuple[str, Any]] | None = None,
    body_html: str = "",
    note_html: str = "",
) -> str:
    parts: list[str] = [f"<b>{esc(badge)} {esc(title)}</b>"]
    if subtitle:
        parts.append(subtitle)
    if kv_rows:
        parts.append(_box_rows([(str(k), str(v)) for k, v in kv_rows]))
    if body_html:
        parts.append(body_html)
    if note_html:
        parts.append(f"<blockquote>{note_html}</blockquote>")
    return "\n".join(parts)


# ── In-Chat Buttons Matching Reference Layout ──────────────────────────────
BTN_PHONE_SEARCH = "📞 Indian Number"
BTN_AADHAR_SEARCH = "🪪 Aadhaar Lookup"
BTN_PROFILE = "👤 My Profile"
BTN_REDEEM = "🎟 Redeem Code"
BTN_HELP = "📋 Help"
BTN_ADMIN_MENU = "⚙️ Admin Panel"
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


def _btn(
    text: str,
    callback_data: str | None = None,
    url: str | None = None,
    style: str | None = None,
) -> telebot.types.InlineKeyboardButton:
    kwargs: dict[str, Any] = {"text": text}
    if callback_data is not None:
        kwargs["callback_data"] = callback_data
    if url is not None:
        kwargs["url"] = url
    if style:
        kwargs["style"] = style
    try:
        return telebot.types.InlineKeyboardButton(**kwargs)
    except TypeError:
        kwargs.pop("style", None)
        return telebot.types.InlineKeyboardButton(**kwargs)


def quick_services_inline(is_user_admin: bool = False) -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        _btn("📞 Indian Number", callback_data="act:phone", style="primary"),
        _btn("🪪 Aadhaar Lookup", callback_data="act:aadhar", style="primary"),
    )
    kb.add(
        _btn("📋 All Services (A-Z)", callback_data="act:all_services", style="primary"),
        _btn("👤 My Profile", callback_data="act:profile"),
    )
    kb.add(
        _btn("💰 My Credits", callback_data="act:balance"),
        _btn("🎁 Refer & Earn", callback_data="act:refer", style="primary"),
    )
    kb.add(
        _btn("👑 Premium", callback_data="act:premium"),
        _btn("🎟 Redeem Code", callback_data="act:redeem", style="primary"),
    )
    kb.add(
        _btn("📋 Help", callback_data="act:help", style="primary"),
        _btn("💬 Contact Admin", callback_data="act:contact_admin"),
    )
    if is_user_admin:
        kb.add(
            _btn("⚙️ Admin Panel", callback_data="act:admin", style="danger"),
            _btn("📡 Ping", callback_data="act:ping"),
        )
    return kb


def lookup_followup_inline(is_user_admin: bool = False) -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        _btn("📞 Indian Number", callback_data="act:phone", style="primary"),
        _btn("🪪 Aadhaar Lookup", callback_data="act:aadhar", style="primary"),
    )
    kb.add(
        _btn("👤 My Profile", callback_data="act:profile"),
        _btn("🎟 Redeem Code", callback_data="act:redeem"),
    )
    if is_user_admin:
        kb.add(
            _btn("⚙️ Admin Panel", callback_data="act:admin", style="danger"),
            _btn("📊 Stats", callback_data="adm:stats"),
        )
    return kb


def force_join_inline(missing_channels: list[str]) -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    btns = [
        _btn(f"Join {ch}", url=f"https://t.me/{ch.lstrip('@')}", style="primary")
        for ch in missing_channels
    ]
    for i in range(0, len(btns), 2):
        kb.add(*btns[i : i + 2])
    kb.add(
        _btn("✅ Verify Membership", callback_data="act:verify", style="success"),
    )
    return kb


def admin_inline_menu() -> telebot.types.InlineKeyboardMarkup:
    kb = telebot.types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        _btn("📊 Stats", callback_data="adm:stats", style="primary"),
        _btn("🧾 Activity Log", callback_data="adm:activity", style="primary"),
    )
    kb.add(
        _btn("➕ Add Credits", callback_data="adm:ui_addcr", style="success"),
        _btn("➖ Deduct Credits", callback_data="adm:ui_remcr", style="danger"),
    )
    kb.add(
        _btn("👑 Set Premium", callback_data="adm:ui_prem", style="success"),
        _btn("🎟 Gen Voucher", callback_data="adm:ui_code"),
    )
    kb.add(
        _btn("📢 Force Channels", callback_data="adm:channels"),
        _btn("🛡 Protected IDs", callback_data="adm:protected"),
    )
    kb.add(
        _btn("🚫 Ban User", callback_data="adm:ui_ban", style="danger"),
        _btn("✅ Unban User", callback_data="adm:ui_unban", style="success"),
    )
    kb.add(
        _btn("🛠 Maintenance", callback_data="adm:ui_maint"),
        _btn("📡 Ping", callback_data="adm:ping"),
    )
    kb.add(
        _btn("☁️ Sync GitHub", callback_data="adm:sync"),
        _btn("📜 Runtime Logs", callback_data="adm:logs"),
    )
    kb.add(
        _btn("👤 My Profile", callback_data="act:profile"),
        _btn("📋 Help", callback_data="act:help"),
    )
    return kb


# ── Welcome & Profile Card (No Copyable Tags, No Bot Username) ───────────
def format_welcome_card(user: dict[str, Any], admin_flag: bool) -> str:
    uid = user["user_id"]
    uname_raw = (user.get("username") or "").strip()
    uname_disp = f"@{uname_raw}" if uname_raw else "Not set"
    name_disp = (user.get("full_name") or "").strip() or "Member"

    is_prem = bool(user.get("premium")) or admin_flag
    prem_disp = "❌ Inactive" if not is_prem else "✅ Active"
    credits_disp = "Unlimited" if admin_flag else str(user.get("balance", 0))
    refs_disp = str(user.get("referrals", 0))
    searches_disp = str(user.get("searches_count", 0))

    stats_box = _box_rows(
        [
            ("👑 Premium", prem_disp),
            ("🎁 Referrals", refs_disp),
            ("📊 Searches", searches_disp),
            ("💰 Credits", credits_disp),
            ("👤 Account", f"{name_disp} ({uname_disp}) • ID {uid}"),
        ],
        col_width=12,
    )

    return (
        f"<b>⚡ QUICK SERVICES PORTAL</b>\n"
        f"{stats_box}"
        f"<b>📶 Quick Services (tap to search):</b>"
    )


# ── Query Result Formatter (No Source Text, Copyable JSON + Bot Tag at Bottom) ──
def format_search_report(
    search_type: str,
    query_value: str,
    results: list[dict[str, Any]],
    elapsed_ms: int,
    remaining_credits: str,
) -> str:
    uname = _get_bot_username()
    bot_tag = f"@{uname}" if uname else "StallionInfoBot"

    header = (
        f"<b>⚡ {esc(search_type)} RESULT</b>\n"
        f"<blockquote>"
        f"<b>🔍 Lookup</b>  │ {esc(search_type)}\n"
        f"<b>🎯 Query</b>   │ <code>{esc(query_value)}</code>\n"
        f"<b>📄 Matches</b> │ {len(results)} record(s)\n"
        f"<b>⚡ Speed</b>   │ {elapsed_ms} ms\n"
        f"<b>💰 Credits</b> │ {esc(remaining_credits)}"
        f"</blockquote>\n"
    )

    cards: list[str] = []
    clean_records: list[dict[str, Any]] = []

    for idx, row in enumerate(results or [], 1):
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

        location_parts = [p for p in (town, district, state) if p != "N/A"]
        location_str = ", ".join(location_parts) if location_parts else "N/A"
        if pincode != "N/A":
            location_str = f"{location_str} - {pincode}"

        linked_list = [
            c["value"]
            for c in (row.get("connected_numbers") or [])
            if c.get("value")
            and c["value"]
            not in {str(row.get("phoneNumber") or ""), str(row.get("aadharNumber") or "")}
        ]
        linked_str = ", ".join(linked_list) if linked_list else alt_phone

        card = (
            f"<b>#{idx:02d} • {name}</b>\n"
            f"<blockquote>"
            f"<b>👤 Name</b>     │ <code>{name}</code>\n"
            f"<b>👨 Father</b>   │ <code>{father}</code>\n"
            f"<b>📞 Mobile</b>   │ <code>{phone}</code>\n"
            f"<b>🪪 Aadhaar</b>  │ <code>{aadhar}</code>\n"
            f"<b>🔗 Linked</b>   │ <code>{esc(linked_str)}</code>\n"
            f"<b>📍 Region</b>   │ <code>{esc(location_str)}</code>\n"
            f"<b>🏠 Address</b>  │ <code>{address}</code>"
            f"</blockquote>"
        )
        cards.append(card)

        clean_records.append(
            {
                "name": row.get("name") or "",
                "fathersName": row.get("fathersName") or "",
                "phoneNumber": row.get("phoneNumber") or "",
                "aadharNumber": row.get("aadharNumber") or "",
                "linkedNumbers": linked_list if linked_list else ([alt_phone] if alt_phone != "N/A" else []),
                "town": row.get("town") or "",
                "district": row.get("district") or "",
                "state": row.get("state") or "",
                "pincode": row.get("pincode") or "",
                "address": row.get("address") or "",
            }
        )

    json_payload = json.dumps(
        {
            "query": query_value,
            "type": search_type,
            "matches": len(clean_records),
            "results": clean_records,
        },
        indent=2,
        ensure_ascii=False,
    )

    body = "\n\n".join(cards) if cards else "<blockquote><b>Status</b> │ No matching records found.</blockquote>"
    copy_json_block = f"\n\n<b>📋 Copyable JSON:</b>\n<pre><code class=\"language-json\">{esc(json_payload)}</code></pre>"
    footer = f"\n<b>Bot:</b> {esc(bot_tag)}"
    return header + body + copy_json_block + footer


# ── Telegram Bot Handlers ────────────────────────────────────────────────────
if bot is not None:

    def _guard_access(user_id: int, chat_id: int) -> bool:
        banned, reason = is_banned(user_id)
        if banned:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="⛔",
                    title="ACCESS RESTRICTED",
                    subtitle="Your account access has been suspended by an administrator.",
                    kv_rows=[
                        ("User ID", user_id),
                        ("Status", "SUSPENDED"),
                        ("Reason", reason),
                    ],
                ),
            )
            return False

        if is_maintenance_mode() and not is_admin(user_id):
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🛠",
                    title="SYSTEM MAINTENANCE",
                    subtitle="The search index is temporarily undergoing scheduled maintenance.",
                    kv_rows=[
                        ("Service", "TEMPORARILY PAUSED"),
                        ("Action", "Try again shortly"),
                    ],
                ),
            )
            return False

        joined, missing = check_user_channels(user_id)
        if not joined:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🔐",
                    title="CHANNEL VERIFICATION REQUIRED",
                    subtitle="Join the required channel(s) below to unlock search access, then tap <b>Verify Membership</b>.",
                    kv_rows=[
                        ("Required", f"{len(missing)} channel(s)"),
                        ("Channels", ", ".join(missing)),
                    ],
                ),
                reply_markup=force_join_inline(missing),
            )
            return False

        return True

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
                            render_panel(
                                badge="🆕",
                                title="NEW USER REGISTERED",
                                kv_rows=[
                                    ("User ID", uid),
                                    ("Username", tag),
                                    ("Name", full_name or "Member"),
                                ],
                            ),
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

    @bot.message_handler(commands=["help"])
    def handle_help(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        if not _guard_access(uid, message.chat.id):
            return

        user_cmd_grid = _box_rows(
            [
                ("/phone", "10-digit mobile lookup"),
                ("/aadhaar", "12-digit Aadhaar lookup"),
                ("/profile", "Account, tier & credits"),
                ("/redeem", "Claim voucher code"),
                ("/ping", "Index latency check"),
            ],
            col_width=12,
        )

        body = (
            f"<b>✨ Command</b>  │  <b>⚡ Function</b>\n{user_cmd_grid}"
            f"<blockquote>Tap any quick service button or send a 10/12-digit number directly.</blockquote>"
        )

        if is_admin(uid):
            admin_cmd_grid = _box_rows(
                [
                    ("/admin", "Open admin panel"),
                    ("/stats", "System telemetry"),
                    ("/activity", "User activity log"),
                    ("/logs", "Runtime log buffer"),
                    ("/syncdb", "GitHub state sync"),
                    ("/setpremium", "Toggle user premium"),
                    ("/addcredits", "Grant user credits"),
                    ("/removecredits", "Deduct user credits"),
                    ("/gencode", "Create voucher code"),
                    ("/protect", "Protect target ID"),
                    ("/unprotect", "Remove protection"),
                    ("/protected", "List protected IDs"),
                    ("/addchannel", "Add force-join channel"),
                    ("/delchannel", "Remove force-join"),
                    ("/channels", "List force channels"),
                    ("/ban / /unban", "User access control"),
                    ("/broadcast", "Broadcast message"),
                    ("/maintenance", "Toggle maintenance"),
                ],
                col_width=15,
            )
            body += f"\n<b>🛠 Admin Command</b>  │  <b>⚡ Action</b>\n{admin_cmd_grid}"

        bot.send_message(
            message.chat.id,
            render_panel(
                badge="📋",
                title="COMMAND & USAGE GUIDE",
                body_html=body,
            ),
            reply_markup=main_reply_keyboard(uid),
        )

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
                render_panel(
                    badge="📞",
                    title="INDIAN NUMBER LOOKUP",
                    subtitle="Send the 10-digit mobile number to search.",
                    kv_rows=[
                        ("Format", "10 digits (e.g. 9876543210)"),
                        ("Index", "Phone Shards"),
                    ],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)
            _track_prompt(chat_id, uid, msg.message_id)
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
                render_panel(
                    badge="🪪",
                    title="AADHAAR LOOKUP",
                    subtitle="Send the 12-digit Aadhaar number to search.",
                    kv_rows=[
                        ("Format", "12 digits (e.g. 123456789012)"),
                        ("Index", "Aadhaar Shards"),
                    ],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)
            _track_prompt(chat_id, uid, msg.message_id)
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
                render_panel(
                    badge="🎟",
                    title="REDEEM CODE",
                    subtitle="Send your voucher code to add credits.",
                    kv_rows=[
                        ("Format", "Voucher code"),
                        ("Reward", "Instant credit top-up"),
                    ],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)
            _track_prompt(chat_id, uid, msg.message_id)
            return
        _apply_redeem_code(uid, message.chat.id, parts[1])

    @bot.message_handler(commands=["admin"])
    def cmd_admin(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="⚙️",
                title="ADMIN PANEL",
                subtitle="<b>✨ Module</b>  │  <b>⚡ Status</b>",
                kv_rows=[
                    ("Buckets", f"{len(HF_BUCKETS)} active"),
                    ("Maintenance", "ON" if is_maintenance_mode() else "OFF"),
                    ("GitHub Sync", "ACTIVE" if _github_backup_configured() else "OFF"),
                ],
            ),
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
            render_panel(
                badge="📡",
                title="SERVICE STATUS",
                kv_rows=[
                    ("Latency", f"{ms} ms"),
                    ("Buckets", f"{len(HF_BUCKETS)} active"),
                    ("Phone Index", "READY" if _idx_ready("phone") else "OFFLINE"),
                    ("Aadhaar Index", "READY" if _idx_ready("aadhar") else "OFFLINE"),
                    ("Status", "ONLINE"),
                ],
            ),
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
            render_panel(
                badge="🧾",
                title=f"ACTIVITY LOG (LAST {lim})",
                note_html=esc(txt),
            ),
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
                render_panel(
                    badge="📊",
                    title="SYSTEM TELEMETRY",
                    subtitle="<b>✨ Metric</b>  │  <b>⚡ Value</b>",
                    kv_rows=[
                        ("Total Users", total_users),
                        ("Premium Users", prem_users),
                        ("Total Searches", total_searches),
                        ("Referrals", total_refs),
                        ("Active Buckets", len(HF_BUCKETS)),
                        ("Protected IDs", prot_cnt),
                        ("Force Channels", ch_cnt),
                        ("Voucher Codes", code_cnt),
                        ("Banned Users", banned_cnt),
                        ("Maintenance", maint),
                        ("GitHub Sync", gh_status),
                        ("Last Sync", _LAST_GITHUB_SYNC),
                    ],
                ),
            )
        except Exception as exc:
            logger.exception("cmd_stats failed")
            bot.reply_to(message, f"Failed to load stats: {esc(str(exc))}")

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
        formatted = "\n".join(line[-180:] for line in lines)
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="📜",
                title=f"RUNTIME LOGS ({len(lines)})",
                note_html=esc(formatted),
            ),
        )

    @bot.message_handler(commands=["syncdb"])
    def cmd_syncdb(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        ok, info = _push_db_to_github_now()
        record_admin_log(f"Manual DB sync by admin {message.from_user.id}: ok={ok}, info={info}")
        bot.reply_to(
            message,
            render_panel(
                badge="☁️",
                title="GITHUB DATABASE SYNC",
                kv_rows=[
                    ("Status", "SUCCESS" if ok else "FAILED"),
                    ("Detail", info),
                    ("Timestamp", _LAST_GITHUB_SYNC),
                ],
            ),
        )

    @bot.message_handler(commands=["setpremium"])
    def cmd_setpremium(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or parts[2].lower() not in {"on", "off", "1", "0"}:
            bot.reply_to(message, "Usage: /setpremium &lt;user_id&gt; &lt;on|off&gt;")
            return
        target_uid = int(parts[1])
        enabled = parts[2].lower() in {"on", "1"}
        set_premium_status(target_uid, enabled)
        record_admin_log(f"Admin {message.from_user.id} set premium={enabled} for user {target_uid}")
        bot.reply_to(
            message,
            render_panel(
                badge="👑",
                title="PREMIUM UPDATED",
                kv_rows=[("User ID", target_uid), ("Status", "Active" if enabled else "Inactive")],
            ),
        )

    @bot.message_handler(commands=["addcredits"])
    def cmd_addcredits(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].lstrip("-").isdigit():
            bot.reply_to(message, "Usage: /addcredits &lt;user_id&gt; &lt;amount&gt;")
            return
        target_uid = int(parts[1])
        amount = int(parts[2])
        new_bal = update_balance(target_uid, amount)
        record_admin_log(f"Admin {message.from_user.id} adjusted credits for {target_uid} by {amount:+d}")
        bot.reply_to(
            message,
            render_panel(
                badge="➕",
                title="CREDITS UPDATED",
                kv_rows=[("User ID", target_uid), ("Adjustment", f"{amount:+d}"), ("New Balance", new_bal)],
            ),
        )

    @bot.message_handler(commands=["removecredits"])
    def cmd_removecredits(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
            bot.reply_to(message, "Usage: /removecredits &lt;user_id&gt; &lt;amount&gt;")
            return
        target_uid = int(parts[1])
        amount = int(parts[2])
        new_bal = update_balance(target_uid, -amount)
        record_admin_log(f"Admin {message.from_user.id} removed {amount} credits from {target_uid}")
        bot.reply_to(
            message,
            render_panel(
                badge="➖",
                title="CREDITS DEDUCTED",
                kv_rows=[("User ID", target_uid), ("Deducted", f"-{amount}"), ("New Balance", new_bal)],
            ),
        )

    @bot.message_handler(commands=["gencode"])
    def cmd_gencode(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split()
        if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
            bot.reply_to(message, "Usage: /gencode &lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;")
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
            render_panel(
                badge="🎟",
                title="VOUCHER GENERATED",
                kv_rows=[("Code", code), ("Credits", f"+{credits}"), ("Max Uses", limit_total)],
            ),
        )

    @bot.message_handler(commands=["protect"])
    def cmd_protect(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=2)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: /protect &lt;phone_or_aadhaar&gt; [note]")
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
            render_panel(
                badge="🛡",
                title="TARGET PROTECTED",
                kv_rows=[("Type", target_type), ("Target", digits), ("Note", note)],
            ),
        )

    @bot.message_handler(commands=["unprotect"])
    def cmd_unprotect(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: /unprotect &lt;phone_or_aadhaar&gt;")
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
            bot.reply_to(
                message,
                render_panel(
                    badge="🔓",
                    title="PROTECTION REMOVED",
                    kv_rows=[("Target", digits), ("Status", "UNPROTECTED")],
                ),
            )
        else:
            bot.reply_to(message, f"Target {esc(digits)} was not in protected list.")

    @bot.message_handler(commands=["protected"])
    def cmd_list_protected(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        rows = state_exec(
            "SELECT target_value, target_type, note FROM protected_targets ORDER BY added_at DESC LIMIT 50",
            fetch="all",
        )
        if not rows:
            bot.reply_to(message, "No protected numbers or IDs configured.")
            return
        kv_list = [(f"{r['target_value']} [{r['target_type']}]", r["note"]) for r in rows]
        bot.reply_to(
            message,
            render_panel(
                badge="🛡",
                title="PROTECTED TARGETS",
                kv_rows=kv_list,
            ),
        )

    @bot.message_handler(commands=["addchannel"])
    def cmd_addchannel(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: /addchannel @ChannelUsername")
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
        bot.reply_to(
            message,
            render_panel(
                badge="📢",
                title="FORCE-JOIN CHANNEL ADDED",
                kv_rows=[("Channel", ch), ("Status", "ACTIVE")],
            ),
        )

    @bot.message_handler(commands=["delchannel"])
    def cmd_delchannel(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "Usage: /delchannel @ChannelUsername")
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
            bot.reply_to(
                message,
                render_panel(
                    badge="🗑",
                    title="FORCE-JOIN CHANNEL REMOVED",
                    kv_rows=[("Channel", ch), ("Status", "REMOVED")],
                ),
            )
        else:
            bot.reply_to(message, f"Channel {esc(ch)} not found.")

    @bot.message_handler(commands=["channels"])
    def cmd_list_channels(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        channels = get_force_channels()
        if not channels:
            bot.reply_to(message, "No force-join channels configured.")
            return
        kv_list = [(f"Channel #{i:02d}", ch) for i, ch in enumerate(channels, 1)]
        bot.reply_to(
            message,
            render_panel(
                badge="📢",
                title="ACTIVE FORCE-JOIN CHANNELS",
                kv_rows=kv_list,
            ),
        )

    @bot.message_handler(commands=["ban"])
    def cmd_ban(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=2)
        if len(parts) < 2 or not parts[1].isdigit():
            bot.reply_to(message, "Usage: /ban &lt;user_id&gt; [reason]")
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
            render_panel(
                badge="🚫",
                title="USER BANNED",
                kv_rows=[("User ID", target_uid), ("Reason", reason)],
            ),
        )

    @bot.message_handler(commands=["unban"])
    def cmd_unban(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or not parts[1].isdigit():
            bot.reply_to(message, "Usage: /unban &lt;user_id&gt;")
            return
        target_uid = int(parts[1])
        state_exec(
            "DELETE FROM banned_users WHERE user_id = ?",
            (target_uid,),
            commit=True,
            sync_github=True,
        )
        record_admin_log(f"Admin {message.from_user.id} unbanned user {target_uid}")
        bot.reply_to(
            message,
            render_panel(
                badge="✅",
                title="USER UNBANNED",
                kv_rows=[("User ID", target_uid), ("Status", "ACTIVE")],
            ),
        )

    @bot.message_handler(commands=["maintenance"])
    def cmd_maintenance(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or parts[1].strip().lower() not in {"on", "off"}:
            bot.reply_to(message, "Usage: /maintenance &lt;on|off&gt;")
            return
        enabled = parts[1].strip().lower() == "on"
        set_maintenance_mode(enabled)
        record_admin_log(f"Admin {message.from_user.id} set maintenance={enabled}")
        bot.reply_to(
            message,
            render_panel(
                badge="🛠",
                title="MAINTENANCE UPDATED",
                kv_rows=[("Status", "ON" if enabled else "OFF")],
            ),
        )

    @bot.message_handler(commands=["broadcast"])
    def cmd_broadcast(message: telebot.types.Message) -> None:
        if not is_admin(message.from_user.id):
            return
        msg = bot.send_message(
            message.chat.id,
            render_panel(
                badge="📣",
                title="BROADCAST DISPATCH",
                subtitle="Send the message to broadcast to all users, or tap Cancel.",
            ),
            reply_markup=cancel_reply_keyboard(),
        )
        bot.register_next_step_handler(msg, _step_broadcast)
        _track_prompt(message.chat.id, message.from_user.id, msg.message_id)

    def _step_broadcast(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        if (message.text or "").strip() == BTN_CANCEL:
            bot.send_message(
                message.chat.id,
                "<b>✖ BROADCAST CANCELLED</b>",
                reply_markup=main_reply_keyboard(uid),
            )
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
            render_panel(
                badge="📣",
                title="BROADCAST COMPLETE",
                kv_rows=[("Delivered", sent), ("Failed", failed), ("Total", sent + failed)],
            ),
            reply_markup=main_reply_keyboard(uid),
        )

    @bot.callback_query_handler(func=lambda call: True)
    def handle_callbacks(call: telebot.types.CallbackQuery) -> None:
        uid = call.from_user.id
        chat_id = call.message.chat.id
        data = call.data or ""

        if data == "act:verify":
            joined, _ = check_user_channels(uid)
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
                    render_panel(
                        badge="✅",
                        title="VERIFICATION COMPLETE",
                        subtitle="Membership confirmed. Quick services are now unlocked.",
                    ),
                    chat_id,
                    call.message.message_id,
                )
            except Exception:
                pass
            bot.send_message(
                chat_id,
                "<b>⚡ QUICK SERVICES READY</b>",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        if not _guard_access(uid, chat_id):
            bot.answer_callback_query(call.id)
            return

        _clear_pending_prompt(chat_id, uid)
        if data.startswith("adm:") or data == "act:admin":
            if not is_admin(uid):
                bot.answer_callback_query(call.id, "Restricted to administrators.", show_alert=True)
                return

        bot.answer_callback_query(call.id)

        if data == "act:all_services":
            bot.send_message(
                chat_id,
                render_panel(
                    badge="📋",
                    title="ALL SERVICES (A-Z)",
                    subtitle="<b>✨ Service</b>  │  <b>⚡ Status</b>",
                    body_html=_box_rows(
                        [
                            ("📞 Indian Number", "Active (10-digit)"),
                            ("🪪 Aadhaar Lookup", "Active (12-digit)"),
                            ("🎟 Redeem Code", "Active"),
                            ("🎁 Refer & Earn", "Active (+1 Credit)"),
                            ("👤 My Profile", "Active"),
                        ],
                        col_width=18,
                    ),
                ),
                reply_markup=quick_services_inline(is_admin(uid)),
            )

        elif data == "act:phone":
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="📞",
                    title="INDIAN NUMBER LOOKUP",
                    subtitle="Send the 10-digit mobile number to search.",
                    kv_rows=[("Format", "10 digits (e.g. 9876543210)"), ("Index", "Phone Shards")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "act:aadhar":
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="🪪",
                    title="AADHAAR LOOKUP",
                    subtitle="Send the 12-digit Aadhaar number to search.",
                    kv_rows=[("Format", "12 digits (e.g. 123456789012)"), ("Index", "Aadhaar Shards")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data in {"act:profile", "act:balance"}:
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
                render_panel(
                    badge="🎟",
                    title="REDEEM CODE",
                    subtitle="Send your voucher code to add credits.",
                    kv_rows=[("Format", "Voucher code"), ("Reward", "Instant credit top-up")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "act:help":
            call.message.from_user = call.from_user
            handle_help(call.message)

        elif data == "act:admin" and is_admin(uid):
            bot.send_message(
                chat_id,
                render_panel(
                    badge="⚙️",
                    title="ADMIN PANEL",
                    subtitle="<b>✨ Module</b>  │  <b>⚡ Status</b>",
                    kv_rows=[
                        ("Buckets", f"{len(HF_BUCKETS)} active"),
                        ("Maintenance", "ON" if is_maintenance_mode() else "OFF"),
                        ("GitHub Sync", "ACTIVE" if _github_backup_configured() else "OFF"),
                    ],
                ),
                reply_markup=admin_inline_menu(),
            )

        elif data == "adm:stats" and is_admin(uid):
            call.message.from_user = call.from_user
            cmd_stats(call.message)

        elif data == "adm:logs" and is_admin(uid):
            lines = get_recent_logs(20)
            formatted = "\n".join(line[-180:] for line in lines) if lines else "No logs yet."
            bot.send_message(
                chat_id,
                render_panel(
                    badge="📜",
                    title="RUNTIME LOGS",
                    note_html=esc(formatted),
                ),
            )

        elif data == "adm:sync" and is_admin(uid):
            ok, info = _push_db_to_github_now()
            bot.send_message(
                chat_id,
                render_panel(
                    badge="☁️",
                    title="GITHUB DATABASE SYNC",
                    kv_rows=[
                        ("Status", "SUCCESS" if ok else "FAILED"),
                        ("Detail", info),
                        ("Timestamp", _LAST_GITHUB_SYNC),
                    ],
                ),
            )

        elif data == "adm:channels" and is_admin(uid):
            channels = get_force_channels()
            kv_list = (
                [(f"Channel #{i:02d}", c) for i, c in enumerate(channels, 1)]
                if channels
                else [("Channels", "None configured")]
            )
            bot.send_message(
                chat_id,
                render_panel(
                    badge="📢",
                    title="FORCE-JOIN CHANNELS",
                    kv_rows=kv_list,
                    note_html="Use /addchannel @Channel or /delchannel @Channel",
                ),
            )

        elif data == "adm:protected" and is_admin(uid):
            rows = state_exec(
                "SELECT target_value, target_type, note FROM protected_targets ORDER BY added_at DESC LIMIT 25",
                fetch="all",
            )
            kv_list = (
                [(f"{r['target_value']} [{r['target_type']}]", r["note"]) for r in rows]
                if rows
                else [("Targets", "None configured")]
            )
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🛡",
                    title="PROTECTED TARGETS",
                    kv_rows=kv_list,
                    note_html="Use /protect &lt;number&gt; [note] or /unprotect &lt;number&gt;",
                ),
            )

        elif data == "act:refer":
            b_uname = _get_bot_username()
            ref_link = f"https://t.me/{b_uname}?start={uid}" if b_uname else f"User ID: {uid}"
            u_rec, _ = get_or_create_user(uid)
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🎁",
                    title="REFER & EARN",
                    subtitle="Invite friends to earn 1 credit per signup.",
                    kv_rows=[
                        ("Referrals", u_rec.get("referrals", 0)),
                        ("Reward", "+1 Credit / Invite"),
                        ("Invite Link", ref_link),
                    ],
                ),
            )

        elif data == "act:premium":
            u_rec, _ = get_or_create_user(uid)
            tier = "Active" if (u_rec.get("premium") or is_admin(uid)) else "Inactive"
            bot.send_message(
                chat_id,
                render_panel(
                    badge="👑",
                    title="MEMBERSHIP TIER",
                    subtitle="<b>✨ Standard</b>  │  <b>⚡ Premium</b>",
                    kv_rows=[
                        ("Current Status", tier),
                        ("Standard", "Credit-based access"),
                        ("Premium", "Priority support"),
                    ],
                ),
            )

        elif data == "act:contact_admin":
            bot.send_message(
                chat_id,
                render_panel(
                    badge="💬",
                    title="CONTACT ADMIN",
                    subtitle="Need credits, voucher codes, or assistance?",
                    kv_rows=[("Your ID", uid), ("Redeem", "Tap Redeem Code")],
                ),
            )

        elif data in {"act:ping", "adm:ping"}:
            t0 = time.perf_counter()
            state_exec("SELECT 1", fetch="one")
            ms = int((time.perf_counter() - t0) * 1000)
            bot.send_message(
                chat_id,
                render_panel(
                    badge="📡",
                    title="SERVICE STATUS",
                    kv_rows=[
                        ("Latency", f"{ms} ms"),
                        ("Buckets", ", ".join(HF_BUCKETS)),
                        ("Phone Index", "READY" if _idx_ready("phone") else "OFFLINE"),
                        ("Aadhaar Index", "READY" if _idx_ready("aadhar") else "OFFLINE"),
                        ("Status", "ONLINE"),
                    ],
                ),
            )

        elif data == "adm:activity" and is_admin(uid):
            txt = format_activity_logs(limit=25)
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🧾",
                    title="ACTIVITY LOG",
                    note_html=esc(txt),
                ),
            )

        elif data == "adm:ui_addcr" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="➕",
                    title="ADD CREDITS",
                    subtitle="Send user ID and credit amount.",
                    kv_rows=[("Format", "&lt;user_id&gt; &lt;amount&gt;"), ("Example", "123456789 25")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_add_credits)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_remcr" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="➖",
                    title="DEDUCT CREDITS",
                    subtitle="Send user ID and credit amount to deduct.",
                    kv_rows=[("Format", "&lt;user_id&gt; &lt;amount&gt;"), ("Example", "123456789 10")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_rem_credits)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_prem" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="👑",
                    title="SET PREMIUM",
                    subtitle="Send user ID and status.",
                    kv_rows=[("Format", "&lt;user_id&gt; &lt;on|off&gt;"), ("Example", "123456789 on")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_set_prem)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_code" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="🎟",
                    title="GENERATE VOUCHER",
                    subtitle="Send code, credits, and max uses.",
                    kv_rows=[("Format", "&lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;"), ("Example", "VIP50 50 10")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_gen_code)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_ban" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="🚫",
                    title="BAN USER",
                    subtitle="Send user ID and optional reason.",
                    kv_rows=[("Format", "&lt;user_id&gt; [reason]"), ("Example", "123456789 Abuse")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_ban)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_unban" and is_admin(uid):
            msg = bot.send_message(
                chat_id,
                render_panel(
                    badge="✅",
                    title="UNBAN USER",
                    subtitle="Send user ID to restore access.",
                    kv_rows=[("Format", "&lt;user_id&gt;"), ("Example", "123456789")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_adm_unban)
            _track_prompt(chat_id, uid, msg.message_id)

        elif data == "adm:ui_maint" and is_admin(uid):
            next_state = not is_maintenance_mode()
            set_maintenance_mode(next_state)
            record_admin_log(f"Admin {uid} toggled maintenance={next_state}")
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🛠",
                    title="MAINTENANCE UPDATED",
                    kv_rows=[("Status", "ON" if next_state else "OFF")],
                ),
                reply_markup=admin_inline_menu(),
            )

    def _step_adm_add_credits(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].lstrip("-").isdigit():
            bot.send_message(message.chat.id, "Invalid format. Use &lt;user_id&gt; &lt;amount&gt;.", reply_markup=admin_inline_menu())
            return
        new_bal = update_balance(int(parts[0]), int(parts[1]))
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="➕",
                title="CREDITS UPDATED",
                kv_rows=[("User ID", parts[0]), ("Adjustment", parts[1]), ("New Balance", new_bal)],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_adm_rem_credits(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            bot.send_message(message.chat.id, "Invalid format. Use &lt;user_id&gt; &lt;amount&gt;.", reply_markup=admin_inline_menu())
            return
        new_bal = update_balance(int(parts[0]), -int(parts[1]))
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="➖",
                title="CREDITS DEDUCTED",
                kv_rows=[("User ID", parts[0]), ("Deducted", f"-{parts[1]}"), ("New Balance", new_bal)],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_adm_set_prem(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 2 or not parts[0].isdigit() or parts[1].lower() not in {"on", "off", "1", "0"}:
            bot.send_message(message.chat.id, "Invalid format. Use &lt;user_id&gt; &lt;on|off&gt;.", reply_markup=admin_inline_menu())
            return
        en = parts[1].lower() in {"on", "1"}
        set_premium_status(int(parts[0]), en)
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="👑",
                title="PREMIUM UPDATED",
                kv_rows=[("User ID", parts[0]), ("Status", "Active" if en else "Inactive")],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_adm_gen_code(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        parts = txt.split()
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
            bot.send_message(message.chat.id, "Invalid format. Use &lt;CODE&gt; &lt;CREDITS&gt; &lt;MAX_USES&gt;.", reply_markup=admin_inline_menu())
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
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="🎟",
                title="VOUCHER GENERATED",
                kv_rows=[("Code", code), ("Credits", f"+{credits}"), ("Max Uses", lim)],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_adm_ban(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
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
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="🚫",
                title="USER BANNED",
                kv_rows=[("User ID", parts[0]), ("Reason", reason)],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_adm_unban(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        if not is_admin(uid):
            return
        _safe_delete_msg(message.chat.id, message.message_id)
        txt = (message.text or "").strip()
        if txt == BTN_CANCEL:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        if not txt.isdigit():
            bot.send_message(message.chat.id, "Send a valid numeric user ID.", reply_markup=admin_inline_menu())
            return
        state_exec("DELETE FROM banned_users WHERE user_id = ?", (int(txt),), commit=True, sync_github=True)
        bot.send_message(
            message.chat.id,
            render_panel(
                badge="✅",
                title="USER UNBANNED",
                kv_rows=[("User ID", txt), ("Status", "ACTIVE")],
            ),
            reply_markup=admin_inline_menu(),
        )

    def _step_phone_search(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        _execute_phone_lookup(uid, message.chat.id, text)

    def _step_aadhaar_search(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
            return
        _execute_aadhaar_lookup(uid, message.chat.id, text)

    def _step_redeem_code(message: telebot.types.Message) -> None:
        _clear_pending_prompt(message.chat.id, message.from_user.id)
        uid = message.from_user.id
        _safe_delete_msg(message.chat.id, message.message_id)
        text = (message.text or "").strip()
        if text == BTN_CANCEL or text.lower() in {"/cancel", "/back"}:
            bot.send_message(message.chat.id, "<b>✖ CANCELLED</b>", reply_markup=main_reply_keyboard(uid))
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
                render_panel(
                    badge="⚠️",
                    title="ALREADY CLAIMED",
                    kv_rows=[("Code", code), ("Status", "Already Used")],
                ),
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
                render_panel(
                    badge="❌",
                    title="INVALID CODE",
                    kv_rows=[("Code", code), ("Status", "Not Found")],
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        if row["used_count"] >= row["limit_total"]:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="⌛",
                    title="CODE EXHAUSTED",
                    kv_rows=[("Code", code), ("Status", "Limit Reached")],
                ),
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
        bal_str = "Unlimited" if is_admin(uid) else str(new_bal)

        bot.send_message(
            chat_id,
            render_panel(
                badge="🎉",
                title="CODE REDEEMED",
                kv_rows=[
                    ("Code", code),
                    ("Added", f"+{row['credits']} Credits"),
                    ("New Balance", bal_str),
                ],
            ),
            reply_markup=main_reply_keyboard(uid),
        )

    def _deliver_search_report(
        chat_id: int,
        status_msg: Any,
        report: str,
        reply_markup: Any,
    ) -> None:
        safe_report = report if len(report) <= 4000 else report[:3950] + "\n...<i>(truncated)</i>"
        if status_msg is not None:
            try:
                bot.edit_message_text(
                    safe_report,
                    chat_id,
                    status_msg.message_id,
                    reply_markup=reply_markup,
                )
                return
            except Exception as exc:
                logger.debug("Could not edit progress message with report, sending new message while keeping bar: %s", exc)

        bot.send_message(
            chat_id,
            safe_report,
            reply_markup=reply_markup,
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
                render_panel(
                    badge="⚠️",
                    title="INVALID NUMBER",
                    subtitle="Send a valid 10-digit mobile number.",
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        protected, _ = is_protected_target(digits)
        if protected and not is_admin(uid):
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🛡",
                    title="PROTECTED TARGET",
                    subtitle="Queries on this number are restricted.",
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        user, _ = get_or_create_user(uid)
        if not is_admin(uid) and user["balance"] < 1:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="💰",
                    title="INSUFFICIENT CREDITS",
                    subtitle="Redeem a code or refer users to get more credits.",
                    kv_rows=[("Balance", user["balance"])],
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        total_shards = len(REMOTE_INDEXES.get("phone") or [])
        try:
            res, elapsed_ms, status_msg = _run_lookup_with_live_progress(
                chat_id=chat_id,
                query_val=digits,
                search_fn=_search_phone_index,
                limit=TG_RESULTS_LIMIT,
                total_shards=total_shards,
            )
        except Exception as exc:
            global _LAST_INDEX_ERROR
            _LAST_INDEX_ERROR = f"{type(exc).__name__}: {str(exc)[:220]}"
            logger.exception("Phone index query failed for %s", digits)
            err_detail = f"\n<blockquote><b>Reason</b> │ {esc(_LAST_INDEX_ERROR)}</blockquote>" if is_admin(uid) else ""
            bot.send_message(
                chat_id,
                f"<b>⚠️ QUERY FAILED</b>\n<blockquote>An error occurred while querying the phone index.</blockquote>{err_detail}",
            )
            return

        results = res.get("results") or []
        if results and not is_admin(uid):
            rem = str(update_balance(uid, -1))
        else:
            rem = "Unlimited" if is_admin(uid) else str(user["balance"])

        increment_search_stat(uid)
        u_meta = state_exec("SELECT username FROM users WHERE user_id = ?", (uid,), fetch="one")
        u_name_log = (u_meta["username"] if u_meta else "") or ""
        log_bot_activity("SEARCH_PHONE", uid, u_name_log, f"searched phone {digits} ({len(results)} matches)")
        report = format_search_report("INDIAN NUMBER", digits, results, elapsed_ms, rem)

        _deliver_search_report(chat_id, status_msg, report, lookup_followup_inline(is_admin(uid)))

    def _execute_aadhaar_lookup(uid: int, chat_id: int, raw_input: str) -> None:
        if not _guard_access(uid, chat_id):
            return

        digits = "".join(ch for ch in raw_input.strip() if ch.isdigit())
        if len(digits) != 12:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="⚠️",
                    title="INVALID AADHAAR",
                    subtitle="Send a valid 12-digit Aadhaar number.",
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        protected, _ = is_protected_target(digits)
        if protected and not is_admin(uid):
            bot.send_message(
                chat_id,
                render_panel(
                    badge="🛡",
                    title="PROTECTED TARGET",
                    subtitle="Queries on this ID are restricted.",
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        user, _ = get_or_create_user(uid)
        if not is_admin(uid) and user["balance"] < 1:
            bot.send_message(
                chat_id,
                render_panel(
                    badge="💰",
                    title="INSUFFICIENT CREDITS",
                    subtitle="Redeem a code or refer users to get more credits.",
                    kv_rows=[("Balance", user["balance"])],
                ),
                reply_markup=main_reply_keyboard(uid),
            )
            return

        total_shards = len(REMOTE_INDEXES.get("aadhar") or [])
        try:
            res, elapsed_ms, status_msg = _run_lookup_with_live_progress(
                chat_id=chat_id,
                query_val=digits,
                search_fn=_search_aadhar_index,
                limit=TG_RESULTS_LIMIT,
                total_shards=total_shards,
            )
        except Exception as exc:
            global _LAST_INDEX_ERROR
            _LAST_INDEX_ERROR = f"{type(exc).__name__}: {str(exc)[:220]}"
            logger.exception("Aadhaar index query failed")
            err_detail = f"\n<blockquote><b>Reason</b> │ {esc(_LAST_INDEX_ERROR)}</blockquote>" if is_admin(uid) else ""
            bot.send_message(
                chat_id,
                f"<b>⚠️ QUERY FAILED</b>\n<blockquote>An error occurred while querying the Aadhaar index.</blockquote>{err_detail}",
            )
            return

        results = res.get("results") or []
        if results and not is_admin(uid):
            rem = str(update_balance(uid, -1))
        else:
            rem = "Unlimited" if is_admin(uid) else str(user["balance"])

        increment_search_stat(uid)
        u_meta = state_exec("SELECT username FROM users WHERE user_id = ?", (uid,), fetch="one")
        u_name_log = (u_meta["username"] if u_meta else "") or ""
        log_bot_activity("SEARCH_AADHAAR", uid, u_name_log, f"searched aadhaar {digits} ({len(results)} matches)")
        report = format_search_report("AADHAAR LOOKUP", digits, results, elapsed_ms, rem)

        _deliver_search_report(chat_id, status_msg, report, lookup_followup_inline(is_admin(uid)))

    @bot.message_handler(func=lambda m: True)
    def handle_text_menu(message: telebot.types.Message) -> None:
        uid = message.from_user.id
        text = (message.text or "").strip()

        if text == BTN_CANCEL:
            bot.send_message(
                message.chat.id,
                "<b>⚡ QUICK SERVICES READY</b>",
                reply_markup=main_reply_keyboard(uid),
            )
            return

        if not _guard_access(uid, message.chat.id):
            return

        if text == BTN_PHONE_SEARCH:
            msg = bot.send_message(
                message.chat.id,
                render_panel(
                    badge="📞",
                    title="INDIAN NUMBER LOOKUP",
                    subtitle="Send the 10-digit mobile number to search.",
                    kv_rows=[("Format", "10 digits (e.g. 9876543210)"), ("Index", "Phone Shards")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_phone_search)
            _track_prompt(message.chat.id, message.from_user.id, msg.message_id)

        elif text == BTN_AADHAR_SEARCH:
            msg = bot.send_message(
                message.chat.id,
                render_panel(
                    badge="🪪",
                    title="AADHAAR LOOKUP",
                    subtitle="Send the 12-digit Aadhaar number to search.",
                    kv_rows=[("Format", "12 digits (e.g. 123456789012)"), ("Index", "Aadhaar Shards")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_aadhaar_search)
            _track_prompt(message.chat.id, message.from_user.id, msg.message_id)

        elif text == BTN_PROFILE:
            handle_profile(message)

        elif text == BTN_REDEEM:
            msg = bot.send_message(
                message.chat.id,
                render_panel(
                    badge="🎟",
                    title="REDEEM CODE",
                    subtitle="Send your voucher code to add credits.",
                    kv_rows=[("Format", "Voucher code"), ("Reward", "Instant credit top-up")],
                ),
                reply_markup=cancel_reply_keyboard(),
            )
            bot.register_next_step_handler(msg, _step_redeem_code)
            _track_prompt(message.chat.id, message.from_user.id, msg.message_id)

        elif text == BTN_HELP:
            handle_help(message)

        elif text == BTN_ADMIN_MENU and is_admin(uid):
            cmd_admin(message)

        else:
            digits_only = "".join(ch for ch in text if ch.isdigit())
            if len(digits_only) == 12 and len(text) <= 16:
                _execute_aadhaar_lookup(uid, message.chat.id, digits_only)
                return
            if (len(digits_only) == 10 or (len(digits_only) == 12 and digits_only.startswith("91"))) and len(text) <= 16:
                _execute_phone_lookup(uid, message.chat.id, digits_only)
                return

            bot.send_message(
                message.chat.id,
                render_panel(
                    badge="⚡",
                    title="QUICK SERVICES",
                    subtitle="Tap a service below or send a 10 or 12-digit number.",
                ),
                reply_markup=quick_services_inline(is_admin(uid)),
            )


def _configure_bot_commands() -> None:
    if bot is None:
        return
    try:
        bot.set_my_commands(
            [
                telebot.types.BotCommand("start", "Open quick services menu"),
                telebot.types.BotCommand("phone", "Search by 10-digit mobile number"),
                telebot.types.BotCommand("aadhaar", "Search by 12-digit Aadhaar number"),
                telebot.types.BotCommand("profile", "View profile & credits"),
                telebot.types.BotCommand("redeem", "Redeem a voucher code"),
                telebot.types.BotCommand("ping", "Check service status"),
                telebot.types.BotCommand("help", "View commands & guide"),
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
        logger.info("Starting Telegram bot polling thread.")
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
    loop = asyncio.get_running_loop()
    loop.run_in_executor(executor, _warmup_duckdb_connections)
    _start_telegram_polling()
    ping_task = asyncio.create_task(_self_and_external_ping_loop())
    logger.info("Search Service started on port %s.", APP_PORT)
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


# ── FastAPI Application (Endpoints + /health) ────────────────────────────────
class BatchQueryItem(BaseModel):
    field: str = Field(default="phoneNumber")
    value: str = Field(default="")
    mode: str = Field(default="exact")
    limit: int | None = Field(default=None, ge=1, le=1000)


class BatchRequest(BaseModel):
    queries: list[BatchQueryItem]
    limit: int = Field(default=10, ge=1, le=1000)


fastapi_app = FastAPI(
    title="Search Service API",
    version="2.4.0",
    lifespan=lifespan,
)


@fastapi_app.get("/")
def root() -> dict[str, Any]:
    return {
        "app": "Search Service API",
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
    with gr.Blocks(title="Search Portal") as demo:
        gr.Markdown("# Search Portal")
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
