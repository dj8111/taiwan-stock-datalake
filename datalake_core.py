#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taiwan Stock DataLake 核心存取引擎 (datalake_core.py)
共用模組：提供本機 Parquet 分區與 GitHub 儲存庫 (dj8111/taiwan-stock-datalake) 的目錄索引、
快取下載與 DuckDB 唯讀 SQL 查詢能力，供 app.py 與 mcp_server.py 共用。
所有日誌皆透過 logging 輸出至 stderr，確保 MCP stdio 通訊不受干擾。
"""

import os
import re
import glob
import json
import time
import logging
import tempfile
import subprocess
import urllib.error
import urllib.request
import urllib.parse
from typing import Any

try:
    import duckdb
    DUCKDB_AVAILABLE = True
except ImportError:
    DUCKDB_AVAILABLE = False

logger = logging.getLogger("datalake_core")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
MANIFESTS_DIR = os.path.join(BASE_DIR, "manifests")
CACHE_DIR = os.path.join(BASE_DIR, ".cache", "parquet")
os.makedirs(CACHE_DIR, exist_ok=True)

GITHUB_REPO = os.getenv("DATALAKE_GITHUB_REPO", "dj8111/taiwan-stock-datalake")
GITHUB_BRANCH = os.getenv("DATALAKE_GITHUB_BRANCH", "main")
RAW_BASE_URL = f"https://raw.githubusercontent.com/{GITHUB_REPO}/{GITHUB_BRANCH}"
API_BASE_URL = f"https://api.github.com/repos/{GITHUB_REPO}"
DEFAULT_PREFER_GITHUB = os.getenv("DATALAKE_PREFER_GITHUB", "").lower() in ("1", "true", "yes")

_TREE_CACHE: dict[str, Any] = {"timestamp": 0.0, "paths": []}
_CATALOG_CACHE: dict[str, Any] = {"timestamp": 0.0, "data": {}}
CACHE_TTL_SECONDS = 300

_FORBIDDEN_SQL_RE = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|copy|attach|detach|pragma|export|import|load|install|use|set|reset|checkpoint|vacuum|export_database|import_database)\b",
    re.IGNORECASE,
)

_FORBIDDEN_FUNC_RE = re.compile(
    r"\b(read_text|read_blob|read_csv|read_csv_auto|read_json|read_json_auto|read_ndjson|read_ndjson_auto|read_xlsx|parquet_scan|st_read|sqlite_scan|postgres_scan|mysql_scan|iceberg_scan|delta_scan|glob|parquet_metadata|parquet_schema|parquet_file_metadata|parquet_kv_metadata|getenv|current_setting|duckdb_settings|duckdb_secrets|http_get|http_post)\s*\(",
    re.IGNORECASE,
)


def _get_git_credential_token() -> str:
    try:
        proc = subprocess.Popen(
            ["git", "credential", "fill"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        out, _ = proc.communicate("protocol=https\nhost=github.com\n", timeout=3)
        for line in out.splitlines():
            if line.startswith("password="):
                return line.split("=", 1)[1].strip()
    except Exception:
        pass
    return ""


def get_git_token() -> str:
    env_token = os.getenv("GITHUB_TOKEN", "").strip()
    if env_token:
        return env_token
    if os.getenv("DATALAKE_USE_GIT_CREDENTIAL", "").lower() in ("1", "true", "yes"):
        return _get_git_credential_token()
    return ""


GITHUB_TOKEN = get_git_token()


def _github_urlopen(req: urllib.request.Request, timeout: int):
    global GITHUB_TOKEN
    try:
        return urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        # 僅在公開請求遇到 401/403/404 且尚未取得 Token 時才按需嘗試 git credential
        if e.code in (401, 403, 404) and not GITHUB_TOKEN:
            tok = _get_git_credential_token()
            if tok:
                GITHUB_TOKEN = tok
                req.add_header("Authorization", f"Bearer {GITHUB_TOKEN}")
                return urllib.request.urlopen(req, timeout=timeout)
        raise


def fetch_github_file(relative_path: str, timeout: int = 25) -> bytes:
    encoded_path = "/".join(urllib.parse.quote(seg) for seg in relative_path.lstrip("/").split("/"))
    url = f"{RAW_BASE_URL}/{encoded_path}"
    headers = {"User-Agent": "Mozilla/5.0 TaiwanStockDataLake/1.0"}
    if GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    req = urllib.request.Request(url, headers=headers)
    with _github_urlopen(req, timeout=timeout) as resp:
        return resp.read()


def get_github_tree(force_refresh: bool = False) -> list[str]:
    now = time.time()
    if not force_refresh and _TREE_CACHE["paths"] and (now - _TREE_CACHE["timestamp"] < CACHE_TTL_SECONDS):
        return _TREE_CACHE["paths"]

    url = f"{API_BASE_URL}/git/trees/{GITHUB_BRANCH}?recursive=1"
    headers = {
        "User-Agent": "Mozilla/5.0 TaiwanStockDataLake/1.0",
        "Accept": "application/vnd.github+json",
    }
    if GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    try:
        req = urllib.request.Request(url, headers=headers)
        with _github_urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            paths = [item["path"] for item in data.get("tree", []) if item.get("type") == "blob"]
            _TREE_CACHE["paths"] = paths
            _TREE_CACHE["timestamp"] = now
            return paths
    except Exception as e:
        logger.warning("Failed to fetch GitHub tree: %s", e)
        return _TREE_CACHE["paths"]


def _ensure_tdcc_entries(catalog: dict[str, Any]) -> dict[str, Any]:
    tdcc = catalog.setdefault("tdcc", {})
    tdcc.setdefault(
        "share_distribution",
        {
            "name": "集保戶股權分散表 (每週千張大戶/散戶分級)",
            "path": "/opendata/getOD.ashx?id=1-5",
            "source": "tdcc",
            "source_name": "臺灣集中保管結算所",
            "description": "每週統計各股票 1~15 級持股人數、股數與占集保庫存數比例%",
        },
    )
    tdcc.setdefault(
        "share_issuance_schedule",
        {
            "name": "有價證券帳簿劃撥配發/交付日期一覽表 (新股發放/除權配股交付)",
            "path": "/portal/zh/smWeb/qryPS",
            "source": "tdcc",
            "source_name": "臺灣集中保管結算所",
            "description": "集保結算所公佈之無償配股(除權股票股利)、有償認股(現金增資)、初次上市櫃(IPO)、減資/轉換等有價證券帳簿劃撥交付發放日程",
        },
    )
    return catalog


def load_catalog(prefer_github: bool = False, force_refresh: bool = False) -> dict[str, Any]:
    now = time.time()
    if (
        not force_refresh
        and prefer_github
        and _CATALOG_CACHE["data"]
        and (now - _CATALOG_CACHE["timestamp"] < CACHE_TTL_SECONDS)
    ):
        return _CATALOG_CACHE["data"]

    catalog: dict[str, Any] = {}
    local_catalog_path = os.path.join(MANIFESTS_DIR, "endpoint_catalog.json")

    if prefer_github:
        try:
            raw_bytes = fetch_github_file("manifests/endpoint_catalog.json", timeout=15)
            catalog = json.loads(raw_bytes.decode("utf-8"))
            _CATALOG_CACHE["data"] = _ensure_tdcc_entries(catalog)
            _CATALOG_CACHE["timestamp"] = now
        except Exception as e:
            logger.warning("Failed to load catalog from GitHub, falling back to local: %s", e)

    if not catalog and os.path.exists(local_catalog_path):
        try:
            with open(local_catalog_path, "r", encoding="utf-8") as f:
                catalog = json.load(f)
        except Exception:
            catalog = {}

    if not catalog and not prefer_github:
        try:
            raw_bytes = fetch_github_file("manifests/endpoint_catalog.json", timeout=15)
            catalog = json.loads(raw_bytes.decode("utf-8"))
        except Exception as e:
            logger.warning("Failed to load catalog from GitHub: %s", e)

    return _ensure_tdcc_entries(catalog)


def list_local_endpoints() -> set[str]:
    found: set[str] = set()
    if not os.path.exists(DATA_DIR):
        return found
    for root, _, files in os.walk(DATA_DIR):
        if any(f.endswith(".parquet") for f in files):
            rel = os.path.relpath(root, DATA_DIR).replace("\\", "/")
            parts = rel.split("/")
            if len(parts) >= 2:
                found.add(f"{parts[0]}/{parts[1]}")
    return found


def _validate_identifier(val: str, label: str) -> str:
    if not val or not re.match(r"^[A-Za-z0-9_\-]+$", val):
        raise ValueError(f"Invalid {label}: {val!r}")
    return val


def list_endpoint_dates(
    source: str, endpoint: str, prefer_github: bool = False, force_refresh: bool = False
) -> dict[str, list[str]]:
    source = _validate_identifier(source.lower(), "source")
    endpoint = _validate_identifier(endpoint, "endpoint")

    local_files = glob.glob(os.path.join(DATA_DIR, source, endpoint, "**", "*.parquet"), recursive=True)
    local_dates = sorted({os.path.splitext(os.path.basename(f))[0] for f in local_files})

    github_dates: list[str] = []
    if prefer_github or not local_dates:
        tree = get_github_tree(force_refresh=force_refresh)
        prefix = f"data/{source}/{endpoint}/"
        github_dates = sorted(
            {
                os.path.splitext(os.path.basename(p))[0]
                for p in tree
                if p.startswith(prefix) and p.endswith(".parquet")
            }
        )

    return {"local": local_dates, "github": github_dates}


def resolve_parquet_files(
    source: str,
    endpoint: str,
    date: str = "latest",
    prefer_github: bool = False,
) -> tuple[list[str], str]:
    """
    解析指定 (source, endpoint, date) 的 Parquet 檔案列表與來源描述。
    date 可為 'latest'、'YYYYMMDD'、或 'all'。
    """
    source = _validate_identifier(source.lower(), "source")
    endpoint = _validate_identifier(endpoint, "endpoint")
    date_clean = (date or "latest").strip().lower()

    local_files = sorted(glob.glob(os.path.join(DATA_DIR, source, endpoint, "**", "*.parquet"), recursive=True))

    # 本機優先模式
    if not prefer_github and local_files:
        if date_clean == "all":
            return local_files, f"本地數據庫 ({len(local_files)} 個檔案)"
        if date_clean == "latest":
            latest_local = local_files[-1]
            return [latest_local], f"本地數據庫 ({os.path.basename(latest_local)})"
        if re.match(r"^\d{8}$", date_clean):
            matched = [f for f in local_files if os.path.splitext(os.path.basename(f))[0] == date_clean]
            if matched:
                return matched, f"本地數據庫 ({os.path.basename(matched[-1])})"

    # GitHub 遠端模式 / 本機未命中時自動從 GitHub 抓檔並快取
    tree = get_github_tree()
    prefix = f"data/{source}/{endpoint}/"
    gh_files = sorted(p for p in tree if p.startswith(prefix) and p.endswith(".parquet"))

    if not gh_files:
        if local_files:
            if date_clean == "latest":
                return [local_files[-1]], f"本地數據庫 ({os.path.basename(local_files[-1])})"
            if date_clean == "all":
                return local_files, f"本地數據庫 ({len(local_files)} 個檔案)"
        return [], "none"

    if date_clean == "latest":
        targets = [gh_files[-1]]
    elif date_clean == "all":
        targets = gh_files
    elif re.match(r"^\d{8}$", date_clean):
        targets = [p for p in gh_files if os.path.splitext(os.path.basename(p))[0] == date_clean]
    else:
        raise ValueError(f"Unsupported date parameter: {date!r}. Use 'latest', 'all', or 'YYYYMMDD'.")

    if not targets:
        return [], "none"

    cached_paths: list[str] = []
    for gh_rel in targets:
        cache_file = os.path.join(CACHE_DIR, gh_rel.replace("/", "_"))
        if not os.path.exists(cache_file):
            parquet_bytes = fetch_github_file(gh_rel)
            fd, tmp_path = tempfile.mkstemp(dir=CACHE_DIR, suffix=".tmp")
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(parquet_bytes)
                os.replace(tmp_path, cache_file)
            except Exception:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
                raise
        cached_paths.append(cache_file)

    origin = (
        f"GitHub 雲端 ({os.path.basename(targets[-1])})"
        if len(targets) == 1
        else f"GitHub 雲端 ({len(targets)} 個檔案)"
    )
    return cached_paths, origin


def _format_rows(rel) -> tuple[list[str], list[dict[str, str]]]:
    cols = [c[0] for c in rel.description] if rel.description else []
    raw_rows = rel.fetchall()
    records = [dict(zip(cols, [str(v) if v is not None else "" for v in r])) for r in raw_rows]
    return cols, records


def query_endpoint_data(
    source: str,
    endpoint: str,
    date: str = "latest",
    filter_column: str = "",
    filter_value: str = "",
    columns: str = "",
    order_by: str = "",
    limit: int = 100,
    prefer_github: bool = False,
) -> dict[str, Any]:
    if not DUCKDB_AVAILABLE:
        raise RuntimeError("DuckDB is not installed in the current Python environment.")

    safe_limit = max(1, min(int(limit), 500))
    files, origin = resolve_parquet_files(source, endpoint, date=date, prefer_github=prefer_github)
    if not files:
        return {
            "source": source,
            "endpoint": endpoint,
            "origin": "none",
            "columns": [],
            "rows": [],
            "count": 0,
            "message": f"找不到 {source}/{endpoint} (date={date}) 的資料，請確認端點名稱或改用 list_available_dates 查詢可用日期。",
        }

    posix_files = [f.replace("\\", "/") for f in files]
    con = duckdb.connect(database=":memory:")
    try:
        # 先取得欄位清單以便驗證投影與篩選欄位
        schema_rel = con.execute("SELECT * FROM read_parquet(?, union_by_name=True) LIMIT 0", [posix_files])
        all_cols = [c[0] for c in schema_rel.description] if schema_rel.description else []

        select_expr = "*"
        if columns.strip():
            req_cols = [c.strip() for c in columns.split(",") if c.strip()]
            invalid = [c for c in req_cols if c not in all_cols]
            if invalid:
                raise ValueError(f"Unknown columns {invalid}. Available columns: {all_cols}")
            select_expr = ", ".join(f'"{c.replace(chr(34), chr(34)*2)}"' for c in req_cols)

        sql = f"SELECT {select_expr} FROM read_parquet(?, union_by_name=True)"
        params: list[Any] = [posix_files]

        if filter_column.strip() and filter_value.strip():
            fcol = filter_column.strip()
            if fcol not in all_cols:
                raise ValueError(f"Unknown filter_column {fcol!r}. Available columns: {all_cols}")
            qcol = f'"{fcol.replace(chr(34), chr(34)*2)}"'
            sql += f" WHERE CAST({qcol} AS VARCHAR) ILIKE ?"
            params.append(f"%{filter_value.strip()}%")

        if order_by.strip():
            ob_parts = order_by.strip().split()
            ocol = ob_parts[0]
            if ocol not in all_cols:
                raise ValueError(f"Unknown order_by column {ocol!r}. Available columns: {all_cols}")
            odir = "DESC" if len(ob_parts) > 1 and ob_parts[1].upper() == "DESC" else "ASC"
            qocol = f'"{ocol.replace(chr(34), chr(34)*2)}"'
            sql += f" ORDER BY {qocol} {odir}"

        sql += f" LIMIT {safe_limit}"
        rel = con.execute(sql, params)
        cols, records = _format_rows(rel)
        return {
            "source": source,
            "endpoint": endpoint,
            "origin": origin,
            "columns": cols,
            "rows": records,
            "count": len(records),
        }
    finally:
        con.close()


def describe_endpoint(
    source: str, endpoint: str, date: str = "latest", prefer_github: bool = False
) -> dict[str, Any]:
    if not DUCKDB_AVAILABLE:
        raise RuntimeError("DuckDB is not installed in the current Python environment.")

    files, origin = resolve_parquet_files(source, endpoint, date=date, prefer_github=prefer_github)
    if not files:
        return {
            "source": source,
            "endpoint": endpoint,
            "origin": "none",
            "row_count": 0,
            "schema": [],
        }

    posix_files = [f.replace("\\", "/") for f in files]
    con = duckdb.connect(database=":memory:")
    try:
        desc_rows = con.execute("DESCRIBE SELECT * FROM read_parquet(?, union_by_name=True)", [posix_files]).fetchall()
        row_count = con.execute("SELECT COUNT(*) FROM read_parquet(?, union_by_name=True)", [posix_files]).fetchone()[0]
        schema = [{"column": r[0], "type": r[1]} for r in desc_rows]
        return {
            "source": source,
            "endpoint": endpoint,
            "origin": origin,
            "row_count": row_count,
            "schema": schema,
        }
    finally:
        con.close()


def _is_path_allowed(candidate: str) -> bool:
    """確保路徑嚴格落在 DATA_DIR 或 CACHE_DIR 之內且不含遠端協定。"""
    if not candidate or "://" in candidate or ".." in candidate.replace("\\", "/").split("/"):
        return False
    # 針對含 glob 萬用字元的路徑，取不含萬用字元的最大前綴目錄做 realpath 檢查
    prefix = re.split(r"[*?\[\]]", candidate, maxsplit=1)[0]
    resolved = os.path.realpath(prefix)
    allowed_roots = (os.path.realpath(DATA_DIR), os.path.realpath(CACHE_DIR))
    for root in allowed_roots:
        if resolved == root or resolved.startswith(root + os.sep):
            return True
    return False


def _validate_read_parquet_calls(sql_text: str) -> bool:
    """檢查 SQL 中的 read_parquet(...) 僅使用靜態安全路徑且位於白名單目錄。回傳是否包含 read_parquet。"""
    has_read_parquet = False
    for m in re.finditer(r"\bread_parquet\s*\(", sql_text, re.IGNORECASE):
        has_read_parquet = True
        start = m.end()
        depth = 1
        pos = start
        in_sq = False
        while pos < len(sql_text) and depth > 0:
            ch = sql_text[pos]
            if ch == "'":
                if in_sq and pos + 1 < len(sql_text) and sql_text[pos + 1] == "'":
                    pos += 2
                    continue
                in_sq = not in_sq
            elif not in_sq:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
            pos += 1
        if depth != 0:
            raise ValueError("Unbalanced parentheses in read_parquet(...).")
        inner = sql_text[start : pos - 1]
        # 只取第一個引數（在頂層逗號之前，可能是 'path' 或 ['p1', 'p2']）
        first_arg = []
        arg_depth = 0
        in_sq = False
        for ch in inner:
            if ch == "'":
                in_sq = not in_sq
            elif not in_sq:
                if ch in "([":
                    arg_depth += 1
                elif ch in ")]":
                    arg_depth -= 1
                elif ch == "," and arg_depth == 0:
                    break
            first_arg.append(ch)
        first_arg_str = "".join(first_arg).strip()
        if not re.match(r"^(\[\s*'[^']+'\s*(,\s*'[^']+'\s*)*\]|'[^']+')$", first_arg_str):
            raise PermissionError("read_parquet() path must be a static string literal inside data/ or .cache/.")
        paths = re.findall(r"'([^']+)'", first_arg_str)
        for p in paths:
            if not _is_path_allowed(p):
                raise PermissionError(f"Access denied for read_parquet path: {p!r}")
    return has_read_parquet


def execute_readonly_sql(
    sql: str,
    preload_endpoints: list[str] | None = None,
    date: str = "latest",
    prefer_github: bool = False,
    default_limit: int = 200,
) -> dict[str, Any]:
    if not DUCKDB_AVAILABLE:
        raise RuntimeError("DuckDB is not installed in the current Python environment.")

    sql_text = (sql or "").strip()
    if not sql_text:
        raise ValueError("SQL query cannot be empty.")

    # 拒絕多語句堆疊（僅允許尾端單一分號）
    if ";" in sql_text.rstrip(";"):
        raise PermissionError("Multiple SQL statements are not permitted.")

    sql_lower = sql_text.lstrip().lower()
    if not (
        sql_lower.startswith("select")
        or sql_lower.startswith("with")
        or sql_lower.startswith("describe")
        or sql_lower.startswith("show")
    ):
        raise PermissionError("Only read-only SELECT / WITH / DESCRIBE / SHOW queries are permitted.")

    if _FORBIDDEN_SQL_RE.search(sql_text):
        raise PermissionError("Query contains forbidden write or DDL/file keywords.")
    if _FORBIDDEN_FUNC_RE.search(sql_text):
        raise PermissionError("Arbitrary file/network reader functions are disabled for security.")

    # 若 SQL 內含相對路徑 data/... 或 manifests/...，自動對應至專案根目錄，避免受啟動 cwd 影響
    data_posix = DATA_DIR.replace("\\", "/")
    sql_resolved = re.sub(r"(['\"])data/", rf"\1{data_posix}/", sql_text)
    has_read_parquet = _validate_read_parquet_calls(sql_resolved)

    if "limit" not in sql_lower and (sql_lower.startswith("select") or sql_lower.startswith("with")):
        sql_resolved = f"{sql_resolved.rstrip(';')} LIMIT {default_limit};"

    start_t = time.time()
    con = duckdb.connect(database=":memory:")
    loaded_views: dict[str, str] = {}
    try:
        con.execute("SET allow_community_extensions = false")
        con.execute("SET autoinstall_known_extensions = false")
        con.execute("SET autoload_known_extensions = false")

        if preload_endpoints:
            for item in preload_endpoints:
                parts = item.strip().strip("/").split("/")
                if len(parts) != 2:
                    raise ValueError(f"Invalid preload endpoint format {item!r}; expected 'source/endpoint'.")
                src, ep = parts
                files, origin = resolve_parquet_files(src, ep, date=date, prefer_github=prefer_github)
                if not files:
                    raise FileNotFoundError(f"No parquet files found for {src}/{ep} (date={date}).")
                view_name = f"{src}__{ep}".replace("-", "_")
                posix_files = [f.replace("\\", "/") for f in files]
                con.execute(
                    f'CREATE OR REPLACE TEMP TABLE "{view_name}" AS SELECT * FROM read_parquet(?, union_by_name=True)',
                    [posix_files],
                )
                loaded_views[view_name] = origin

        # 若未使用直連 read_parquet('data/...')，完全關閉外部檔案系統存取
        if not has_read_parquet:
            con.execute("SET enable_external_access = false")

        rel = con.execute(sql_resolved)
        cost_ms = int((time.time() - start_t) * 1000)
        cols, records = _format_rows(rel)
        return {
            "duration_ms": cost_ms,
            "count": len(records),
            "columns": cols,
            "rows": records,
            "loaded_views": loaded_views,
        }
    finally:
        con.close()
