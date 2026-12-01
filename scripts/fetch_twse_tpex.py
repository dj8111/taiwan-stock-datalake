#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TWSE / TPEx / TAIFEX 全端點動態擷取器 (fetch_twse_tpex.py)
自動自官方 Swagger 規格解析並採集全市場盤後數據，存為 Parquet 格式。
並自動產出/更新 endpoint_catalog.json 資料字典供 AI / MCP 查詢。
"""

import os
import sys
import time
import json
import hashlib
import logging
import argparse
from datetime import datetime

# 時區設定 (優先使用標準庫 zoneinfo)
try:
    from zoneinfo import ZoneInfo
    TAIPEI_TZ = ZoneInfo("Asia/Taipei")
except ImportError:
    try:
        import pytz
        TAIPEI_TZ = pytz.timezone("Asia/Taipei")
    except ImportError:
        from datetime import timezone, timedelta
        TAIPEI_TZ = timezone(timedelta(hours=8))

import requests
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://www.twse.com.tw/"
}

SOURCES = {
    "twse": {
        "name": "臺灣證券交易所",
        "spec_url": "https://openapi.twse.com.tw/v1/swagger.json",
        "base_url": "https://openapi.twse.com.tw/v1",
        "referer": "https://www.twse.com.tw/"
    },
    "tpex": {
        "name": "證券櫃檯買賣中心",
        "spec_url": "https://www.tpex.org.tw/openapi/swagger.json",
        "base_url": "https://www.tpex.org.tw/openapi/v1",
        "referer": "https://www.tpex.org.tw/"
    },
    "taifex": {
        "name": "臺灣期貨交易所",
        "spec_url": "https://openapi.taifex.com.tw/swagger.json",
        "base_url": "https://openapi.taifex.com.tw/v1",
        "referer": "https://openapi.taifex.com.tw/"
    }
}

def get_endpoints(spec_url: str):
    """
    動態下載並解析 Swagger Specification，提取所有 GET Paths 及其詳細元數據 (名稱、描述)。
    過濾掉帶有路徑變數（例如包含 '{'）的端點，確保能全自動無參採集。
    """
    try:
        resp = requests.get(spec_url, headers=HEADERS, timeout=30)
        if resp.status_code == 200:
            spec = resp.json()
            paths = spec.get("paths", {})
            endpoints_meta = []
            for p, methods in paths.items():
                if "get" in methods and "{" not in p:
                    get_info = methods["get"]
                    summary = get_info.get("summary", "") or get_info.get("description", "") or p
                    summary = summary.strip().replace("\n", " ").replace("\r", "")
                    description = get_info.get("description", "") or ""
                    endpoints_meta.append({
                        "path": p,
                        "slug": p.strip("/").replace("/", "_").replace("-", "_"),
                        "summary": summary,
                        "description": description.strip()
                    })
            logging.info(f"Loaded {len(endpoints_meta)} valid GET endpoints from {spec_url}")
            return endpoints_meta
        else:
            logging.error(f"Failed to fetch OpenAPI spec ({resp.status_code}) from {spec_url}")
    except Exception as e:
        logging.error(f"Exception parsing OpenAPI spec from {spec_url}: {e}")
    return []

def safe_fetch(url: str, headers: dict = None, retries: int = 3, retry_delay: float = 2.0):
    """
    附帶指數退避 (Exponential Backoff) 的安全 HTTP GET 請求。
    回傳 (data, had_error)，區分空回應與網路/HTTP 異常。
    """
    req_headers = headers or HEADERS
    had_error = False
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers=req_headers, timeout=40)
            if resp.status_code == 200:
                if not resp.text or not resp.text.strip():
                    return None, False
                try:
                    return resp.json(), False
                except ValueError:
                    logging.debug(f"Non-JSON response from {url} (Content-Type: {resp.headers.get('Content-Type')})")
                    return None, True
            elif resp.status_code in [404, 204]:
                return None, False
            elif resp.status_code == 429:
                had_error = True
                sleep_sec = 10 * attempt
                logging.warning(f"Rate limited (429) on {url}. Sleeping {sleep_sec}s before retry {attempt}/{retries}")
                time.sleep(sleep_sec)
            elif resp.status_code in [500, 502, 503, 504]:
                had_error = True
                time.sleep(retry_delay * attempt)
            else:
                logging.debug(f"HTTP {resp.status_code} for {url}")
                return None, True
        except requests.exceptions.RequestException as e:
            had_error = True
            if attempt == retries:
                logging.warning(f"Fetch failed after {retries} retries for {url}: {e}")
            time.sleep(retry_delay * attempt)
    return None, had_error

def normalize_payload(data):
    """
    將多樣化回傳格式正規化為二維 DataFrame。
    支援 List of Dicts, 嵌套 dict (data, tables, results 等)。
    """
    if data is None:
        return None

    df = None
    if isinstance(data, list) and len(data) > 0:
        if isinstance(data[0], dict):
            df = pd.DataFrame(data)
        elif isinstance(data[0], list):
            df = pd.DataFrame(data)
    elif isinstance(data, dict):
        for candidate_key in ["data", "tables", "results", "items", "aaData", "dataList"]:
            if candidate_key in data and isinstance(data[candidate_key], list) and len(data[candidate_key]) > 0:
                candidate_data = data[candidate_key]
                if isinstance(candidate_data[0], dict):
                    df = pd.DataFrame(candidate_data)
                elif isinstance(candidate_data[0], list):
                    df = pd.DataFrame(candidate_data)
                break
        if df is None:
            df = pd.DataFrame([data])

    if df is not None and not df.empty:
        df.columns = [str(c).strip().replace(" ", "_").replace("\n", "").replace("\r", "") for c in df.columns]
        return df

    return None

def normalize_data_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    正規化資料欄位型態與前後空白，確保雜湊計算與 Parquet 寫入一致（相容 Pandas 2.x/3.x）。
    """
    df = df.copy()
    for col in df.columns:
        if pd.api.types.is_string_dtype(df[col]) or pd.api.types.is_object_dtype(df[col]):
            df[col] = df[col].fillna("").astype(str).str.strip()
    return df

def compute_df_hash(df: pd.DataFrame) -> str:
    """
    計算實質資料內容的 SHA256 雜湊（排除 collected_date / collected_at 元數據）。
    """
    payload_cols = [c for c in df.columns if c not in ("collected_date", "collected_at")]
    payload_df = normalize_data_columns(df[payload_cols])
    csv_bytes = payload_df.to_csv(index=False, lineterminator="\n").encode("utf-8")
    return hashlib.sha256(csv_bytes).hexdigest()

def get_existing_hash(out_file: str, key: str, hash_map: dict) -> str:
    """
    取得當日已存在資料的內容雜湊；若雜湊索引尚未記錄，則由現有 Parquet 即時計算。
    """
    if not os.path.exists(out_file):
        return ""
    if key in hash_map:
        return hash_map[key]
    try:
        existing_df = pd.read_parquet(out_file)
        existing_hash = compute_df_hash(existing_df)
        hash_map[key] = existing_hash
        return existing_hash
    except Exception as e:
        logging.debug(f"Failed to read existing parquet for hash comparison ({out_file}): {e}")
        return ""

def save_parquet(df: pd.DataFrame, out_file: str, today_str: str):
    """
    儲存為標準 Parquet (Snappy 壓縮)。
    加入 collected_date 與 collected_at 元數據欄位。
    """
    df = normalize_data_columns(df)
    df["collected_date"] = today_str
    df["collected_at"] = datetime.now(TAIPEI_TZ).isoformat()
    df.to_parquet(out_file, index=False, engine="pyarrow", compression="snappy")

def run(target_date: str = None, sources_to_run: list = None, limit_endpoints: int = None, sleep_interval: float = 1.2, force: bool = False):
    today_dt = datetime.now(TAIPEI_TZ) if not target_date else datetime.strptime(target_date, "%Y%m%d")
    today_str = today_dt.strftime("%Y%m%d")
    year_str = today_str[:4]

    if not sources_to_run:
        sources_to_run = list(SOURCES.keys())

    logging.info(f"=== Starting {' / '.join(s.upper() for s in sources_to_run)} Ingestion for {today_str} (force={force}) ===")

    log_dir = os.path.join("manifests", year_str)
    manifest_path = os.path.join(log_dir, f"{today_str}.json")
    hash_manifest_path = os.path.join(log_dir, f"{today_str}_hashes.json")

    existing_results = {}
    if os.path.exists(manifest_path):
        try:
            with open(manifest_path, "r", encoding="utf-8") as f:
                existing_results = json.load(f).get("results", {})
        except Exception:
            existing_results = {}

    hash_map = {}
    if os.path.exists(hash_manifest_path):
        try:
            with open(hash_manifest_path, "r", encoding="utf-8") as f:
                hash_map = json.load(f)
        except Exception:
            hash_map = {}

    stats = {
        "date": today_str,
        "executed_at": datetime.now(TAIPEI_TZ).isoformat(),
        "results": existing_results
    }

    catalog = {}
    catalog_path = os.path.join("manifests", "endpoint_catalog.json")
    if os.path.exists(catalog_path):
        try:
            with open(catalog_path, "r", encoding="utf-8") as f:
                catalog = json.load(f)
        except Exception:
            catalog = {}

    for src in sources_to_run:
        if src not in SOURCES:
            logging.warning(f"Unknown source: {src}. Skipping.")
            continue

        info = SOURCES[src]
        src_headers = {**HEADERS, "Referer": info.get("referer", HEADERS["Referer"])}
        logging.info(f"Processing source: {info['name']} ({src})")
        endpoints_meta = get_endpoints(info["spec_url"])

        # 同步更新資料字典目錄
        if src not in catalog:
            catalog[src] = {}
        for item in endpoints_meta:
            catalog[src][item["slug"]] = {
                "name": item["summary"],
                "path": item["path"],
                "source": src,
                "source_name": info["name"],
                "description": item["description"]
            }

        if limit_endpoints and limit_endpoints > 0:
            logging.info(f"Limiting to first {limit_endpoints} endpoints for testing.")
            endpoints_meta = endpoints_meta[:limit_endpoints]

        stats["results"][src] = {
            "total_endpoints": len(endpoints_meta),
            "saved": 0,
            "unchanged": 0,
            "empty_or_skipped": 0,
            "failed": 0
        }

        for idx, item in enumerate(endpoints_meta, 1):
            path = item["path"]
            slug = item["slug"]
            summary = item["summary"]
            out_dir = os.path.join("data", src, slug, year_str)
            out_file = os.path.join(out_dir, f"{today_str}.parquet")
            hash_key = f"{src}/{slug}"

            full_url = f"{info['base_url']}/{path.lstrip('/')}"
            logging.info(f"[{idx}/{len(endpoints_meta)}] Fetching {src}: {summary} ({slug})...")

            data, err1 = safe_fetch(full_url, headers=src_headers)
            err2 = False
            if not data:
                data, err2 = safe_fetch(f"{full_url}?date={today_str}&response=json", headers=src_headers)

            df = normalize_payload(data)
            if df is not None and not df.empty:
                current_hash = compute_df_hash(df)
                prev_hash = "" if force else get_existing_hash(out_file, hash_key, hash_map)

                if not force and prev_hash and prev_hash == current_hash:
                    stats["results"][src]["unchanged"] += 1
                    logging.info(f"  [UNCHANGED] {summary} ({len(df)} rows, SHA256: {current_hash[:8]}) -> skipped overwrite")
                else:
                    os.makedirs(out_dir, exist_ok=True)
                    save_parquet(df, out_file, today_str)
                    hash_map[hash_key] = current_hash
                    stats["results"][src]["saved"] += 1
                    logging.info(f"  [OK] Saved {summary} ({len(df)} rows, SHA256: {current_hash[:8]}) -> {out_file}")
            elif err1 and err2:
                stats["results"][src]["failed"] += 1
                logging.warning(f"  [FAIL] Request error for {summary}")
            else:
                stats["results"][src]["empty_or_skipped"] += 1
                logging.info(f"  [SKIP] No data returned for {summary}")

            time.sleep(sleep_interval)

    # 儲存全市場資料端點字典 catalog
    os.makedirs("manifests", exist_ok=True)
    with open(catalog_path, "w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2, ensure_ascii=False)
    logging.info(f"Updated global endpoint catalog at {catalog_path}")

    # 儲存當日執行日誌與內容雜湊索引
    os.makedirs(log_dir, exist_ok=True)
    with open(hash_manifest_path, "w", encoding="utf-8") as f:
        json.dump(hash_map, f, indent=2, ensure_ascii=False, sort_keys=True)
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2, ensure_ascii=False)

    logging.info(f"=== Completed Ingestion for {today_str}. Manifest saved to {manifest_path} ===")
    valid_sources = [s for s in sources_to_run if s in SOURCES]
    if valid_sources and all(stats["results"].get(s, {}).get("total_endpoints", 0) == 0 for s in valid_sources):
        logging.error("All requested sources returned 0 endpoints from Swagger spec.")
        return False
    return True

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TWSE/TPEx/TAIFEX OpenAPI Data Ingest")
    parser.add_argument("--date", type=str, default=None, help="Target date in YYYYMMDD format (default: today)")
    parser.add_argument("--sources", type=str, default="twse,tpex,taifex", help="Comma-separated sources: twse,tpex,taifex")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of endpoints per source (for testing)")
    parser.add_argument("--sleep", type=float, default=1.2, help="Sleep interval between requests in seconds")
    parser.add_argument("--force", action="store_true", help="Force overwrite existing parquet files even when content hash matches")
    args = parser.parse_args()

    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    ok = run(target_date=args.date, sources_to_run=sources, limit_endpoints=args.limit, sleep_interval=args.sleep, force=args.force)
    sys.exit(0 if ok else 1)
