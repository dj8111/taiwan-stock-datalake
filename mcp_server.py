#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taiwan Stock DataLake MCP Server (mcp_server.py)
提供標準 Model Context Protocol (MCP) 工具介面，可透過 stdio 或 HTTP 串接，
查詢 GitHub (dj8111/taiwan-stock-datalake) 雲端與本機 Parquet 數據湖資料。
"""

import os
import sys
import glob
import logging
import argparse
from typing import Any

# 所有 log 強制走 stderr，避免污染 MCP stdio JSON-RPC 通道
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("datalake_mcp")

# 確保不論從何工作目錄啟動皆能匯入專案根目錄之 datalake_core
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

try:
    from mcp.server.mcpserver import MCPServer
except ImportError:
    from mcp.server.fastmcp import FastMCP as MCPServer  # 相容 mcp<2

import datalake_core as core

mcp = MCPServer(
    name="taiwan-stock-datalake",
    instructions=(
        "查詢台股全市場開放數據湖（TWSE 證交所、TPEx 櫃買中心、TAIFEX 期交所、TDCC 集保中心）。"
        "支援直接讀取 GitHub 儲存庫抓回來的最新 Parquet 分區與本機資料。"
        "常用流程：1) 用 search_endpoints 搜尋端點代號；"
        "2) 用 list_available_dates / get_endpoint_schema 查看可用日期與欄位；"
        "3) 用 query_endpoint 依條件查詢或用 run_sql (搭配 preload_endpoints) 執行 DuckDB SQL 跨表分析。"
        "若要強制向 GitHub 取得最新遠端檔案（包含本機尚未同步的日期），請設定 prefer_github=True。"
    ),
)


def _use_github(prefer_github: bool | None) -> bool:
    return core.DEFAULT_PREFER_GITHUB if prefer_github is None else bool(prefer_github)


@mcp.tool()
def get_datalake_status(refresh_github: bool = False) -> dict[str, Any]:
    """
    取得 Taiwan Stock DataLake 狀態總覽，包含 GitHub 儲存庫設定、各資料源可用日期與本機快取狀態。

    Args:
        refresh_github: 是否強制重新向 GitHub API 取得最新檔案樹（預設使用 5 分鐘快取）。
    """
    tree = core.get_github_tree(force_refresh=refresh_github)
    gh_dates_by_src: dict[str, set[str]] = {}
    gh_file_counts: dict[str, int] = {}
    for p in tree:
        if p.startswith("data/") and p.endswith(".parquet"):
            parts = p.split("/")
            if len(parts) >= 4:
                src = parts[1]
                date_str = os.path.splitext(parts[-1])[0]
                gh_file_counts[src] = gh_file_counts.get(src, 0) + 1
                gh_dates_by_src.setdefault(src, set()).add(date_str)

    local_eps = core.list_local_endpoints()
    cached_files = glob.glob(os.path.join(core.CACHE_DIR, "*.parquet"))

    return {
        "github_repo": core.GITHUB_REPO,
        "github_branch": core.GITHUB_BRANCH,
        "raw_base_url": core.RAW_BASE_URL,
        "prefer_github_default": core.DEFAULT_PREFER_GITHUB,
        "has_github_token": bool(core.GITHUB_TOKEN),
        "duckdb_available": core.DUCKDB_AVAILABLE,
        "local_endpoints_count": len(local_eps),
        "cached_github_parquet_count": len(cached_files),
        "github_summary": {
            src: {
                "parquet_files": gh_file_counts.get(src, 0),
                "available_dates_count": len(dates),
                "latest_date": max(dates) if dates else None,
            }
            for src, dates in sorted(gh_dates_by_src.items())
        },
    }


@mcp.tool()
def search_endpoints(
    query: str = "",
    source: str = "all",
    limit: int = 30,
    prefer_github: bool | None = None,
) -> dict[str, Any]:
    """
    搜尋可用的市場資料端點目錄（支援中文名稱、slug 代號、API 路徑與說明關鍵字）。

    Args:
        query: 搜尋關鍵字（例如 "收盤"、"三大法人"、"期貨"、"集保"、"2330"、"STOCK_DAY"）；留空則列出全部。
        source: 資料來源篩選，可選 "all"、"twse"、"tpex"、"taifex"、"tdcc"。
        limit: 最多回傳幾筆端點（預設 30，上限 200）。
        prefer_github: 是否優先從 GitHub 讀取最新端點目錄。
    """
    use_gh = _use_github(prefer_github)
    catalog = core.load_catalog(prefer_github=use_gh)
    src_filter = (source or "all").strip().lower()
    kw = (query or "").strip().lower()
    safe_limit = max(1, min(int(limit), 200))

    matches: list[dict[str, str]] = []
    for src_key, items in catalog.items():
        if src_filter != "all" and src_key != src_filter:
            continue
        for slug, info in items.items():
            name = str(info.get("name", ""))
            path = str(info.get("path", ""))
            desc = str(info.get("description", ""))
            if not kw or (
                kw in name.lower()
                or kw in slug.lower()
                or kw in path.lower()
                or kw in desc.lower()
            ):
                matches.append(
                    {
                        "source": src_key,
                        "source_name": str(info.get("source_name", src_key.upper())),
                        "endpoint": slug,
                        "name": name,
                        "path": path,
                        "description": desc,
                    }
                )

    return {
        "total_matched": len(matches),
        "returned": min(len(matches), safe_limit),
        "endpoints": matches[:safe_limit],
    }


@mcp.tool()
def list_available_dates(
    source: str,
    endpoint: str,
    prefer_github: bool | None = None,
    refresh_github: bool = False,
) -> dict[str, Any]:
    """
    查詢指定端點在本機與 GitHub 上實際已抓取的日期清單 (YYYYMMDD)。

    Args:
        source: 資料來源 ("twse" | "tpex" | "taifex" | "tdcc")。
        endpoint: 端點 slug 代號（例如 "exchangeReport_STOCK_DAY_ALL"、"DailyMarketReportFut"、"share_distribution"）。
        prefer_github: 若為 True，會主動比對 GitHub 遠端完整日期清單。
        refresh_github: 是否忽略 5 分鐘快取重新抓取 GitHub 檔案樹。
    """
    use_gh = _use_github(prefer_github)
    dates = core.list_endpoint_dates(
        source=source,
        endpoint=endpoint,
        prefer_github=True if use_gh else False,
        force_refresh=refresh_github,
    )
    # 即使本機有部分日期，也若明確或無結果時補充 GitHub 清單；預設一律回報兩者方便對照
    if not dates["github"]:
        dates = core.list_endpoint_dates(
            source=source,
            endpoint=endpoint,
            prefer_github=True,
            force_refresh=refresh_github,
        )
    return {
        "source": source.lower(),
        "endpoint": endpoint,
        "local_dates": dates["local"],
        "github_dates": dates["github"],
        "latest_local": dates["local"][-1] if dates["local"] else None,
        "latest_github": dates["github"][-1] if dates["github"] else None,
    }


@mcp.tool()
def get_endpoint_schema(
    source: str,
    endpoint: str,
    date: str = "latest",
    prefer_github: bool | None = None,
) -> dict[str, Any]:
    """
    查詢指定端點 Parquet 資料集的欄位結構 (Schema) 與資料筆數。

    Args:
        source: 資料來源 ("twse" | "tpex" | "taifex" | "tdcc")。
        endpoint: 端點 slug 代號。
        date: "latest"（最新一日）、"YYYYMMDD"（指定日期）或 "all"（全部合併）。
        prefer_github: 若為 True，優先從 GitHub 雲端取得該日期資料並快取至本機。
    """
    return core.describe_endpoint(
        source=source,
        endpoint=endpoint,
        date=date,
        prefer_github=_use_github(prefer_github),
    )


@mcp.tool()
def query_endpoint(
    source: str,
    endpoint: str,
    date: str = "latest",
    filter_column: str = "",
    filter_value: str = "",
    columns: str = "",
    order_by: str = "",
    limit: int = 50,
    prefer_github: bool | None = None,
) -> dict[str, Any]:
    """
    查詢指定端點的市場資料，支援自動從 GitHub 下載快取與條件篩選。

    Args:
        source: 資料來源 ("twse" | "tpex" | "taifex" | "tdcc")。
        endpoint: 端點 slug 代號（可用 search_endpoints 查詢）。
        date: 查詢日期，支援 "latest"（預設最新日）、"YYYYMMDD"（如 "20261201"）或 "all"。
        filter_column: 篩選欄位名稱（如 "Code"、"證券代號"、"Contract"），留空則不篩選。
        filter_value: 篩選關鍵字（大小寫不敏感模糊比對，例如 "2330"、"台積電"、"TX"）。
        columns: 逗號分隔的指定回傳欄位（留空回傳全部欄位）。
        order_by: 排序欄位與方向（如 "TradeVolume DESC" 或 "ClosingPrice ASC"）。
        limit: 最多回傳筆數（預設 50，上限 500）。
        prefer_github: 若為 True，優先讀取 GitHub 最新抓取資料；若為 False，先讀本機，無資料時自動改抓 GitHub。
    """
    return core.query_endpoint_data(
        source=source,
        endpoint=endpoint,
        date=date,
        filter_column=filter_column,
        filter_value=filter_value,
        columns=columns,
        order_by=order_by,
        limit=limit,
        prefer_github=_use_github(prefer_github),
    )


@mcp.tool()
def run_sql(
    sql: str,
    preload_endpoints: list[str] | None = None,
    date: str = "latest",
    prefer_github: bool | None = None,
) -> dict[str, Any]:
    """
    執行唯讀 DuckDB SQL 查詢（支援跨端點 JOIN、彙總與視窗函數）。

    Args:
        sql: 唯讀 SQL（僅允許 SELECT / WITH / DESCRIBE / SHOW）。
             若使用 preload_endpoints=["twse/exchangeReport_STOCK_DAY_ALL"]，
             會自動從 GitHub/本機載入並建立暫存檢視表 "twse__exchangeReport_STOCK_DAY_ALL" 供 SQL 直接 FROM 查詢。
             亦可直接使用 read_parquet('data/twse/exchangeReport_STOCK_DAY_ALL/*/*.parquet', union_by_name=True)。
        preload_endpoints: 選填，預先載入的 "source/endpoint" 清單（會自動從 GitHub 下載快取並建立檢視表）。
        date: 搭配 preload_endpoints 使用的日期（"latest"、"YYYYMMDD" 或 "all"）。
        prefer_github: 搭配 preload_endpoints 使用，是否優先從 GitHub 下載最新檔案。
    """
    return core.execute_readonly_sql(
        sql=sql,
        preload_endpoints=preload_endpoints,
        date=date,
        prefer_github=_use_github(prefer_github),
        default_limit=200,
    )


def main():
    parser = argparse.ArgumentParser(description="Taiwan Stock DataLake MCP Server")
    parser.add_argument(
        "--transport",
        choices=["stdio", "sse", "streamable-http"],
        default="stdio",
        help="MCP transport protocol (default: stdio)",
    )
    parser.add_argument(
        "--prefer-github",
        action="store_true",
        help="Prefer reading latest Parquet & catalog directly from GitHub repo",
    )
    parser.add_argument("--repo", type=str, default=None, help="Override GitHub repo (owner/name)")
    parser.add_argument("--branch", type=str, default=None, help="Override GitHub branch (default: main)")
    args = parser.parse_args()

    if args.prefer_github:
        core.DEFAULT_PREFER_GITHUB = True
    if args.repo:
        core.GITHUB_REPO = args.repo
        core.RAW_BASE_URL = f"https://raw.githubusercontent.com/{core.GITHUB_REPO}/{core.GITHUB_BRANCH}"
        core.API_BASE_URL = f"https://api.github.com/repos/{core.GITHUB_REPO}"
    if args.branch:
        core.GITHUB_BRANCH = args.branch
        core.RAW_BASE_URL = f"https://raw.githubusercontent.com/{core.GITHUB_REPO}/{core.GITHUB_BRANCH}"

    logger.info(
        "Starting Taiwan Stock DataLake MCP Server (transport=%s, repo=%s@%s, prefer_github=%s)",
        args.transport,
        core.GITHUB_REPO,
        core.GITHUB_BRANCH,
        core.DEFAULT_PREFER_GITHUB,
    )
    mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
