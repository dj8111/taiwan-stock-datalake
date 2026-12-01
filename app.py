#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Taiwan Stock DataLake 網頁查詢伺服器 (app.py)
核心資料源：直接讀取本機數據湖或 GitHub 儲存庫 (dj8111/taiwan-stock-datalake)。
採用原生 DuckDB 零拷貝查詢引擎（透過 datalake_core 與 MCP Server 共用核心邏輯）。
"""

import os
import sys
import json
import time
import urllib.parse
from http.server import HTTPServer, SimpleHTTPRequestHandler
import argparse
import threading
import webbrowser

from datalake_core import (
    DATA_DIR,
    DUCKDB_AVAILABLE,
    GITHUB_BRANCH,
    GITHUB_REPO,
    RAW_BASE_URL,
    execute_readonly_sql,
    list_local_endpoints,
    load_catalog,
    query_endpoint_data,
)

PORT = 8888
WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")


class DataLakeRequestHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=WEB_DIR, **kwargs)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)

        if path == "/api/catalog":
            self.handle_api_catalog()
        elif path == "/api/data":
            self.handle_api_data(query)
        elif path == "/api/status":
            self.handle_api_status()
        elif path in ["", "/", "/index.html"]:
            self.send_file(os.path.join(WEB_DIR, "index.html"), "text/html; charset=utf-8")
        else:
            super().do_GET()

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/sql":
            content_length = int(self.headers.get("Content-Length", 0))
            post_body = self.rfile.read(content_length).decode("utf-8")
            self.handle_api_sql(post_body)
        else:
            self.send_error(404, "Endpoint not found")

    def handle_api_status(self):
        status = {
            "source": f"GitHub ({GITHUB_REPO})",
            "branch": GITHUB_BRANCH,
            "raw_base": RAW_BASE_URL,
            "duckdb_available": DUCKDB_AVAILABLE,
            "has_local_data": os.path.exists(DATA_DIR),
            "server_time": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        self.send_json(status)

    def handle_api_catalog(self):
        catalog = load_catalog(prefer_github=False)
        local_parquet_endpoints = list_local_endpoints()

        for src, items in catalog.items():
            for slug, item in items.items():
                key = f"{src}/{slug}"
                item["has_local"] = key in local_parquet_endpoints
                item["has_github"] = True

        self.send_json(catalog)

    def handle_api_data(self, query):
        source = query.get("source", [""])[0]
        endpoint = query.get("endpoint", [""])[0]
        try:
            limit = max(1, min(int(query.get("limit", [200])[0]), 500))
        except (ValueError, TypeError):
            self.send_json({"error": "Invalid limit parameter; must be an integer"}, status=400)
            return

        if not source or not endpoint:
            self.send_json({"error": "Missing source or endpoint parameter"}, status=400)
            return

        if not DUCKDB_AVAILABLE:
            self.send_json({"error": "DuckDB is not installed in current Python environment"}, status=500)
            return

        try:
            date = query.get("date", ["latest"])[0]
            result = query_endpoint_data(source, endpoint, date=date, limit=limit, prefer_github=False)
            self.send_json(result)
        except Exception as e:
            self.send_json({"error": str(e)}, status=400)

    def handle_api_sql(self, body_text):
        if not DUCKDB_AVAILABLE:
            self.send_json({"error": "DuckDB is not installed in current Python environment"}, status=500)
            return

        try:
            payload = json.loads(body_text) if body_text else {}
            sql = payload.get("sql", "").strip()
            result = execute_readonly_sql(sql, default_limit=500)
            self.send_json(result)
        except PermissionError as e:
            self.send_json({"error": str(e)}, status=403)
        except Exception as e:
            self.send_json({"error": str(e)}, status=400)

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def send_file(self, filepath, content_type):
        if not os.path.exists(filepath):
            self.send_error(404, "File not found")
            return
        with open(filepath, "rb") as f:
            content = f.read()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


def start_server(port=PORT, host="127.0.0.1", auto_open=True):
    actual_port = port
    server = None
    for attempt_port in range(port, port + 20):
        try:
            server = HTTPServer((host, attempt_port), DataLakeRequestHandler)
            actual_port = attempt_port
            break
        except OSError:
            continue

    if not server:
        print(f"[ERROR] 無法在端口 {port} ~ {port+20} 建立伺服器，請確認無其他程序佔用。")
        sys.exit(1)

    display_host = "localhost" if host in ("127.0.0.1", "0.0.0.0") else host
    url = f"http://{display_host}:{actual_port}"
    print("============================================================")
    print("  Taiwan Stock DataLake 數據湖查詢平台")
    print("  資料來源: 本機 Parquet 數據湖 + GitHub 雲端備援")
    print(f"  本機服務網址: {url} (監聽: {host})")
    print(f"  DuckDB 原生引擎: {'已啟用 (高效零拷貝)' if DUCKDB_AVAILABLE else '未啟用'}")
    print("============================================================")

    if auto_open:
        def open_browser():
            time.sleep(0.8)
            try:
                webbrowser.open(url)
            except Exception:
                pass
        threading.Thread(target=open_browser, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n伺服器已正常停止。")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Taiwan Stock DataLake Web Server")
    parser.add_argument("--port", type=int, default=PORT, help=f"Port to listen on (default {PORT})")
    parser.add_argument("--host", type=str, default="127.0.0.1", help="Host to bind (default 127.0.0.1)")
    parser.add_argument("--no-open", action="store_true", help="Do not automatically open browser")
    args = parser.parse_args()
    start_server(port=args.port, host=args.host, auto_open=not args.no_open)
