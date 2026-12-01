# Taiwan Stock DataLake (TWSE / TPEx / TAIFEX / TDCC)

基於 GitHub Actions 與本機 Windows 排程的台股開放數據湖管線。自動自官方 OpenAPI (Swagger) 採集全市場盤後數據（證交所、櫃買中心、期交所）、整合同步集保戶股權分散表與新股交付日程，並以 Apache Parquet 分區儲存，可無縫透過 DuckDB 提供給 AI Agent (MCP) 查詢與長期量化回測。

---

## 系統架構

```
┌────────────────────────────────────────────────────────────────────────┐
│                        GitHub Actions Workflows                        │
│                                                                        │
│ [Daily: 16:30 & 21:30 CST]                [Weekly: Fri 21:30 & Sat 09:30]
│  TWSE / TPEx Dynamic Collector            TDCC Share Distribution      │
│         │                                           │                  │
│         ▼                                           ▼                  │
│  Swagger Spec Parser (v1)                 MD5 Hash Deduplication       │
│  (過濾路徑變數，採集全市場日頻數據)           (無變動直接跳過，具冪等性)  │
│         │                                           │                  │
│         └─────────────────────┬─────────────────────┘                  │
│                               ▼                                        │
│                 Parquet Serializer (Snappy)                            │
│                 data/{source}/{endpoint}/{YYYY}/{Date}.parquet         │
│                               │                                        │
│                               ▼                                        │
│                 Git Commit & Push (Hot Storage)                        │
│                                                                        │
│ [Annual: Jan 1 03:00 CST]                                              │
│  Annual Data Archival Workflow                                         │
│         │                                                              │
│         ├─── 1. Package: taiwan_stock_YYYY.tar.gz + SHA256             │
│         ├─── 2. Upload to GitHub Releases (Tag: archive-YYYY)          │
│         ├─── 3. Sync to Cloudflare R2 / AWS S3 (Cold Storage)          │
│         └─── 4. Git Prune: 建立發布保護屏障後安全修剪本機歷史目錄      │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 目錄分區結構 (Partitioning)

```text
taiwan-stock-datalake/
├── .github/
│   └── workflows/
│       ├── daily_market_ingest.yml    # TWSE/TPEx/TAIFEX 每日排程 (16:30 & 21:30，含內容去重)
│       ├── weekly_tdcc_ingest.yml     # TDCC 每週集保股權分散與交付日程 (週五晚 & 週六晨)
│       └── annual_archive.yml         # 每年 1/1 自動打包 Release 與同步 R2/S3
├── data/
│   ├── twse/                          # 臺灣證券交易所 (日頻)
│   │   ├── exchangeReport_STOCK_DAY_ALL/
│   │   │   └── 2026/
│   │   │       ├── 20261104.parquet
│   │   │       └── 20261105.parquet
│   │   └── fund_T86/                  # 三大法人買賣超
│   ├── tpex/                          # 證券櫃檯買賣中心 (日頻)
│   │   └── tpex_mainboard_daily_close_quotes/
│   ├── taifex/                        # 臺灣期貨交易所 (日頻)
│   │   └── DailyMarketReportFut/
│   └── tdcc/                          # 臺灣集中保管結算所 (週頻)
│       └── share_distribution/
│           └── 2026/
│               ├── 20261106.parquet
│               └── 20261106.md5
├── manifests/                         # 每日抓取日誌與內容雜湊索引
│   └── 2026/
│       ├── 20261105.json
│       └── 20261201_hashes.json
├── scripts/
│   ├── fetch_twse_tpex.py             # 動態 OpenAPI 爬蟲 (TWSE/TPEx/TAIFEX，含 SHA256 內容去重)
│   ├── fetch_tdcc.py                  # TDCC 爬蟲 (含編碼自適應與 MD5 去重)
│   ├── fetch_tdcc_issuance.py         # TDCC 帳簿劃撥交付日程爬蟲
│   ├── run_daily_ingest.bat           # Windows 本機每日排程執行腳本
│   ├── run_weekly_tdcc.bat            # Windows 本機每週 TDCC 排程執行腳本
│   ├── run_archive_backup.bat         # Windows 本機年度封存與 R2/S3 備份腳本
│   ├── archive_storage.py             # 打包、雜湊校驗與雲端上傳 (R2/S3)
│   └── query_duckdb.py                # DuckDB 跨日查詢與 MCP 範例
├── web/
│   └── index.html                     # 數據湖查詢工作台前端 (Tailwind + Chart.js)
├── datalake_core.py                   # 共用 DuckDB + GitHub 遠端/本機 Parquet 查詢核心
├── mcp_server.py                      # MCP Server (stdio / HTTP)，供 AI 串接查詢
├── app.py                             # 輕量本機 Web API 伺服器 (DuckDB 即時查詢)
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 本地快速啟動

### 1. 安裝環境依賴
```bash
pip install -r requirements.txt
```

### 2. 啟動視覺化網頁查詢工作台 (Web Console)
```bash
py -3.12 app.py
```
啟動後於瀏覽器開啟 **`http://localhost:8888`** 即可：
- 🔍 **端點目錄檢視**：瀏覽全市場 OpenAPI（TWSE / TPEx / TAIFEX / TDCC）端點中文名稱與規格。
- 📊 **個股/數據互動檢視**：以表格檢視 Parquet 數據並一鍵匯出 CSV。
- ⚡ **DuckDB SQL 工作台**：直接撰寫標準 SQL，零拷貝極速查詢 Parquet 分區數據。

### 3. 測試 TWSE/TPEx/TAIFEX 採集 (煙霧測試)
```bash
# 限制僅擷取每個來源前 3 個端點進行快速驗證
py -3.12 scripts/fetch_twse_tpex.py --limit 3

# 僅擷取期交所 (TAIFEX) 全端點
py -3.12 scripts/fetch_twse_tpex.py --sources taifex
```

### 4. Windows 本機排程設定
本專案已提供排程批次檔與 Windows 工作排程器任務：
- `scripts/run_daily_ingest.bat`：週一至週五 `16:30` 與 `21:30` 執行 `TWSE / TPEx / TAIFEX` 每日採集（內建 SHA256 內容去重，無異動不覆蓋；日誌寫入 `logs/`）。
- `scripts/run_weekly_tdcc.bat`：每週五 `21:40` 與週六 `09:30` 執行 `TDCC` 集保股權分散與新股交付日程採集。
- `scripts/run_archive_backup.bat`：每年 `1/1 03:30` 打包前一年度資料與 SHA256 校驗檔至 `archives/`（若有設定 R2/S3 環境變數則同步上傳）。

### 4. 測試 TDCC 集保戶股權分散表
```bash
python scripts/fetch_tdcc.py
# 再次執行測試冪等性（應輸出 [SKIP] No changes detected 且不覆蓋）
python scripts/fetch_tdcc.py
```

### 5. 驗證 DuckDB 查詢
```bash
py -3.12 scripts/query_duckdb.py 2330
```

---

## MCP Server 串接與 GitHub 資料查詢指南

本專案提供標準 **Model Context Protocol (MCP)** 伺服器 [mcp_server.py](mcp_server.py)，可讓 Claude Desktop、Antigravity、Cursor、VS Code 等 AI 客戶端直接查詢 **GitHub 雲端數據湖** 與本機 Parquet 分區。

### 1. 提供工具一覽
- `get_datalake_status`：檢視 GitHub 儲存庫、各市場（`twse` / `tpex` / `taifex` / `tdcc`）最新抓取日期與本機快取狀態。
- `search_endpoints`：以中文關鍵字或 slug 搜尋全市場 500+ 端點。
- `list_available_dates`：列出指定端點在本機與 GitHub 上實際擁有的 `YYYYMMDD` 日期。
- `get_endpoint_schema`：查看端點欄位名稱、型別與資料筆數。
- `query_endpoint`：依日期、欄位關鍵字、排序與筆數上限直接查詢資料（支援 `prefer_github=True` 直連 GitHub 最新檔並自動快取至 `.cache/parquet/`）。
- `run_sql`：執行唯讀 DuckDB SQL（支援 `preload_endpoints=["twse/exchangeReport_STOCK_DAY_ALL", "taifex/DailyMarketReportFut"]` 自動從 GitHub 載入並建立 `twse__exchangeReport_STOCK_DAY_ALL` 等暫存檢視表供 JOIN 分析）。

### 2. MCP 客戶端設定範例 (`mcp_config.json` / `claude_desktop_config.json`)

**模式 A：優先查詢 GitHub 雲端抓取的最新資料（推薦）**
```json
{
  "mcpServers": {
    "taiwan-stock-datalake": {
      "command": "py",
      "args": [
        "-3.12",
        "c:\\001_Dev\\004_證券OpenAPI\\mcp_server.py",
        "--prefer-github"
      ],
      "env": {
        "DATALAKE_GITHUB_REPO": "dj8111/taiwan-stock-datalake",
        "DATALAKE_GITHUB_BRANCH": "main"
      }
    }
  }
}
```

**模式 B：本機優先、無資料時自動改抓 GitHub**
將上方 `args` 中的 `"--prefer-github"` 移除即可（預設先查本機 `data/`，若查詢的日期或端點僅存在於 GitHub，會自動從 GitHub 下載並快取）。

> 若為私人儲存庫或頻繁查詢（超過未登入 GitHub API 每小時 60 次限制），可在 `env` 加入 `"GITHUB_TOKEN": "ghp_你的Token"`。

---

## GitHub Actions 設定指引

### 1. 啟用 Actions 寫入權限
請前往 GitHub 儲存庫：
`Settings` -> `Actions` -> `General` -> `Workflow permissions` -> 選擇 **`Read and write permissions`**。

### 2. 設定雲端冷儲存密鑰 (選填，若啟用 R2 / S3 歸檔)
於 `Settings` -> `Secrets and variables` -> `Actions` 新增：
* **Cloudflare R2**（推薦，免傳出流量費）：
  - `R2_ACCOUNT_ID`
  - `R2_ACCESS_KEY_ID`
  - `R2_SECRET_ACCESS_KEY`
  - `R2_BUCKET_NAME`
* **AWS S3**（備選）：
  - `AWS_ACCESS_KEY_ID`
  - `AWS_SECRET_ACCESS_KEY`
  - `AWS_REGION`
  - `S3_BUCKET_NAME`

---

## 重要優化特色說明

1. **路徑變數過濾 (Path Parameter Filtering)**：
   自動解析 Swagger 時，嚴格排除含有 `{stockNo}` 等路徑參數的端點，避免產生大量 404 請求與被交易所 WAF 封鎖。
2. **兩階段日頻排程**：
   - 每日 16:30 CST 採集收盤價與第一波三大法人。
   - 每日 21:30 CST 執行第二波覆蓋，確保融資融券與借券賣出完整入庫。
3. **TDCC 釋出延遲防禦**：
   週五 21:30 與週六 09:30 雙重排程，比對 MD5 與實際統計日期，避免因官方延遲釋出造成漏抓。
4. **DuckDB 與 MCP 支援**：
   Parquet 遵循標準列式分區結構，DuckDB 透過 `union_by_name=True` 支援高效的跨日期掃描與 Schema Drift 容錯，可直接外掛至 Model Context Protocol (MCP) Server 提供給 AI 即時分析。

