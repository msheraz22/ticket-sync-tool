# Ticket Sync Tool

Ek lightweight Python backend sync utility jo FastAPI mock API se paginated tickets fetch karti hai, exponential backoff retries aur validation ke saath SQLite mein idempotent upsert karti hai, missing tickets detect/backfill karti hai, aur `collections.Counter` ke zariye summary reports + file logs generate karti hai.

## Features

- **FastAPI Mock Server (`mock_api.py`)**: Paginated tickets endpoint aur simulated transient failures (`500` errors) for local testing.
- **Retry with Exponential Backoff**: Transient API failures par `1s`, `2s`, `4s` delays ke saath retry mechanism.
- **Generator-Based Pagination**: Memory-friendly page-by-page fetching.
- **SQLite Upsert & Incremental Sync**: `tickets.db` mein duplicate-free upsert, `sync_state` table mein `last_sync_time` save, aur `--full` / incremental (`updated_since`) modes.
- **Missing Ticket Detection & Backfill**: Local DB aur remote records ke gaps identify karke `--backfill` ke zariye recover karna.
- **Validation & Custom Exceptions**: `APIUnavailableError` aur `InvalidTicketDataError` ke saath schema/data checks.
- **Reporting & File Logging**: Status/priority counts, stale open tickets (`> 3 days`), CLI summary output, aur `ticket_sync.log` mein structured logs.
- **Unit Test Suite (`test_ticket_sync.py`)**: Retries, bad data rejection, idempotency, backfill, reporting, aur Windows SQLite connection cleanup (`contextlib.closing`) ki verification.

## Project Structure

```text
ticket_sync_tool/
├── mock_api.py          # FastAPI mock server
├── ticket_sync.py       # Sync engine, SQLite layer, retry decorator, CLI & reports
├── test_ticket_sync.py  # unittest suite
├── .gitignore
└── README.md
```

## Setup (Windows PowerShell)

```powershell
cd "C:\Users\gfff\Desktop\Chapter 1\ticket_sync_tool"
python -m venv .venv
.venv\Scripts\activate
pip install fastapi uvicorn requests
```

## Usage

### 1. Start the Mock API (Terminal 1)

```powershell
uvicorn mock_api:app --reload --port 8000
```

### 2. Run Full Sync + Backfill (Terminal 2)

```powershell
python ticket_sync.py --full --backfill
```

### 3. Run Incremental Sync

```powershell
python ticket_sync.py
```

### 4. Inspect Logs

```powershell
Get-Content ticket_sync.log -Tail 20
```

## Running Tests

```powershell
python -m unittest test_ticket_sync.py -v
```

## Notes

- Local artifacts jaise `.venv/`, `__pycache__/`, `tickets.db`, aur `ticket_sync.log` `.gitignore` ke zariye excluded hain.
- Windows par SQLite temp-file locks (`WinError 32`) se bachne ke liye connections `contextlib.closing` ke saath close kiye jaate hain.
