from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import wraps
import json
import logging
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple, TypeVar

import requests

F = TypeVar("F", bound=Callable[..., Any])


# --- Custom Exceptions ---


class APIUnavailableError(Exception):
    """Raised when the remote ticket API cannot be reached or keeps failing."""


class InvalidTicketDataError(Exception):
    """Raised when a ticket payload fails validation."""


# --- Logging Setup ---


def setup_logger(log_path: Path = Path("ticket_sync.log")) -> logging.Logger:
    logger = logging.getLogger("ticket_sync")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        handler = logging.FileHandler(log_path, encoding="utf-8")
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


# --- Retry Decorator ---


def retry_with_backoff(
    max_retries: int = 3,
    base_delay: float = 1.0,
    sleep_func: Callable[[float], None] = time.sleep,
) -> Callable[[F], F]:
    """Retry failed API calls up to max_retries with exponential backoff (1s, 2s, 4s)."""

    def decorator(func: F) -> F:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            logger = logging.getLogger("ticket_sync")
            attempt = 0
            while True:
                try:
                    return func(*args, **kwargs)
                except (
                    requests.Timeout,
                    requests.ConnectionError,
                    requests.HTTPError,
                    ValueError,
                ) as exc:
                    attempt += 1
                    if attempt > max_retries:
                        logger.error(
                            "API call '%s' failed after %d retries: %s",
                            func.__name__,
                            max_retries,
                            exc,
                        )
                        raise APIUnavailableError(
                            f"Ticket API unavailable after {max_retries} retries: {exc}"
                        ) from exc

                    delay = base_delay * (2 ** (attempt - 1))
                    logger.warning(
                        "Retry %d/%d for '%s' in %.1fs due to: %s",
                        attempt,
                        max_retries,
                        func.__name__,
                        delay,
                        exc,
                    )
                    sleep_func(delay)

        return wrapper  # type: ignore[return-value]

    return decorator


# --- Ticket Model & Validation ---


@dataclass(frozen=True)
class TicketRecord:
    id: int
    subject: str
    status: str
    priority: str
    created_at: str
    updated_at: str

    @classmethod
    def from_api(cls, payload: Dict[str, Any]) -> TicketRecord:
        if not isinstance(payload, dict):
            raise InvalidTicketDataError("Ticket payload must be a JSON object.")

        required_fields = ("id", "subject", "status", "priority", "created_at", "updated_at")
        for field_name in required_fields:
            if field_name not in payload:
                raise InvalidTicketDataError(f"Missing required field: '{field_name}'.")

        ticket_id = payload["id"]
        if isinstance(ticket_id, bool) or not isinstance(ticket_id, int) or ticket_id <= 0:
            raise InvalidTicketDataError(f"Invalid ticket id: {ticket_id!r}")

        subject = str(payload["subject"]).strip()
        status = str(payload["status"]).strip().lower()
        priority = str(payload["priority"]).strip().lower()
        created_at = str(payload["created_at"]).strip()
        updated_at = str(payload["updated_at"]).strip()

        if not subject or not status or not priority:
            raise InvalidTicketDataError("Ticket subject, status, and priority are required.")

        try:
            datetime.fromisoformat(created_at.replace("Z", "+00:00"))
            datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
        except ValueError as exc:
            raise InvalidTicketDataError(f"Invalid timestamp in ticket {ticket_id}: {exc}") from exc

        return cls(
            id=ticket_id,
            subject=subject,
            status=status,
            priority=priority,
            created_at=created_at,
            updated_at=updated_at,
        )


# --- API Client ---


class TicketClient:
    """HTTP client for fetching paginated tickets from the mock API."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8000",
        timeout: float = 5.0,
        session: Optional[requests.Session] = None,
        retry_decorator: Optional[Callable[[F], F]] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = session or requests.Session()
        self.logger = logging.getLogger("ticket_sync")
        self._retry = retry_decorator or retry_with_backoff(max_retries=3, base_delay=1.0)
        self._fetch_page = self._retry(self._request_page)

    def _request_page(
        self,
        page: int,
        per_page: int = 20,
        updated_since: Optional[str] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"page": page, "per_page": per_page}
        if updated_since:
            params["updated_since"] = updated_since

        response = self.session.get(
            f"{self.base_url}/tickets",
            params=params,
            timeout=self.timeout,
        )
        if response.status_code >= 500:
            raise requests.HTTPError(
                f"Server error {response.status_code} on page {page}",
                response=response,
            )
        response.raise_for_status()

        try:
            data = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError(f"Malformed JSON on page {page}: {exc}") from exc

        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise ValueError(f"Unexpected response structure on page {page}.")
        return data

    def iter_ticket_pages(
        self,
        per_page: int = 20,
        updated_since: Optional[str] = None,
    ) -> Iterator[List[TicketRecord]]:
        """Generator yielding validated ticket lists page by page until exhausted."""
        page = 1
        while True:
            payload = self._fetch_page(page=page, per_page=per_page, updated_since=updated_since)
            raw_tickets = payload.get("data", [])
            validated: List[TicketRecord] = []
            for item in raw_tickets:
                validated.append(TicketRecord.from_api(item))

            yield validated

            if not payload.get("has_next", False) or not raw_tickets:
                break
            page += 1

    def fetch_ticket_by_id(self, ticket_id: int) -> TicketRecord:
        """Fetch a single ticket for backfill."""
        fetch_single = self._retry(self._request_single)
        raw = fetch_single(ticket_id)
        return TicketRecord.from_api(raw)

    def _request_single(self, ticket_id: int) -> Dict[str, Any]:
        response = self.session.get(
            f"{self.base_url}/tickets/{ticket_id}",
            timeout=self.timeout,
        )
        if response.status_code >= 500:
            raise requests.HTTPError(
                f"Server error {response.status_code} for ticket {ticket_id}",
                response=response,
            )
        response.raise_for_status()
        try:
            return response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError(f"Malformed JSON for ticket {ticket_id}: {exc}") from exc


# --- SQLite Repository ---


class TicketDatabase:
    """SQLite persistence for tickets and sync metadata."""

    def __init__(self, db_path: Path | str = Path("tickets.db")) -> None:
        self.db_path = Path(db_path)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with closing(self._connect()) as conn, conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tickets (
                    id INTEGER PRIMARY KEY,
                    subject TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )

    def get_last_sync_time(self) -> Optional[str]:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT value FROM sync_state WHERE key = 'last_sync_time'"
            ).fetchone()
            return str(row["value"]) if row else None

    def set_last_sync_time(self, timestamp_iso: str) -> None:
        with closing(self._connect()) as conn, conn:
            conn.execute(
                """
                INSERT INTO sync_state (key, value)
                VALUES ('last_sync_time', ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (timestamp_iso,),
            )

    def get_all_ticket_ids(self) -> Set[int]:
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT id FROM tickets").fetchall()
            return {int(r["id"]) for r in rows}

    def get_all_tickets(self) -> List[TicketRecord]:
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT id, subject, status, priority, created_at, updated_at FROM tickets"
            ).fetchall()
            return [
                TicketRecord(
                    id=int(r["id"]),
                    subject=str(r["subject"]),
                    status=str(r["status"]),
                    priority=str(r["priority"]),
                    created_at=str(r["created_at"]),
                    updated_at=str(r["updated_at"]),
                )
                for r in rows
            ]

    def upsert_tickets(self, tickets: Iterable[TicketRecord]) -> Dict[str, int]:
        """Insert or update tickets; returns counts of added, updated, and unchanged."""
        stats = {"added": 0, "updated": 0, "unchanged": 0}
        with closing(self._connect()) as conn, conn:
            for ticket in tickets:
                existing = conn.execute(
                    """
                    SELECT subject, status, priority, created_at, updated_at
                    FROM tickets WHERE id = ?
                    """,
                    (ticket.id,),
                ).fetchone()

                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO tickets (id, subject, status, priority, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            ticket.id,
                            ticket.subject,
                            ticket.status,
                            ticket.priority,
                            ticket.created_at,
                            ticket.updated_at,
                        ),
                    )
                    stats["added"] += 1
                else:
                    current = (
                        existing["subject"],
                        existing["status"],
                        existing["priority"],
                        existing["created_at"],
                        existing["updated_at"],
                    )
                    incoming = (
                        ticket.subject,
                        ticket.status,
                        ticket.priority,
                        ticket.created_at,
                        ticket.updated_at,
                    )
                    if current == incoming:
                        stats["unchanged"] += 1
                    else:
                        conn.execute(
                            """
                            UPDATE tickets
                            SET subject = ?, status = ?, priority = ?, created_at = ?, updated_at = ?
                            WHERE id = ?
                            """,
                            (
                                ticket.subject,
                                ticket.status,
                                ticket.priority,
                                ticket.created_at,
                                ticket.updated_at,
                                ticket.id,
                            ),
                        )
                        stats["updated"] += 1
        return stats


# --- Sync Service & Reports ---


class TicketSyncService:
    def __init__(self, client: TicketClient, db: TicketDatabase) -> None:
        self.client = client
        self.db = db
        self.logger = logging.getLogger("ticket_sync")

    def sync_tickets(
        self,
        incremental: bool = True,
        per_page: int = 20,
    ) -> Dict[str, int]:
        """Run full or incremental sync and return added/updated/unchanged counts."""
        since = self.db.get_last_sync_time() if incremental else None
        self.logger.info("Starting ticket sync (incremental=%s, since=%s)", incremental, since)

        totals = {"added": 0, "updated": 0, "unchanged": 0}
        sync_started_at = datetime.now(timezone.utc).isoformat()

        for page_tickets in self.client.iter_ticket_pages(
            per_page=per_page,
            updated_since=since,
        ):
            page_stats = self.db.upsert_tickets(page_tickets)
            for key in totals:
                totals[key] += page_stats[key]

        self.db.set_last_sync_time(sync_started_at)
        self.logger.info("Sync complete: %s", totals)
        return totals

    def find_missing_ticket_ids(self, remote_ids: Iterable[int]) -> List[int]:
        """Compare API ticket IDs with local DB IDs and return missing ones."""
        local_ids = self.db.get_all_ticket_ids()
        missing = sorted(set(remote_ids) - local_ids)
        if missing:
            self.logger.warning("Detected %d missing local tickets: %s", len(missing), missing)
        else:
            self.logger.info("No missing tickets detected.")
        return missing

    def backfill_missing_tickets(self, missing_ids: Iterable[int]) -> Dict[str, int]:
        """Fetch only missing tickets from the API and upsert into SQLite."""
        fetched: List[TicketRecord] = []
        for ticket_id in missing_ids:
            fetched.append(self.client.fetch_ticket_by_id(ticket_id))
        stats = self.db.upsert_tickets(fetched)
        self.logger.info("Backfill complete (%d tickets): %s", len(fetched), stats)
        return stats

    def reports(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        """Generate status/priority Counter reports and tickets open > 3 days."""
        ref_now = now or datetime.now(timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)

        tickets = self.db.get_all_tickets()
        by_status: Counter[str] = Counter()
        by_priority: Counter[str] = Counter()
        stale_open: List[TicketRecord] = []
        threshold = timedelta(days=3)

        for ticket in tickets:
            by_status[ticket.status] += 1
            by_priority[ticket.priority] += 1
            created = datetime.fromisoformat(ticket.created_at.replace("Z", "+00:00"))
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            if ticket.status == "open" and (ref_now - created) > threshold:
                stale_open.append(ticket)

        return {
            "total_tickets": len(tickets),
            "by_status": dict(by_status),
            "by_priority": dict(by_priority),
            "open_over_3_days_count": len(stale_open),
            "open_over_3_days_ids": [t.id for t in stale_open],
        }


def run_cli(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Ticket Sync Tool")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--db", default="tickets.db")
    parser.add_argument("--log", default="ticket_sync.log")
    parser.add_argument("--full", action="store_true", help="Ignore last_sync_time")
    parser.add_argument("--backfill", action="store_true", help="Detect & backfill IDs 1..100")
    args = parser.parse_args(argv)

    logger = setup_logger(Path(args.log))
    client = TicketClient(base_url=args.base_url)
    db = TicketDatabase(Path(args.db))
    service = TicketSyncService(client=client, db=db)

    try:
        sync_stats = service.sync_tickets(incremental=not args.full)
        print(
            "Last sync: added={added}, updated={updated}, unchanged={unchanged}".format(
                **sync_stats
            )
        )
        logger.info("CLI sync stats: %s", sync_stats)

        if args.backfill:
            missing_ids = service.find_missing_ticket_ids(range(1, 101))
            if missing_ids:
                service.backfill_missing_tickets(missing_ids)

        report = service.reports()
        print(
            "Report: total={total_tickets}, statuses={by_status}, priorities={by_priority}, "
            "open_over_3_days={open_over_3_days_count}".format(**report)
        )
        logger.info("Report summary: %s", report)
        return 0
    except APIUnavailableError as exc:
        logger.error("Exiting cleanly due to API outage: %s", exc)
        return 1
    except InvalidTicketDataError as exc:
        logger.error("Invalid ticket data encountered: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(run_cli())
