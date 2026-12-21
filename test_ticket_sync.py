from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import requests

from ticket_sync import (
    APIUnavailableError,
    InvalidTicketDataError,
    TicketClient,
    TicketDatabase,
    TicketSyncService,
    retry_with_backoff,
)


def _fake_response(status_code: int, payload: object = None, raw_error: bool = False) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}")
    else:
        resp.raise_for_status.return_value = None
    if raw_error:
        resp.json.side_effect = ValueError("Bad JSON")
    else:
        resp.json.return_value = payload
    return resp


class TestTicketSyncTool(unittest.TestCase):
    def test_retry_succeeds_on_third_attempt(self) -> None:
        sleeps = []
        attempts = {"count": 0}

        @retry_with_backoff(max_retries=3, base_delay=1.0, sleep_func=sleeps.append)
        def flaky_call() -> str:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise requests.ConnectionError("temporary drop")
            return "ok"

        self.assertEqual(flaky_call(), "ok")
        self.assertEqual(sleeps, [1.0, 2.0])

    def test_api_unavailable_after_retries(self) -> None:
        session = MagicMock()
        session.get.return_value = _fake_response(500)
        client = TicketClient(
            base_url="http://mock",
            session=session,
            retry_decorator=retry_with_backoff(max_retries=3, base_delay=1.0, sleep_func=lambda _: None),
        )
        with self.assertRaises(APIUnavailableError):
            list(client.iter_ticket_pages())

    def test_no_duplicates_on_second_sync(self) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        payload = {
            "has_next": False,
            "data": [
                {
                    "id": 1,
                    "subject": "Login bug",
                    "status": "open",
                    "priority": "high",
                    "created_at": now_iso,
                    "updated_at": now_iso,
                }
            ],
        }
        session = MagicMock()
        session.get.return_value = _fake_response(200, payload)

        with tempfile.TemporaryDirectory() as tmp:
            db = TicketDatabase(Path(tmp) / "test.db")
            client = TicketClient(
                base_url="http://mock",
                session=session,
                retry_decorator=retry_with_backoff(max_retries=1, base_delay=0.0, sleep_func=lambda _: None),
            )
            service = TicketSyncService(client=client, db=db)

            first = service.sync_tickets(incremental=False)
            second = service.sync_tickets(incremental=False)

            self.assertEqual(first["added"], 1)
            self.assertEqual(second["unchanged"], 1)
            self.assertEqual(len(db.get_all_ticket_ids()), 1)

    def test_missing_ticket_detected_and_backfilled(self) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        session = MagicMock()
        session.get.return_value = _fake_response(
            200,
            {
                "id": 42,
                "subject": "Recovered ticket",
                "status": "open",
                "priority": "medium",
                "created_at": now_iso,
                "updated_at": now_iso,
            },
        )

        with tempfile.TemporaryDirectory() as tmp:
            db = TicketDatabase(Path(tmp) / "test.db")
            client = TicketClient(base_url="http://mock", session=session)
            service = TicketSyncService(client=client, db=db)

            missing = service.find_missing_ticket_ids([1, 42])
            self.assertEqual(missing, [1, 42])

            stats = service.backfill_missing_tickets([42])
            self.assertEqual(stats["added"], 1)
            self.assertIn(42, db.get_all_ticket_ids())

    def test_bad_ticket_data_rejected(self) -> None:
        session = MagicMock()
        session.get.return_value = _fake_response(
            200,
            {"has_next": False, "data": [{"id": -5, "subject": ""}]},
        )
        client = TicketClient(base_url="http://mock", session=session)
        with self.assertRaises(InvalidTicketDataError):
            list(client.iter_ticket_pages())

    def test_reports_counts_and_stale_open_tickets(self) -> None:
        old_created = (datetime.now(timezone.utc) - timedelta(days=5)).isoformat()
        recent_created = datetime.now(timezone.utc).isoformat()

        with tempfile.TemporaryDirectory() as tmp:
            # Direct TicketRecord insertion for clean test
            from ticket_sync import TicketRecord

            db_clean = TicketDatabase(Path(tmp) / "clean.db")
            db_clean.upsert_tickets(
                [
                    TicketRecord(1, "Old open", "open", "urgent", old_created, old_created),
                    TicketRecord(2, "New closed", "closed", "low", recent_created, recent_created),
                ]
            )
            service = TicketSyncService(client=MagicMock(), db=db_clean)
            rep = service.reports()
            self.assertEqual(rep["by_status"]["open"], 1)
            self.assertEqual(rep["by_priority"]["urgent"], 1)
            self.assertEqual(rep["open_over_3_days_ids"], [1])


if __name__ == "__main__":
    unittest.main()
