from datetime import datetime, timedelta, timezone
import random
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query

app = FastAPI(title="Mock Tickets API")

STATUSES = ["open", "in_progress", "resolved", "closed"]
PRIORITIES = ["low", "medium", "high", "urgent"]


def _generate_tickets(count: int = 100) -> List[Dict[str, Any]]:
    base = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    tickets: List[Dict[str, Any]] = []
    for i in range(1, count + 1):
        created = base + timedelta(hours=i * 2)
        updated = created + timedelta(hours=(i % 5) * 6)
        status = "open" if i % 4 == 0 else STATUSES[i % len(STATUSES)]
        priority = PRIORITIES[i % len(PRIORITIES)]
        tickets.append(
            {
                "id": i,
                "subject": f"Ticket #{i} - Issue report",
                "status": status,
                "priority": priority,
                "created_at": created.isoformat(),
                "updated_at": updated.isoformat(),
            }
        )
    return tickets


TICKETS: List[Dict[str, Any]] = _generate_tickets(100)


def _parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@app.get("/tickets")
def get_tickets(
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    updated_since: Optional[str] = Query(None),
    fail_rate: float = Query(0.2, ge=0.0, le=1.0),
) -> Dict[str, Any]:
    if random.random() < fail_rate:
        raise HTTPException(status_code=500, detail="Simulated transient server error")

    items = TICKETS
    if updated_since:
        cutoff = _parse_iso(updated_since)
        items = [t for t in items if _parse_iso(t["updated_at"]) > cutoff]

    total = len(items)
    start = (page - 1) * per_page
    end = start + per_page
    page_items = items[start:end]
    has_next = end < total

    return {
        "page": page,
        "per_page": per_page,
        "total": total,
        "has_next": has_next,
        "data": page_items,
    }


@app.get("/tickets/{ticket_id}")
def get_ticket_by_id(ticket_id: int) -> Dict[str, Any]:
    if random.random() < 0.2:
        raise HTTPException(status_code=500, detail="Simulated transient server error")
    for ticket in TICKETS:
        if ticket["id"] == ticket_id:
            return ticket
    raise HTTPException(status_code=404, detail="Ticket not found")