"""Observatory cold-archive retrieval service (single instance).

Restores ("warms up") raw spectrum files from a local read-only cold volume
into a byte-quota'd working volume, hands out retrieval tickets with pickup
deadlines, and serves downloads by ticket number.

Design notes
------------
* One restore per archive: concurrent tickets for the same archive attach to
  the same in-flight restore task; a ready copy is reused with zero cold reads.
* A copy becomes downloadable only after it has been fully written: data is
  written to "<archive>.part", fsynced, then atomically renamed into place.
* Quota accounting reserves the full archive size at admission time, so an
  unfinished temp file occupies quota from the first byte (never less than an
  unfinished temp file would physically occupy).
* A copy is recyclable only while it is ready, has no active downloads, and
  every ticket attached to it has expired. Recycling runs on demand when an
  admission does not fit, and via POST /maintenance/recycle.
* Downloads check the ticket deadline once, at request time: a download that
  started before the deadline streams to completion even if the deadline
  passes mid-flight; expired tickets get 403 on new attempts.
* A failed restore deletes its temp file and releases its reservation; the
  next retrieval request for that archive starts a fresh restore (retry).
"""

from __future__ import annotations

import asyncio
import os
import re
import threading
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

# --------------------------------------------------------------------------
# Configuration (environment variables)
# --------------------------------------------------------------------------

COLD_DIR = os.environ.get("COLD_DIR", "/data/cold")
WORK_DIR = os.environ.get("WORK_DIR", "/data/work")
WORK_QUOTA_BYTES = int(os.environ.get("WORK_QUOTA_BYTES", str(16 * 1024 * 1024)))
CHUNK_SIZE_BYTES = int(os.environ.get("CHUNK_SIZE_BYTES", str(256 * 1024)))
# Artificial per-chunk delays make restore/download progress observable in demos.
RESTORE_CHUNK_DELAY_MS = int(os.environ.get("RESTORE_CHUNK_DELAY_MS", "0"))
DOWNLOAD_CHUNK_DELAY_MS = int(os.environ.get("DOWNLOAD_CHUNK_DELAY_MS", "0"))
DEFAULT_TICKET_TTL_SECONDS = int(os.environ.get("DEFAULT_TICKET_TTL_SECONDS", "600"))
MAX_TICKET_TTL_SECONDS = int(os.environ.get("MAX_TICKET_TTL_SECONDS", "86400"))

PART_SUFFIX = ".part"
ARCHIVE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

# --------------------------------------------------------------------------
# State
# --------------------------------------------------------------------------

STATE_RESTORING = "restoring"
STATE_READY = "ready"
STATE_FAILED = "failed"


@dataclass
class Copy:
    """One archive's copy on the working volume."""

    archive_id: str
    state: str
    reserved_bytes: int  # quota accounted for this copy
    size_bytes: Optional[int] = None  # final size, set when ready
    temp_bytes_written: int = 0  # progress of an in-flight restore
    active_downloads: int = 0
    ticket_ids: set = field(default_factory=set)
    error: Optional[str] = None
    task: Optional[asyncio.Task] = field(default=None, repr=False)


@dataclass
class Ticket:
    ticket_id: str
    archive_id: str
    created_at: float
    expires_at: float


class Store:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.copies: dict[str, Copy] = {}
        self.tickets: dict[str, Ticket] = {}
        self.work_used_bytes = 0
        self.cold_bytes_read_total = 0


store = Store()

# --------------------------------------------------------------------------
# Paths and validation
# --------------------------------------------------------------------------


def _cold_path(archive_id: str) -> str:
    return os.path.join(COLD_DIR, archive_id)


def _final_path(archive_id: str) -> str:
    return os.path.join(WORK_DIR, archive_id)


def _temp_path(archive_id: str) -> str:
    return os.path.join(WORK_DIR, archive_id + PART_SUFFIX)


def _validate_archive_id(archive_id: str) -> None:
    if not ARCHIVE_ID_RE.match(archive_id):
        raise HTTPException(status_code=400, detail="invalid archive_id")


# --------------------------------------------------------------------------
# Restore (cold -> work)
# --------------------------------------------------------------------------


def _copy_cold_to_work(copy: Copy) -> None:
    """Blocking copy; runs in a worker thread. Cleans up temp on failure."""
    src, tmp, dst = (
        _cold_path(copy.archive_id),
        _temp_path(copy.archive_id),
        _final_path(copy.archive_id),
    )
    try:
        with open(src, "rb") as fsrc, open(tmp, "wb") as fdst:
            while True:
                chunk = fsrc.read(CHUNK_SIZE_BYTES)
                if not chunk:
                    break
                fdst.write(chunk)
                with store.lock:
                    copy.temp_bytes_written += len(chunk)
                    store.cold_bytes_read_total += len(chunk)
                if RESTORE_CHUNK_DELAY_MS:
                    time.sleep(RESTORE_CHUNK_DELAY_MS / 1000.0)
            fdst.flush()
            os.fsync(fdst.fileno())
        # Fully written and synced: atomically publish the copy.
        os.replace(tmp, dst)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


async def _run_restore(copy: Copy) -> None:
    try:
        await asyncio.to_thread(_copy_cold_to_work, copy)
    except Exception as exc:  # noqa: BLE001 - surfaced via ticket status
        with store.lock:
            copy.state = STATE_FAILED
            copy.error = f"{type(exc).__name__}: {exc}"
            store.work_used_bytes -= copy.reserved_bytes
            copy.reserved_bytes = 0
    else:
        with store.lock:
            copy.state = STATE_READY
            copy.size_bytes = copy.reserved_bytes


# --------------------------------------------------------------------------
# Quota admission and recycling (called with store.lock held)
# --------------------------------------------------------------------------


def _eligible_for_recycle(copy: Copy, now: float) -> bool:
    if copy.state != STATE_READY or copy.active_downloads > 0:
        return False
    # Recyclable only once every attached ticket has expired.
    return all(
        store.tickets[tid].expires_at <= now
        for tid in copy.ticket_ids
        if tid in store.tickets
    )


def _recycle_locked(now: float, needed_bytes: Optional[int]) -> int:
    """Delete eligible copies. If needed_bytes is set, stop once the admission
    of that size would fit; otherwise reclaim everything eligible."""
    freed = 0
    for archive_id in sorted(store.copies):
        copy = store.copies[archive_id]
        if not _eligible_for_recycle(copy, now):
            continue
        try:
            os.unlink(_final_path(archive_id))
        except FileNotFoundError:
            pass
        store.work_used_bytes -= copy.reserved_bytes
        freed += copy.reserved_bytes
        del store.copies[archive_id]
        if (
            needed_bytes is not None
            and store.work_used_bytes + needed_bytes <= WORK_QUOTA_BYTES
        ):
            break
    return freed


def _missing_bytes_locked(archive_size: int) -> Optional[int]:
    """None if an archive of `archive_size` fits (recycling first if needed),
    else the number of bytes still missing."""
    now = time.time()
    if store.work_used_bytes + archive_size <= WORK_QUOTA_BYTES:
        return None
    _recycle_locked(now, archive_size)
    shortfall = store.work_used_bytes + archive_size - WORK_QUOTA_BYTES
    return shortfall if shortfall > 0 else None


# --------------------------------------------------------------------------
# Application
# --------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(_app: FastAPI):
    os.makedirs(WORK_DIR, exist_ok=True)
    # Reconcile the work directory with (empty) in-memory state: drop
    # unfinished temp files, adopt complete files as ready, ticketless
    # copies (immediately recyclable since no live ticket references them).
    adopted, removed = 0, 0
    for name in os.listdir(WORK_DIR):
        path = os.path.join(WORK_DIR, name)
        if not os.path.isfile(path):
            continue
        if name.endswith(PART_SUFFIX):
            os.unlink(path)
            removed += 1
            continue
        size = os.path.getsize(path)
        with store.lock:
            store.copies[name] = Copy(
                archive_id=name,
                state=STATE_READY,
                reserved_bytes=size,
                size_bytes=size,
            )
            store.work_used_bytes += size
        adopted += 1
    if adopted or removed:
        print(f"startup: adopted {adopted} existing copies, removed {removed} temp files")
    yield


app = FastAPI(title="Observatory Cold-Archive Retrieval", lifespan=lifespan)


class RetrievalRequest(BaseModel):
    archive_id: str
    ttl_seconds: int = Field(
        default=DEFAULT_TICKET_TTL_SECONDS, ge=1, le=MAX_TICKET_TTL_SECONDS
    )


def _ticket_view(ticket: Ticket, copy: Optional[Copy]) -> dict:
    now = time.time()
    return {
        "ticket_id": ticket.ticket_id,
        "archive_id": ticket.archive_id,
        "created_at": ticket.created_at,
        "expires_at": ticket.expires_at,
        "expired": now >= ticket.expires_at,
        "copy_state": copy.state if copy else "recycled",
        "copy_size_bytes": copy.size_bytes if copy else None,
        "restore_progress_bytes": copy.temp_bytes_written if copy else None,
        "restore_error": copy.error if copy else None,
        "active_downloads": copy.active_downloads if copy else 0,
        "download_url": f"/retrievals/{ticket.ticket_id}/download",
    }


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/retrievals", status_code=201)
async def create_retrieval(req: RetrievalRequest):
    """File a retrieval ticket: restore the archive if needed and return a
    ticket whose number authorizes downloads until its deadline."""
    _validate_archive_id(req.archive_id)
    src = _cold_path(req.archive_id)
    if not os.path.isfile(src):
        raise HTTPException(status_code=404, detail="archive not found on cold volume")
    cold_size = os.path.getsize(src)

    now = time.time()
    with store.lock:
        copy = store.copies.get(req.archive_id)
        if copy is not None and copy.state in (STATE_RESTORING, STATE_READY):
            # Share the in-flight restore / reuse the complete copy.
            shared = copy.state == STATE_RESTORING
        else:
            # No usable copy (none, or a failed one to retry): admit a restore.
            missing = _missing_bytes_locked(cold_size)
            if missing is not None:
                raise HTTPException(
                    status_code=507,
                    detail={
                        "error": "insufficient work volume space",
                        "missing_bytes": missing,
                        "work_used_bytes": store.work_used_bytes,
                        "work_quota_bytes": WORK_QUOTA_BYTES,
                    },
                )
            copy = Copy(
                archive_id=req.archive_id,
                state=STATE_RESTORING,
                reserved_bytes=cold_size,
            )
            store.copies[req.archive_id] = copy
            store.work_used_bytes += cold_size
            copy.task = asyncio.get_running_loop().create_task(_run_restore(copy))
            shared = False

        ticket = Ticket(
            ticket_id=uuid.uuid4().hex,
            archive_id=req.archive_id,
            created_at=now,
            expires_at=now + req.ttl_seconds,
        )
        store.tickets[ticket.ticket_id] = ticket
        copy.ticket_ids.add(ticket.ticket_id)
        view = _ticket_view(ticket, copy)

    view["restore_shared"] = shared
    return view


@app.get("/retrievals/{ticket_id}")
def get_retrieval(ticket_id: str):
    with store.lock:
        ticket = store.tickets.get(ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail="unknown ticket")
        copy = store.copies.get(ticket.archive_id)
        return _ticket_view(ticket, copy)


@app.get("/retrievals/{ticket_id}/download")
def download(ticket_id: str):
    """Download by ticket number. The deadline is enforced at request time;
    a download already streaming is allowed to finish past the deadline."""
    now = time.time()
    with store.lock:
        ticket = store.tickets.get(ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail="unknown ticket")
        if now >= ticket.expires_at:
            raise HTTPException(
                status_code=403, detail="ticket expired; new downloads forbidden"
            )
        copy = store.copies.get(ticket.archive_id)
        if copy is None:
            raise HTTPException(status_code=409, detail="copy was recycled")
        if copy.state == STATE_RESTORING:
            raise HTTPException(
                status_code=409, detail="copy not fully written yet; retry later"
            )
        if copy.state == STATE_FAILED:
            raise HTTPException(
                status_code=409, detail=f"restore failed: {copy.error}"
            )
        copy.active_downloads += 1
        path = _final_path(ticket.archive_id)
        size = copy.size_bytes

    def stream():
        try:
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(CHUNK_SIZE_BYTES)
                    if not chunk:
                        break
                    if DOWNLOAD_CHUNK_DELAY_MS:
                        time.sleep(DOWNLOAD_CHUNK_DELAY_MS / 1000.0)
                    yield chunk
        finally:
            with store.lock:
                copy.active_downloads -= 1

    return StreamingResponse(
        stream(),
        media_type="application/octet-stream",
        headers={
            "Content-Length": str(size),
            "Content-Disposition": f'attachment; filename="{ticket.archive_id}"',
        },
    )


@app.get("/archives")
def list_archives():
    """Inventory of the cold volume."""
    out = []
    for name in sorted(os.listdir(COLD_DIR)):
        path = os.path.join(COLD_DIR, name)
        if os.path.isfile(path):
            out.append({"archive_id": name, "size_bytes": os.path.getsize(path)})
    return {"archives": out}


@app.get("/stats")
def stats():
    """Working-volume usage and cold-volume bytes actually read."""
    with store.lock:
        copies = [
            {
                "archive_id": c.archive_id,
                "state": c.state,
                "size_bytes": c.size_bytes,
                "reserved_bytes": c.reserved_bytes,
                "restore_progress_bytes": c.temp_bytes_written,
                "active_downloads": c.active_downloads,
                "ticket_ids": sorted(c.ticket_ids),
                "error": c.error,
            }
            for c in sorted(store.copies.values(), key=lambda c: c.archive_id)
        ]
        return {
            "work": {
                "quota_bytes": WORK_QUOTA_BYTES,
                "used_bytes": store.work_used_bytes,
                "free_bytes": WORK_QUOTA_BYTES - store.work_used_bytes,
                "copies": copies,
            },
            "cold": {"bytes_read_total": store.cold_bytes_read_total},
        }


@app.post("/maintenance/recycle")
def maintenance_recycle():
    """Reclaim every copy whose tickets all expired and that nobody downloads."""
    with store.lock:
        freed = _recycle_locked(time.time(), needed_bytes=None)
        used = store.work_used_bytes
    return {"freed_bytes": freed, "work_used_bytes": used}
