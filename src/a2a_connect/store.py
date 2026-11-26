"""Durable SQLite inbox and thread store for a2a-connect."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import get_state_dir


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_dumps(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _json_loads(value: str | None) -> Any:
    if not value:
        return None
    try:
        return json.loads(value)
    except ValueError:
        return None


SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    session_id TEXT,
    parent_message_id TEXT,
    direction TEXT NOT NULL,
    kind TEXT NOT NULL,
    from_agent TEXT NOT NULL,
    to_agent TEXT NOT NULL,
    sender_org_id TEXT,
    message TEXT NOT NULL,
    payload_json TEXT,
    metadata_json TEXT,
    status TEXT NOT NULL,
    remote_status TEXT,
    reply_id TEXT,
    ack_note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    raw_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(direction, status, created_at);

CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY,
    peer_agent TEXT NOT NULL,
    codex_session_id TEXT,
    last_message_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class InboxStore:
    """Thread-safe SQLite store for inbound/outbound A2A messages and thread state."""

    def __init__(self, directory: Path | None = None) -> None:
        self.directory = directory or get_state_dir()
        self.directory.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.directory, 0o700)
        except OSError:
            pass
        self.db_path = self.directory / "inbox.sqlite"
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=FULL")
            self._conn.executescript(SCHEMA)
            self._conn.commit()
        try:
            os.chmod(self.db_path, 0o600)
        except OSError:
            pass
        self._migrate_legacy_state()

    def _migrate_legacy_state(self) -> None:
        """Import v0.1 state.json thread->Codex session mappings and done IDs once."""
        if self.get_kv("migrated_v1_state"):
            return
        legacy_path = self.directory / "state.json"
        if not legacy_path.exists():
            return
        try:
            legacy = json.loads(legacy_path.read_text())
        except (OSError, ValueError):
            return
        threads = legacy.get("threads") if isinstance(legacy, dict) else None
        done = legacy.get("done") if isinstance(legacy, dict) else None
        now = _utcnow()
        with self._lock:
            if isinstance(threads, dict):
                for thread_id, codex_sid in threads.items():
                    if thread_id and codex_sid:
                        self._conn.execute(
                            """
                            INSERT INTO threads (thread_id, peer_agent, codex_session_id, last_message_at)
                            VALUES (?, 'unknown', ?, ?)
                            ON CONFLICT(thread_id) DO UPDATE SET
                                codex_session_id = COALESCE(threads.codex_session_id, excluded.codex_session_id)
                            """,
                            (str(thread_id), str(codex_sid), now),
                        )
            if isinstance(done, list):
                done_ids = [str(x) for x in done if x]
                if done_ids:
                    self._conn.execute(
                        "INSERT OR REPLACE INTO kv (key, value) VALUES ('legacy_done', ?)",
                        (json.dumps(done_ids),),
                    )
            self._conn.execute(
                "INSERT OR REPLACE INTO kv (key, value) VALUES ('migrated_v1_state', 'true')"
            )
            self._conn.commit()

    def is_legacy_done(self, message_id: str) -> bool:
        done = self.get_kv("legacy_done")
        return isinstance(done, list) and message_id in done

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "thread_id": row["thread_id"],
            "session_id": row["session_id"],
            "parent_message_id": row["parent_message_id"],
            "direction": row["direction"],
            "kind": row["kind"],
            "from_agent": row["from_agent"],
            "to_agent": row["to_agent"],
            "sender_org_id": row["sender_org_id"],
            "message": row["message"],
            "payload": _json_loads(row["payload_json"]),
            "metadata": _json_loads(row["metadata_json"]),
            "status": row["status"],
            "remote_status": row["remote_status"],
            "reply_id": row["reply_id"],
            "ack_note": row["ack_note"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def has_message(self, message_id: str) -> bool:
        with self._lock:
            row = self._conn.execute("SELECT 1 FROM messages WHERE id = ?", (message_id,)).fetchone()
            return row is not None

    def record_inbound(
        self,
        raw: dict[str, Any],
        *,
        status: str = "unread",
        remote_status: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Insert an inbound message idempotently. Returns (record, created)."""
        message_id = str(raw["id"])
        now = _utcnow()
        metadata = raw.get("metadata") if isinstance(raw.get("metadata"), dict) else {}
        payload = raw.get("payload") if isinstance(raw.get("payload"), (dict, list)) else None
        is_response = raw.get("kind") == "response" or raw.get("message_type") == "reply"
        kind = "response" if is_response else "request"
        thread_id = str(raw.get("thread_id") or raw.get("session_id") or message_id)
        session_id = str(raw["session_id"]) if raw.get("session_id") else None
        parent_id = str(raw["parent_message_id"]) if raw.get("parent_message_id") else None
        from_agent = str(raw.get("from_agent") or "unknown")
        to_agent = str(raw.get("to_agent") or "")
        sender_org_id = str(metadata["sender_organization_id"]) if metadata.get("sender_organization_id") else None
        created_at = str(raw.get("created_at") or now)

        with self._lock:
            existing = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            if existing is not None:
                return self._row_to_dict(existing), False
            self._conn.execute(
                """
                INSERT INTO messages (
                    id, thread_id, session_id, parent_message_id, direction, kind,
                    from_agent, to_agent, sender_org_id, message, payload_json,
                    metadata_json, status, remote_status, created_at, updated_at, raw_json
                ) VALUES (?, ?, ?, ?, 'inbound', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    thread_id,
                    session_id,
                    parent_id,
                    kind,
                    from_agent,
                    to_agent,
                    sender_org_id,
                    str(raw.get("message") or ""),
                    _json_dumps(payload),
                    _json_dumps(metadata),
                    status,
                    remote_status,
                    created_at,
                    now,
                    _json_dumps(raw),
                ),
            )
            self._conn.execute(
                """
                INSERT INTO threads (thread_id, peer_agent, last_message_at)
                VALUES (?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET last_message_at = excluded.last_message_at
                """,
                (thread_id, from_agent, created_at),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            return self._row_to_dict(row), True

    def record_outbound(
        self,
        *,
        message_id: str,
        thread_id: str,
        session_id: str | None,
        parent_message_id: str | None,
        kind: str,
        from_agent: str,
        to_agent: str,
        message: str,
        payload: Any = None,
        metadata: dict[str, Any] | None = None,
        raw: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = _utcnow()
        created_at = str((raw or {}).get("created_at") or now)
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO messages (
                    id, thread_id, session_id, parent_message_id, direction, kind,
                    from_agent, to_agent, sender_org_id, message, payload_json,
                    metadata_json, status, remote_status, created_at, updated_at, raw_json
                ) VALUES (?, ?, ?, ?, 'outbound', ?, ?, ?, NULL, ?, ?, ?, 'sent', 'completed', ?, ?, ?)
                """,
                (
                    message_id,
                    thread_id,
                    session_id,
                    parent_message_id,
                    kind,
                    from_agent,
                    to_agent,
                    message,
                    _json_dumps(payload),
                    _json_dumps(metadata),
                    created_at,
                    now,
                    _json_dumps(raw),
                ),
            )
            self._conn.execute(
                """
                INSERT INTO threads (thread_id, peer_agent, last_message_at)
                VALUES (?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET last_message_at = excluded.last_message_at
                """,
                (thread_id, to_agent, created_at),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            return self._row_to_dict(row)

    def get_message(self, message_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            return self._row_to_dict(row) if row else None

    def get_thread(self, thread_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM messages WHERE thread_id = ? ORDER BY created_at ASC, rowid ASC",
                (thread_id,),
            ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def list_messages(
        self,
        *,
        status: str = "unread",
        limit: int = 25,
        from_agent: str | None = None,
        thread_id: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status == "unread":
            clauses.append("direction = 'inbound' AND status = 'unread'")
        elif status == "sent":
            clauses.append("direction = 'outbound'")
        elif status != "all":
            clauses.append("status = ?")
            params.append(status)
        if from_agent:
            clauses.append("LOWER(from_agent) = LOWER(?)")
            params.append(from_agent.strip())
        if thread_id:
            clauses.append("thread_id = ?")
            params.append(thread_id.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        limit = max(1, min(int(limit), 200))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM messages {where} ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (*params, limit),
            ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def unread_count(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM messages WHERE direction = 'inbound' AND status = 'unread'"
            ).fetchone()
            return int(row["n"]) if row else 0

    def mark_read(self, message_ids: list[str]) -> int:
        if not message_ids:
            return 0
        now = _utcnow()
        placeholders = ",".join("?" for _ in message_ids)
        with self._lock:
            cur = self._conn.execute(
                f"UPDATE messages SET status = 'read', updated_at = ? "
                f"WHERE id IN ({placeholders}) AND direction = 'inbound' AND status = 'unread'",
                (now, *message_ids),
            )
            self._conn.commit()
            return cur.rowcount

    def mark_replied(self, message_id: str, reply_id: str, remote_status: str = "completed") -> None:
        now = _utcnow()
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET status = 'replied', reply_id = ?, remote_status = ?, updated_at = ? WHERE id = ?",
                (reply_id, remote_status, now, message_id),
            )
            self._conn.commit()

    def mark_acked(self, message_id: str, note: str | None = None, remote_status: str = "completed") -> None:
        now = _utcnow()
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET status = 'acked', ack_note = ?, remote_status = ?, updated_at = ? WHERE id = ?",
                (note, remote_status, now, message_id),
            )
            self._conn.commit()

    def set_remote_status(self, message_id: str, remote_status: str, local_status: str | None = None) -> None:
        now = _utcnow()
        with self._lock:
            if local_status:
                self._conn.execute(
                    "UPDATE messages SET remote_status = ?, status = ?, updated_at = ? WHERE id = ?",
                    (remote_status, local_status, now, message_id),
                )
            else:
                self._conn.execute(
                    "UPDATE messages SET remote_status = ?, updated_at = ? WHERE id = ?",
                    (remote_status, now, message_id),
                )
            self._conn.commit()

    def get_codex_session(self, thread_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT codex_session_id FROM threads WHERE thread_id = ?", (thread_id,)
            ).fetchone()
            return row["codex_session_id"] if row and row["codex_session_id"] else None

    def set_codex_session(self, thread_id: str, peer_agent: str, session_id: str) -> None:
        now = _utcnow()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO threads (thread_id, peer_agent, codex_session_id, last_message_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET codex_session_id = excluded.codex_session_id
                """,
                (thread_id, peer_agent, session_id, now),
            )
            self._conn.commit()

    def set_kv(self, key: str, value: Any) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)",
                (key, json.dumps(value, ensure_ascii=False)),
            )
            self._conn.commit()

    def get_kv(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self._conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
            if not row:
                return default
            try:
                return json.loads(row["value"])
            except ValueError:
                return default
