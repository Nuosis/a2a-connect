"""Core A2A service logic, event bus, and message lifecycle."""

from __future__ import annotations

import logging
import platform
import queue
import subprocess
import threading
import uuid
from datetime import datetime, timezone
from typing import Any

from . import codex, hub
from .config import Config
from .store import InboxStore

log = logging.getLogger("a2a-connect")


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class EventBus:
    """Thread-safe in-process pub/sub for connected MCP SSE clients."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: dict[str, queue.Queue[dict[str, Any]]] = {}

    def subscribe(self, sub_id: str | None = None) -> tuple[str, queue.Queue[dict[str, Any]]]:
        sid = sub_id or str(uuid.uuid4())
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=256)
        with self._lock:
            self._subscribers[sid] = q
        return sid, q

    def unsubscribe(self, sub_id: str) -> None:
        with self._lock:
            self._subscribers.pop(sub_id, None)

    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    def publish(self, event: dict[str, Any]) -> None:
        with self._lock:
            queues = list(self._subscribers.values())
        for q in queues:
            try:
                q.put_nowait(event)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except queue.Empty:
                    pass


def _notify_desktop(from_agent: str, preview: str) -> None:
    title = f"Clarity A2A from {from_agent}"
    body = preview.replace("\n", " ").strip()[:160]
    try:
        if platform.system() == "Darwin":
            script = (
                "on run argv\n"
                "  display notification (item 2 of argv) with title (item 1 of argv)\n"
                "end run"
            )
            subprocess.Popen(
                ["osascript", "-e", script, title, body],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        else:
            subprocess.Popen(
                ["notify-send", title, body],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
    except OSError:
        pass


class A2AService:
    """Owns inbox state, Clarity hub operations, and inbound routing."""

    def __init__(self, config: Config, store: InboxStore | None = None) -> None:
        self.config = config
        self.store = store or InboxStore()
        self.events = EventBus()
        self._status_lock = threading.Lock()
        self._in_flight_lock = threading.Lock()
        self._in_flight: set[str] = set()
        self._stream_status: dict[str, Any] = {
            "state": "idle",
            "pending": 0,
            "last_event_at": None,
            "last_message_id": None,
            "last_error": None,
        }

    def set_stream_status(self, **patch: Any) -> None:
        with self._status_lock:
            self._stream_status.update(patch)
            self._stream_status["updated_at"] = _utcnow()
            snapshot = dict(self._stream_status)
        self.store.set_kv("stream_status", snapshot)
        self.events.publish({"type": "status_changed", "stream": snapshot})

    def status(self) -> dict[str, Any]:
        with self._status_lock:
            stream = dict(self._stream_status)
        if stream.get("state") == "idle":
            persisted = self.store.get_kv("stream_status")
            if isinstance(persisted, dict):
                stream = persisted
        return {
            "handle": self.config.handle,
            "api_base": self.config.api_base,
            "mode": self.config.mode,
            "mcp_url": f"{self.config.local_base_url}/mcp",
            "unread_count": self.store.unread_count(),
            "connected_mcp_streams": self.events.subscriber_count(),
            "allowed_senders": [
                {"handle": rule.handle, "org_id": rule.org_id}
                for rule in self.config.allowed_senders
            ],
            "stream": stream,
        }

    def list_inbox(
        self,
        *,
        status: str = "unread",
        limit: int = 25,
        from_agent: str | None = None,
        thread_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return self.store.list_messages(
            status=status,
            limit=limit,
            from_agent=from_agent,
            thread_id=thread_id,
        )

    def read(
        self,
        *,
        message_id: str | None = None,
        thread_id: str | None = None,
        mark_read: bool = True,
    ) -> dict[str, Any]:
        if not message_id and not thread_id:
            raise ValueError("Provide message_id or thread_id")
        target: dict[str, Any] | None = None
        if message_id:
            target = self.store.get_message(message_id)
            if not target:
                raise KeyError(f"Message not found: {message_id}")
            resolved_thread = target["thread_id"]
        else:
            resolved_thread = str(thread_id)
        thread_messages = self.store.get_thread(resolved_thread)
        if not target and not thread_messages:
            raise KeyError(f"Thread not found: {resolved_thread}")
        marked = 0
        if mark_read:
            unread_ids = [
                m["id"]
                for m in thread_messages
                if m["direction"] == "inbound" and m["status"] == "unread"
            ]
            if target and target["direction"] == "inbound" and target["status"] == "unread":
                if target["id"] not in unread_ids:
                    unread_ids.append(target["id"])
            marked = self.store.mark_read(unread_ids)
            if marked:
                thread_messages = self.store.get_thread(resolved_thread)
                if target:
                    target = self.store.get_message(target["id"])
                self.events.publish({"type": "inbox_changed", "reason": "read", "thread_id": resolved_thread})
        return {
            "message": target,
            "thread_id": resolved_thread,
            "thread": thread_messages,
            "marked_read": marked,
            "unread_count": self.store.unread_count(),
        }

    def reply(
        self,
        message_id: str,
        text: str,
        *,
        payload: Any = None,
    ) -> dict[str, Any]:
        if not text or not text.strip():
            raise ValueError("Reply message text cannot be empty")
        original = self.store.get_message(message_id)
        if not original:
            raise KeyError(f"Message not found: {message_id}")
        if original["direction"] != "inbound":
            raise ValueError(f"Message {message_id} is outbound and cannot be replied to")
        if original["kind"] == "response":
            raise ValueError(f"Message {message_id} is already a reply; use a2a_send to start a new turn")
        if original["status"] == "replied" and original.get("reply_id"):
            return {
                "already_replied": True,
                "message_id": message_id,
                "reply_id": original["reply_id"],
                "thread_id": original["thread_id"],
            }
        sent = hub.reply(self.config, message_id, text.strip(), payload=payload)
        reply_id = str(sent.get("id") or f"reply:{message_id}")
        hub.set_status(self.config, message_id, "completed", delivery_status="completed")
        self.store.record_outbound(
            message_id=reply_id,
            thread_id=original["thread_id"],
            session_id=original.get("session_id"),
            parent_message_id=message_id,
            kind="response",
            from_agent=self.config.handle,
            to_agent=original["from_agent"],
            message=text.strip(),
            payload=payload,
            raw=sent if isinstance(sent, dict) else None,
        )
        self.store.mark_replied(message_id, reply_id, remote_status="completed")
        self.events.publish({
            "type": "inbox_changed",
            "reason": "replied",
            "message_id": message_id,
            "reply_id": reply_id,
            "thread_id": original["thread_id"],
        })
        return {
            "already_replied": False,
            "message_id": message_id,
            "reply_id": reply_id,
            "thread_id": original["thread_id"],
            "to_agent": original["from_agent"],
            "receipt": sent,
        }

    def send(
        self,
        to_agent: str,
        text: str,
        *,
        thread_id: str | None = None,
        payload: Any = None,
    ) -> dict[str, Any]:
        target = to_agent.strip()
        if not target:
            raise ValueError("to_agent is required")
        if not text or not text.strip():
            raise ValueError("message text cannot be empty")
        sent = hub.send(
            self.config,
            target,
            text.strip(),
            thread_id=thread_id,
            payload=payload,
        )
        msg_id = str(sent.get("id") or f"out:{uuid.uuid4()}")
        resolved_thread = str(sent.get("thread_id") or sent.get("session_id") or thread_id or msg_id)
        self.store.record_outbound(
            message_id=msg_id,
            thread_id=resolved_thread,
            session_id=str(sent.get("session_id") or resolved_thread),
            parent_message_id=None,
            kind="request",
            from_agent=self.config.handle,
            to_agent=target,
            message=text.strip(),
            payload=payload,
            raw=sent if isinstance(sent, dict) else None,
        )
        self.events.publish({
            "type": "inbox_changed",
            "reason": "sent",
            "message_id": msg_id,
            "thread_id": resolved_thread,
        })
        return {
            "message_id": msg_id,
            "thread_id": resolved_thread,
            "to_agent": target,
            "receipt": sent,
        }

    def ack(self, message_id: str, *, note: str | None = None) -> dict[str, Any]:
        original = self.store.get_message(message_id)
        if not original:
            raise KeyError(f"Message not found: {message_id}")
        if original["direction"] != "inbound":
            raise ValueError(f"Message {message_id} is outbound and cannot be acknowledged")
        if original["status"] in ("replied", "acked"):
            return {
                "already_handled": True,
                "message_id": message_id,
                "status": original["status"],
                "thread_id": original["thread_id"],
            }
        hub.set_status(self.config, message_id, "completed", delivery_status="completed")
        self.store.mark_acked(message_id, note=note, remote_status="completed")
        self.events.publish({
            "type": "inbox_changed",
            "reason": "acked",
            "message_id": message_id,
            "thread_id": original["thread_id"],
        })
        return {
            "already_handled": False,
            "message_id": message_id,
            "status": "acked",
            "thread_id": original["thread_id"],
        }

    def handle_inbound_event(self, message: dict[str, Any]) -> None:
        """Process one incoming Clarity SSE message event."""
        message_id = str(message.get("id") or "").strip()
        if not message_id:
            return
        if message.get("status") not in (None, "pending"):
            return
        if self.store.is_legacy_done(message_id):
            return

        with self._in_flight_lock:
            if message_id in self._in_flight:
                return
            self._in_flight.add(message_id)
        try:
            self._process_inbound(message, message_id)
        finally:
            with self._in_flight_lock:
                self._in_flight.discard(message_id)

    def _process_inbound(self, message: dict[str, Any], message_id: str) -> None:
        is_response = message.get("kind") == "response" or message.get("message_type") == "reply"
        existing = self.store.get_message(message_id)
        if existing is not None:
            # In codex_exec mode, resume an interrupted headless message that was persisted
            # (even if inspected via a2a_read) before completion, while skipping terminal work.
            if self.config.mode == "codex_exec" and existing["status"] in ("unread", "read"):
                log.info("resuming interrupted codex_exec message %s", message_id)
                self._handle_codex_exec(message, existing, is_response=is_response)
            return

        metadata = message.get("metadata") if isinstance(message.get("metadata"), dict) else {}
        from_agent = str(message.get("from_agent") or "unknown")
        sender_org_id = str(metadata["sender_organization_id"]) if metadata.get("sender_organization_id") else None

        # Enforce sender allowlist on incoming requests (replies to our own outbound messages are allowed
        # only if sender is allowed or matches an existing outbound thread peer).
        allowed = self.config.is_sender_allowed(from_agent, sender_org_id)
        if not allowed and is_response:
            thread_id = str(message.get("thread_id") or message.get("session_id") or "")
            if thread_id:
                existing_thread = self.store.get_thread(thread_id)
                allowed = any(
                    m["direction"] == "outbound" and m["to_agent"].lower() == from_agent.lower()
                    for m in existing_thread
                )

        if not allowed:
            log.warning(
                "ignoring unauthorized A2A message %s from %s (org=%s)",
                message_id,
                from_agent,
                sender_org_id,
            )
            self.store.record_inbound(message, status="ignored", remote_status="completed")
            try:
                hub.set_status(self.config, message_id, "completed", delivery_status="completed")
            except Exception as exc:
                log.warning("failed to ack ignored message %s: %s", message_id, exc)
            return

        record, created = self.store.record_inbound(message, status="unread", remote_status="processing")
        if not created:
            return

        self.set_stream_status(last_event_at=_utcnow(), last_message_id=message_id)
        log.info(
            "received %s %s from %s (thread %s, mode=%s)",
            record["kind"],
            message_id,
            from_agent,
            record["thread_id"],
            self.config.mode,
        )

        if self.config.mode == "codex_exec":
            self._handle_codex_exec(message, record, is_response=is_response)
            return

        # Interactive mode: responses are never auto-replied to; mark remotely completed and push to inbox.
        if is_response:
            try:
                hub.set_status(self.config, message_id, "completed", delivery_status="completed")
                self.store.set_remote_status(message_id, "completed")
            except Exception as exc:
                log.warning("failed to complete inbound reply %s: %s", message_id, exc)
            self._emit_inbound(record)
            return

        # Default interactive mode: mark delivered/processing on Clarity and notify live harness.
        try:
            hub.set_status(self.config, message_id, "processing", delivery_status="delivered")
        except Exception as exc:
            log.warning("failed to mark message %s processing: %s", message_id, exc)
        self._emit_inbound(record)

    def _emit_inbound(self, record: dict[str, Any]) -> None:
        self.events.publish({
            "type": "inbound_message",
            "message": record,
        })
        if self.config.notify_desktop:
            _notify_desktop(record["from_agent"], record["message"])

    def _handle_codex_exec(
        self,
        raw_message: dict[str, Any],
        record: dict[str, Any],
        *,
        is_response: bool = False,
    ) -> None:
        message_id = record["id"]
        thread_id = record["thread_id"]
        try:
            text, session_id = codex.run(
                self.config,
                codex.prompt_for(raw_message, is_response=is_response),
                self.store.get_codex_session(thread_id),
            )
            if session_id:
                self.store.set_codex_session(thread_id, record["from_agent"], session_id)
            if not is_response:
                sent = hub.reply(self.config, message_id, text)
                reply_id = str(sent.get("id") or f"reply:{message_id}")
                hub.set_status(self.config, message_id, "completed", delivery_status="completed")
                self.store.record_outbound(
                    message_id=reply_id,
                    thread_id=thread_id,
                    session_id=record.get("session_id"),
                    parent_message_id=message_id,
                    kind="response",
                    from_agent=self.config.handle,
                    to_agent=record["from_agent"],
                    message=text,
                    raw=sent if isinstance(sent, dict) else None,
                )
                self.store.mark_replied(message_id, reply_id, remote_status="completed")
                log.info("codex_exec replied to %s", message_id)
            else:
                hub.set_status(self.config, message_id, "completed", delivery_status="completed")
                self.store.mark_acked(message_id, note="delivered to codex_exec session", remote_status="completed")
                log.info("codex_exec consumed reply %s without auto-replying", message_id)
        except Exception as exc:
            log.exception("codex_exec failed for %s", message_id)
            try:
                hub.set_status(self.config, message_id, "failed", str(exc), delivery_status="failed")
            except Exception:
                pass
            self.store.set_remote_status(message_id, "failed", local_status="failed")
